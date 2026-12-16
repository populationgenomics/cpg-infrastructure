"""Per-dataset Seqera Platform integration.

Creates the GCP service accounts, Workload Identity Federation pool +
OIDC provider, and IAM bindings that let Seqera Cloud run Google Batch
jobs on the dataset's behalf. Workspaces themselves are created manually
in Seqera and referenced via CPGInfrastructureConfig.seqera.teams.

Two service accounts are created per access level:
  - Head Job SA (seqera-{level}-head): launches batch jobs; no dataset access.
  - Task Job SA (seqera-{level}): executes tasks with dataset access  and can spawn nested jobs.

Separation of concerns:
  - Head SA: Launches the primary workflow
  - Task SA: Executes tasks and can launch nested subtasks

Gating (should_setup_seqera) lives on CPGDatasetCloudInfrastructure —
this class assumes it is only instantiated when it should run.
"""

from __future__ import annotations

from functools import cached_property
from typing import TYPE_CHECKING, Any

import pulumi
import pulumi_gcp as gcp

from cpg_infra.abstraction.base import BucketMembership, MachineAccountRole
from cpg_infra.abstraction.gcp import GcpInfrastructure
from cpg_infra.config import (
    CPGInfrastructureConfig,
    DataprocAutoscalingPolicySpec,
    MemberKey,
    SeqeraAccount,
    TeamOwnership,
)
from cpg_infra.driver.constants import get_formatted_team_name
from cpg_infra.driver.dynamic_providers.seqera import (
    GoogleBatchConfig,
    SeqeraComputeEnv,
    SeqeraWorkspace,
    SeqeraWorkspaceParticipant,
)
from cpg_infra.driver.dynamic_providers.seqera.inputs.compute_environment import (
    ConfigEnvVariable,
)
from cpg_infra.driver.dynamic_providers.seqera.inputs.credentials import (
    GoogleWifCredentialConfig,
)

if TYPE_CHECKING:
    from cpg_infra.driver.dataset_cloud_infrastructure import (
        CPGDatasetCloudInfrastructure,
    )

_ACCESS_LEVELS_ALWAYS = ('full', 'standard')
_ACCESS_LEVEL_TEST = 'test'

# Head Job SA launches batch jobs; it does not need dataset access.
# Note: These roles are added at _project level_, so it is very important
# to not grant any roles that would allow the head job service account to
# escalate its privileges.
_HEAD_JOB_ROLES: tuple[str, ...] = (
    'roles/batch.jobsEditor',
    'roles/logging.viewer',
    # When seqera validates credentials, it does so with a cheap call to list the
    # buckets in a project. This role grants buckets.list and buckets.get, and doesn't
    # give any access to objects within buckets. Without it, seqera can't validate creds
    'roles/storage.bucketViewer',
)

# Task Job SA runs the actual compute tasks and can spawn nested subtasks
# Head SA launches the main workflow;
# Task SA executes tasks and can launch nested jobs for those tasks.
_TASK_JOB_ROLES: tuple[str, ...] = (
    'roles/batch.agentReporter',
    'roles/batch.jobsEditor',  # Allows spawning nested jobs
    'roles/logging.logWriter',
    'roles/logging.viewer',  # Read Batch job logs from Nextflow tail-follow
    'roles/dataproc.editor',  # Create/manage Dataproc clusters (Includes dataproc.autoscalingPolicies.use)
)

# This role grants similar permissions to the dataproc.worker role, but avoids the broad
# storage access that dataproc.worker grants.
# https://docs.cloud.google.com/iam/docs/roles-permissions/dataproc#dataproc.worker
_DATAPROC_WORKER_ROLE = 'roles/DataprocWorkerWithoutStorageAccess'

# Maps each access level to the workspace type that holds it.
_WORKSPACE_TYPE_FOR_LEVEL: dict[str, str] = {
    'full': 'main',
    'standard': 'main',
    'test': 'test',
}

# Default regional Preemptible Local SSD quota (GB) applied to every
# Seqera-integrated dataset. Nextflow/Google Batch pipelines run on spot
# (preemptible) VMs backed by Local SSD scratch, and the default regional
# quota is 0 GB which blocks job startup. Override per-dataset via
# `CPGDatasetConfig.preemptible_local_ssd_gb`.
SEQERA_DEFAULT_PREEMPTIBLE_LOCAL_SSD_GB = 7500

# Dataproc autoscaling policy definitions for Seqera-integrated datasets
# Policy specification : https://cpg-populationanalysis.atlassian.net/wiki/spaces/ST/pages/1563688973/Dataproc+Autoscaling+Policies
SEQERA_DATAPROC_ASP_SPECS: tuple[DataprocAutoscalingPolicySpec, ...] = (
    DataprocAutoscalingPolicySpec(
        id='cpg-dataproc-light',
        cooldown_period='180s',
        graceful_decommission_timeout='300s',
        scale_down_factor=0.5,
        secondary_min_instances=0,
        secondary_max_instances=4,
    ),
    DataprocAutoscalingPolicySpec(
        id='cpg-dataproc-medium',
        cooldown_period='120s',
        graceful_decommission_timeout='300s',
        scale_down_factor=0.3,
        secondary_min_instances=1,
        secondary_max_instances=10,
    ),
    DataprocAutoscalingPolicySpec(
        id='cpg-dataproc-heavy',
        cooldown_period='120s',
        graceful_decommission_timeout='600s',
        scale_down_factor=0.2,
        secondary_min_instances=2,
        secondary_max_instances=200,
    ),
)


class DatasetSeqeraInfrastructure:
    """Owns all Seqera-related resources for one dataset."""

    def __init__(self, parent: CPGDatasetCloudInfrastructure) -> None:
        assert isinstance(parent.infra, GcpInfrastructure), (
            'DatasetSeqeraInfrastructure requires GcpInfrastructure; '
            'gating lives on CPGDatasetCloudInfrastructure.should_setup_seqera.'
        )
        self._parent = parent
        self._config = parent.config
        self._dataset_config = parent.dataset_config
        self._infra: GcpInfrastructure = parent.infra
        # Populated by create_compute_environments() during setup(); keyed by
        # access level.
        self._compute_envs: dict[str, SeqeraComputeEnv] = {}
        self._dataproc_autoscaling_policies: dict[
            str, gcp.dataproc.AutoscalingPolicy
        ] = {}

    @cached_property
    def _access_levels(self) -> list[str]:
        levels = list(_ACCESS_LEVELS_ALWAYS)
        if self._dataset_config.setup_test:
            levels.append(_ACCESS_LEVEL_TEST)
        return levels

    @cached_property
    def _workspace_ids(self) -> dict[str, int]:
        # Returns {'main': <id>, 'test': <id>} for the dataset's team.
        assert self._config.seqera is not None
        assert self._dataset_config.team_ownership is not None
        team_workspaces = self._config.seqera.teams[self._dataset_config.team_ownership]
        return {
            'main': team_workspaces.main.workspace_id,
            'test': team_workspaces.test.workspace_id,
        }

    @cached_property
    def _team_workspace_pair(self) -> CPGInfrastructureConfig.Seqera.TeamWorkspaces:
        """Workspace pair corresponding to the team which own this dataset."""

        assert self._config.seqera is not None
        assert self._dataset_config.team_ownership is not None
        return self._config.seqera.teams[self._dataset_config.team_ownership]

    def _workspace_for_access_level(
        self, level: str
    ) -> CPGInfrastructureConfig.Seqera.WorkspaceConfig:
        """Returns workspace config reference for access level."""

        if level in _ACCESS_LEVELS_ALWAYS:
            return self._team_workspace_pair.main
        return self._team_workspace_pair.test

    def _workspace_resource_for_access_level(
        self,
        level: str,
    ) -> SeqeraWorkspace:
        """Returns Pulumi resource."""

        assert self._dataset_config.team_ownership is not None
        ws_type = 'main' if level in _ACCESS_LEVELS_ALWAYS else 'test'
        return self._parent.root.seqera_workspaces[
            (self._dataset_config.team_ownership, ws_type)
        ]

    @cached_property
    def _head_sas(self) -> dict[str, gcp.serviceaccount.Account]:
        """Head Job SAs per access level that launch batch jobs; no dataset access."""
        return {
            level: self._infra.create_machine_account(f'seqera-{level}-head')
            for level in self._access_levels
        }

    @cached_property
    def _wif_pool(self) -> gcp.iam.WorkloadIdentityPool:
        # Make display_name and pool_id short so it does fit within the 32-char cap
        # `sqwif` stands for "Seqera Workload Identity Federation"
        pool_id = f'{self._dataset_config.dataset}-sqwif'
        return self._infra.create_workload_identity_pool(
            pool_id,
            display_name=pool_id,
            description=(
                'Federates Seqera Cloud OIDC tokens to per-dataset GCP '
                'service accounts.'
            ),
        )

    @cached_property
    def _wif_provider(self) -> gcp.iam.WorkloadIdentityPoolProvider:
        assert self._config.seqera is not None
        # Workspace ids are unique within seqera, but for an extra piece of safety,
        # also add assertion that includes the org id.
        org_id = self._config.seqera.org_id
        workspace_ids = sorted(
            {
                self._workspace_ids[_WORKSPACE_TYPE_FOR_LEVEL[level]]
                for level in self._access_levels
            }
        )
        attribute_condition = ' || '.join(
            f"assertion.sub.startsWith('org:{org_id}:wsp:{ws_id}:')"
            for ws_id in workspace_ids
        )
        return gcp.iam.WorkloadIdentityPoolProvider(
            self._infra.get_pulumi_name(
                f'seqera-wif-provider-{self._dataset_config.dataset}',
            ),
            workload_identity_pool_id=self._wif_pool.workload_identity_pool_id,
            workload_identity_pool_provider_id=(
                f'seqera-{self._dataset_config.dataset}-oidc'
            ),
            display_name='Seqera Cloud OIDC',
            project=self._infra.project_id,
            oidc=gcp.iam.WorkloadIdentityPoolProviderOidcArgs(
                issuer_uri=self._config.seqera.wif_issuer_uri,
            ),
            attribute_mapping={
                'google.subject': 'assertion.sub',
                'attribute.workspace': "assertion.sub.extract('wsp:{workspace}:')",
            },
            attribute_condition=attribute_condition,
        )

    def _account_id_for(self, level: str) -> str:
        # SAs are project-scoped (each dataset has its own GCP project), so
        # the dataset name would be redundant in the account_id. Keeping it
        # short also stays within GCP's 30-char account_id limit for datasets
        # with long names.
        return f'seqera-{level}'

    @cached_property
    def _service_accounts(
        self,
    ) -> dict[str, gcp.serviceaccount.Account]:
        return {
            level: self._infra.create_machine_account(self._account_id_for(level))
            for level in self._access_levels
        }

    @cached_property
    def accounts_by_access_level(self) -> dict[str, SeqeraAccount]:
        """The Task Seqera SAs keyed by access level.

        account_id is built from the same plain string passed to
        create_machine_account() rather than read back from
        sa.account_id, because pulumi_gcp's Account.account_id is a
        pulumi.Output[str] at runtime, and SeqeraAccount.account_id is
        typed as a plain str (unlike cloud_id, which explicitly allows
        a pulumi.Output).
        """
        return {
            level: SeqeraAccount(
                account_id=self._account_id_for(level),
                cloud_id=sa.email,
            )
            for level, sa in self._service_accounts.items()
        }

    def setup(self) -> None:
        """Materialise WIF pool, provider, SAs, and IAM bindings in the GCP end,
        create compute environments and add participants to workspaces
        Idempotent — cached_properties gate resource creation.
        """
        self._grant_project_roles()
        self._bind_wif_principals()
        self._grant_work_bucket_access()
        self._grant_main_tmp_bucket_access()
        self._create_dataproc_autoscaling_policies()
        self._set_quota_preferences()
        self._setup_seqera_compute_environments()
        self._setup_workspace_participants()

    def _grant_project_roles(self) -> None:
        # Grant HEAD SA roles per access level
        for level, head_sa in self._head_sas.items():
            for role in _HEAD_JOB_ROLES:
                role_slug = role.split('/')[-1].replace('.', '-')
                self._infra.add_project_role(
                    f'seqera-{level}-head-{role_slug}',
                    member=head_sa,
                    role=role,
                )
        # Grant TASK SA roles
        for level, sa in self._service_accounts.items():
            for role in _TASK_JOB_ROLES:
                role_slug = role.split('/')[-1].replace('.', '-')
                self._infra.add_project_role(
                    f'seqera-{level}-{role_slug}',
                    member=sa,
                    role=role,
                )

            self._infra.add_project_role(
                f'seqera-{level}-dataproc-worker-no-storage',
                member=sa,
                role=f'{self._infra.organization.id}/{_DATAPROC_WORKER_ROLE}',
            )
        # Grant HEAD SA roles/iam.serviceAccountUser on TASK SAs per access level
        for level, head_sa in self._head_sas.items():
            task_sa = self._service_accounts[level]
            self._infra.add_member_to_machine_account_role(
                f'seqera-{level}-head-sa-user',
                machine_account=task_sa,
                member=head_sa,
                role=MachineAccountRole.ACCESS,
            )

        # Nextflow head job can spawn child jobs that uses the same SA
        for level, sa in self._service_accounts.items():
            self._infra.add_member_to_machine_account_role(
                f'seqera-{level}-self-user',
                machine_account=sa,
                member=sa,
                role=MachineAccountRole.ACCESS,
            )

    def _create_dataproc_autoscaling_policies(self) -> None:
        if self._dataproc_autoscaling_policies:
            return

        for spec in SEQERA_DATAPROC_ASP_SPECS:
            self._dataproc_autoscaling_policies[spec.id] = (
                self._infra.create_dataproc_autoscaling_policy(
                    f'seqera-{spec.id}-autoscaling',
                    spec,
                )
            )

    def _set_quota_preferences(self) -> None:
        """Raise the Preemptible Local SSD quota for the dataset's project.

        Uses ``CPGDatasetConfig.preemptible_local_ssd_gb`` when set, otherwise
        falls back to ``SEQERA_DEFAULT_PREEMPTIBLE_LOCAL_SSD_GB``. The
        preference targets ``self._infra.region``.
        """
        gb = (
            self._dataset_config.preemptible_local_ssd_gb
            if self._dataset_config.preemptible_local_ssd_gb is not None
            else SEQERA_DEFAULT_PREEMPTIBLE_LOCAL_SSD_GB
        )
        contact_email = self._dataset_config.quota_contact_email or (
            self._config.gcp.quota_contact_email if self._config.gcp else None
        )
        self._infra.create_quota_preference(
            'seqera-quota-preemptible-local-ssd',
            service='compute.googleapis.com',
            quota_id='PREEMPTIBLE-LOCAL-SSD-GB-per-project-region',
            preferred_value=str(gb),
            dimensions={'region': self._infra.region},
            contact_email=contact_email,
        )

    def _bind_wif_principals(self) -> None:
        assert self._config.seqera is not None
        # Ensure the provider is materialised so pool exists before bindings.
        _ = self._wif_provider

        def _make_principal(workspace_id: int) -> pulumi.Output[str]:
            return self._wif_pool.name.apply(
                lambda pool_name: (
                    f'principalSet://iam.googleapis.com/{pool_name}'
                    f'/attribute.workspace/{workspace_id}'
                ),
            )

        workspace_ids = self._workspace_ids

        # Head SAs are bound to their respective workspace per access level.
        for level, head_sa in self._head_sas.items():
            ws_type = _WORKSPACE_TYPE_FOR_LEVEL[level]
            ws_id = workspace_ids[ws_type]
            gcp.serviceaccount.IAMMember(
                self._infra.get_pulumi_name(f'seqera-{level}-head-wif-user'),
                service_account_id=head_sa.name,
                role='roles/iam.workloadIdentityUser',
                member=_make_principal(ws_id),
            )

    def _work_bucket_for_access_level(self, level: str) -> Any:
        if level == _ACCESS_LEVEL_TEST:
            return self._parent.nf_test_work_bucket
        return self._parent.nf_main_work_bucket

    def _grant_work_bucket_access(self) -> None:
        for level, sa in self._service_accounts.items():
            self._infra.add_member_to_bucket(
                f'seqera-{level}-work-bucket-admin',
                self._work_bucket_for_access_level(level),
                sa,
                BucketMembership.MUTATE,
            )

        for level, head_sa in self._head_sas.items():
            self._infra.add_member_to_bucket(
                f'seqera-{level}-head-work-bucket-viewer',
                self._work_bucket_for_access_level(level),
                head_sa,
                BucketMembership.READ,
            )

        # Allow members of the analysis group to read the nf work bucket so that they
        # can view logs and intermediate outputs.
        work_buckets = [('main', self._parent.nf_main_work_bucket)]
        if self._dataset_config.setup_test:
            work_buckets.append(('test', self._parent.nf_test_work_bucket))

        for name, bucket in work_buckets:
            self._infra.add_member_to_bucket(
                f'analysis-group-{name}-nfwork-bucket-viewer',
                bucket,
                self._parent.analysis_group,
                BucketMembership.READ,
            )

    def _grant_main_tmp_bucket_access(self) -> None:
        # Seqera Dataproc clusters use main-tmp as their staging/temp bucket
        # seqera-full already has MUTATE transitively via full_group;
        # seqera-standard needs an explicit grant
        standard_sa = self._service_accounts.get('standard')
        if standard_sa is None:
            return
        self._infra.add_member_to_bucket(
            'seqera-standard-main-tmp-bucket-admin',
            self._parent.main_tmp_bucket,
            standard_sa,
            BucketMembership.MUTATE,
        )

    def _work_dir_for_access_level(self, level: str) -> pulumi.Output[str]:
        """
        The work dir of a Seqera compute env for this access level.
        This directory may contain
            Execution & Script Files - System files to set up and run tasks
            Logs & Status Trackers - Used to monitor running tasks while or to record its final state.
            Data Files
                Input files - Symlinks
                Output files - files produced by task scripts
            Cache files - to resume, relaunch runs

            https://docs.seqera.io/platform-cloud/launch/cache-resume
        """
        base = self._infra.bucket_output_path(self._work_bucket_for_access_level(level))
        return pulumi.Output.concat(base, '/', level)

    def _setup_seqera_compute_environments(self) -> None:
        """Create a Seqera GCP Batch compute env per access level in the relevant
        workspace, storing them keyed by access level in ``self._compute_envs``.

        """
        if self._compute_envs:
            return

        assert self._config.seqera is not None
        project_id = self._infra.project_id

        for level in self._access_levels:
            workspace_resource = self._workspace_resource_for_access_level(
                level,
            )

            dataset = self._dataset_config.dataset
            head_sa = self._head_sas.get(level)
            assert head_sa is not None

            self._compute_envs[level] = SeqeraComputeEnv(
                self._infra.get_pulumi_name(f'seqera-ce-{dataset}-{level}'),
                workspace_id=workspace_resource.workspace_id,
                ce_name=f'{dataset}-{level}',
                credentials=GoogleWifCredentialConfig(
                    workload_identity_provider=self._wif_provider.name,
                    service_account_email=head_sa.email,
                ),
                platform='google-batch',
                description=f'{dataset} {level} compute environment ',
                config=GoogleBatchConfig(
                    location=self._infra.region,
                    work_dir=self._work_dir_for_access_level(level),
                    service_account=self._service_accounts[level].email,
                    project_id=project_id,
                    compute_jobs_machine_type=[
                        'e2-small',
                        'e2-medium',
                        'e2-standard-2',
                    ],
                    environment=[
                        ConfigEnvVariable(
                            name='NXF_CLOUDINFO_ENABLED',
                            value='false',
                            head=True,
                            compute=True,
                        )  # disable Nextflow optimal vm selection heuristic as it does not consider the actual resource availability
                    ],
                    spot=True,
                ),
                opts=pulumi.ResourceOptions(depends_on=[workspace_resource]),
            )

    @property
    def analysis_runner_config(self) -> dict[str, dict[str, Any]]:
        """Per access level workspace + compute env details for analysis-runner lookup.

        Returns config for each access level so the analysis-runner server can resolve
        from dataset and access level to all the info it needs to start a run in Seqera.

        compute_env_id is an unresolved pulumi output at this point so this needs to be
        run through pulumi.Output.json_dumps before use
        """
        return {
            level: {
                'workspace_id': self._workspace_ids[_WORKSPACE_TYPE_FOR_LEVEL[level]],
                'compute_env_id': ce.compute_env_id,
                'launch_token_secret_name': self._workspace_for_access_level(
                    level,
                ).launch_token_secret_name,
            }
            for level, ce in self._compute_envs.items()
        }

    def _setup_workspace_participants(self) -> None:
        """Add this dataset's analysis members to the team's main and test
        workspaces.
        """
        assert self._config.seqera is not None
        team = self._dataset_config.team_ownership
        assert team is not None

        seqera_cfg = self._config.seqera
        root = self._parent.root

        # reference to participants in workspaces
        # the same member can be in different datasets (under same or different teamOwnership)
        # but they will be added once to respective workspaces
        workspace_participants: set[tuple[TeamOwnership, str, MemberKey]] = (
            root.seqera_workspace_participants
        )
        gcp_key = GcpInfrastructure.name()
        team_name = get_formatted_team_name(team)

        members_to_add: list[MemberKey] = self._dataset_config.members.get(
            'analysis', []
        ) + self._dataset_config.members.get('data-manager', [])

        for member_key in sorted(members_to_add):
            user = self._config.users.get(member_key)
            if user is None:
                pulumi.warn(f'Could not find the member:{member_key} in CPG users.')
                continue
            cloud_user = user.clouds.get(gcp_key)
            if cloud_user is None or not cloud_user.id:
                pulumi.warn(f'Could not find member: {member_key} id.')
                continue
            if not cloud_user.has_seqera_account:
                continue
            email = cloud_user.id

            main_ws_member_key = (team, 'main', member_key)
            if main_ws_member_key not in workspace_participants:
                main_ws = root.seqera_workspaces[(team, 'main')]
                SeqeraWorkspaceParticipant(
                    f'wsp-{team_name}-main-{member_key}',
                    org_id=seqera_cfg.org_id,
                    workspace_id=main_ws.workspace_id,
                    email=email,
                    role='view',
                )
                workspace_participants.add(main_ws_member_key)

            test_ws_member_key = (team, 'test', member_key)
            if test_ws_member_key not in workspace_participants:
                test_ws = root.seqera_workspaces[(team, 'test')]
                SeqeraWorkspaceParticipant(
                    f'wsp-{team_name}-test-{member_key}',
                    org_id=seqera_cfg.org_id,
                    workspace_id=test_ws.workspace_id,
                    email=email,
                    role='admin',
                )
                workspace_participants.add(test_ws_member_key)
