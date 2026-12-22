# flake8: noqa: PGH003,ANN204,C901,ERA001,ANN401,SIM102
"""
CPGDatasetCloudInfrastructure - infrastructure for a single dataset on a
single cloud provider.
"""

from __future__ import annotations

import os.path
import re
from collections import defaultdict
from functools import cached_property
from typing import TYPE_CHECKING, Any, Literal, NamedTuple

import pulumi
import pulumi_gcp as gcp
import toml

import cpg_utils.config
from cpg_infra.abstraction.base import (
    BucketMembership,
    CloudInfraBase,
    ContainerRegistryMembership,
    DryRunInfra,
    MachineAccountRole,
    SecretMembership,
    TemporaryBucketAccessType,
)
from cpg_infra.abstraction.gcp import GcpInfrastructure, days_to_duration
from cpg_infra.abstraction.hailbatch import (
    HailBatchBillingProject,
    HailBatchUser,
)
from cpg_infra.config import (
    CPGDatasetComponents,
    CPGDatasetConfig,
    CPGInfrastructureConfig,
    HailAccount,
    SeqeraAccount,
    ThemisNamespace,
)
from cpg_infra.driver.constants import (
    IGV_DESKTOP_ACCESS,
    METAMIST_PERMISSIONS,
    NON_NAME_REGEX,
    SM_MAIN_CONTRIBUTE,
    SM_MAIN_READ,
    SM_MAIN_WRITE,
    SM_TEST_CONTRIBUTE,
    SM_TEST_READ,
    SM_TEST_WRITE,
    TOML_CONFIG_JOINER,
    AccessLevel,
    access_levels,
    compute_hash,
    dict_to_toml,
)
from cpg_infra.driver.dataset_seqera_infrastructure import (
    DatasetSeqeraInfrastructure,
)

if TYPE_CHECKING:
    from collections.abc import Iterable, Iterator


class MainUploadBucket(NamedTuple):
    bucket: Any
    uploaders: list[str]
    is_dropbox: bool = False


class SampleMetadataAccessorMembership(NamedTuple):
    name: str
    member: Any
    permissions: Iterable[str]


if TYPE_CHECKING:
    from cpg_infra.driver.groups import Group, GroupProvider
    from cpg_infra.driver.infrastructure import CPGInfrastructure


class CPGDatasetCloudInfrastructure:
    """
    Logic for building infrastructure for a single dataset
    for one infrastructure object.
    """

    def __init__(
        self,
        config: CPGInfrastructureConfig,
        root: CPGInfrastructure,
        group_provider: GroupProvider,
        infra: CloudInfraBase,
        dataset_config: CPGDatasetConfig,
    ) -> None:
        self.config = config
        self.root = root
        self.group_provider = group_provider

        self.dataset_config: CPGDatasetConfig = dataset_config
        self.infra: CloudInfraBase = infra
        self.components: list[CPGDatasetComponents] = dataset_config.components.get(
            self.infra.name(),
            CPGDatasetComponents.default_component_for_infrastructure()[
                self.infra.name()
            ],
        )

        self.should_setup_storage = CPGDatasetComponents.STORAGE in self.components
        self.should_setup_spark = CPGDatasetComponents.SPARK in self.components
        self.should_setup_cromwell = CPGDatasetComponents.CROMWELL in self.components
        self.should_setup_notebooks = CPGDatasetComponents.NOTEBOOKS in self.components
        self.should_setup_metamist = CPGDatasetComponents.METAMIST in self.components
        self.should_setup_hail = CPGDatasetComponents.HAIL_ACCOUNTS in self.components
        self.should_setup_container_registry = (
            CPGDatasetComponents.CONTAINER_REGISTRY in self.components
        )
        self.should_setup_analysis_runner = (
            CPGDatasetComponents.ANALYSIS_RUNNER in self.components
        )
        self.should_setup_seqera = self._resolve_should_setup_seqera()

        # outputs
        self.storage_tomls: dict = {}

    def _resolve_should_setup_seqera(self) -> bool:
        component_enabled = CPGDatasetComponents.SEQERA_ACCOUNTS in self.components
        if not component_enabled:
            return False
        if not isinstance(self.infra, GcpInfrastructure):
            # Defence-in-depth: SEQERA_ACCOUNTS on non-GCP is silently ignored.
            return False
        if self.dataset_config.team_ownership is None:
            raise ValueError(
                f'{self.dataset_config.dataset}: SEQERA_ACCOUNTS component is '
                'enabled but team_ownership is not set. Seqera integration '
                'requires a team_ownership value to bind the WIF principal '
                'to a Seqera workspace.',
            )
        if self.config.seqera is None:
            raise ValueError(
                f'{self.dataset_config.dataset}: SEQERA_ACCOUNTS component is '
                'enabled but CPGInfrastructureConfig.seqera is not set.',
            )
        return True

    @cached_property
    def igv_proxy_config(self) -> CPGInfrastructureConfig.IgvProxy | None:
        """The IGV desktop proxy config, or None if this dataset does not take part."""
        if not isinstance(self.infra, GcpInfrastructure):
            return None
        if self.config.igv_proxy is None:
            return None
        if not self.dataset_config.members.get(
            IGV_DESKTOP_ACCESS,  # type: ignore[call-overload]
        ):
            return None
        return self.config.igv_proxy

    def create_group(self, name: str, *, cache_members: bool = False):
        """
        Create a group with the dataset name as a prefix.

        :param name: name of the group, without the dataset prefix
        :param cache_members: whether to cache the members in a bucket
        """
        group_name = f'{self.dataset_config.dataset}-{name}'
        # group = self.infra.create_group(group_name)
        return self.group_provider.create_group(
            self.infra,
            cache_members=cache_members,
            name=group_name,
        )

    def main(self):
        self.setup_access_groups()
        self.setup_externally_specified_members()
        self.setup_billing()

        # optional components
        if self.should_setup_storage:
            self.setup_storage()
        if self.should_setup_metamist:
            self.setup_metamist()
        if self.should_setup_hail:
            self.setup_hail()
        if self.should_setup_seqera:
            self.setup_seqera()
        if self.should_setup_cromwell:
            self.setup_cromwell()
        if self.should_setup_spark:
            self.setup_spark()
        if self.should_setup_notebooks:
            self.setup_notebooks()
        if self.should_setup_container_registry:
            self.setup_container_registry()
        if self.dataset_config.enable_shared_project:
            self.setup_shared_project()

        if self.should_setup_analysis_runner:
            self.setup_analysis_runner()

        # Setup temporary main read access (independent of notebooks - can be for users, notebooks, or both)
        self.setup_tmp_main_read_access()

        self.infra.finalise()

    # region MACHINE ACCOUNTS

    @cached_property
    def project(self):
        return self.infra.project

    @cached_property
    def main_upload_account(self):
        return self.infra.create_machine_account('main-upload')

    @cached_property
    def working_machine_accounts_by_type(
        self,
    ) -> dict[str, list[tuple[AccessLevel, Any]]]:
        machine_accounts: dict[str, list] = defaultdict(list)

        for access_level, account in self.hail_accounts_by_access_level.items():
            machine_accounts['hail'].append((access_level, account.cloud_id))
        for access_level, account in self.seqera_accounts_by_access_level.items():
            machine_accounts['seqera'].append((access_level, account.cloud_id))
        for access_level, account in self.deployment_accounts_by_access_level.items():
            machine_accounts['deployment'].append((access_level, account))
        for (
            access_level,
            account,
        ) in self.dataproc_machine_accounts_by_access_level.items():
            machine_accounts['dataproc'].append((access_level, account))
        for (
            access_level,
            account,
        ) in self.cromwell_machine_accounts_by_access_level.items():
            machine_accounts['cromwell'].append((access_level, account))

        return machine_accounts

    def working_machine_accounts_kind_al_account_gen(
        self,
    ) -> Iterator[tuple[str, AccessLevel, Any]]:
        for kind, values in self.working_machine_accounts_by_type.items():
            for access_level, machine_account in values:
                yield kind, access_level, machine_account

    def working_machine_accounts_by_access_level(self) -> dict[AccessLevel, list[Any]]:
        machine_accounts: dict[AccessLevel, list[Any]] = defaultdict(list)
        for _, values in self.working_machine_accounts_by_type.items():
            for access_level, machine_account in values:
                machine_accounts[access_level].append(machine_account)

        return machine_accounts

    @cached_property
    def deployment_accounts_by_access_level(self):
        accounts = {
            'standard': self.dataset_config.deployment_service_account_standard,
            'full': self.dataset_config.deployment_service_account_full,
        }
        if self.dataset_config.setup_test:
            accounts['test'] = self.dataset_config.deployment_service_account_test
        return {k: v for k, v in accounts.items() if v}

    # endregion MACHINE ACCOUNTS

    # region PERSON ACCESS
    # Set up permissions for people specified in members.yaml files
    def setup_externally_specified_members(self):
        groups = [
            self.data_manager_group,
            self.analysis_group,
            self.metadata_access_group,
            self.metadata_contribute_group,
            self.metadata_write_group,
            self.web_access_group,
            self.release_access_group,
            self.external_repository_reader_group,
        ]

        for group in groups:
            group_name = group.name.removeprefix(self.dataset_config.dataset + '-')
            for member_id in self.dataset_config.members.get(group_name, []):
                member = self.config.users.get(member_id)
                if not member:
                    raise ValueError(f'Member {member_id} not found in config')

                h = compute_hash(
                    dataset=self.dataset_config.dataset,
                    member=member.id,
                    cloud=self.infra.name(),
                )
                if cloud_user := member.clouds[self.infra.name()]:
                    group.add_member(
                        self.infra.get_pulumi_name(f'{group.name}-member-{h}'),
                        member=cloud_user.id,
                        user=cloud_user,
                    )

    # endregion

    # region BILLING

    def setup_billing(self):
        # Post-Azure the only non-GCP backend in CloudName is DryRunInfra,
        # which doesn't track a real project -- skip budget wiring for it.
        if not isinstance(self.infra, GcpInfrastructure):
            return

        budget = self.dataset_config.budgets.get(self.infra.name())
        if not budget:
            raise ValueError(
                f'No budget for {self.dataset_config.dataset}.{self.infra.name()}',
            )

        self.infra.create_monthly_budget('monthly-budget', budget=budget.monthly_budget)

    # endregion BILLING

    # region ACCESS GROUPS

    def setup_access_groups(self):
        self.setup_web_access_group_memberships()
        self.setup_access_level_group_memberships()
        self.setup_dependencies_group_memberships()

        # transitive person groups
        self.analysis_group.add_member(
            self.infra.get_pulumi_name('data-manager-in-analysis'),
            self.data_manager_group,
        )
        self.upload_group.add_member(
            self.infra.get_pulumi_name('data-manager-in-upload'),
            self.data_manager_group,
        )
        self.metadata_access_group.add_member(
            self.infra.get_pulumi_name('analysis-in-metadata'),
            self.analysis_group,
        )
        self.metadata_contribute_group.add_member(
            self.infra.get_pulumi_name('analysis-in-metadata-contribute'),
            self.analysis_group,
        )
        self.web_access_group.add_member(
            self.infra.get_pulumi_name('metadata-in-web-access'),
            self.metadata_access_group,
        )

        # transitive storage groups
        if self.dataset_config.setup_test:
            self.test_read_group.add_member(
                self.infra.get_pulumi_name('test-full-in-test-read'),
                self.test_full_group,
            )
            self.test_full_group.add_member(
                self.infra.get_pulumi_name('analysis-group-in-test-full'),
                self.analysis_group,
            )
            self.test_full_group.add_member(
                self.infra.get_pulumi_name('full-in-test-full'),
                self.full_group,
            )
            self.test_full_group.add_member(
                self.infra.get_pulumi_name('test-in-test-full'),
                self.test_group,
            )

        self.main_list_group.add_member(
            self.infra.get_pulumi_name('analysis-group-in-main-list'),
            self.analysis_group,
        )

        self.main_read_group.add_member(
            self.infra.get_pulumi_name('main-create-in-main-read'),
            self.main_create_group,
        )
        self.main_read_group.add_member(
            self.infra.get_pulumi_name('data-manager-in-main-read'),
            self.data_manager_group,
        )
        self.main_create_group.add_member(
            self.infra.get_pulumi_name('standard-in-main-create'),
            self.standard_group,
        )
        self.main_create_group.add_member(
            self.infra.get_pulumi_name('full-in-main-create'),
            self.full_group,
        )

        self.setup_analysis_chaining_group_memberships()

        if isinstance(self.infra, GcpInfrastructure):
            self.setup_gcp_monitoring_access()

    def setup_analysis_chaining_group_memberships(self):
        """Optionally add the standard & full Hail SAs to the analysis group so Hail
        Batch workflows can kick off other Hail Batch workflows via analysis-runner."""
        if not (
            self.dataset_config.allow_nested_analysis_runner_jobs
            and self.should_setup_hail
        ):
            return
        for access_level in ('standard', 'full'):
            hail_account = self.hail_accounts_by_access_level.get(access_level)
            if not hail_account:
                continue
            self.analysis_group.add_member(
                self.infra.get_pulumi_name(f'hail-{access_level}-in-analysis-chaining'),
                member=hail_account.cloud_id,
            )

    @cached_property
    def data_manager_group(self):
        return self.create_group('data-manager')

    @cached_property
    def images_reader_group(self):
        return self.create_group('images-reader')

    @cached_property
    def images_dev_reader_group(self):
        return self.create_group('images-dev-reader')

    @cached_property
    def images_writer_group(self):
        return self.create_group('images-writer')

    @cached_property
    def images_dev_writer_group(self):
        return self.create_group('images-dev-writer')

    @cached_property
    def analysis_group(self):
        return self.create_group('analysis', cache_members=True)

    @cached_property
    def metadata_access_group(self):
        return self.create_group('metadata-access')

    @cached_property
    def metadata_write_group(self):
        return self.create_group('metadata-write')

    @cached_property
    def metadata_contribute_group(self):
        return self.create_group('metadata-contribute')

    @cached_property
    def web_access_group(self):
        return self.create_group('web-access', cache_members=True)

    @cached_property
    def upload_group(self):
        """
        We want people to upload machine accounts, so it makes sense for us to
        give collaborators ONE set of credentials, and add those credentials to
        multiple upload groups. This makes who has access to datasets
        more transparent.
        """
        return self.create_group('upload')

    @cached_property
    def release_access_group(self):
        return self.create_group('release-access')

    @cached_property
    def external_repository_reader_group(self):
        return self.create_group('external-repository-reader')

    # access groups

    @cached_property
    def test_read_group(self):
        return self.create_group('test-read')

    @cached_property
    def test_full_group(self):
        return self.create_group('test-full')

    @cached_property
    def main_list_group(self):
        return self.create_group('main-list')

    @cached_property
    def main_read_group(self):
        return self.create_group('main-read')

    @cached_property
    def main_create_group(self):
        return self.create_group('main-create')

    @cached_property
    def test_group(self):
        return self.create_group('test')

    @cached_property
    def standard_group(self):
        return self.create_group('standard')

    @cached_property
    def full_group(self):
        return self.create_group('full')

    @cached_property
    def tmp_main_read_access_group(self):
        """
        Group for temporary main read access via PAM.

        Members of this group can request time-limited read access to the main bucket
        through Privileged Access Manager. This group is included in transitive
        dependencies, so access to dependent datasets' main buckets is also granted.
        """
        return self.create_group('tmp-main-read-access')

    @cached_property
    def access_level_groups(self) -> dict[AccessLevel, Any]:
        accounts = {
            'standard': self.standard_group,
            'full': self.full_group,
        }
        if self.dataset_config.setup_test:
            accounts['test'] = self.test_group
        return accounts

    @staticmethod
    def get_pulumi_output_group_name(
        *,
        infra_name: str,
        dataset: str,
        kind: str,
    ) -> str:
        return f'{infra_name}-{dataset}-{kind}-group-id'

    def setup_web_access_group_memberships(self):
        self.web_access_group.add_member(
            self.infra.get_pulumi_name('analysis-in-web-access'),
            member=self.analysis_group,
            user=None,
        )

    def setup_access_level_group_memberships(self):
        for (
            kind,
            access_level,
            machine_account,
        ) in self.working_machine_accounts_kind_al_account_gen():
            if group := self.access_level_groups.get(access_level):
                group.add_member(
                    self.infra.get_pulumi_name(
                        f'{kind}-{access_level}-access-level-group-membership',
                    ),
                    member=machine_account,
                )
            else:
                print(
                    f'No access level group for {access_level} in {self.dataset_config.dataset}',
                )

    def setup_gcp_monitoring_access(self):
        assert isinstance(self.infra, GcpInfrastructure)

        self.infra.enable_logging_api()

        self.infra.add_project_role(
            'project-compute-viewer',
            role='roles/compute.viewer',
            member=self.analysis_group.group,
            project=self.infra.project_id,
        )

        self.infra.add_project_role(
            'project-logging-viewer',
            role='roles/logging.viewer',
            member=self.analysis_group.group,
            project=self.infra.project_id,
        )

        self.infra.add_project_role(
            'project-monitoring-viewer',
            member=self.analysis_group.group,
            role='roles/monitoring.viewer',
        )

    # endregion ACCESS GROUPS
    # region STORAGE

    def setup_storage(self):
        if not self.should_setup_storage:
            return

        self.infra.give_member_ability_to_list_buckets(
            'project-buckets-lister',
            self.main_list_group,
        )
        self.setup_storage_archive_bucket_permissions()
        self.setup_storage_main_bucket_permissions()
        self.setup_storage_main_tmp_bucket()
        self.setup_storage_main_analysis_bucket()
        self.setup_storage_main_web_bucket_permissions()
        self.setup_storage_main_upload_buckets_permissions()

        if self.dataset_config.setup_test:
            self.setup_storage_common_test_access()  # extra access for common dataset
            self.setup_storage_test_buckets_permissions()

        if self.dataset_config.enable_release:
            self.setup_storage_release_bucket_permissions()

        if isinstance(self.infra, GcpInfrastructure):
            self.setup_storage_gcp_requester_pays_access()
            self.infra.add_member_to_machine_account_role(
                'data-manager-credentials-generator',
                machine_account=self.main_upload_account,
                member=self.data_manager_group,
                role=MachineAccountRole.CREDENTIALS_ADMIN,
            )

            self.infra.add_project_role(
                'data-manager-project-iam-viewer',
                member=self.data_manager_group,
                role='roles/iam.roleViewer',
            )

        self.setup_storage_outputs()

    def setup_storage_common_test_access(self):
        if self.dataset_config.dataset != self.config.common_dataset:
            return

        self.infra.add_member_to_bucket(
            self.dataset_config.dataset + '-test-accessing-main',
            bucket=self.main_bucket,
            member=self.test_read_group,
            membership=BucketMembership.READ,
        )

    def setup_storage_outputs(self):
        web_url_template = (
            self.config.web_service.web_url_template
            if self.config.web_service
            else None
        )

        buckets = {
            'main': {
                'default': self.infra.bucket_output_path(self.main_bucket),
                'web': self.infra.bucket_output_path(self.main_web_bucket),
                'analysis': self.infra.bucket_output_path(self.main_analysis_bucket),
                'tmp': self.infra.bucket_output_path(self.main_tmp_bucket),
                'upload': self.infra.bucket_output_path(
                    self.main_upload_buckets['main-upload'].bucket,
                ),
            },
        }

        if web_url_template:
            buckets['main']['web_url'] = web_url_template.format(
                namespace='main',
                dataset=self.dataset_config.dataset,
            )

        if self.dataset_config.setup_test:
            buckets['test'] = {
                'default': self.infra.bucket_output_path(self.test_bucket),
                'web': self.infra.bucket_output_path(self.test_web_bucket),
                'analysis': self.infra.bucket_output_path(self.test_analysis_bucket),
                'tmp': self.infra.bucket_output_path(self.test_tmp_bucket),
                'upload': self.infra.bucket_output_path(self.test_upload_bucket),
            }

            if web_url_template:
                buckets['test']['web_url'] = web_url_template.format(
                    namespace='test',
                    dataset=self.dataset_config.dataset,
                )

        dependent_datasets = {
            *(self.dataset_config.depends_on or []),
            *(self.dataset_config.depends_on_readonly or []),
        }
        if self.dataset_config.dataset != self.config.common_dataset:
            dependent_datasets.add(self.config.common_dataset)

        stacks_to_reference = self.root.dataset_infrastructures
        for namespace, al_buckets in buckets.items():
            configs_to_merge = []
            for dependent_dataset in sorted(dependent_datasets):
                if cloud_infra := stacks_to_reference[dependent_dataset].clouds.get(
                    self.infra.name(),
                ):
                    if config := cloud_infra.storage_tomls.get(namespace):
                        configs_to_merge.append(config)

            prepare_config_kwargs = {}
            if configs_to_merge:
                # Merge them here, because we have to pass it as a single
                # keyword-argument to Pulumi so we can reference it, but Pulumi
                # won't resolve a List[Output[T]]
                prepare_config_kwargs['_extra_configs'] = pulumi.Output.all(
                    *configs_to_merge,
                ).apply(TOML_CONFIG_JOINER.join)

            if namespace == 'main':
                prepare_config_kwargs.update(
                    {
                        f'{ns}-{cat}': _bucket
                        for ns, ns_buckets in buckets.items()
                        for cat, _bucket in ns_buckets.items()
                    },
                )

                def _pulumi_prepare_function(arg):  # noqa: ANN001,ANN202
                    """Redefine like this as Pulumi drops the self somehow"""
                    return self._pulumi_prepare_storage_outputs_main_function(arg)

            else:
                prepare_config_kwargs.update(al_buckets)

                def _pulumi_prepare_function(arg):  # noqa: ANN001,ANN202
                    return self._pulumi_prepare_storage_outputs_test_function(arg)

            # This is a pulumi.Output[String]
            dataset_storage_config = pulumi.output.Output.all(
                **prepare_config_kwargs,
            ).apply(_pulumi_prepare_function)

            # this export is important, it's how direct dependencies will be able to
            # access the nested dependencies, this export is potentially depending
            # on transitive dependencies.
            self.storage_tomls[namespace] = dataset_storage_config
            self.add_config_toml_to_bucket(
                namespace=namespace,
                contents=dataset_storage_config,
            )

    def add_config_toml_to_bucket(self, namespace: str, contents: pulumi.Output):
        """
        Write the config to a bucket, this function decides the output-path based
        on the current deploy infra, dataset, access_level.
        :param namespace: test / main
        :param contents: some Pulumi awaitable string
        """
        if not self.config.config_destination:
            return

        if isinstance(self.infra, DryRunInfra):
            # we're likely not running in the pulumi engine,
            # so skip this step
            return

        if not re.match(
            GcpInfrastructure.storage_url_regex(), self.config.config_destination
        ):
            raise ValueError(
                f'Could not find infra to save blob to for config_destination: '
                f'{self.config.config_destination}',
            )
        bucket_name, suffix = self.config.config_destination.removeprefix(
            'gs://',
        ).split('/', maxsplit=1)

        name = f'{self.infra.name()}-{self.dataset_config.dataset}-{namespace}'
        output_name = os.path.join(
            suffix,
            'storage',
            f'{self.infra.name()}/{self.dataset_config.dataset}-{namespace}' + '.toml',
        )

        self.infra.add_blob_to_bucket(
            resource_name=f'storage-config-{name}',
            bucket=bucket_name,
            output_name=output_name,
            contents=contents,
        )

    def _pulumi_prepare_storage_outputs_test_function(self, arg: Any) -> str:
        """
        Don't call this directly from Pulumi, as it strips the self
        """
        kwargs = dict(arg)
        config_dict: dict[str, Any] = {}
        if '_extra_configs' in kwargs:
            for config_str in kwargs.pop('_extra_configs').split(TOML_CONFIG_JOINER):
                cpg_utils.config.update_dict(config_dict, toml.loads(config_str))

        storage_dict = {
            'storage': {'default': kwargs, self.dataset_config.dataset: kwargs},
        }
        if config_dict:
            cpg_utils.config.update_dict(config_dict, storage_dict)
        else:
            config_dict = storage_dict

        return dict_to_toml(config_dict)

    def _pulumi_prepare_storage_outputs_main_function(self, arg: Any) -> str:
        kwargs: dict[str, Any] = dict(arg)
        config_dict: dict[str, Any] = {}
        if '_extra_configs' in kwargs:
            for config_str in kwargs.pop('_extra_configs').split(TOML_CONFIG_JOINER):
                cpg_utils.config.update_dict(config_dict, toml.loads(config_str))

        obj = {
            name.removeprefix('main-'): bucket_path
            for name, bucket_path in kwargs.items()
            if name.startswith('main-')
        }
        if self.dataset_config.setup_test:
            obj['test'] = {
                name.removeprefix('test-'): bucket_path
                for name, bucket_path in kwargs.items()
                if name.startswith('test-')
            }

        storage_dict = {
            'storage': {
                'default': obj,
                self.dataset_config.dataset: obj,
            },
        }
        if config_dict:
            cpg_utils.config.update_dict(config_dict, storage_dict)
        else:
            config_dict = storage_dict

        return dict_to_toml(config_dict)

    def setup_storage_gcp_requester_pays_access(self):
        """
        Allows the usage of requester-pays buckets for
        access + test + standard + full groups
        :return:
        """
        assert isinstance(self.infra, GcpInfrastructure)

        kinds = {
            'analysis-group': self.analysis_group,
            **self.access_level_groups,
        }
        for key, account in kinds.items():
            # Allow the usage of requester-pays buckets.
            self.infra.add_project_role(
                f'{key}-serviceusage-consumer',
                role='roles/serviceusage.serviceUsageConsumer',
                member=account,
            )

    def setup_storage_archive_bucket_permissions(self):
        self.infra.add_member_to_bucket(
            'main-list-archive-bucket',
            self.archive_bucket,
            self.main_list_group,
            BucketMembership.LIST,
        )
        self.infra.add_member_to_bucket(
            'full-archive-bucket-admin',
            self.archive_bucket,
            self.full_group,
            BucketMembership.MUTATE,
        )

    @cached_property
    def archive_bucket(self):
        return self.infra.create_bucket(
            'archive',
            lifecycle_rules=[
                self.infra.bucket_rule_archive(days=self.dataset_config.archive_age),
                self.infra.bucket_rule_undelete(),
            ],
            autoclass=False,  # Manually managed cold tier.
        )

    # region MAIN BUCKETS

    def setup_storage_main_bucket_permissions(self):
        # analysis already has list permission

        self.infra.add_member_to_bucket(
            'main-read-main-bucket-read',
            self.main_bucket,
            self.main_read_group,
            BucketMembership.READ,
        )

        self.infra.add_member_to_bucket(
            'external-repository-reader-main-bucket-read',
            self.main_bucket,
            self.external_repository_reader_group,
            BucketMembership.READ,
        )

        self.infra.add_member_to_bucket(
            'main-create-main-bucket-view-create',
            self.main_bucket,
            self.main_create_group,
            BucketMembership.APPEND,
        )

        self.infra.add_member_to_bucket(
            'full-main-bucket-admin',
            self.main_bucket,
            self.full_group,
            BucketMembership.MUTATE,
        )

        # IGV desktop proxy. Bind the service account directly rather than
        # main_read_group, which also covers main-tmp and main-analysis.
        if igv_proxy := self.igv_proxy_config:
            self.infra.add_member_to_bucket(
                'igv-proxy-main-bucket-read',
                self.main_bucket,
                igv_proxy.server_machine_account,
                BucketMembership.READ,
            )

    def setup_storage_main_tmp_bucket(self):
        self.infra.add_member_to_bucket(
            'main-read-main-tmp-bucket-read',
            self.main_tmp_bucket,
            self.main_read_group,
            BucketMembership.READ,
        )

        self.infra.add_member_to_bucket(
            'main-create-main-tmp-bucket-view-create',
            self.main_tmp_bucket,
            self.main_create_group,
            BucketMembership.APPEND,
        )

        self.infra.add_member_to_bucket(
            'full-main-tmp-bucket-admin',
            self.main_tmp_bucket,
            self.full_group,
            BucketMembership.MUTATE,
        )

    def setup_storage_main_analysis_bucket(self):
        self.infra.add_member_to_bucket(
            'analysis-group-main-analysis-bucket-viewer',
            self.main_analysis_bucket,
            self.analysis_group,
            BucketMembership.READ,
        )

        self.infra.add_member_to_bucket(
            'main-read-main-analysis-bucket-viewer',
            self.main_analysis_bucket,
            self.main_read_group,
            BucketMembership.READ,
        )
        self.infra.add_member_to_bucket(
            'main-create-main-analysis-bucket-view-create',
            self.main_analysis_bucket,
            self.main_create_group,
            BucketMembership.APPEND,
        )

        self.infra.add_member_to_bucket(
            'full-main-analysis-bucket-admin',
            self.main_analysis_bucket,
            self.full_group,
            BucketMembership.MUTATE,
        )

    def setup_storage_main_web_bucket_permissions(self):
        self.infra.add_member_to_bucket(
            'analysis-group-main-web-bucket-viewer',
            self.main_web_bucket,
            self.analysis_group,
            BucketMembership.READ,
        )

        # web-server
        if (
            isinstance(self.infra, GcpInfrastructure)
            and self.config.web_service is not None
        ):
            self.infra.add_member_to_bucket(
                'web-server-main-web-bucket-viewer',
                self.main_web_bucket,
                self.config.web_service.gcp.server_machine_account,  # WEB_SERVER_SERVICE_ACCOUNT,
                BucketMembership.READ,
            )

        self.infra.add_member_to_bucket(
            'main-read-main-web-bucket-viewer',
            self.main_web_bucket,
            self.main_read_group,
            BucketMembership.APPEND,
        )

        self.infra.add_member_to_bucket(
            'full-main-web-bucket-admin',
            self.main_web_bucket,
            self.full_group,
            BucketMembership.MUTATE,
        )

    def setup_storage_main_upload_buckets_permissions(self):
        for bname, main_upload_bucket in self.main_upload_buckets.items():
            # If there are members specifically added to this bucket, then add them
            # directly. These are not added to the upload group as that group has
            # access to all buckets. This mechanism allows us to give access to
            # specific users to specific buckets. Only do this if the bucket is not a
            # dropbox. Access to upload to dropboxes is handelled differently
            if not main_upload_bucket.is_dropbox:
                uploaders = main_upload_bucket.uploaders

                for member_id in uploaders:
                    member = self.config.users.get(member_id)
                    if not member:
                        raise ValueError(f'Member {member_id} not found in config')

                    h = compute_hash(
                        dataset=self.dataset_config.dataset,
                        member=member.id,
                        cloud=self.infra.name(),
                    )
                    if cloud_user := member.clouds[self.infra.name()]:
                        self.infra.add_member_to_bucket(
                            f'main-upload-{bname}-uploader-{h}',
                            bucket=main_upload_bucket.bucket,
                            member=cloud_user.id,
                            membership=BucketMembership.MUTATE,
                        )

            # main_upload SA has ADMIN
            self.infra.add_member_to_bucket(
                f'main-upload-service-account-{bname}-bucket-creator',
                bucket=main_upload_bucket.bucket,
                member=self.main_upload_account,
                membership=BucketMembership.MUTATE,
            )

            # Dropbox server service account has ADMIN
            # This is needed so that objects can be written to dropbox
            # buckets, and then automatically copied to upload buckets.
            if (
                isinstance(self.infra, GcpInfrastructure)
                and self.config.data_dropbox is not None
            ):
                self.infra.add_member_to_bucket(
                    f'dropbox-server-service-account-{bname}-bucket-creator',
                    bucket=main_upload_bucket.bucket,
                    member=self.config.data_dropbox.gcp.server_machine_account,
                    membership=BucketMembership.MUTATE,
                )

            # upload_group has ADMIN
            self.infra.add_member_to_bucket(
                f'main-upload-upload-group-{bname}-bucket-admin',
                bucket=main_upload_bucket.bucket,
                member=self.upload_group,
                membership=BucketMembership.MUTATE,
            )

            # full GROUP has ADMIN
            self.infra.add_member_to_bucket(
                f'full-{bname}-bucket-admin',
                bucket=main_upload_bucket.bucket,
                member=self.full_group,
                membership=BucketMembership.MUTATE,
            )

            self.infra.add_member_to_bucket(
                f'main-read-{bname}-bucket-viewer',
                bucket=main_upload_bucket.bucket,
                member=self.main_read_group,
                membership=BucketMembership.READ,
            )

            # access GROUP has VIEWER
            # (semi surprising tbh, but useful for reading uploaded metadata)
            self.infra.add_member_to_bucket(
                f'analysis-group-{bname}-bucket-viewer',
                bucket=main_upload_bucket.bucket,
                member=self.analysis_group,
                membership=BucketMembership.READ,
            )

    @cached_property
    def main_bucket(self):
        return self.infra.create_bucket(
            'main',
            lifecycle_rules=[self.infra.bucket_rule_undelete()],
            autoclass=self.dataset_config.autoclass,
        )

    @cached_property
    def main_tmp_bucket(self):
        return self.infra.create_bucket(
            'main-tmp',
            lifecycle_rules=[self.infra.bucket_rule_temporary()],
            versioning=False,
            autoclass=False,  # Gets cleared out automatically.
            soft_delete_protection=False,
        )

    @cached_property
    def main_analysis_bucket(self):
        return self.infra.create_bucket(
            'main-analysis',
            lifecycle_rules=[self.infra.bucket_rule_undelete()],
            autoclass=self.dataset_config.autoclass,
        )

    @cached_property
    def main_web_bucket(self):
        return self.infra.create_bucket(
            'main-web',
            lifecycle_rules=[self.infra.bucket_rule_undelete()],
            autoclass=self.dataset_config.autoclass,
        )

    @cached_property
    def main_upload_buckets(
        self,
    ) -> dict[str, MainUploadBucket]:
        undelete_rule = self.infra.bucket_rule_undelete(days=30)

        # Always create the default main upload bucket
        default_bucket = self.infra.create_bucket(
            'main-upload',
            lifecycle_rules=[undelete_rule],
            autoclass=self.dataset_config.autoclass,
        )

        upload_config = self.dataset_config.upload_config

        upload_buckets: dict[
            str,
            MainUploadBucket,
        ] = {
            'main-upload': MainUploadBucket(
                bucket=default_bucket,
                uploaders=(
                    upload_config.default_bucket.uploaders
                    if upload_config
                    and upload_config.default_bucket
                    and upload_config.default_bucket.uploaders
                    else []
                ),
            )
        }

        # If additional buckets are configured, then create those too
        if upload_config and upload_config.additional_buckets:
            for additional_bucket in upload_config.additional_buckets:
                name = f'main-upload-{additional_bucket.name}'
                bucket = self.infra.create_bucket(
                    name,
                    lifecycle_rules=[undelete_rule],
                    autoclass=self.dataset_config.autoclass,
                )

                upload_buckets[name] = MainUploadBucket(
                    bucket=bucket, uploaders=additional_bucket.uploaders or []
                )

        # If any dropboxes are set up then set them up here
        if upload_config and upload_config.dropboxes:
            for dropbox in upload_config.dropboxes:
                # dropbox is abbreviated to db to allow for reasonably long ids to stay
                # under the 63 char limit
                name = f'main-upload-db-{dropbox.id}'
                bucket = self.infra.create_bucket(
                    name,
                    # Lifecycle rule for the incomplete folder to delete incomplete
                    # uploads after 8 days
                    lifecycle_rules=[
                        self.infra.bucket_rule_temporary(
                            matches_prefixes=['incomplete/'],
                            days=8,
                        ),
                    ],
                    versioning=False,
                    autoclass=False,
                    soft_delete_protection=False,
                )

                upload_buckets[name] = MainUploadBucket(
                    bucket=bucket, uploaders=dropbox.uploaders, is_dropbox=True
                )

        return upload_buckets

    # endregion MAIN BUCKETS
    # region TEST BUCKETS

    def setup_storage_test_buckets_permissions(self):
        """
        Test bucket permissions are much more uniform,
        so just work out some more generic mechanism
        """

        buckets = [
            ('test', self.test_bucket),
            ('test-analysis', self.test_analysis_bucket),
            ('test-tmp', self.test_tmp_bucket),
            ('test-web', self.test_web_bucket),
            ('test-upload', self.test_upload_bucket),
        ]

        for bucket_name, bucket in buckets:
            self.infra.add_member_to_bucket(
                f'test-full-{bucket_name}-admin',
                bucket,
                self.test_full_group,
                BucketMembership.MUTATE,
            )

            self.infra.add_member_to_bucket(
                f'test-read-{bucket_name}-read',
                bucket,
                self.test_read_group,
                BucketMembership.READ,
            )

        # give web-server access to test-bucket
        if (
            isinstance(self.infra, GcpInfrastructure)
            and self.config.web_service is not None
        ):
            self.infra.add_member_to_bucket(
                'web-server-test-web-bucket-viewer',
                bucket=self.test_web_bucket,
                member=self.config.web_service.gcp.server_machine_account,  # WEB_SERVER_SERVICE_ACCOUNT,
                membership=BucketMembership.READ,
            )

            dev_account = self.config.web_service.gcp.dev_server_machine_account
            if dev_account and self.dataset_config.enable_analysis_runner_dev:
                self.infra.add_member_to_bucket(
                    'web-server-dev-test-web-bucket-viewer',
                    bucket=self.test_web_bucket,
                    member=dev_account,
                    membership=BucketMembership.READ,
                )

    @cached_property
    def test_bucket(self):
        return self.infra.create_bucket(
            'test',
            lifecycle_rules=[self.infra.bucket_rule_undelete()],
            autoclass=self.dataset_config.autoclass,
        )

    @cached_property
    def test_analysis_bucket(self):
        return self.infra.create_bucket(
            'test-analysis',
            lifecycle_rules=[self.infra.bucket_rule_undelete()],
            autoclass=self.dataset_config.autoclass,
        )

    @cached_property
    def test_web_bucket(self):
        return self.infra.create_bucket(
            'test-web',
            lifecycle_rules=[self.infra.bucket_rule_undelete()],
            autoclass=self.dataset_config.autoclass,
        )

    @cached_property
    def test_tmp_bucket(self):
        return self.infra.create_bucket(
            'test-tmp',
            lifecycle_rules=[self.infra.bucket_rule_temporary()],
            versioning=False,
            autoclass=False,  # Gets cleared out automatically.
            soft_delete_protection=False,
        )

    @cached_property
    def test_upload_bucket(self):
        return self.infra.create_bucket(
            'test-upload',
            lifecycle_rules=[self.infra.bucket_rule_undelete()],
            autoclass=self.dataset_config.autoclass,
        )

    @cached_property
    def nf_main_work_bucket(self):
        return self.infra.create_bucket(
            'main-nfwork',
            lifecycle_rules=[],  # lifecycle policy to be decided later
            versioning=False,
            autoclass=False,
            soft_delete_protection=False,
        )

    @cached_property
    def nf_test_work_bucket(self):
        return self.infra.create_bucket(
            'test-nfwork',
            lifecycle_rules=[],  # lifecycle policy to be decided later
            versioning=False,
            autoclass=False,
            soft_delete_protection=False,
        )

    # endregion TEST BUCKETS
    # region RELEASE BUCKETS

    def setup_storage_release_bucket_permissions(self):
        self.infra.add_member_to_bucket(
            'analysis-group-release-bucket-viewer',
            self.release_bucket,
            self.analysis_group,
            BucketMembership.READ,
        )

        self.infra.add_member_to_bucket(
            'release-access-group-release-bucket-viewer',
            self.release_bucket,
            self.release_access_group,
            BucketMembership.READ,
        )

        self.infra.add_member_to_bucket(
            'full-release-bucket-admin',
            self.release_bucket,
            self.full_group,
            BucketMembership.MUTATE,
        )

    @cached_property
    def release_bucket(self):
        return self.infra.create_bucket(
            'release',
            lifecycle_rules=[self.infra.bucket_rule_undelete()],
            requester_pays=True,
            autoclass=self.dataset_config.autoclass,
        )

    # endregion RELEASE BUCKETS
    # endregion STORAGE
    # region HAIL

    def setup_hail(self):
        self.setup_hail_billing_project()
        self.setup_git_checkout_token_permissions()
        self.setup_hail_bucket_permissions()
        self.setup_hail_wheels_bucket_permissions()

    @cached_property
    def hail_batch_url(self):
        if isinstance(self.infra, GcpInfrastructure):
            if not self.config.hail.gcp:
                raise ValueError('config.hail.gcp was not set to find hail_batch_url')
            return self.config.hail.gcp.hail_batch_url
        if isinstance(self.infra, DryRunInfra):
            return None

        raise ValueError(
            f'Unknown infra type {type(self.infra)} for resolving hail_batch_url',
        )

    @cached_property
    def hail_auth_url(self):
        if isinstance(self.infra, GcpInfrastructure):
            if not self.config.hail.gcp:
                raise ValueError('config.hail.gcp was not set to find hail_auth_url')
            return self.config.hail.gcp.hail_auth_url
        if isinstance(self.infra, DryRunInfra):
            return None

        raise ValueError(
            f'Unknown infra type {type(self.infra)} for resolving hail_auth_url',
        )

    @cached_property
    def hail_batch_billing_project(self):
        return HailBatchBillingProject(
            self.infra.get_pulumi_name('batch-billing-project'),
            billing_project_name=self.dataset_config.dataset,
            batch_uri=self.hail_batch_url,
            token_category=self.infra.name(),
        )

    def setup_hail_billing_project(self):
        _ = self.hail_batch_billing_project

    def setup_git_checkout_token_permissions(self):
        if (
            isinstance(self.infra, GcpInfrastructure)
            and self.config.hail
            and self.config.hail.gcp.git_credentials_secret_name
        ):
            for name, access_group in self.access_level_groups.items():
                # IAM policies have a limit of 250 members, so add to group
                # rather than attaching directly as a secret iam member
                self.root.git_checkout_token_accessor_group.add_member(
                    self.infra.get_pulumi_name(f'git-checkout-token-{name}-accessor'),
                    access_group,
                )

    def setup_hail_bucket_permissions(self):
        for (
            access_level,
            hail_machine_account,
        ) in self.hail_accounts_by_access_level.items():
            # Full access to the Hail Batch bucket.
            self.infra.add_member_to_bucket(
                f'hail-service-account-{access_level}-hail-bucket-admin',
                self.hail_bucket,
                hail_machine_account.cloud_id,
                BucketMembership.MUTATE,
            )

        if self.should_setup_analysis_runner:
            if isinstance(self.infra, GcpInfrastructure):
                # The analysis-runner needs Hail bucket access for compiled code.
                # ANALYSIS_RUNNER_SERVICE_ACCOUNT
                self.infra.add_member_to_bucket(
                    'analysis-runner-hail-bucket-admin',
                    bucket=self.hail_bucket,
                    member=self.config.analysis_runner.gcp.server_machine_account,
                    membership=BucketMembership.MUTATE,
                )

                dev_account = self.config.analysis_runner.gcp.dev_server_machine_account
                if dev_account and self.dataset_config.enable_analysis_runner_dev:
                    self.infra.add_member_to_bucket(
                        'analysis-runner-dev-hail-bucket-viewer',
                        bucket=self.hail_bucket,
                        member=dev_account,
                        membership=BucketMembership.READ,
                    )

    def setup_hail_wheels_bucket_permissions(self):
        keys = {'analysis-group': self.analysis_group, **self.access_level_groups}

        bucket = None
        if isinstance(self.infra, GcpInfrastructure):
            assert self.config.hail
            bucket = self.config.hail.gcp.wheel_bucket_name

        if not bucket:
            return

        # There are 250+ members that need access to read the hail wheels, unfortunately
        # there is a limit of 250 on the amount of principals that can be added to a
        # storage bucket so we need to first create a group here, and then add that
        # group as a member to the bucket
        wheel_group = self.create_group('sm-hail-wheels-viewers', cache_members=False)

        for key, group in keys.items():
            wheel_group.add_member(
                self.infra.get_pulumi_name(f'{key}-hail-wheels-viewer'),
                member=group,
            )

        self.infra.add_member_to_bucket(
            'sm-hail-wheels-viewer',
            bucket=bucket,
            member=wheel_group,
            membership=BucketMembership.READ,
        )

    @cached_property
    def hail_accounts_by_access_level(self) -> dict[str, HailAccount]:
        if not self.should_setup_hail:
            return {}

        accounts: dict[str, HailAccount] = {}

        account_access_levels: list[str] = ['full', 'standard']
        if self.dataset_config.setup_test:
            account_access_levels.append('test')

        dataset_name = self.dataset_config.dataset

        if (
            isinstance(self.infra, GcpInfrastructure)
            and self.dataset_config.gcp.hail_service_account_dataset_name_override
            is not None
        ):
            dataset_name = (
                self.dataset_config.gcp.hail_service_account_dataset_name_override
            )

        # Create hail accounts
        for access_level in account_access_levels:
            username_prefix = (
                self.config.hail.username_prefix
                if self.config.hail.username_prefix is not None
                else ''
            )
            username = f'{username_prefix}{dataset_name}-{access_level}'
            accounts[access_level] = HailAccount(
                username=username,
                cloud_id=HailBatchUser(
                    self.infra.get_pulumi_name(f'hail-batch-user-{access_level}'),
                    username=username,
                    batch_uri=self.hail_auth_url,
                    token_category=self.infra.name(),
                ).cloud_id,
            )

        return accounts

    @cached_property
    def hail_bucket(self):
        return self.infra.create_bucket(
            'hail',
            lifecycle_rules=[self.infra.bucket_rule_temporary()],
            autoclass=False,  # Gets cleared out automatically.
        )

    # endregion HAIL
    # region SEQERA

    @cached_property
    def seqera(self) -> DatasetSeqeraInfrastructure:
        return DatasetSeqeraInfrastructure(self)

    def setup_seqera(self) -> None:
        self.seqera.setup()

    @cached_property
    def seqera_accounts_by_access_level(self) -> dict[str, SeqeraAccount]:
        if not self.should_setup_seqera:
            return {}
        return self.seqera.accounts_by_access_level

    # endregion SEQERA
    # region CROMWELL

    def setup_cromwell(self):
        if not self.should_setup_cromwell:
            return

        self.setup_cromwell_machine_accounts()
        self.setup_cromwell_credentials()

    def setup_cromwell_machine_accounts(self):
        for (
            access_level,
            machine_account,
        ) in self.cromwell_machine_accounts_by_access_level.items():
            # To use a service account for VMs, Cromwell accounts need
            # to be allowed to use themselves ;)
            self.infra.add_member_to_machine_account_role(
                f'cromwell-service-account-{access_level}-service-account-user',
                machine_account,
                machine_account,
                role=MachineAccountRole.ACCESS,
            )

            # TODO: test if this is necessary, I don't think it should be :suss:
            # Allow the Cromwell SERVER to run worker VMs using the Cromwell SAs
            assert self.config.cromwell
            self.infra.add_member_to_machine_account_role(
                f'cromwell-runner-{access_level}-service-account-user',
                machine_account,
                self.config.cromwell.gcp.runner_machine_account,
                # admin access / credentials generator is the same thing
                role=MachineAccountRole.ACCESS,
            )

        if isinstance(self.infra, GcpInfrastructure):
            self._gcp_setup_cromwell()

    def setup_cromwell_credentials(self):
        assert self.config.analysis_runner
        for (
            access_level,
            cromwell_account,
        ) in self.cromwell_machine_accounts_by_access_level.items():
            credentials = self.infra.get_credentials_for_machine_account(
                f'cromwell-service-account-{access_level}-key',
                cromwell_account,
            )

            secret_name = f'{self.dataset_config.dataset}-cromwell-{access_level}-key'
            secret = self.infra.create_secret(
                name=secret_name,
                # this key was created later, so we need to add a suffix
                resource_key=self.infra.get_pulumi_name(secret_name) + '-2',
            )

            # add credentials to the secret
            self.infra.add_secret_version(
                f'cromwell-service-account-{access_level}-secret-version-2',
                secret=secret,
                contents=credentials,
            )

            # allow the analysis-runner to view the secret
            self.infra.add_secret_member(
                f'cromwell-service-account-{access_level}-secret-accessor-2',
                secret=secret,
                member=self.config.analysis_runner.gcp.server_machine_account,  # ANALYSIS_RUNNER_SERVICE_ACCOUNT,
                membership=SecretMembership.ACCESSOR,
            )

            # Allow the Hail service account to access its corresponding cromwell key
            if self.should_setup_hail:
                if hail_account := self.hail_accounts_by_access_level.get(access_level):
                    self.infra.add_secret_member(
                        f'cromwell-service-account-{access_level}-self-accessor-2',
                        secret=secret,
                        member=hail_account.cloud_id,
                        membership=SecretMembership.ACCESSOR,
                    )

            # 2024-04-11 mfranklin: this is the old one,
            #       remove when cpg-utils 5.0.0 is fully released

            old_secret = self.infra.create_secret(
                name=secret_name,
                project=self.config.analysis_runner.gcp.project,  # ANALYSIS_RUNNER_PROJECT,
            )

            # add credentials to the secret
            self.infra.add_secret_version(
                f'cromwell-service-account-{access_level}-secret-version',
                secret=old_secret,
                contents=credentials,
            )

            # allow the analysis-runner to view the secret
            self.infra.add_secret_member(
                f'cromwell-service-account-{access_level}-secret-accessor',
                secret=old_secret,
                member=self.config.analysis_runner.gcp.server_machine_account,  # ANALYSIS_RUNNER_SERVICE_ACCOUNT,
                membership=SecretMembership.ACCESSOR,
                project=self.config.analysis_runner.gcp.project,  # ANALYSIS_RUNNER_PROJECT,
            )

            # Allow the Hail service account to access its corresponding cromwell key
            if self.should_setup_hail:
                if hail_account := self.hail_accounts_by_access_level.get(access_level):
                    self.infra.add_secret_member(
                        f'cromwell-service-account-{access_level}-self-accessor',
                        project=self.config.analysis_runner.gcp.project,  # ANALYSIS_RUNNER_PROJECT,
                        secret=old_secret,
                        member=hail_account.cloud_id,
                        membership=SecretMembership.ACCESSOR,
                    )

    @cached_property
    def cromwell_machine_accounts_by_access_level(self) -> dict[AccessLevel, Any]:
        if not self.should_setup_cromwell:
            return {}

        return {
            access_level: self.infra.create_machine_account(f'cromwell-{access_level}')
            for access_level in access_levels(
                include_test=self.dataset_config.setup_test,
            )
        }

    def _gcp_setup_cromwell(self) -> None:
        assert isinstance(self.infra, GcpInfrastructure)
        assert self.config.cromwell

        # Add Hail service accounts to (premade) Cromwell access group.
        for access_level, hail_account in self.hail_accounts_by_access_level.items():
            # premade google group, so don't manage this one
            self.infra.add_group_member(
                f'hail-service-account-{access_level}-cromwell-access',
                group=self.config.cromwell.gcp.access_group_id,  # CROMWELL_ACCESS_GROUP_ID,
                member=hail_account.cloud_id,
            )

        # Allow the Cromwell service accounts to run workflows.
        for (
            access_level,
            account,
        ) in self.cromwell_machine_accounts_by_access_level.items():
            self.infra.add_batch_agent_reporter_role(
                f'cromwell-service-account-{access_level}-workflows-runner',
                account,
            )

            # Allow the Cromwell service accounts to write logs from the Google
            # Batch jobs they run in the dataset project.
            self.infra.add_project_role(
                f'cromwell-service-account-{access_level}-log-writer',
                member=account,
                role='roles/logging.logWriter',
            )

        # Give the Cromwell runner the batch job editor role
        self.infra.add_batch_jobs_editor_role(
            'cromwell-runner-batch-jobs-editor',
            self.config.cromwell.gcp.runner_machine_account,
        )

    # endregion CROMWELL
    # region SPARK

    def setup_spark(self):
        if not self.should_setup_spark:
            return

        spark_accounts = self.dataproc_machine_accounts_by_access_level
        for access_level, hail_account in self.hail_accounts_by_access_level.items():
            # Allow the hail account to run jobs AS the spark user
            self.infra.add_member_to_machine_account_role(
                f'hail-service-account-{access_level}-dataproc-service-account-user',
                spark_accounts[access_level],
                hail_account.cloud_id,
                role=MachineAccountRole.ACCESS,
            )

        if isinstance(self.infra, GcpInfrastructure):
            for access_level, spark_account in spark_accounts.items():
                # allow the spark_account to run jobs
                self.infra.add_member_to_dataproc_api(
                    f'dataproc-service-account-{access_level}-dataproc-worker',
                    spark_account,
                    f'{self.infra.organization.id}/roles/DataprocWorkerWithoutStorageAccess',
                )

            for (
                access_level,
                hail_account,
            ) in self.hail_accounts_by_access_level.items():
                # Allow hail account to create a cluster
                self.infra.add_member_to_dataproc_api(
                    f'hail-service-account-{access_level}-dataproc-admin',
                    account=hail_account.cloud_id,
                    role='admin',
                )

                # Give hail worker permissions to submit jobs.
                self.infra.add_member_to_dataproc_api(
                    f'hail-service-account-{access_level}-dataproc-worker',
                    account=hail_account.cloud_id,
                    role=f'{self.infra.organization.id}/roles/DataprocWorkerWithoutStorageAccess',
                )

            self.infra.add_project_role(
                'project-dataproc-viewer',
                role='roles/dataproc.viewer',
                member=self.analysis_group,
                project=self.infra.project_id,
            )
            # internal projects only
            if self.dataset_config.is_internal_dataset:
                self.infra.add_project_role(
                    'internal-users-dataproc-viewer',
                    role='roles/dataproc.viewer',
                    member=self.root.internal_logs_access_group_gcp,
                    project=self.infra.project_id,
                )

    @cached_property
    def dataproc_machine_accounts_by_access_level(self) -> dict[AccessLevel, Any]:
        if not self.should_setup_spark:
            return {}

        return {
            access_level: self.infra.create_machine_account(f'dataproc-{access_level}')
            for access_level in access_levels(
                include_test=self.dataset_config.setup_test,
            )
        }

    # endregion SPARK
    # region SAMPLE METADATA

    def setup_metamist(self):
        if not self.should_setup_metamist:
            return

        self.setup_metamist_access_permissions()

        if isinstance(self.infra, GcpInfrastructure):
            # do some cloudrun stuff
            self.setup_metamist_cloudrun_permissions()
            # setup list access for metamist to dataset bucket objects
            self.setup_metamist_dataset_storage_permissions()

    @cached_property
    def metamist_groups(
        self,
    ) -> dict[str, Group]:
        if not self.should_setup_metamist:
            return {}

        return {
            key: self.create_group(f'sample-metadata-{key}', cache_members=True)
            for key in METAMIST_PERMISSIONS
        }

    def setup_metamist_dataset_storage_permissions(self):
        assert isinstance(self.infra, GcpInfrastructure)

        # add metamist machine account to the `main-list` group for the dataset.
        # this group gives list access to the dataset buckets but grants no ability
        # to read the actual contents of objects
        self.main_list_group.add_member(
            self.infra.get_pulumi_name('metamist-new-service-account-in-main-list'),
            self.infra.config.metamist.gcp.machine_account,
        )

        self.main_list_group.add_member(
            self.infra.get_pulumi_name('metamist-service-account-in-main-list'),
            self.infra.config.metamist.gcp.legacy_machine_account,
        )

    def setup_metamist_cloudrun_permissions(self):
        # now we give the metamist_access_group access to cloud-run instance
        assert isinstance(self.infra, GcpInfrastructure)

        self.root.gcp_metamist_invoker_group.add_member(
            self.infra.get_pulumi_name('sample-metadata-analysis-invoker'),
            self.analysis_group,
        )
        for sm_type, group in self.metamist_groups.items():
            self.root.gcp_metamist_invoker_group.add_member(
                self.infra.get_pulumi_name(f'sample-metadata-{sm_type}-invoker'),
                group,
            )

    def setup_metamist_access_permissions(self):
        if not self.should_setup_metamist:
            return

        if self.config.billing and self.config.billing.coordinator_machine_account:
            # make sure billing_coordinator can access sample metadata
            self.metamist_groups[SM_MAIN_READ].add_member(
                self.infra.get_pulumi_name(
                    'sample-metadata-main-read-billing-coordinator',
                ),
                self.config.billing.coordinator_machine_account,
            )

        sm_access_levels: list[SampleMetadataAccessorMembership] = [
            SampleMetadataAccessorMembership(
                name='human',
                member=self.analysis_group,
                permissions=(
                    SM_MAIN_READ,
                    SM_MAIN_CONTRIBUTE,
                    SM_TEST_READ,
                    SM_TEST_WRITE,
                    SM_TEST_CONTRIBUTE,
                ),
            ),
            SampleMetadataAccessorMembership(
                name='data-manager-group',
                member=self.data_manager_group,
                permissions=METAMIST_PERMISSIONS,
            ),
            SampleMetadataAccessorMembership(
                name='metadata-group',
                member=self.metadata_access_group,
                permissions=(SM_MAIN_READ, SM_TEST_READ, SM_TEST_WRITE),
            ),
            SampleMetadataAccessorMembership(
                name='metadata-contribute-group',
                member=self.metadata_contribute_group,
                permissions=(
                    SM_MAIN_READ,
                    SM_MAIN_CONTRIBUTE,
                    SM_TEST_READ,
                    SM_TEST_WRITE,
                    SM_TEST_CONTRIBUTE,
                ),
            ),
            SampleMetadataAccessorMembership(
                name='test-read',
                member=self.test_read_group,
                permissions=(SM_MAIN_READ, SM_TEST_READ, SM_TEST_WRITE),
            ),
            SampleMetadataAccessorMembership(
                name='test-write',
                member=self.test_full_group,
                permissions=(SM_MAIN_READ, SM_TEST_READ, SM_TEST_WRITE),
            ),
            SampleMetadataAccessorMembership(
                name='main-read',
                member=self.main_read_group,
                permissions=(SM_MAIN_READ,),
            ),
            SampleMetadataAccessorMembership(
                name='main-write',
                member=self.main_create_group,
                permissions=(SM_MAIN_READ, SM_MAIN_WRITE),
            ),
            SampleMetadataAccessorMembership(
                name='full',
                member=self.full_group,
                permissions=METAMIST_PERMISSIONS,
            ),
            SampleMetadataAccessorMembership(
                name='metadata-write-group',
                member=self.metadata_write_group,
                permissions=(SM_MAIN_READ, SM_MAIN_WRITE, SM_TEST_READ, SM_TEST_WRITE),
            ),
        ]

        if self.config.analysis_runner:
            # allow the analysis-runner to update the sample-metadata project
            sm_access_levels.append(
                SampleMetadataAccessorMembership(
                    name='analysis-runner-server',
                    member=self.config.analysis_runner.gcp.server_machine_account,
                    permissions=METAMIST_PERMISSIONS,
                ),
            )
            # allow the analysis-runner scheduled job to read and update the analysis-runner entries
            sm_access_levels.append(
                SampleMetadataAccessorMembership(
                    name='analysis-runner-scheduled-job',
                    member=self.config.analysis_runner.gcp.scheduled_job_machine_account,
                    permissions=(
                        SM_TEST_READ,
                        SM_TEST_WRITE,
                        SM_MAIN_READ,
                        SM_MAIN_WRITE,
                    ),
                ),
            )
            # allow the analysis-runner on-demand job to read the analysis-runner entries,
            sm_access_levels.append(
                SampleMetadataAccessorMembership(
                    name='analysis-runner-on-demand-job',
                    member=self.config.analysis_runner.gcp.on_demand_job_machine_account,
                    permissions=(SM_TEST_READ, SM_MAIN_READ),
                ),
            )

        # extra custom SAs
        extra_sm_read_sas = self.dataset_config.sm_read_only_sas
        extra_sm_write_sas = self.dataset_config.sm_read_write_sas

        for sa in extra_sm_read_sas:
            sm_access_levels.append(
                SampleMetadataAccessorMembership(
                    name=self._get_name_from_external_sa(sa),
                    member=sa,
                    permissions=(SM_MAIN_READ,),
                ),
            )
        for sa in extra_sm_write_sas:
            sm_access_levels.append(
                SampleMetadataAccessorMembership(
                    name=self._get_name_from_external_sa(sa),
                    member=sa,
                    permissions=(SM_MAIN_READ, SM_MAIN_WRITE),
                ),
            )

        for name, member, permission in sm_access_levels:
            for kind in permission:
                self.metamist_groups[kind].add_member(
                    self.infra.get_pulumi_name(
                        f'sample-metadata-{kind}-{name}-group-membership',
                    ),
                    member=member,
                )

    # endregion SAMPLE METADATA
    # region THEMIS

    def check_themis_data_readable(self, namespace: ThemisNamespace):
        """Raise unless add_themis_bucket_reader and add_themis_metamist_reader
        can grant read on `namespace`."""
        needs = {
            'the storage component': self.should_setup_storage,
            'the metamist component': self.should_setup_metamist,
            'enable_metamist_project': self.dataset_config.enable_metamist_project,
        }
        if namespace == 'test':
            needs['setup_test'] = self.dataset_config.setup_test
        if missing := [need for need, present in needs.items() if not present]:
            raise ValueError(
                f'{self.dataset_config.dataset}: Themis reads its {namespace} '
                f'bucket and {namespace} metamist project, which needs '
                f'{", ".join(missing)}',
            )

    def add_themis_bucket_reader(
        self,
        member: str,
        *,
        environment: str,
        namespace: ThemisNamespace,
        account: Literal['sandbox', 'web'],
    ):
        """Give a Themis sandbox or web account read on one namespace's bucket."""
        self.check_themis_data_readable(namespace)

        # Bind directly rather than through main_read_group or test_read_group,
        # which also cover the namespace's -tmp and -analysis buckets.
        self.infra.add_member_to_bucket(
            f'themis-{environment}-{account}-{namespace}-bucket-read',
            bucket=self.main_bucket if namespace == 'main' else self.test_bucket,
            member=member,
            membership=BucketMembership.READ,
        )

    def add_themis_metamist_reader(
        self,
        member: str,
        *,
        environment: str,
        namespace: ThemisNamespace,
    ):
        """Give a Themis sample metadata account read on one namespace's metamist project."""
        self.check_themis_data_readable(namespace)

        metamist_read = SM_MAIN_READ if namespace == 'main' else SM_TEST_READ
        self.metamist_groups[metamist_read].add_member(
            self.infra.get_pulumi_name(
                f'themis-{environment}-sample-metadata-in-sample-metadata-{metamist_read}',
            ),
            member=member,
        )

    # endregion THEMIS
    # region CONTAINER REGISTRY

    def setup_container_registry(self):
        """
        Give compute-accounts access to analysis-runner
        + cpg-common container registries
        :return:
        """
        self.setup_container_read_write_permissions()
        self.setup_dataset_container_registry()
        self.setup_analysis_runner_container_registry()

    def setup_analysis_runner_container_registry(self):
        if (
            not isinstance(self.infra, GcpInfrastructure)
            or self.config.analysis_runner is None
        ):
            return

        if self.dataset_config.dataset != self.config.common_dataset:
            return

        assert self.config.analysis_runner

        self.infra.add_member_to_container_registry(
            'images-reader-in-analysis-runner',
            registry=self.config.analysis_runner.gcp.container_registry_name,
            project=self.config.analysis_runner.gcp.project,
            member=self.images_reader_group,
            membership=ContainerRegistryMembership.READER,
        )

    def setup_container_read_write_permissions(self):
        """
        Add members to images-reader/writer groups
        :return:
        """
        self.images_writer_group.add_member(
            self.infra.get_pulumi_name('standard-in-images-writer-group-member'),
            self.standard_group,
        )
        self.images_writer_group.add_member(
            self.infra.get_pulumi_name('full-in-images-writer-group-member'),
            self.full_group,
        )
        self.images_dev_writer_group.add_member(
            # There are only standard, full & test groups, there is not group as dev
            self.infra.get_pulumi_name('test-in-images-writer-group-member'),
            self.test_group,
        )
        self.images_dev_writer_group.add_member(
            # There are only standard, full & test groups, there is not group as dev
            self.infra.get_pulumi_name('test-full-in-images-writer-group-member'),
            self.test_full_group,
        )

        accounts = {'analysis': self.analysis_group, **self.access_level_groups}
        for kind, account in accounts.items():
            # accounts: production, test, dev
            # all accounts get read access to main images
            self.images_reader_group.add_member(
                self.infra.get_pulumi_name(f'{kind}-in-images-reader-group-member'),
                account,
            )
            if account in ('dev', 'test'):
                # only test/dev accounts have read access to dev images
                self.images_dev_reader_group.add_member(
                    self.infra.get_pulumi_name(
                        f'{kind}-in-images-dev-reader-group-member'
                    ),
                    account,
                )

    def setup_dataset_container_registry(self):
        """
        If required, setup a container registry for a dataset
        :return:
        """
        if not self.dataset_config.create_container_registry:
            return

        # mostly because this current format requires the project_id
        main_container_registry = self.infra.create_container_registry('images')
        # Delete any dev images that are older than 90 days, or are untagged and
        # are older than 7 days. See this doc for policy details:
        # https://cpg-populationanalysis.atlassian.net/wiki/spaces/ST/pages/313425949/Images+Management+Documentation#Development-Registry
        dev_container_registry = self.infra.create_container_registry(
            'images-dev',
            cleanup_policies=[
                gcp.artifactregistry.RepositoryCleanupPolicyArgs(
                    id='delete-untagged-older-than-7d',
                    action='DELETE',
                    condition=gcp.artifactregistry.RepositoryCleanupPolicyConditionArgs(
                        tag_state='UNTAGGED',
                        older_than=days_to_duration(7),
                    ),
                ),
                gcp.artifactregistry.RepositoryCleanupPolicyArgs(
                    id='delete-older-than-90d',
                    action='DELETE',
                    condition=gcp.artifactregistry.RepositoryCleanupPolicyConditionArgs(
                        tag_state='ANY',
                        older_than=days_to_duration(90),
                    ),
                ),
            ],
        )
        tmp_container_registry = self.infra.create_container_registry('images-tmp')

        self.infra.add_member_to_container_registry(
            'images-reader-in-container-registry',
            registry=main_container_registry,
            member=self.images_reader_group,
            membership=ContainerRegistryMembership.READER,
        )
        # test accounts can read from main
        self.infra.add_member_to_container_registry(
            'test-full-reader-in-container-registry',
            registry=main_container_registry,
            member=self.test_full_group,
            membership=ContainerRegistryMembership.READER,
        )
        # dev accounts can read from main
        self.infra.add_member_to_container_registry(
            'images-dev-reader-in-container-registry',
            registry=main_container_registry,
            member=self.images_dev_reader_group,
            membership=ContainerRegistryMembership.READER,
        )
        self.infra.add_member_to_container_registry(
            'images-writer-in-container-registry',
            registry=main_container_registry,
            member=self.images_writer_group,
            membership=ContainerRegistryMembership.WRITER,
        )
        self.infra.add_member_to_container_registry(
            'test-full-reader-in-dev-container-registry',
            registry=dev_container_registry,
            member=self.test_full_group,
            membership=ContainerRegistryMembership.READER,
        )
        self.infra.add_member_to_container_registry(
            'analysis-writer-in-dev-container-registry',
            registry=dev_container_registry,
            member=self.analysis_group,
            membership=ContainerRegistryMembership.WRITER,
        )
        self.infra.add_member_to_container_registry(
            'images-dev-reader-in-dev-container-registry',
            registry=dev_container_registry,
            member=self.images_dev_reader_group,
            membership=ContainerRegistryMembership.READER,
        )
        self.infra.add_member_to_container_registry(
            'images-dev-writer-in-dev-container-registry',
            registry=dev_container_registry,
            member=self.images_dev_writer_group,
            membership=ContainerRegistryMembership.WRITER,
        )
        self.infra.add_member_to_container_registry(
            'images-dev-reader-in-tmp-container-registry',
            registry=tmp_container_registry,
            member=self.images_dev_reader_group,
            membership=ContainerRegistryMembership.READER,
        )
        self.infra.add_member_to_container_registry(
            'images-dev-writer-in-tmp-container-registry',
            registry=tmp_container_registry,
            member=self.images_dev_writer_group,
            membership=ContainerRegistryMembership.WRITER,
        )

    # endregion CONTAINER REGISTRY
    # region NOTEBOOKS

    def setup_notebooks(self):
        self.setup_notebooks_account_permissions()

        if self.should_setup_storage:
            self.setup_notebook_outputs_bucket_permissions()

    def setup_notebooks_account_permissions(self):
        # allow access group to use notebook account
        self.infra.add_member_to_machine_account_role(
            'notebook-account-users',
            machine_account=self.notebook_account,
            member=self.analysis_group,
            role=MachineAccountRole.ACCESS,
        )

        # Grant the notebook account the same permissions as the access group members.
        self.analysis_group.add_member(
            self.infra.get_pulumi_name('notebook-service-account-group-member'),
            member=self.notebook_account,
        )

        if isinstance(self.infra, GcpInfrastructure):
            assert self.config.notebooks

            self.infra.add_project_role(
                'notebook-account-compute-admin',
                project=self.config.notebooks.gcp.project,  # NOTEBOOKS_PROJECT,
                role='roles/compute.admin',
                member=self.notebook_account,
            )

        elif isinstance(self.infra, DryRunInfra):
            pass
        else:
            # TODO: How to abstract compute.admin on project
            raise NotImplementedError(
                f'No implementation for compute.admin for notebook account on {self.infra.name()}',
            )

    def _grant_pam_token_creator_to_broker(
        self,
        notebook_sa_id: pulumi.Output[str],
        broker_sa_email: pulumi.Output[str],
    ) -> gcp.serviceaccount.IAMMember:
        """
        Grant the broker SA permission to create tokens for a notebook SA.

        This allows the broker (authenticated via WIF from GitHub Actions)
        to impersonate the notebook SA when requesting PAM grants.

        Args:
            notebook_sa_id: Full resource ID of the notebook service account
            broker_sa_email: Email of the broker service account

        Returns:
            IAM member binding
        """
        return gcp.serviceaccount.IAMMember(
            self.infra.get_pulumi_name('pam-broker-token-creator'),
            service_account_id=notebook_sa_id,
            role='roles/iam.serviceAccountTokenCreator',
            member=pulumi.Output.concat('serviceAccount:', broker_sa_email),
        )

    def setup_tmp_main_read_access(self):
        """
        Setup temporary main read access for this dataset.

        Always creates a tmp-main-read-access group so that this dataset can be used
        as a dependency by other datasets (the group must exist for transitive
        membership to work).

        If PAM is configured (users in tmp-main-read-access or allow_notebook_tmp_main_read),
        also creates a PAM entitlement that allows members of the group to request
        time-limited read access to the main bucket.

        Members can include:
        - Users listed in tmp-main-read-access group in members.yaml
        - Notebook service account (if allow_notebook_tmp_main_read is True)

        By using a group, the existing setup_dependencies_group_memberships logic
        automatically grants access to dependent datasets' main buckets as well.

        This method is called from the main dataset setup, not from notebooks setup,
        to allow temporary access to be configured independently for users and notebooks.
        """
        if not isinstance(self.infra, GcpInfrastructure):
            return

        # Always create the group so this dataset can be used as a dependency.
        # Access the cached property to trigger group creation.
        _ = self.tmp_main_read_access_group

        # Get members from tmp-main-read-access group if defined in members.yaml
        pam_members = self.dataset_config.members.get('tmp-main-read-access', [])

        # Check if temporary access should be set up at all
        has_pam_users = bool(pam_members)
        has_pam_notebook = self.dataset_config.allow_notebook_tmp_main_read
        is_pam_dependency = (
            self.dataset_config.dataset in self.root.datasets_needing_pam_entitlement
        )

        if not has_pam_users and not has_pam_notebook and not is_pam_dependency:
            # Group created but no PAM configuration needed for this dataset
            return

        # Grant browser role so tmp-main-read-access members can see the
        # project in GCP Console, even without analysis group membership.
        self.infra.add_project_role(
            'tmp-main-read-access-project-browser',
            role='roles/browser',
            member=self.tmp_main_read_access_group.group,
            project=self.infra.project_id,
        )

        # Get the PAM broker SA from the root
        broker_sa = self.root.pam_broker_sa
        if not broker_sa:
            pulumi.log.warn(
                f'{self.dataset_config.dataset}: PAM broker SA not available, '
                f'PAM setup may be incomplete',
            )
            return

        # Add user members to the tmp-main-read-access group
        for member_id in pam_members:
            user = self.config.users.get(member_id)
            if not user:
                pulumi.log.warn(f'Member {member_id} not found in config')
                continue

            if cloud_user := user.clouds.get('gcp'):
                h = compute_hash(
                    dataset=self.dataset_config.dataset,
                    member=user.id,
                    cloud=self.infra.name(),
                )
                self.tmp_main_read_access_group.add_member(
                    self.infra.get_pulumi_name(f'tmp-main-read-access-member-{h}'),
                    member=cloud_user.id,
                    user=cloud_user,
                )

        # Add notebook SA to tmp-main-read-access group if enabled
        if has_pam_notebook:
            if not self.should_setup_notebooks:
                pulumi.log.warn(
                    f'{self.dataset_config.dataset}: allow_notebook_tmp_main_read is True '
                    f'but notebooks are not enabled for this dataset',
                )
            else:
                # Grant token creator role to broker on notebook SA
                # This allows the broker (authenticated via WIF) to impersonate the notebook SA
                self._grant_pam_token_creator_to_broker(
                    notebook_sa_id=self.notebook_account.id,
                    broker_sa_email=broker_sa.email,
                )

                # Add notebook SA to the tmp-main-read-access group
                self.tmp_main_read_access_group.add_member(
                    self.infra.get_pulumi_name('notebook-sa-in-tmp-main-read-access'),
                    member=self.notebook_account,
                )

        # Create temporary bucket access entitlement using the group as principal
        # The group format for PAM is 'group:<group-email>'
        assert isinstance(self.infra, GcpInfrastructure)
        group_email = (
            f'{self.tmp_main_read_access_group.name}@{self.config.gcp.groups_domain}'
        )

        self.infra.create_temporary_bucket_access(
            resource_key='temporary-bucket-access-main-read',
            bucket=self.main_bucket,
            principals=[f'group:{group_email}'],
            access_type=TemporaryBucketAccessType.READ,
            max_duration='604800s',  # 7 days
        )

    @cached_property
    def notebook_account(self):
        assert self.config.notebooks
        return self.infra.create_machine_account(
            f'notebook-{self.dataset_config.dataset}',
            project=self.config.notebooks.gcp.project,
        )

    def setup_notebook_outputs_bucket_permissions(self):
        self.infra.add_member_to_bucket(
            'notebook-outputs-bucket-read',
            self.notebook_outputs_bucket,
            self.notebook_account,
            BucketMembership.READ,
        )

        self.infra.add_member_to_bucket(
            'notebook-outputs-bucket-view-create',
            self.notebook_outputs_bucket,
            self.notebook_account,
            BucketMembership.APPEND,
        )

        self.infra.add_member_to_bucket(
            'notebook-outputs-bucket-admin',
            self.notebook_outputs_bucket,
            self.notebook_account,
            BucketMembership.MUTATE,
        )

    @cached_property
    def notebook_outputs_bucket(self):
        return self.infra.create_bucket(
            'notebook-outputs',
            lifecycle_rules=[self.infra.bucket_rule_temporary()],
            versioning=False,
            autoclass=self.dataset_config.autoclass,
            soft_delete_protection=False,
        )

    # endregion NOTEBOOKS
    # region ANALYSIS RUNNER

    def setup_analysis_runner(self):
        self.setup_analysis_runner_config_access()

        if isinstance(self.infra, GcpInfrastructure):
            self.setup_analysis_runner_access()

    def setup_analysis_runner_access(self):
        assert isinstance(self.infra, GcpInfrastructure)
        assert self.config.analysis_runner
        self.infra.add_cloudrun_invoker(
            'analysis-runner-analysis-invoker',
            project=self.config.analysis_runner.gcp.project,  # ANALYSIS_RUNNER_PROJECT,
            service=self.config.analysis_runner.gcp.cloud_run_instance_name,  # ANALYSIS_RUNNER_CLOUD_RUN_INSTANCE_NAME,
            member=self.analysis_group,
        )

        # Grant analysis runner job SA permissions
        if self.should_setup_seqera:
            self.infra.add_project_role(
                'analysis-runner-on-demand-job-batch-jobsEditor',
                member=self.config.analysis_runner.gcp.on_demand_job_machine_account,
                role='roles/batch.jobsEditor',
            )
            self.infra.add_project_role(
                'analysis-runner-on-demand-job-dataproc-editor',
                member=self.config.analysis_runner.gcp.on_demand_job_machine_account,
                role='roles/dataproc.editor',
            )

    def setup_analysis_runner_config_access(self):
        keys = {'analysis-group': self.analysis_group, **self.access_level_groups}

        for _key, group in keys.items():
            # each of the analysis-group will be added to the parent analysis-runner-config-viewer-group
            # instead of directly to bucket, to prevent hitting hard GCP 250 limits for member groups per resource
            self.root.config_viewer_group.add_member(
                f'{group.name}-analysis-runner-config-viewer-group',
                group,
            )

            # NOTE - keep this
            # if we ever get 250 members limit on another bucket,
            # then rewrite add_member_to_bucket
            # to create a new group and add members to a group
            #
            # assert self.config.gcp
            # bucket = self.config.gcp.config_bucket_name
            # self.infra.add_member_to_bucket(
            #     f'{key}-analysis-runner-config-viewer',
            #     bucket=bucket,  # ANALYSIS_RUNNER_CONFIG_BUCKET_NAME,
            #     member=group,
            #     membership=BucketMembership.READ,
            # )

    # endregion ANALYSIS RUNNER

    # region SHARED PROJECT

    def setup_shared_project(self):
        if not self.dataset_config.enable_shared_project:
            return

        if not self.dataset_config.enable_release:
            raise ValueError(
                'Requested shared project, but no bucket is available to share.',
            )
        budget = self.dataset_config.budgets.get(self.infra.name())
        if not budget:
            raise ValueError(
                f'No budget was available for {self.dataset_config.dataset}.{self.infra.name()}',
            )
        if not budget.shared_total_budget:
            raise ValueError(
                'Requested shared project, but the dataset configuration option '
                f'"{self.dataset_config.dataset}.budgets.{self.infra.name()}'
                '.shared_total_budget" was not specified.',
            )

        shared_buckets = {'release': self.release_bucket}

        project_name = pulumi.Output.concat(self.infra.project_id, '-shared')

        shared_project = self.infra.create_project('shared-project', name=project_name)
        self.infra.create_fixed_budget(
            'shared-budget',
            project=shared_project,
            budget=budget.shared_total_budget,
        )

        shared_ma = self.infra.create_machine_account(
            'shared',
            project=shared_project,
            resource_key='budget-shared-service-account',
        )

        if isinstance(self.infra, GcpInfrastructure):
            self.infra.add_project_role(
                # Allow the usage of requester-pays buckets.
                'shared-project-serviceusage-consumer',
                role='roles/serviceusage.serviceUsageConsumer',
                member=shared_ma,
                project=shared_project,
            )

            self.infra.add_member_to_machine_account_role(
                'shared-project-sa-data-manager-credentials-generator',
                machine_account=shared_ma,
                member=self.data_manager_group,
                role=MachineAccountRole.CREDENTIALS_ADMIN,
            )

            self.infra.add_project_role(
                'data-manager-shared-iam-viewer',
                member=self.data_manager_group,
                role='roles/iam.roleViewer',
                project=shared_project,
            )

        for bname, bucket in shared_buckets.items():
            self.infra.add_member_to_bucket(
                f'{bname}-shared-membership',
                bucket=bucket,
                member=shared_ma,
                membership=BucketMembership.READ,
            )

    # endregion SHARED PROJECT

    # region DEPENDENCIES

    def setup_dependencies(self):
        self.setup_dependencies_group_memberships()

    def setup_dependencies_group_memberships(self):
        # duplicate reference to avoid mutating config
        dependencies = list(self.dataset_config.depends_on)

        if (
            self.config.common_dataset
            and self.dataset_config.dataset != self.config.common_dataset
        ):
            dependencies.append(self.config.common_dataset)

        for dependency in dependencies:
            # Adding dependent groups in two ways for reference:

            transitive_groups = [
                self.analysis_group,
                self.data_manager_group,
                self.web_access_group,
                self.metadata_access_group,
                self.metadata_contribute_group,
                self.metadata_write_group,
                self.upload_group,
                self.main_list_group,
                self.main_read_group,
                self.main_create_group,
                self.full_group,
                self.images_reader_group,
                self.images_dev_reader_group,
                self.images_writer_group,
                self.images_dev_writer_group,
                self.tmp_main_read_access_group,
            ]

            if self.dataset_config.setup_test:
                transitive_groups.extend(
                    (
                        self.test_read_group,
                        self.test_read_group,
                        self.test_full_group,
                    ),
                )

            for group in transitive_groups:
                group_name = group.name.removeprefix(self.dataset_config.dataset + '-')
                transitive_group = self.group_provider.get_group(
                    self.infra.name(),
                    f'{dependency}-{group_name}',
                )
                transitive_group.add_member(
                    self.infra.get_pulumi_name(
                        f'transitive-{group_name}-in-{dependency}-{group_name}',
                    ),
                    group,
                )

        for dependency in self.dataset_config.depends_on_readonly:
            group_map: dict[str, list] = {
                'main-read': [
                    self.main_read_group,
                    self.main_create_group,
                    self.full_group,
                ],
                'main-list': [self.main_list_group],
                'images-reader': [self.images_reader_group],
                'images-dev-reader': [self.images_dev_reader_group],
                'images-dev-writer': [self.images_dev_writer_group],
                'tmp-main-read-access': [self.tmp_main_read_access_group],
            }
            if self.dataset_config.setup_test:
                group_map['test-read'] = [
                    self.test_read_group,
                    self.test_full_group,
                ]
            for target_group, groups in group_map.items():
                transitive_group = self.group_provider.get_group(
                    self.infra.name(),
                    f'{dependency}-{target_group}',
                )
                for group in groups:
                    transitive_group.add_member(
                        self.infra.get_pulumi_name(
                            f'transitive-{group.name}-in-{dependency}-{target_group}',
                        ),
                        group,
                    )

    # endregion DEPENDENCIES

    # region UTILS

    @staticmethod
    def _get_name_from_external_sa(
        email: str,
        suffix: str = '.iam.gserviceaccount.com',
    ) -> str:
        """
        Convert service account email to name + some filtering.

        >>> CPGDatasetCloudInfrastructure._get_name_from_external_sa('my-service-account@project.iam.gserviceaccount.com')
        'my-service-account-project'

        >>> CPGDatasetCloudInfrastructure._get_name_from_external_sa('yourname@populationgenomics.org.au')
        'yourname'

        >>> CPGDatasetCloudInfrastructure._get_name_from_external_sa('my.service-account+extra@domain.com')
        'my-service-account-extra'
        """
        base = email[: -len(suffix)] if email.endswith(suffix) else email.split('@')[0]

        return NON_NAME_REGEX.sub('-', base).replace('--', '-')

    # endregion UTILS
