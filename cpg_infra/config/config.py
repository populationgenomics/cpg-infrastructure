# flake8: noqa: ANN102,ANN204,ANN206,C901,ANN401,PLR2004,ERA001
"""
This module contains all the configuration objects that are used to
describe the CPG infrastructure, including what's required from a
specific dataset.
"""

from enum import Enum
from typing import Any, Literal, Self

import pulumi
from pydantic import (
    AliasGenerator,
    ConfigDict,
    Field,
    field_serializer,
    model_validator,
)
from pydantic.alias_generators import to_camel

from cpg_infra.abstraction.context import InfraContext
from cpg_infra.config.base import ConfigModel

MemberKey = str
GroupType = str
CloudName = Literal['gcp', 'dry-run']
TeamOwnership = Literal['Rare Disease', 'Population Genomics', 'Shared']
GroupName = Literal[
    'data-manager',
    'analysis',
    'metadata-access',
    'metadata-contribute',
    'metadata-write',
    'web-access',
    'release-access',
    'tmp-main-read-access',
    'external-repository-reader',
    'igv-desktop-access',
    # Themis roles; these create no group
    'themis-manager',
    'themis-curator',
]


ThemisNamespace = Literal['main', 'test']


class CPGInfrastructureUser(ConfigModel):
    class Cloud(ConfigModel):
        id: str  # noqa: RUF100, A003
        hail_batch_username: str | None = None
        has_seqera_account: bool = False

    id: MemberKey  # noqa: RUF100, A003
    clouds: dict[CloudName, Cloud]
    can_access_internal_dataset_logs: bool = False


class GoogleGroupSettings(ConfigModel):
    """Google Group Settings that cpg_infra config may set.

    These settings are in snake case for consistency with other cpg-infra config.
    This model will then convert them to the required camel case before sending
    to the google groups API. Boolean params are also converted to strings which is
    required by the API.

    https://developers.google.com/admin-sdk/groups-settings/v1/reference/groups
    """

    # snake_case in config -> camelCase when serialised for the API. serialization_alias
    # (not validation_alias) so config keys stay snake_case; extra='forbid' (inherited)
    # still rejects unknown keys.
    model_config = ConfigDict(
        alias_generator=AliasGenerator(serialization_alias=to_camel),
    )

    allow_external_members: bool | None = None
    who_can_post_message: (
        Literal[
            'NONE_CAN_POST',
            'ALL_MANAGERS_CAN_POST',
            'ALL_OWNERS_CAN_POST',
            'ALL_MEMBERS_CAN_POST',
            'ALL_IN_DOMAIN_CAN_POST',
            'ANYONE_CAN_POST',  # world-postable
        ]
        | None
    ) = None
    who_can_join: (
        Literal[
            'ANYONE_CAN_JOIN',
            'ALL_IN_DOMAIN_CAN_JOIN',
            'INVITED_CAN_JOIN',
            'CAN_REQUEST_TO_JOIN',
        ]
        | None
    ) = None
    who_can_view_group: (
        Literal[
            'ANYONE_CAN_VIEW',
            'ALL_IN_DOMAIN_CAN_VIEW',
            'ALL_MEMBERS_CAN_VIEW',
            'ALL_MANAGERS_CAN_VIEW',
            'ALL_OWNERS_CAN_VIEW',
        ]
        | None
    ) = None
    who_can_view_membership: (
        Literal[
            'ALL_IN_DOMAIN_CAN_VIEW',
            'ALL_MEMBERS_CAN_VIEW',
            'ALL_MANAGERS_CAN_VIEW',
            'ALL_OWNERS_CAN_VIEW',
        ]
        | None
    ) = None
    message_moderation_level: (
        Literal[
            'MODERATE_ALL_MESSAGES',
            'MODERATE_NON_MEMBERS',
            'MODERATE_NEW_MEMBERS',
            'MODERATE_NONE',
        ]
        | None
    ) = None
    spam_moderation_level: (
        Literal['ALLOW', 'MODERATE', 'SILENTLY_MODERATE', 'REJECT'] | None
    ) = None
    reply_to: (
        Literal[
            'REPLY_TO_CUSTOM',
            'REPLY_TO_SENDER',
            'REPLY_TO_LIST',
            'REPLY_TO_OWNER',
            'REPLY_TO_IGNORE',
            'REPLY_TO_MANAGERS',
        ]
        | None
    ) = None
    archive_only: bool | None = None
    members_can_post_as_the_group: bool | None = None

    @field_serializer(
        'allow_external_members',
        'archive_only',
        'members_can_post_as_the_group',
    )
    def _serialise_bool(self, value: bool | None) -> str | None:
        """The Groups Settings API uses 'true'/'false' strings, not JSON booleans."""
        if value is None:
            return None
        return 'true' if value else 'false'

    def to_settings_dict(self) -> dict[str, str]:
        """camelCase settings dict of only the keys set in config, ready for the API."""
        return self.model_dump(by_alias=True, exclude_none=True)


class CPGInfrastructureGroup(ConfigModel):
    """Represents an additional adhoc group under infrastructure management"""

    name: str
    description: str
    members: list[MemberKey] = Field(default_factory=list)
    # Extra Google Groups Settings that are merged with the default settings in the
    # create_group method of the gcp abstraction (gcp.py). Config is validated here, but
    # typed as a Mapping in the abstraction for compatibility with base and other abstractions
    group_settings: GoogleGroupSettings | None = None


class CPGInfrastructureConfig(ConfigModel):
    """
    Configuration that describes all variables required to instantiate the
    CPG infrastructure.

    If we serialize the pulumi configurations + any other TOMLs, we can tell quickly
    if the configuration is correct and complete and make it simpler for tasks to use
    the correct keys.
    """

    class GCP(ConfigModel):
        customer_id: str
        region: str
        groups_domain: str
        budget_notification_pubsub: str | None
        config_bucket_name: str
        dataset_storage_prefix: str
        # Whether this deploy may set Google Group settings (allowExternalMembers,
        # whoCanPostMessage, ...). All of them require Workspace-admin privileges most
        # developers lack, so dev deploys set this False to skip the group-settings
        # resource entirely and avoid permission-denied failures. (A sibling of
        # create_empty_groups, which gates a separate group-creation privilege.)
        can_set_group_settings: bool = True
        # Creating groups without an initial member requires extra access permissions
        # so allow this to be turned off to make dev deploys possible
        create_empty_groups: bool = True
        # Default contact email attached to Cloud Quotas preference requests.
        # GCP requires it on any quota-increase request. Override per-dataset via
        # CPGDatasetConfig.quota_contact_email.
        quota_contact_email: str

    class Hail(ConfigModel):
        class GCP(ConfigModel):
            hail_batch_url: str
            hail_auth_url: str
            git_credentials_secret_name: str | None = None
            git_credentials_secret_project: str | None = None
            wheel_bucket_name: str | None = None

        gcp: GCP
        username_prefix: str | None = None

    class AnalysisRunner(ConfigModel):
        class GCP(ConfigModel):
            project: str
            cloud_run_instance_name: str
            server_machine_account: str
            container_registry_name: str
            scheduled_job_machine_account: str
            on_demand_job_machine_account: str
            dev_server_machine_account: str | None = None

        gcp: GCP

    class DataDropbox(ConfigModel):
        class GCP(ConfigModel):
            project: str
            server_machine_account: str

        gcp: GCP

    class IgvProxy(ConfigModel):
        """Global IGV desktop proxy configuration.

        Setting this grants the proxy read on the '-main' buckets of datasets
        listing members under 'igv-desktop-access'.
        """

        project: str
        server_machine_account: str

    class WebService(ConfigModel):
        """
        This is a CPG-specific configuration that allows a
        web-server to serve static files from a bucket.
        """

        class GCP(ConfigModel):
            server_machine_account: str
            dev_server_machine_account: str | None = None

        gcp: GCP
        # The template is a string that can be formatted with: namespace, dataset
        web_url_template: str | None = None

    class Notebooks(ConfigModel):
        class GCP(ConfigModel):
            project: str

        gcp: GCP

    class Cromwell(ConfigModel):
        class GCP(ConfigModel):
            access_group_id: str
            runner_machine_account: str

        gcp: GCP

    class Metamist(ConfigModel):
        class GCP(ConfigModel):
            project: str
            service_name: str
            machine_account: str
            legacy_machine_account: str

        class ETLConfiguration(ConfigModel):
            class ETLParserConfiguration(ConfigModel):
                # the name of the entrypoint (metamist_parser) to look up the parser
                parser_name: str
                # the list of etl-accessors defined in the config
                accessors: list[str]

                # allow members of this dataset's analysis group to submit ETL jobs
                analysis_group_dataset: str | None = None
                # Default ETL parser configuration, if not specified in ETL payload
                # e.g.: {'project': 'greek-myth', 'default_sequencing_type': 'genome'}
                default_parameters: dict[str, Any] | None = None

            accessors: list[str]
            by_type: dict[str, ETLParserConfiguration]
            # Metamist environment (DEVELOPMENT / PRODUCTION) for ETL cloud functions
            environment: str | None = 'PRODUCTION'
            # Collection of private packages to be appended to requirements.txt
            private_repo_packages: list[str] | None = None
            # Custom audience list for the Cloud Run Security
            custom_audience_list: dict[str, list[str]] | None = None

        gcp: GCP
        etl: ETLConfiguration | None = None
        slack_channel: str | None = None

    class Seqera(ConfigModel):
        """Global Seqera Platform configuration.

        Set to enable Seqera integration for any dataset that opts in via
        CPGDatasetComponents.SEQERA_ACCOUNTS.
        """

        class WorkspaceConfig(ConfigModel):
            workspace_id: int
            description: str | None = Field(None, max_length=1000)
            # Secret Manager secret name holding the Seqera launch token for this
            # workspace. This is published in the analysis-runner Seqera config so the
            # analysis-runner server knows which secret to use to launch a run.
            launch_token_secret_name: str

        class TeamWorkspaces(ConfigModel):
            main: 'CPGInfrastructureConfig.Seqera.WorkspaceConfig'
            test: 'CPGInfrastructureConfig.Seqera.WorkspaceConfig'

        org_id: int
        # Base URL of the Seqera Platform API
        api_url: str
        # Seqera Cloud OIDC issuer URI, see:
        # https://docs.seqera.io/platform-cloud/credentials/overview#google-cloud
        wif_issuer_uri: str
        # Main and test workspace IDs per dataset team_ownership value.
        teams: dict[
            TeamOwnership,
            'CPGInfrastructureConfig.Seqera.TeamWorkspaces',
        ]
        # For private GitHub repo access
        github_auth_token_secret_name: str
        github_auth_token_username: str
        github_auth_token_base_url: str

    class Themis(ConfigModel):
        """One Themis environment, e.g. dev or prod"""

        # the Themis deployment's GCP project, which holds the ACL secret
        project: str
        # reads the ACL secret
        auth_service_account: str
        # reads the buckets of the datasets in the ACL
        sandbox_service_account: str
        # reads these buckets to show their files in the browser
        web_service_account: str
        # reads the metamist projects of the datasets in the ACL
        sample_metadata_service_account: str
        # the dataset namespace that these service accounts read
        namespace: ThemisNamespace
        allowed_datasets: list[str]

    class Billing(ConfigModel):
        class GCP(ConfigModel):
            """Details of the BILLING account"""

            project_id: str
            account_id: str
            source_bq_table: str | None = None

        class GCPAggregator(ConfigModel):
            destination_bq_table: str
            slack_channel: str
            slack_token_secret_name: str
            functions: list[str]
            billing_sheet_id: str | None = None
            monthly_summary_table: str | None = None
            interval_hours: int = 4
            ica_raw_table: str | None = None
            ica_api_secret_name: str | None = None

        class GCPCostControls(ConfigModel):
            """Config required for the GCP cost control that disables billing"""

            machine_account: str
            slack_channel: str
            pubsub_topic: str
            timezone: str

        gcp: GCP
        coordinator_machine_account: str | None = None
        aggregator: GCPAggregator | None = None
        gcp_cost_controls: GCPCostControls | None = None
        hail_aggregator_username: str | None = None

    # used in the gcp.organizations.get_organization(domain=self.config.domain) call
    domain: str
    # Used when constructing budgets, usually AUD, USD, etc
    budget_currency: str
    # Which dataset should we use to place organisation-wide resources
    common_dataset: str

    # a gs://<bucket> path to a bucket to write storage, infra config files to
    config_destination: str

    # a map of users know to the system, noting that a CPGDatasetConfig lists the users
    # within itself, but this is a map of all users known to the system
    users: dict[MemberKey, CPGInfrastructureUser]

    # include list of plugins enabled. This is specified explicitly to control
    # what plugins are included from dependencies, also to allow exclusion of
    # plugins for testing purposes. Plugins are specified by `entrypoints` value
    # in setuptools setup, in this package or in any dependencies.
    # @see https://github.com/populationgenomics/cpg-infrastructure/blob/main/README.md#plugins
    plugins_enabled: list[str]

    # configuration options for GCP
    gcp: GCP | None = None

    # configuration options for Hail Batch
    hail: Hail | None = None
    # configuration options for the analysis runner, the guard to analysis at the CPG
    analysis_runner: AnalysisRunner | None = None
    # configuration options for the data dropbox server
    data_dropbox: DataDropbox | None = None
    # configuration options for the IGV desktop proxy
    igv_proxy: IgvProxy | None = None
    # configuration options for the web service, a server that serves static files
    # from a bucket
    web_service: WebService | None = None
    # configuration options for our notebooks service
    notebooks: Notebooks | None = None
    # configuration options for our cromwell service
    cromwell: Cromwell | None = None
    # configuration options for our metamist service
    metamist: Metamist | None = None
    # configuration options for Seqera platform
    seqera: Seqera | None = None
    # configuration options for billing + billing aggregation
    billing: Billing | None = None
    # configuration options for each Themis environment
    themis: dict[str, Themis] = Field(default_factory=dict)
    # list of additional adhoc groups under infrastructure management
    adhoc_groups: list[CPGInfrastructureGroup] | None = None

    # When resources are renamed, it can be useful to explicitly apply changes in two
    # phases: delete followed by create; that's opposite of the default create followed by
    # delete, which can end up with missing permissions. To implement the first phase
    # (delete), simply change this to 'True', then revert to reapply group memberships
    disable_group_memberships: bool = False
    # sometimes it's useful to prefix the group names if you're using two different stacks
    # under the same organization. This allows you to avoid clashes :)
    group_prefix: str | None = None

    # The default budget notification thresholds
    budget_notification_thresholds: list[float] = Field(
        default_factory=lambda: [0.5, 0.9, 1.0],
    )

    @model_validator(mode='after')
    def _themis_environments_differ(self) -> 'CPGInfrastructureConfig':
        # ensure that each sandbox service account, web service account, sample
        # metadata service account and project is unique across all themis
        # environments, otherwise a service account would be added twice to each
        # dataset, and the ACL's secret would be created twice
        sandbox_service_accounts = [
            t.sandbox_service_account for t in self.themis.values()
        ]
        if len(set(sandbox_service_accounts)) != len(sandbox_service_accounts):
            raise ValueError(
                'Themis environments must not share a sandbox service account'
            )
        web_service_accounts = [t.web_service_account for t in self.themis.values()]
        if len(set(web_service_accounts)) != len(web_service_accounts):
            raise ValueError('Themis environments must not share a web service account')
        sample_metadata_service_accounts = [
            t.sample_metadata_service_account for t in self.themis.values()
        ]
        if len(set(sample_metadata_service_accounts)) != len(
            sample_metadata_service_accounts
        ):
            raise ValueError(
                'Themis environments must not share a sample metadata service account'
            )
        projects = [t.project for t in self.themis.values()]
        if len(set(projects)) != len(projects):
            raise ValueError('Themis environments must not share a project')
        return self


class DataprocAutoscalingPolicySpec(ConfigModel):
    """
    https://docs.cloud.google.com/managed-spark/docs/reference/rest/v1/projects.locations.autoscalingPolicies#AutoscalingPolicy
    """

    id: str

    cooldown_period: str
    graceful_decommission_timeout: str
    scale_up_factor: float = 1.0
    scale_down_factor: float

    primary_min_instances: int = 2
    primary_max_instances: int = 2
    primary_weight: int = 1

    secondary_min_instances: int
    secondary_max_instances: int
    secondary_weight: int = 1


class CPGDatasetComponents(Enum):
    """
    The specific components that make up the dataset infrastructure
    """

    STORAGE = 'storage'
    SPARK = 'spark'
    CROMWELL = 'cromwell'
    NOTEBOOKS = 'notebooks'
    HAIL_ACCOUNTS = 'hail-accounts'
    METAMIST = 'metamist'
    CONTAINER_REGISTRY = 'container-registry'
    ANALYSIS_RUNNER = 'analysis-runner'
    SEQERA_ACCOUNTS = 'seqera-accounts'

    @staticmethod
    def default_component_for_infrastructure() -> (
        dict[str, list['CPGDatasetComponents']]
    ):
        return {
            'dry-run': list(CPGDatasetComponents),
            'gcp': list(CPGDatasetComponents),
        }


class HailAccount(ConfigModel):
    """Represents a hail account on a specific cloud.

    cloud_id can hold a pulumi.Output constructed at runtime, pydantic doesn't know
    about this type so need to allow arbitrary types for this model.
    """

    # pulumi.Output isn't a pydantic-native type, so relax validation just here
    model_config = ConfigModel.model_config | {'arbitrary_types_allowed': True}

    username: str
    cloud_id: str | pulumi.Output[str]


class SeqeraAccount(ConfigModel):
    """A Seqera-facing GCP service account for one dataset+access-level.

    cloud_id holds the SA email; may be a pulumi.Output at construction time
    (same reason as HailAccount — pydantic isn't aware of pulumi types).
    """

    model_config = ConfigModel.model_config | {'arbitrary_types_allowed': True}

    account_id: str
    cloud_id: str | pulumi.Output[str]


# seqera-{dataset}-oidc, max 32
MAX_DATASET_NAME_LENGTH = 20
# Hail SA {name}-standard-NNN, max 30
MAX_HAIL_NAME_LENGTH = 17


class CPGDatasetConfig(ConfigModel):
    """
    Configuration that describes the minimum information
    required to construct the dataset infrastructure
    """

    class Gcp(ConfigModel):
        project: str
        region: str | None = None
        # Allow for cases where the hail service accounts were created manually
        # and do not match the dataset name
        hail_service_account_dataset_name_override: str | None = None

    class Budget(ConfigModel):
        # dollars

        monthly_budget: int
        shared_total_budget: int | None = None
        # if overriding from the default CpgInfrastructure.currency
        currency: str | None = None

    class UploadConfig(ConfigModel):
        class DefaultUploadBucketConfig(ConfigModel):
            uploaders: list[str] | None = None

        class AdditionalUploadBucketConfig(ConfigModel):
            name: str
            uploaders: list[str] | None = None

        class UploadDropboxConfig(ConfigModel):
            id: str
            name: str
            allowed_filetypes: list[str]
            uploaders: list[str]
            max_concurrent_files: int | None = None
            description: str | None = None
            max_file_size: str | None = None
            move_to_bucket: str | None = None
            slack_notification_channel_id: str | None = None

        default_bucket: DefaultUploadBucketConfig | None = None
        additional_buckets: list[AdditionalUploadBucketConfig] | None = None
        dropboxes: list[UploadDropboxConfig] | None = None

    # the name of the dataset
    dataset: str

    ## Metamist project fields (currently stored in meta) see metamist_project_meta() below
    # Only applies when enable_metamist_project is true.

    # Metamist human-friendly / stylised name for the metamist project
    display_name: str | None = None

    # Metamist free-text description for the metamist project
    description: str | None = None

    # Metamist dataset's team ownership
    team_ownership: TeamOwnership | None = None

    # Metamist dataset's Billing group
    billing_groups: list[str] = Field(default_factory=list)

    ## End Metamist project meta fields

    # the budgets of the dataset, keyed by the cloud ID
    budgets: dict[CloudName, Budget]

    # GCP config options, noting GCP is a required target, so you must provide this
    gcp: Gcp

    # should we setup the test namespace (buckets, accounts, etc)
    # useful if you don't want to allow debugging for a dataset
    setup_test: bool = True

    # 2024-01-05 mfranklin: these deployment accounts are legacy, and could probably
    #   be removed, they relate to seqr's access to data, but we generally push.
    deployment_service_account_test: str | None = None
    deployment_service_account_standard: str | None = None
    deployment_service_account_full: str | None = None

    # create a container registry in the dataset's project, recommended for 'common'
    create_container_registry: bool = False

    # which clouds do you want to deploy to?
    deploy_locations: list[CloudName] = Field(
        default_factory=lambda: ['gcp'],
    )

    is_internal_dataset: bool = False

    # creates a release requester-pays bucket
    enable_release: bool = False
    # creates a shared project + SA to manage egress costs from release bucket
    enable_shared_project: bool = False
    # creates a metamist project (+ test metamist project if setup_test is True)
    enable_metamist_project: bool = True

    # Allow notebook service accounts to request temporary read access to the main bucket.
    # When enabled, creates entitlements that allow notebook SAs to request
    # time-limited access via a broker service account.
    allow_notebook_tmp_main_read: bool = False

    # Add the dataset's standard & full Hail service accounts to the analysis group, so
    # Hail Batch workflows can kick off other Hail Batch workflows via analysis runner.
    # `test` access level is excluded to disallow starting of standard/full workflows
    # from a test workflow.
    allow_nested_analysis_runner_jobs: bool = False

    # Allow the dev analysis-runner server to submit test jobs for this dataset, and
    # the dev web server to serve its test-web bucket.
    enable_analysis_runner_dev: bool = False

    # give FULL access to these datasets, as this dataset depends_on them
    depends_on: list[str] = Field(default_factory=list)
    # give READONLY access to these datasets, as this dataset needs it
    depends_on_readonly: list[str] = Field(default_factory=list)

    # convenience place for plumbing extra service-accounts for SM
    sm_read_only_sas: list[str] = Field(default_factory=list)
    sm_read_write_sas: list[str] = Field(default_factory=list)

    # Grace period for archive storage tier buckets.
    archive_age: int = 0

    # Whether to use Autoclass (https://cloud.google.com/storage/docs/autoclass)
    # for non-archive buckets. Currently only supported on GCP.
    autoclass: bool = True

    # which components should this dataset deploy on each cloud
    components: dict[CloudName, list[CPGDatasetComponents]] = Field(
        default_factory=dict,
    )

    # Which users to do you want to be a part of each group.
    members: dict[GroupName, list[MemberKey]] = Field(default_factory=dict)

    upload_config: UploadConfig | None = None

    # Regional Preemptible Local SSD quota (GB) applied to Seqera-enabled
    # datasets. Overrides the Seqera default
    # (dataset_seqera_infrastructure.SEQERA_DEFAULT_PREEMPTIBLE_LOCAL_SSD_GB).
    # Datasets without a Seqera component ignore this.
    preemptible_local_ssd_gb: int | None = None

    # Contact email attached to Cloud Quotas preference requests for this
    # dataset. Overrides CPGInfrastructureConfig.GCP.quota_contact_email.
    quota_contact_email: str | None = None

    @model_validator(mode='after')
    def _check_name_lengths(self) -> Self:
        if len(self.dataset) > MAX_DATASET_NAME_LENGTH:
            raise ValueError(
                f'Dataset name {self.dataset!r} is longer than '
                f'{MAX_DATASET_NAME_LENGTH} characters',
            )
        hail_name = self.gcp.hail_service_account_dataset_name_override or self.dataset
        if len(hail_name) > MAX_HAIL_NAME_LENGTH:
            raise ValueError(
                f'Hail name {hail_name!r} is longer than {MAX_HAIL_NAME_LENGTH} '
                'characters, set gcp.hail_service_account_dataset_name_override',
            )
        return self

    def metamist_project_meta(self, suffix: str = '') -> dict[str, str | list[str]]:
        """Build the metamist project meta dict from this config.

        Only includes keys that are set. Callers pass a suffix to append to
        display_name, so that e.g. test projects stay distinguishable in UIs.
        """
        meta: dict[str, str | list[str]] = {}
        if self.display_name:
            meta['display_name'] = self.display_name + suffix
        if self.description:
            meta['description'] = self.description
        if self.team_ownership:
            meta['team_ownership'] = self.team_ownership
        if self.billing_groups:
            meta['billing_groups'] = sorted(self.billing_groups)

        return meta


class CPGStandaloneProjectConfig(ConfigModel):
    """
    Configuration that describes the minimum information
    required to construct a standalone GCP project
    """

    name: str
    project_id: str
    owner: MemberKey
    monthly_budget: int


def infra_context_from_dataset_config(dc: CPGDatasetConfig) -> InfraContext:
    return InfraContext(
        name_prefix=dc.dataset,
        gcp_project_id=dc.gcp.project,
        gcp_region=dc.gcp.region,
    )


def infra_context_from_standalone_config(
    pc: CPGStandaloneProjectConfig,
) -> InfraContext:
    return InfraContext(
        name_prefix=pc.project_id,
        gcp_project_id=pc.project_id,
    )
