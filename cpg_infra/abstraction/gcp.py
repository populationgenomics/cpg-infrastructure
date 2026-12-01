# flake8: noqa: ERA001,ANN001,ANN102,ANN202,ANN205,ANN206,ANN401,ARG002
"""
GCP implementation for abstract infrastructure
"""

import base64
from datetime import date
from functools import cached_property
from typing import Any, NamedTuple

import pulumi
import pulumi_gcp as gcp

from cpg_infra.abstraction.base import (
    ARCHIVE_PERIOD_IN_DAYS,
    BUCKET_DELETE_INCOMPLETE_UPLOAD_PERIOD_IN_DAYS,
    TMP_BUCKET_PERIOD_IN_DAYS,
    UNDELETE_PERIOD_IN_DAYS,
    BucketMembership,
    CloudInfraBase,
    CloudName,
    ContainerRegistryMembership,
    MachineAccountRole,
    SecretMembership,
    TemporaryBucketAccessType,
)
from cpg_infra.abstraction.context import InfraContext
from cpg_infra.abstraction.google_group_membership import (
    GoogleGroupMembership,
    GoogleGroupMembershipInputs,
)
from cpg_infra.abstraction.google_group_settings import GoogleGroupSettings
from cpg_infra.config import (
    CPGInfrastructureConfig,
    DataprocAutoscalingPolicySpec,
)


def days_to_duration(days: int) -> str:
    """
    Convert number of days to duration in seconds. Needed for some
    GCP pulumi construct settings.
    """
    return f'{days * 24 * 60 * 60}s'


class BucketMembershipRole(NamedTuple):
    role: str
    resource_key: str


def get_member_key(member):  # pylint: disable=too-many-return-statements
    if isinstance(member, pulumi.Output):
        return pulumi.Output.apply(member, get_member_key)

    # duck-type for Group: a direct isinstance import would cause a circular import
    if hasattr(member, 'is_group') and hasattr(member, 'group'):
        # cheeky catch for internal group
        return get_member_key(member.group)

    if isinstance(member, gcp.serviceaccount.Account):
        return pulumi.Output.concat('serviceAccount:', member.email)

    if isinstance(member, gcp.cloudidentity.Group):
        return pulumi.Output.concat('group:', member.group_key.id)

    if isinstance(member, gcp.storage.Bucket):
        return member.name

    if isinstance(member, str):
        if member.endswith('.iam.gserviceaccount.com') and not member.startswith(
            'serviceAccount:',
        ):
            return f'serviceAccount:{member}'

        # Handle principals that are users and not service accounts
        # These need to be prefixed with `user:`
        # The check for not containing `:` is to ensure we don't add the user prefix
        # if there is another member type specified like `domain:` or `serviceAccount:`
        # The check for @ is to ensure we only add this for users, which will be an email
        if ':' not in member and '@' in member:
            return f'user:{member}'

        return member

    raise NotImplementedError(f'Invalid member type {type(member)}')


def get_preferred_group_membership_key(member) -> str | pulumi.Output[str]:
    if isinstance(member, pulumi.Output):
        return pulumi.Output.apply(
            member,
            get_preferred_group_membership_key,
        )

    if hasattr(member, 'is_group') and hasattr(member, 'group'):
        # cheeky catch for internal group
        return get_preferred_group_membership_key(member.group)
    if isinstance(member, gcp.cloudidentity.Group):
        return member.group_key.id
    if isinstance(member, gcp.serviceaccount.Account):
        return member.email
    if isinstance(member, str):
        return member

    raise NotImplementedError(
        f'Invalid preferred GroupMembership type {type(member)}',
    )


class GcpInfrastructure(CloudInfraBase):
    @staticmethod
    def name() -> CloudName:
        return 'gcp'

    def __init__(
        self,
        config: CPGInfrastructureConfig,
        context: InfraContext,
    ) -> None:
        assert config.gcp
        super().__init__(config=config, context=context)
        self.region = config.gcp.region
        if context and context.gcp_region:
            self.region = context.gcp_region

    @cached_property
    def organization(self):
        return gcp.organizations.get_organization(domain=self.config.domain)

    def get_project(self):
        return self.create_project(
            resource_key='project',
            name=self.context.gcp_project_id or self.context.name_prefix,
        )

    def get_project_id(self):
        return self.project.project_id

    def finalise(self):
        # Make sure this API is initialised somewhere
        _ = self._svc_serviceusage

    @staticmethod
    def member_id(member) -> str | pulumi.Output[str]:
        if isinstance(member, gcp.serviceaccount.Account):
            return member.email

        if isinstance(member, gcp.cloudidentity.Group):
            return member.group_key.id

        if isinstance(member, str):
            return member

        if isinstance(member, pulumi.Output):
            return member

        raise NotImplementedError(f'Invalid member type {type(member)}')

    # region SERVICES
    @cached_property
    def _svc_cloudresourcemanager(self):
        return gcp.projects.Service(
            self.get_pulumi_name('cloudresourcemanager-service'),
            service='cloudresourcemanager.googleapis.com',
            disable_on_destroy=False,
            project=self.project_id,
        )

    @cached_property
    def _svc_cloudidentity(self):
        return gcp.projects.Service(
            self.get_pulumi_name('cloudidentity-service'),
            service='cloudidentity.googleapis.com',
            disable_on_destroy=False,
            opts=pulumi.resource.ResourceOptions(
                depends_on=[self._svc_cloudresourcemanager],
            ),
            project=self.project_id,
        )

    @cached_property
    def _svc_serviceusage(self):
        return gcp.projects.Service(
            self.get_pulumi_name('serviceusage-service'),
            service='serviceusage.googleapis.com',
            disable_on_destroy=False,
            project=self.project_id,
        )

    @cached_property
    def _svc_secretmanager(self):
        return gcp.projects.Service(
            self.get_pulumi_name('secretmanager-service'),
            service='secretmanager.googleapis.com',
            disable_on_destroy=False,
            opts=pulumi.resource.ResourceOptions(
                depends_on=[self._svc_cloudresourcemanager],
            ),
            project=self.project_id,
        )

    @cached_property
    def _svc_dataproc(self):
        return gcp.projects.Service(
            self.get_pulumi_name('dataproc-service'),
            service='dataproc.googleapis.com',
            disable_on_destroy=False,
            opts=pulumi.resource.ResourceOptions(
                depends_on=[self._svc_cloudresourcemanager],
            ),
            project=self.project_id,
        )

    @cached_property
    def _svc_batchapi(self):
        return gcp.projects.Service(
            self.get_pulumi_name('batch-service'),
            service='batch.googleapis.com',
            disable_on_destroy=False,
            project=self.project_id,
            opts=pulumi.resource.ResourceOptions(depends_on=[self._svc_serviceusage]),
        )

    @cached_property
    def _svc_logging(self):
        return gcp.projects.Service(
            self.get_pulumi_name('logging-service'),
            service='logging.googleapis.com',
            disable_on_destroy=False,
            project=self.project_id,
            opts=pulumi.resource.ResourceOptions(depends_on=[self._svc_serviceusage]),
        )

    @cached_property
    def _svc_cloudbilling(self):
        return gcp.projects.Service(
            self.get_pulumi_name('cloudbilling-service'),
            service='cloudbilling.googleapis.com',
            disable_on_destroy=False,
            project=self.project_id,
            opts=pulumi.resource.ResourceOptions(
                depends_on=[self._svc_cloudresourcemanager],
            ),
        )

    @cached_property
    def _svc_cloudbillingbudgets(self):
        return gcp.projects.Service(
            self.get_pulumi_name('cloudbillingbudgets-service'),
            service='billingbudgets.googleapis.com',
            disable_on_destroy=False,
            project=self.project_id,
            opts=pulumi.resource.ResourceOptions(depends_on=[self._svc_cloudbilling]),
        )

    @cached_property
    def _svc_cloudquotas(self):
        return gcp.projects.Service(
            self.get_pulumi_name('cloudquotas-service'),
            service='cloudquotas.googleapis.com',
            disable_on_destroy=False,
            project=self.project_id,
            opts=pulumi.resource.ResourceOptions(
                depends_on=[self._svc_serviceusage],
            ),
        )

    @cached_property
    def _svc_iam(self):
        return gcp.projects.Service(
            self.get_pulumi_name('iam-service'),
            service='iam.googleapis.com',
            disable_on_destroy=False,
            project=self.project_id,
            opts=pulumi.resource.ResourceOptions(
                depends_on=[self._svc_cloudresourcemanager],
            ),
        )

    @cached_property
    def _svc_pam(self):
        return gcp.projects.Service(
            self.get_pulumi_name('privilegedaccessmanager-service'),
            service='privilegedaccessmanager.googleapis.com',
            disable_on_destroy=False,
            project=self.project_id,
            opts=pulumi.resource.ResourceOptions(
                depends_on=[self._svc_cloudresourcemanager],
            ),
        )

    @cached_property
    def _pam_service_agent_binding(self):
        """
        Grant the PAM Service Agent role to the PAM service agent.

        This is required to enable PAM on the project. The service agent is at
        the organization level and follows the format:
        service-org-{ORG_ID}@gcp-sa-pam.iam.gserviceaccount.com

        See: https://cloud.google.com/iam/docs/pam-permissions-and-setup
        """
        return gcp.projects.IAMMember(
            self.get_pulumi_name('pam-service-agent-binding'),
            project=self.project_id,
            role='roles/privilegedaccessmanager.serviceAgent',
            member=f'serviceAccount:service-org-{self.organization.org_id}@gcp-sa-pam.iam.gserviceaccount.com',
            opts=pulumi.resource.ResourceOptions(
                depends_on=[self._svc_pam],
            ),
        )

    # endregion SERVICES

    def create_project(self, resource_key, name):
        opts = None
        if 'shared' in resource_key:
            # temporary manual rename for shared projects
            opts = pulumi.ResourceOptions(
                aliases=[
                    pulumi.Alias(
                        name=f'gcp-{self.context.gcp_project_id}-shared-project',
                    ),
                ],
            )

        return gcp.organizations.Project(
            self.get_pulumi_name(resource_key),
            org_id=self.organization.org_id,
            project_id=name,
            name=name,
            billing_account=self.config.billing.gcp.account_id,
            opts=opts,
            # deleting projects is pretty tedious, so let's just NOT do that.
            # A deletion policy of `ABANDON` means that the project will not be deleted in GCP if
            # the pulumi resource is deleted. It is equivalent to the deprecated `skip_delete=True`
            deletion_policy='ABANDON',
        )

    def create_budget(self, resource_key: str, *, project, budget: int, budget_filter):
        kwargs = {}
        if self.config.gcp.budget_notification_pubsub:
            kwargs['threshold_rules'] = [
                gcp.billing.BudgetThresholdRuleArgs(threshold_percent=threshold)
                for threshold in self.config.budget_notification_thresholds
            ]
            kwargs['all_updates_rule'] = gcp.billing.BudgetAllUpdatesRuleArgs(
                pubsub_topic=self.config.gcp.budget_notification_pubsub,
                schema_version='1.0',
            )

        gcp.billing.Budget(
            self.get_pulumi_name(resource_key),
            amount=gcp.billing.BudgetAmountArgs(
                specified_amount=gcp.billing.BudgetAmountSpecifiedAmountArgs(
                    units=str(budget),
                    currency_code=self.config.budget_currency,
                    nanos=0,
                ),
            ),
            billing_account=self.config.billing.gcp.account_id,
            display_name=(project or self.project).name,
            budget_filter=budget_filter,
            opts=pulumi.resource.ResourceOptions(
                depends_on=[self._svc_cloudbillingbudgets],
            ),
            **kwargs,
        )

    def create_fixed_budget(
        self,
        resource_key: str,
        *,
        project,
        budget: int,
        start_date: date = date(2022, 1, 1),
    ):
        project = project or self.project
        return self.create_budget(
            resource_key=self.get_pulumi_name(resource_key),
            budget=budget,
            budget_filter=gcp.billing.BudgetBudgetFilterArgs(
                projects=[pulumi.Output.concat('projects/', project.number)],
                # this budget applies for all time and doesn't reset
                custom_period=gcp.billing.BudgetBudgetFilterCustomPeriodArgs(
                    # arbitrary start date before all shared projects
                    start_date=gcp.billing.BudgetBudgetFilterCustomPeriodStartDateArgs(
                        year=start_date.year,
                        month=start_date.month,
                        day=start_date.day,
                    ),
                ),
            ),
            project=project,
        )

    def create_monthly_budget(self, resource_key: str, *, budget, project=None):
        project = project or self.project
        return self.create_budget(
            resource_key=self.get_pulumi_name(resource_key),
            budget=budget,
            budget_filter=gcp.billing.BudgetBudgetFilterArgs(
                projects=[pulumi.Output.concat('projects/', project.number)],
                calendar_period='MONTH',
                credit_types_treatment='INCLUDE_ALL_CREDITS',
            ),
            project=project,
        )

    def bucket_rule_undelete(self, days=UNDELETE_PERIOD_IN_DAYS) -> Any:
        return gcp.storage.BucketLifecycleRuleArgs(
            action=gcp.storage.BucketLifecycleRuleActionArgs(type='Delete'),
            condition=gcp.storage.BucketLifecycleRuleConditionArgs(
                days_since_noncurrent_time=days,
                with_state='ARCHIVED',
            ),
        )

    def bucket_rule_archive(self, days=ARCHIVE_PERIOD_IN_DAYS) -> Any:
        return gcp.storage.BucketLifecycleRuleArgs(
            action=gcp.storage.BucketLifecycleRuleActionArgs(
                type='SetStorageClass',
                storage_class='ARCHIVE',
            ),
            condition=gcp.storage.BucketLifecycleRuleConditionArgs(age=days),
        )

    def bucket_rule_temporary(
        self,
        days: int = TMP_BUCKET_PERIOD_IN_DAYS,
        matches_prefixes: list[str] | None = None,
    ) -> Any:
        return gcp.storage.BucketLifecycleRuleArgs(
            action=gcp.storage.BucketLifecycleRuleActionArgs(type='Delete'),
            condition=gcp.storage.BucketLifecycleRuleConditionArgs(
                age=days, matches_prefixes=matches_prefixes
            ),
        )

    def bucket_rule_abort_incomplete_multipart_upload(
        self,
        days=BUCKET_DELETE_INCOMPLETE_UPLOAD_PERIOD_IN_DAYS,
    ):
        """
        Lifecycle rule that deletes incomplete multipart uploads after n days
        """
        return gcp.storage.BucketLifecycleRuleArgs(
            action=gcp.storage.BucketLifecycleRuleActionArgs(
                type='AbortIncompleteMultipartUpload',
            ),
            condition=gcp.storage.BucketLifecycleRuleConditionArgs(age=days),
        )

    @classmethod
    def storage_url_regex(cls):
        return r'^gs:\/\/'

    def bucket_output_path(self, bucket: gcp.storage.Bucket):
        return pulumi.Output.concat('gs://', bucket.name)

    def create_bucket(
        self,
        name: str,
        lifecycle_rules: list,
        unique=False,
        requester_pays=False,
        versioning: bool = True,
        autoclass: bool = False,
        project: str | None = None,
        soft_delete_protection: bool = True,
    ) -> Any:
        unique_bucket_name = name
        if not unique:
            unique_bucket_name = f'{self.config.gcp.dataset_storage_prefix}{self.context.name_prefix or self.context.gcp_project_id}-{name}'

        def autoclass_args():
            # Only set the parameter if required, to avoid superflous changes to existing buckets.
            return gcp.storage.BucketAutoclassArgs(enabled=True) if autoclass else None

        def soft_delete_policy_args():
            # If enabled, use None to let GCP use the default policy
            if soft_delete_protection:
                return None

            # If soft delete protection is disabled, set retention to 0 to disable it
            return gcp.storage.BucketSoftDeletePolicyArgs(retention_duration_seconds=0)

        return gcp.storage.Bucket(
            self.get_pulumi_name(name + '-bucket'),
            name=unique_bucket_name,
            location=self.region,
            uniform_bucket_level_access=True,
            versioning=gcp.storage.BucketVersioningArgs(enabled=versioning),
            autoclass=autoclass_args(),
            soft_delete_policy=soft_delete_policy_args(),
            labels={'bucket': unique_bucket_name},
            # duplicate the array to avoid adding the lifecycle rule to an existing list
            lifecycle_rules=[
                *lifecycle_rules,
                self.bucket_rule_abort_incomplete_multipart_upload(),
            ],
            requester_pays=requester_pays,
            project=project or self.project_id,
        )

    def get_group_key(self, group) -> str | pulumi.Output[str]:
        if isinstance(group, gcp.serviceaccount.Account | gcp.storage.Bucket):
            raise ValueError(f'Incorrect type for group key: {type(group)}')

        if isinstance(group, gcp.cloudidentity.Group):
            return group.id
            # return pulumi.Output.concat('group:', group.group_key.id)

        if isinstance(group, str):
            assert self.config.gcp
            if group.endswith(
                '@' + self.config.gcp.groups_domain,
            ) and not group.startswith('group:'):
                return f'group:{group}'

            return group

        if isinstance(group, pulumi.Output):
            return group

        raise NotImplementedError(f'Not valid for type {type(group)}')

    def get_secret_key(self, secret):
        if isinstance(secret, gcp.secretmanager.Secret):
            return secret.id

        if isinstance(secret, str):
            return secret

        raise NotImplementedError(f'Not valid for type {type(secret)}')

    # This method returns a list so that changes to roles can be made in a safe way by
    # adding a new role without deleting the old one. The resource key is defined
    # explicitly so that resources can maintain the same resource key no matter where
    # they appear in the list.
    def bucket_membership_to_role_list(
        self,
        membership: BucketMembership,
        resource_key: str,
    ):
        if membership == BucketMembership.MUTATE:
            return [
                # This role allows mutation of bucket objects but not deletion of the
                # bucket itself
                BucketMembershipRole(
                    f'{self.organization.id}/roles/StorageObjectAndBucketMutator',
                    f'{resource_key}-no-bucket-deletion',
                ),
            ]
        if membership == BucketMembership.APPEND:
            return [
                BucketMembershipRole(
                    f'{self.organization.id}/roles/StorageViewerAndCreator',
                    resource_key,
                ),
            ]
        if membership == BucketMembership.READ:
            return [
                BucketMembershipRole(
                    f'{self.organization.id}/roles/StorageObjectAndBucketViewer',
                    resource_key,
                ),
            ]
        if membership == BucketMembership.LIST:
            return [
                BucketMembershipRole(
                    f'{self.organization.id}/roles/StorageLister',
                    resource_key,
                ),
            ]

        raise ValueError(f'Unrecognised bucket membership type {membership}')

    def add_member_to_bucket(
        self,
        resource_key: str,
        bucket,
        member,
        membership: BucketMembership,
    ) -> Any:
        role_list = self.bucket_membership_to_role_list(membership, resource_key)

        for role_item in role_list:
            gcp.storage.BucketIAMMember(
                self.get_pulumi_name(role_item.resource_key),
                bucket=get_member_key(bucket),
                member=get_member_key(member),
                role=role_item.role,
                opts=pulumi.resource.ResourceOptions(
                    depends_on=[self._svc_cloudidentity],
                ),
            )

    def create_temporary_bucket_access(
        self,
        resource_key: str,
        bucket,
        access_type: 'TemporaryBucketAccessType',
        principals: list[str] | pulumi.Output[list[str]],
        max_duration: str = '604800s',
    ) -> Any:
        """
        Create a temporary/just-in-time access entitlement for a bucket.

        On GCP, this is implemented using Privileged Access Manager (PAM).
        This allows specified principals to request time-limited access
        to a bucket.

        Args:
            resource_key: Unique Pulumi resource key
            bucket: The bucket to grant temporary access to
            access_type: Type of access (READ or WRITE)
            principals: List of principals eligible to request access
            max_duration: Maximum grant duration (default 7 days = 604800s)

        Returns:
            PAM Entitlement resource
        """
        # Get bucket name
        bucket_name = get_member_key(bucket)

        # Determine role based on access type
        if access_type == TemporaryBucketAccessType.READ:
            role = 'roles/storage.objectViewer'
        elif access_type == TemporaryBucketAccessType.WRITE:
            role = 'roles/storage.objectAdmin'
        else:
            raise ValueError(f'Unsupported access type: {access_type}')

        # Create entitlement ID from dataset and access type
        entitlement_id = f'pam-{self.context.name_prefix or self.context.gcp_project_id}-{access_type.value}'

        # IAM condition for bucket access (both bucket-level and object-level operations)
        # Note: bucket_name could be a pulumi.Output, so we handle both cases
        if isinstance(bucket_name, pulumi.Output):
            condition_expr = bucket_name.apply(
                lambda name: (
                    f'resource.service == "storage.googleapis.com" && '
                    f'(resource.name == "projects/_/buckets/{name}" || '
                    f'resource.name.startsWith("projects/_/buckets/{name}/objects/"))'
                ),
            )
        else:
            condition_expr = (
                f'resource.service == "storage.googleapis.com" && '
                f'(resource.name == "projects/_/buckets/{bucket_name}" || '
                f'resource.name.startsWith("projects/_/buckets/{bucket_name}/objects/"))'
            )

        return gcp.privilegedaccessmanager.Entitlement(
            self.get_pulumi_name(resource_key),
            parent=pulumi.Output.concat(
                'projects/',
                self.project.number,
            ),
            entitlement_id=entitlement_id,
            max_request_duration=max_duration,
            location='global',
            # Requester justification config
            requester_justification_config=gcp.privilegedaccessmanager.EntitlementRequesterJustificationConfigArgs(
                unstructured=gcp.privilegedaccessmanager.EntitlementRequesterJustificationConfigUnstructuredArgs(),
            ),
            # Eligible users/service accounts/groups
            eligible_users=[
                gcp.privilegedaccessmanager.EntitlementEligibleUserArgs(
                    principals=(
                        principals
                        if isinstance(principals, pulumi.Output)
                        else pulumi.Output.from_input(principals)
                    ),
                ),
            ],
            # Privileged access with IAM condition
            privileged_access=gcp.privilegedaccessmanager.EntitlementPrivilegedAccessArgs(
                gcp_iam_access=gcp.privilegedaccessmanager.EntitlementPrivilegedAccessGcpIamAccessArgs(
                    resource_type='cloudresourcemanager.googleapis.com/Project',
                    resource=pulumi.Output.concat(
                        '//cloudresourcemanager.googleapis.com/projects/',
                        self.project.number,
                    ),
                    role_bindings=[
                        gcp.privilegedaccessmanager.EntitlementPrivilegedAccessGcpIamAccessRoleBindingArgs(
                            role=role,
                            condition_expression=condition_expr,
                        ),
                    ],
                ),
            ),
            # Set to None to allow auto approval
            # https://www.pulumi.com/registry/packages/gcp/api-docs/privilegedaccessmanager/entitlement/#approval_workflow_python
            approval_workflow=None,
            opts=pulumi.resource.ResourceOptions(
                depends_on=[self._svc_pam, self._pam_service_agent_binding],
                # If the entitlement needs to be replaced, delete it before creating
                # the new one otherwise you get a "Error 409: Resource already exists" error
                delete_before_replace=True,
            ),
        )

    def give_member_ability_to_list_buckets(
        self,
        resource_key: str,
        member,
        project: str | None = None,
    ):
        role_list = self.bucket_membership_to_role_list(
            BucketMembership.LIST,
            resource_key,
        )

        for role_item in role_list:
            gcp.projects.IAMMember(
                self.get_pulumi_name(role_item.resource_key),
                role=role_item.role,
                member=get_member_key(member),
                project=project or self.project_id,
                opts=pulumi.resource.ResourceOptions(
                    depends_on=[self._svc_cloudidentity],
                ),
            )

    def create_machine_account(
        self,
        name: str,
        project: str | None = None,
        *,
        resource_key: str | None = None,
    ) -> Any:
        if project and isinstance(project, gcp.organizations.Project):
            project = project.project_id

        return gcp.serviceaccount.Account(
            self.get_pulumi_name(resource_key or f'service-account-{name}'),
            account_id=name,
            create_ignore_already_exists=True,
            # display_name=name,
            opts=pulumi.resource.ResourceOptions(depends_on=[self._svc_iam]),
            project=project or self.project.project_id,
        )

    # pylint: disable=unused-argument
    def add_member_to_machine_account_role(
        self,
        resource_key: str,
        machine_account,
        member,
        role: MachineAccountRole,
        project=None,
    ) -> Any:
        # no actioning project, as you're adding to a specific resource

        if role == MachineAccountRole.ACCESS:
            _role = 'roles/iam.serviceAccountUser'
        elif role == MachineAccountRole.ADMIN:
            _role = 'roles/iam.serviceAccountAdmin'
        elif role == MachineAccountRole.CREDENTIALS_ADMIN:
            _role = 'roles/iam.serviceAccountKeyAdmin'
        else:
            raise ValueError(f'Unsupported member type: {role}')

        gcp.serviceaccount.IAMMember(
            self.get_pulumi_name(resource_key),
            service_account_id=machine_account.name,
            role=_role,
            member=get_member_key(member),
            opts=pulumi.resource.ResourceOptions(
                depends_on=[self._svc_cloudidentity, self._svc_iam],
            ),
        )

    def get_credentials_for_machine_account(self, resource_key, account):
        return gcp.serviceaccount.Key(
            self.get_pulumi_name(resource_key),
            service_account_id=account.email,
        ).private_key.apply(lambda s: base64.b64decode(s).decode('utf-8'))

    def create_group(
        self,
        name: str,
        *,
        description: str | None = None,
        # Keys/values are validated by the config parsing against
        # GoogleGroupSettingsDict; kept as a generic Mapping here to match the
        # base abstraction types
        group_settings: dict[str, str] | None = None,
    ) -> Any:
        mail = f'{name}@{self.config.gcp.groups_domain}'

        # Dev GCP accounts don't have access to create empty groups, so on dev they are
        # created with the initial owner
        initial_group_config = (
            'EMPTY' if self.config.gcp.create_empty_groups else 'WITH_INITIAL_OWNER'
        )

        group = gcp.cloudidentity.Group(
            self.get_pulumi_name(name + '-group'),
            display_name=name,
            description=description,
            initial_group_config=initial_group_config,
            group_key=gcp.cloudidentity.GroupGroupKeyArgs(id=mail),
            labels={'cloudidentity.googleapis.com/groups.discussion_forum': ''},
            parent=f'customers/{self.config.gcp.customer_id}',
            opts=pulumi.resource.ResourceOptions(
                depends_on=[self._svc_cloudidentity],
                # Pre-existing groups may have null instead of EMPTY etc, so ignore this
                ignore_changes=['initial_group_config'],
            ),
        )

        # Every Google Group setting (allowExternalMembers, whoCanPostMessage, ...)
        # requires Workspace-admin privileges the deploying identity may lack (dev
        # deploys), so gate the whole resource rather than individual keys: skip it
        # entirely when this deploy can't set group settings.
        if self.config.gcp.can_set_group_settings:
            GoogleGroupSettings(
                self.get_pulumi_name(name + '-group-settings'),
                group_email=mail,
                settings={'allowExternalMembers': 'true', **(group_settings or {})},
                opts=pulumi.resource.ResourceOptions(depends_on=[group]),
            )
        return group

    def add_group_member(
        self,
        resource_key: str,
        group,
        member,
        unique_resource_key: bool = False,
    ) -> Any:
        if self.config.disable_group_memberships:
            return

        if not unique_resource_key:
            resource_key = self.get_pulumi_name(resource_key)

        GoogleGroupMembership(
            resource_key,
            props=GoogleGroupMembershipInputs(
                group_key=self.get_group_key(group),
                member_key=get_preferred_group_membership_key(member),
            ),
            opts=pulumi.resource.ResourceOptions(depends_on=[self._svc_cloudidentity]),
        )

    def create_secret(
        self,
        name: str,
        project: str | None = None,
        resource_key: str | None = None,
    ) -> Any:
        return gcp.secretmanager.Secret(
            resource_key or self.get_pulumi_name(name),
            secret_id=name,
            replication=gcp.secretmanager.SecretReplicationArgs(
                user_managed=gcp.secretmanager.SecretReplicationUserManagedArgs(
                    replicas=[
                        gcp.secretmanager.SecretReplicationUserManagedReplicaArgs(
                            location=self.region,
                        ),
                    ],
                ),
            ),
            opts=pulumi.resource.ResourceOptions(depends_on=[self._svc_secretmanager]),
            project=project or self.project_id,
        )

    def add_secret_member(
        self,
        resource_key: str,
        secret,
        member,
        membership: SecretMembership,
        project: str | None = None,
    ) -> Any:
        if membership == SecretMembership.ADMIN:
            role = 'roles/secretmanager.secretVersionManager'
        elif membership == SecretMembership.ACCESSOR:
            role = 'roles/secretmanager.secretAccessor'
        else:
            raise ValueError(f'Unrecognised secret membership type: {membership}')

        if isinstance(secret, gcp.secretmanager.Secret):
            secret_id = secret.id
        elif isinstance(secret, str):
            secret_id = secret
            if secret.count('/') != 3:  # noqa: PLR2004
                if isinstance(project, gcp.organizations.Project):
                    project = project.id
                secret_id = pulumi.Output.concat(
                    'projects/',
                    project or self.project_id,
                    '/secrets/',
                    secret,
                )
        else:
            raise ValueError(f'Unexpected secret type: {secret} ({type(secret)})')

        gcp.secretmanager.SecretIamMember(
            self.get_pulumi_name(resource_key),
            project=project or self.project_id,
            secret_id=secret_id,
            role=role,
            member=get_member_key(member),
        )

    def add_secret_version(
        self,
        resource_key: str,
        secret: Any,
        contents: Any,
    ):
        return gcp.secretmanager.SecretVersion(
            self.get_pulumi_name(resource_key),
            secret=secret.id,
            secret_data=contents,
        )

    # region CONTAINER REGISTRY

    def create_container_registry(
        self,
        name: str,
        cleanup_policies: list[gcp.artifactregistry.RepositoryCleanupPolicyArgs]
        | None = None,
        cleanup_policy_dry_run: bool | None = None,
    ):
        return gcp.artifactregistry.Repository(
            self.get_pulumi_name('artifact-registry-' + name),
            repository_id=name,
            project=self.project_id,
            format='DOCKER',
            location=self.region,
            cleanup_policies=cleanup_policies,
            cleanup_policy_dry_run=cleanup_policy_dry_run,
        )

    def add_member_to_container_registry(
        self,
        resource_key: str,
        registry,
        member,
        membership,
        project=None,
    ) -> Any:
        if membership == ContainerRegistryMembership.READER:
            role = 'roles/artifactregistry.reader'
        elif membership == ContainerRegistryMembership.WRITER:
            role = 'roles/artifactregistry.writer'
        else:
            raise ValueError(f'Unrecognised group membership type: {membership}')

        gcp.artifactregistry.RepositoryIamMember(
            self.get_pulumi_name(resource_key),
            project=project or self.project_id,
            location=self.region,
            repository=registry,
            role=role,
            member=get_member_key(member),
        )

    # endregion CONTAINER REGISTRY

    # region GCP SPECIFIC

    def create_workload_identity_pool(
        self,
        pool_id: str,
        display_name: str,
        description: str,
    ) -> gcp.iam.WorkloadIdentityPool:
        return gcp.iam.WorkloadIdentityPool(
            pool_id,
            workload_identity_pool_id=pool_id,
            display_name=display_name,
            description=description,
            project=self.project_id,
            opts=pulumi.resource.ResourceOptions(depends_on=[self._svc_iam]),
        )

    def enable_logging_api(self) -> gcp.projects.Service:
        return self._svc_logging

    def add_batch_agent_reporter_role(self, resource_key: str, account):
        gcp.projects.IAMMember(
            self.get_pulumi_name(resource_key),
            role='roles/batch.agentReporter',
            member=get_member_key(account),
            project=self.project_id,
            opts=pulumi.resource.ResourceOptions(depends_on=[self._svc_batchapi]),
        )

    def add_batch_jobs_editor_role(self, resource_key: str, account):
        gcp.projects.IAMMember(
            self.get_pulumi_name(resource_key),
            role='roles/batch.jobsEditor',
            member=get_member_key(account),
            project=self.project_id,
            opts=pulumi.resource.ResourceOptions(depends_on=[self._svc_batchapi]),
        )

    def add_member_to_dataproc_api(self, resource_key: str, account, role: str):
        if role in ('worker', 'admin'):
            role = f'roles/dataproc.{role}'

        gcp.projects.IAMMember(
            self.get_pulumi_name(resource_key),
            role=role,
            member=get_member_key(account),
            project=self.project_id,
            opts=pulumi.resource.ResourceOptions(depends_on=[self._svc_dataproc]),
        )

    def create_quota_preference(
        self,
        resource_key: str,
        *,
        service: str,
        quota_id: str,
        preferred_value: str,
        dimensions: dict[str, str],
        contact_email: str | None = None,
    ) -> gcp.cloudquota.SQuotaPreference:
        """Create a GCP Cloud Quotas preference in this dataset's project."""
        return gcp.cloudquota.SQuotaPreference(
            self.get_pulumi_name(resource_key),
            parent=pulumi.Output.concat('projects/', self.project_id),
            service=service,
            quota_id=quota_id,
            dimensions=dimensions,
            contact_email=contact_email,
            quota_config=gcp.cloudquota.SQuotaPreferenceQuotaConfigArgs(
                preferred_value=preferred_value,
            ),
            opts=pulumi.resource.ResourceOptions(depends_on=[self._svc_cloudquotas]),
        )

    def create_dataproc_autoscaling_policy(
        self,
        resource_key: str,
        spec: DataprocAutoscalingPolicySpec,
    ) -> gcp.dataproc.AutoscalingPolicy:
        """Create a Dataproc autoscaling policy in this dataset's project."""
        return gcp.dataproc.AutoscalingPolicy(
            self.get_pulumi_name(resource_key),
            policy_id=spec.id,
            project=self.project_id,
            location=self.region,
            basic_algorithm=gcp.dataproc.AutoscalingPolicyBasicAlgorithmArgs(
                cooldown_period=spec.cooldown_period,
                yarn_config=gcp.dataproc.AutoscalingPolicyBasicAlgorithmYarnConfigArgs(
                    graceful_decommission_timeout=spec.graceful_decommission_timeout,
                    scale_up_factor=spec.scale_up_factor,
                    scale_down_factor=spec.scale_down_factor,
                ),
            ),
            worker_config=gcp.dataproc.AutoscalingPolicyWorkerConfigArgs(
                min_instances=spec.primary_min_instances,
                max_instances=spec.primary_max_instances,
                weight=spec.primary_weight,
            ),
            secondary_worker_config=gcp.dataproc.AutoscalingPolicySecondaryWorkerConfigArgs(
                min_instances=spec.secondary_min_instances,
                max_instances=spec.secondary_max_instances,
                weight=spec.secondary_weight,
            ),
            opts=pulumi.resource.ResourceOptions(depends_on=[self._svc_dataproc]),
        )

    def add_cloudrun_invoker(
        self,
        resource_key: str,
        *,
        service: str,
        project: str,
        member,
    ):
        gcp.cloudrun.IamMember(
            self.get_pulumi_name(resource_key),
            location=self.region,
            project=project or self.project_id,
            service=service,
            role='roles/run.invoker',
            member=get_member_key(member),
        )

    def add_project_role(
        self,
        resource_key: str,
        *,
        member: Any,
        role: str,
        project: str | None = None,
    ):
        gcp.projects.IAMMember(
            self.get_pulumi_name(resource_key),
            project=project or self.project_id,
            role=role,
            member=get_member_key(member),
        )

    def add_blob_to_bucket(self, resource_name, bucket, output_name, contents):
        return gcp.storage.BucketObject(
            # Don't uniquify resource_name here, because often
            # it's called outside the scope of a specific infra
            resource_name,
            bucket=bucket,
            name=output_name,
            content=contents,
        )

    # endregion GCP SPECIFIC
