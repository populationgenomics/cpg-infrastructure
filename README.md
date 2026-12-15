# CPG Infrastructure

The CPG manages its cloud infrastructure through Pulumi on GCP. A thin cloud abstraction sits between our `driver.py` and the concrete GCP implementation so a dry-run backend can be substituted for planning and tests. We manage all infrastructure for all datasets in one stack.

This repository contains all the driving code to build our pulumi stack, but none of the actual configuration. In your own environment, once you have a `CPGInfrastructureConfig` and each dataset's `CPGDatasetConfig`, you can instantiate a `CPGInfrastructure` object and call `main` within a pulumi context:

```python
# inside a pulumi context
config = CPGInfrastructureConfig.model_validate(...)
datasets = [CPGDatasetConfig.model_validate(...) for d in _datasets]
infra = CPGInfrastructure(config, datasets)
infra.main()
```

This creates pulumi resources, which pulumi could then create.

## Overview

There are 3 levels to our infrastructure which is represented by the 3 driver classes below:

- CPG wide infrastructure
- Dataset infrastructure (regardless of cloud)
- Cloud-specific dataset infrastructure

Noting that we often refer to a `common` dataset, which is where we place most CPG-wide infrastructure - and by default, all datasets have access to resources within this _common_ dataset.

### Configuration

The core of configuration is the `CPGInfrastructureConfig` and `CPGDatasetConfig`. These validate on construction, so you'll know if you have a valid config before running any more code.

The `CPGInfrastructureConfig` provides config information about the whole infrastructure. This still contains references to resources that were created manually - and is structured into sections. See the `CPGInfrastructureConfig` class for more information (it's fairly well documented).

The `CPGDatasetConfig` contains configuration information for each datasets to deploy. Note you MUST supply a config for the `common` dataset.

### Driver

Driver classes:

- `CPGInfrastructure`: CPG wide infrastructure
- `CPGDatasetInfrastructure`: Dataset infrastructure (regardless of cloud)
- `CPGDatasetCloudInfrastructure`: Cloud-specific dataset infrastructure

For the most part, each tangible resource (bucket, artifact registry, secret) is a cached property so that we can use it multiple times without creating multiple copies AND has the benefit that if the property isn't accessed, the resource isn't created. Another benefit is we don't have to fully initialise a dataset before other drivers can use it.

```python
@cached_property
def main_bucket(self):
    return self.infra.create_bucket(
        'main',
        lifecycle_rules=[self.infra.bucket_rule_undelete()],
        autoclass=self.dataset_config.autoclass,
    )
```

When the `CPGInfrastructure` creates each `CPGDatasetInfrastructure` which creates each `CPGDatasetCloudInfrastructure`, it passes a reference to itself, so that a dataset could access org-wide resources.

### Group memberships

We manage groups and memberships related to datasets in Pulumi. This allows us to have:

- transparency with who is in a group,
- a record of changes through GitHub,
- a clear, managed by GitHub approval chain
- fewer permissions for people who can action this
- ability to completely resolve nested groups at pulumi run time.

There are 4 places where group memberships are stored:

- In the Google groups themselves, we DON'T expand nested group members
- Cached in a blob in a _members cache_ location. This bucket is created in the `CPGInfrastructure` driver, and exported into an infra config, and a pulumi export.
- Provided to metamist as it uses its own [inbuilt groups](https://github.com/populationgenomics/metamist/pull/568) to manage permissions.
- Provided to Hail batch as it uses its own billing projects to manage access.

Note, in our implementation, we create _placeholder groups_ through the majority of the code, and at the end, we call `CPGInfrastructure.finalize_groups` to create outputs to the aforementioned 4 places.

### Abstraction

We keep a cloud abstraction (`CloudInfraBase`) so the driver can target either the concrete GCP implementation (`GcpInfrastructure`) or a dry-run backend (`DryRunInfra`) used for planning and tests. There may be concepts in the abstraction that predate the GCP-only stance and no longer earn their keep.

### Plugins

There is sometimes behaviour that we want to make optional, or not declare it in this reposistory. For that use case, we have `CpgInfrastructurePlugin`, which are exposed through [Python entrypoints](https://amir.rachum.com/python-entry-points/) using the key `"cpginfra.plugins"`.

Currently the [`BillingAggregator`](cpg_infra/billing_aggregator/), and [`MetamistInfra`](https://github.com/populationgenomics/metamist/tree/dev/metamist_infrastructure) are the two plugins used in our deploy.

### Internal datasets

This concept was designed to make it easier to have developers added to _internal_ Hail Batch projects and dataproc logs to facilitate debugging.

To do this:

- a user config must have `can_access_internal_dataset_logs = True`, and
- the dataset config must have `is_internal_dataset = True`.

### Themis

[Themis](https://github.com/populationgenomics/themis) is CPG's rare disease curation platform. In Themis, a Project is one dataset. A person on a Project is a manager, a curator, or both. `CPGInfrastructureConfig.themis` configures each Themis environment, for example `dev` or `prod`.

For each environment, the deploy:

- makes the ACL (access control list), which lists the managers and curators of each Project,
- creates the Secret Manager secret `acl` in the environment's `project`, and writes the ACL to it as a new version,
- gives `auth_service_account` read access to the secret,
- gives `sandbox_service_account` and `web_service_account` read access to the bucket of each dataset in the ACL, in the environment's `namespace`, and
- gives `sample_metadata_service_account` read access to the metamist project of each dataset in the ACL, in the environment's `namespace`.

A dataset is a Project when two conditions are true:

- The dataset is in the environment's `allowed_datasets`.
- Its `themis-manager` or `themis-curator` list has at least one user.

The ACL contains the `gcp.id` of each user, in lowercase:

```json
{"format": 1, "projects": {"validation": {"managers": ["<email>", ...], "curators": ["<email>", ...]}}}
```

The auth, sandbox, web and sample metadata service accounts must exist before you add an environment, because the deploy gives them access.

#### Data access

The sandbox worker runs code that a model writes, so the deploy gives `sandbox_service_account` no metamist access. The sample metadata service makes all metamist queries.

The web service reads files from the bucket to show them in the browser, for example the alignment files of a family.

```mermaid
flowchart LR
    subgraph themis["Themis environment"]
        web["Web service<br/>web_service_account"]
        worker["Sandbox worker<br/>sandbox_service_account"]
        service["Sample metadata service<br/>sample_metadata_service_account"]
    end
    subgraph dataset["Dataset, in the environment's namespace"]
        bucket[("Bucket<br/>cpg-#lt;dataset#gt;-#lt;namespace#gt;")]
        metamist[("Metamist project<br/>#lt;dataset#gt; or #lt;dataset#gt;-test")]
    end
    web -- "reads files" --> bucket
    worker -- "asks which files to read" --> service
    worker -- "reads files" --> bucket
    service -- "queries" --> metamist
```

#### Namespace

A dataset has a `main` namespace, and it can also have a `test` namespace (see [Dataset infrastructure](#dataset-infrastructure)). The `namespace` setting selects the namespace that Themis reads. In this namespace, the sandbox and web service accounts read one bucket for each dataset. The sample metadata service account reads one metamist project for each dataset. For the dataset `validation`, these are:

| `namespace` | Bucket | Metamist project |
| ----------- | ------ | ---------------- |
| `main` | `cpg-validation-main` | `validation` |
| `test` | `cpg-validation-test` | `validation-test` |

The ACL is the same for each namespace.

A test namespace can contain data from real participants. Thus the `test` namespace does not keep participant data out of an environment. Only `allowed_datasets` does that.

## Infrastructure

### Dataset infrastructure

> See [Reproducible analyses](https://github.com/populationgenomics/team-docs/blob/main/reproducible_analyses.md) and [Storage policies](https://github.com/populationgenomics/team-docs/tree/main/storage_policies) for more information.

Each dataset consists of a number of resources - some resources like buckets, and machine accounts are grouped into the different namespaces:

- main
- test (optional)

Members have different roles within a dataset, those roles include:

- data-manager
  - Write access to metadata
  - Read access to main-upload
  - Read access to main
  - \+ analysis
- analysis:
  - Trigger the analysis-runner
- List contents to main buckets
  - \+ metadata
- metadata:
  - Gives you read-access to metadata
  - \+ web
- web:
  - Access to view main-web bucket through web server
- upload:
  - Upload data into upload buckets as specified in the `datasets/$DATASET/upload.yaml` file.
- external-repository-reader
  - Read access to data in main. This is distinct from the `data-manager` role as it only grants read access to main and no additional access to any other buckets or services.
  - Developed to support Terra Data Repository service account access to self-hosted production data in CPG buckets. Do not assign this role to a human user.
- themis-manager, themis-curator
  - The manager and curator roles on the dataset's Project in Themis (see [Themis](#themis)). These lists do not create a group, and they give no access outside Themis.

## Setup

In our production environment, we have a:

- `config-infrastructure.yaml`: CPG InfrastructureConfig
- `config-datasets.yaml`: A dictionary of `dataset: <config-options>`
- `datasets/$DATASET/members.yaml`: A dictionary of group name to members
- `datasets/$DATASET/budgets.yaml`: A dictionary of the `CPGDatasetConfig.budgets` option
- `datasets/$DATASET/upload.yaml`: A dictionary of the `CPGDatasetConfig.upload_config` option

And some code that takes this format, and transforms this into the required classes. We structure it this way, to allow for easier code-reviews and CODEOWNERS.

### CPG setup

You can't deploy (`up`) the stack locally, as you won't have permissions. But you will be able to `preview`.

```shell
# install pulumi
brew install pulumi

# use our GCS bucket for state
pulumi login gs://cpg-pulumi-state/

# inside the cpg-infrastructure directory
# requires uv (https://docs.astral.sh/uv/), creates and populates .venv
uv sync

# our pulumi stack is fairly large, so we'll run in a non-interactive view
PULUMI_EXPERIMENTAL=true PULUMI_SKIP_CHECKPOINTS=true pulumi preview \
  --non-interactive --diff -p 20

```

## Third party setup

## Context

Date: August, 2022 (updated 2026)

The abstraction on top of Pulumi was originally introduced so infrastructure could be described once and spun up on more than one cloud. As of 2026 only GCP is targeted; the abstraction is retained so the dry-run backend stays pluggable.

Structure:

- It all belongs in `cpg_infra`
- The `config.py` defines a dataset configuration
- The `abstraction/` folder:
  - `base.py` declares an interface for a cloud abstraction
  - `gcp.py` - GCP implementation
- The `driver.py` turns this configuration in a pulumi state by calling methods on a `infra`.

To develop, you can run the driver file directly, which given a config TOML, will print infrastructure to the console.

### Motivations

This abstraction is still trying to address a number of difficult problems:

- How do you keep the cloud API surface hidden behind a stable per-cloud
  interface (`CloudInfraBase`) so datasets don't reach into provider SDKs
  directly? Historically we ran GCP + Azure through the same abstraction;
  Azure has since been retired but the seam is preserved so a future
  backend can be added without rewriting driver
  code.
- Can we modularise our deployment for each dataset a bit more?

Still to solve problems:

- How do you elegantly _import_ resources to use, for example notebooks / cromwell
