# sync-glue-uc: bi-directional AWS Glue ⇄ Unity Catalog metadata sync

Keeps the AWS Glue Data Catalog and Databricks Unity Catalog in step during a migration, so producers and consumers
can move from Glue to Unity Catalog independently and at their own pace. Data stays where it is in S3; only metadata
is synced.

| Direction | Trigger | What runs |
|---|---|---|
| Glue → UC | Glue API calls, near real time (CloudTrail → EventBridge) | `handle-glue-catalog-change` Lambda → SQS → `glue-uc-execute-databricks-query` Lambda → SQL on a Databricks SQL warehouse |
| Glue → UC (bulk) | On demand | `initial_sync` job: registers everything already in Glue |
| UC → Glue | Continuous job | `uc_to_glue_sync` job → SQS → `uc-glue-columns` Lambda (schema changes) / executor (new tables) |
| UC → Glue partitions | Continuous job | `partition_tracker` job (partitioned non-Delta external tables) |

All components share one name-mapping configuration (`src/common/uc_glue_sync_common`), so both directions always
agree on how Glue databases map to Unity Catalog catalogs and schemas. Changes made by the sync itself are never
echoed back.

## What you get

- **Config-driven naming**: default catalog, prefix routing (optionally stripping the prefix), suffix stripping,
  per-database overrides and exclusions, all in one JSON document. See [CONFIGURATION.md](CONFIGURATION.md).
- **Tables, views and partitions**: Delta, Parquet, legacy Hive-serde Parquet (partitioned), hyphenated names, and
  views (SQL rewritten to the new names).
- **No DBFS**: tables are registered at their own S3 locations through Unity Catalog external locations, state lives
  in Unity Catalog tables, and every Databricks job runs on serverless. Works on workspaces with legacy DBFS disabled.
- **Least privilege**: OAuth machine-to-machine service principal, scoped IAM, optional per-role Lake Formation
  grants, and a Unity Catalog service credential instead of instance profiles for the jobs.
- **Operations**: partial-batch retries with backoff, permanent failures logged and acknowledged, dead-letter queues,
  optional FIFO ordering per table, and self-healing when a table was missed.

## Quick start

1. Read [CONFIGURATION.md](CONFIGURATION.md) and fill in your values: the mapping rules, `terraform/terraform.tfvars`
   (start from `terraform.tfvars.example`) and the bundle variables.
2. Create the operational tables from `sql/ddl.sql`.
3. `PIP="python3 -m pip" scripts/build_lambdas.sh`
4. `cd terraform && terraform init && terraform apply`
5. Create a Unity Catalog **service credential** for the `uc_service_credential_role_arn` output, then re-apply with its
   external ID (see CONFIGURATION.md, Deploy).
6. `databricks bundle deploy -t prod`, dry-run each job, then run the initial sync and unpause the continuous jobs.

## Requirements

- A Databricks workspace on AWS with Unity Catalog, an external location covering your Glue table locations, a
  pro/classic SQL warehouse with Glue access, and a service principal (OAuth M2M).
- An AWS account with the Glue Data Catalog in one region, and a CloudTrail trail that logs management events
  there (an organization trail is fine).
- Terraform ≥ 1.5, the Databricks CLI (bundles), Python 3.11+.

## Scope and limitations

- **Intended use**: keeping Glue and Unity Catalog metadata consistent while workloads migrate from Glue to Unity
  Catalog. It is a reference implementation that you deploy into, and operate in, your own AWS account and
  Databricks workspace. It is not a Databricks product or managed service, and it does not copy or move data.
- **Supported environment**: Databricks on AWS with Unity Catalog, AWS Glue Data Catalog (same region as the
  metastore), Python 3.13 Lambda runtime (arm64), serverless Databricks jobs. Azure, GCP and non-Glue Hive
  metastores are out of scope.
- One AWS account and one Glue catalog per deployment. Cross-account catalogs and Lake Formation resource links are
  not supported (resource links are skipped).
- Glue → UC uses `CREATE TABLE … LOCATION` (register mode, the default). The optional `SYNC TABLE` mode does not
  work on workspaces with legacy DBFS disabled, the default for new workspaces.
- Lake Formation: supported via `lakeformation_databases`; re-apply when new databases are added.

## Testing

- Unit tests: `pip install -r requirements-dev.txt && cd tests && python -m pytest -q`
- End to end on real AWS and Databricks: [e2e/README.md](e2e/README.md). The harness builds a throwaway environment
  from one inputs file, deploys this repository exactly as documented, and checks both directions, including scale.

## Releases

Releases are built only by CI: pushing a tag `vX.Y.Z` on `main` runs the tests, secret scan and dependency audit,
then publishes a source archive with a SHA-256 checksum on the GitHub Releases page. Build the Lambda packages
yourself with `scripts/build_lambdas.sh`; no pre-built binaries are distributed.

## Maintainers

[@michael-saltzman-databricks](https://github.com/michael-saltzman-databricks),
[@mwojtyczka](https://github.com/mwojtyczka), [@Gumula](https://github.com/Gumula),
[@mjkonarski-b](https://github.com/mjkonarski-b), [@oleh-mykhash-bolt](https://github.com/oleh-mykhash-bolt)

## How to get help

Databricks support doesn't cover this content. For questions or bugs, please open a GitHub issue and the team will
help on a best effort basis.

## License

&copy; 2026 Databricks, Inc. All rights reserved. The source in this repository is provided subject to the
[Databricks License](https://databricks.com/db-license-source); see [LICENSE.md](LICENSE.md). Third-party libraries
are subject to their own licenses, listed in [NOTICE.md](NOTICE.md).
