# Configuration reference

Everything customer-specific is an input. There are three layers, and the name-mapping rules are shared by all of
them, so both directions always agree.

| Layer | Where | What it controls |
|---|---|---|
| 1. Mapping rules (`sync_config`) | one JSON document | How Glue databases/tables map to UC catalogs/schemas/tables, and what is excluded |
| 2. AWS stack | `terraform/` variables | Lambdas, queues, EventBridge, IAM, optional CloudTrail and Lake Formation grants |
| 3. Databricks jobs | `databricks.yml` variables | Initial sync, UC → Glue, partition tracker |

`e2e/inputs.example.json` is a complete worked example. `e2e/configure.py` shows how each layer's values are derived from it.

## 1. Mapping rules (`sync_config`)

Pass the same JSON to Terraform (`sync_config`, as an HCL object) and to the bundle (`sync_config_json`). The bundle
value can be inline JSON, a `{{secrets/<scope>/<key>}}` reference, or a workspace file path such as
`/Workspace/Shared/uc_glue_sync/sync_config.json` (useful when the rules are large).

| Key | Type | Default | Meaning |
|---|---|---|---|
| `default_catalog` | string | `"main"` | UC catalog for Glue databases that match no rule |
| `catalog_rules` | list | `[]` | First match wins: `{"glue_schema_prefix": "sbx_", "catalog": "sandbox", "strip_prefix": false}`. With `strip_prefix: true`, `sbx_orders` becomes `sandbox.orders`; with `false` it stays `sandbox.sbx_orders` |
| `strip_schema_suffixes` | list | `[]` | Suffixes removed from the Glue database name, e.g. `["_raw", "_curated"]` (first match) |
| `schema_overrides` | map | `{}` | Per-database exceptions: `{"legacy_x": {"catalog": "main", "schema": "x"}}`; either key is optional |
| `exclude_glue_schemas` | list | `[]` | Glob patterns (`scratch_*`, `*_bkp`) never synced in either direction |
| `include_tables` | list | `[]` | `db.table` entries synced even if their database is excluded |
| `hms_catalog_names` | list | `["hive_metastore", "spark_catalog"]` | Catalog names treated as Glue when rewriting view SQL |
| `table_owner` | string | `null` | Principal set as owner of UC objects created by the sync |

Unknown keys are rejected, so typos fail fast. The UC → Glue direction and the partition tracker derive their routing
from the same rules: a UC schema maps to the one Glue database whose forward mapping lands on it. If several Glue
databases map to the same UC schema, or you need a one-off route, add a row to `<ops>.glue_uc_schema_mapping`;
explicit rows always win.

## 2. AWS stack (`terraform/`)

| Variable | Default | Notes |
|---|---|---|
| `aws_region` | required | Region of the Glue Data Catalog |
| `name_prefix` | `uc-glue-sync` | Prefix for every AWS resource name |
| `tags` | `{}` | Provider default tags on every resource |
| `databricks_host` | required | `https://<workspace>.cloud.databricks.com` |
| `databricks_sp_client_id` / `databricks_sp_client_secret` | required | OAuth M2M service principal the Lambdas use. Pass the secret as `TF_VAR_databricks_sp_client_secret`; it is stored in Secrets Manager |
| `databricks_warehouse_id` | required | Pro/classic SQL warehouse whose data access config uses the Glue catalog (it runs `CREATE TABLE`, `DROP`, view DDL and UC → Glue `CREATE TABLE` in `hive_metastore`) |
| `databricks_cluster_http_path` | required | All-purpose cluster with Glue as `hive_metastore`; only used when `glue_to_uc_mode = "sync"` |
| `sync_history_table` | required | `<ops>.sync_query_history` from `sql/ddl.sql` |
| `sync_config` | required | Layer 1 rules |
| `glue_to_uc_mode` | `register` | `register` = `CREATE TABLE … LOCATION` from Glue metadata (works everywhere). `sync` = `SYNC TABLE`, which reports `DBFS_ROOT_LOCATION` for every table on workspaces with legacy DBFS disabled (the default for new workspaces) |
| `excluded_glue_schemas` | `[]` | EventBridge wildcard pre-filter (cheap; `sync_config.exclude_glue_schemas` is authoritative) |
| `sql_queue_fifo` | `false` | FIFO keeps per-table statement order (a failed statement holds back later ones for the same table); standard is faster and safe because the executor re-checks Glue before `DROP` |
| `executor_max_concurrency` | `10` | Main throughput knob (standard queue). Measured ~264 tables/min at 10 on a 2X-Small warehouse |
| `executor_batch_size` | `10` | Messages per executor invocation (1–10) |
| `create_cloudtrail` | `false` | EventBridge only sees Glue calls if a trail logs management events in the region (an organization trail counts). Set `true` only if none exists; the deploying role then needs `cloudtrail:CreateTrail`, `AddTags` and `DeleteTrail`, which organization SCPs often deny |
| `lakeformation_databases` | `[]` | Glue databases to grant the sync roles Lake Formation permissions on. Required when Lake Formation enforces permissions (see below) |
| `uc_service_credential_external_id`, `uc_service_self_assume` | `"0000"`, `false` | Second apply after creating the UC service credential (see Deploy step 5) |
| `uc_master_role_arn` | AWS commercial UC master role | Use the GovCloud value where applicable |
| `lambda_runtime`, `powertools_layer_arn`, `lambda_build_dir` | `python3.13`, public layer, `../build` | Build/runtime overrides |

Outputs: queue URLs, dead-letter queues (`dead_letter_queue_map`), Lambda function and log group names, and the
service-credential role ARN.

## 3. Databricks jobs (`databricks.yml`)

All three jobs run on **serverless** and reach Glue and SQS through the UC service credential; no instance profile
or classic cluster is needed for them. Nothing in the sync uses DBFS: configuration comes from job parameters,
secrets or workspace files, state lives in Unity Catalog tables, and the partition tracker lists table folders
through Unity Catalog external locations.

| Variable | Default | Notes |
|---|---|---|
| `aws_region` | required | |
| `ops_schema` | required | `catalog.schema` holding the operational tables |
| `sync_config_json` | required | Layer 1 rules (inline JSON, secret reference, or workspace file path) |
| `catalog_schemas` | required | UC scope for UC → Glue, e.g. `{"main": "all", "dev": "orders,events"}` |
| `uc_catalogs` | required | Comma-separated catalogs the partition tracker watches |
| `uc_service_credential` | required | Name of the UC SERVICE credential |
| `columns_queue_url`, `sql_queue_url` | required | Terraform outputs |
| `query_history_warehouse_id` | required | Warehouse the executor uses (echo suppression reads its query history) |
| `glue_to_uc_mode` | `register` | Same meaning as the Terraform variable; keep them equal |
| `initial_sync_max_threads` | `8` | Glue databases scanned in parallel |
| `uc_to_glue_loop_seconds`, `tracker_loop_seconds` | `60`, `300` | Pass intervals of the continuous jobs |

Set variables with `--var name=value`, `BUNDLE_VAR_<name>` environment variables, or a target override.

## Prerequisites

**Databricks**
- A service principal with OAuth M2M credentials. On the metastore: `CREATE_CATALOG` (or `USE CATALOG` + `CREATE SCHEMA` on
  existing catalogs), `CREATE_EXTERNAL_LOCATION`, `CREATE_STORAGE_CREDENTIAL`, `CREATE_SERVICE_CREDENTIAL` as needed.
  Metastore ownership is not required.
- An external location covering every Glue table location (the sync skips tables outside external locations).
- A pro/classic SQL warehouse whose data access configuration uses the Glue catalog (instance profile with Glue access).

**AWS**
- A CloudTrail trail that logs management events in the region.
- If **Lake Formation enforces permissions** (`CreateDatabaseDefaultPermissions` empty): list the databases in
  `lakeformation_databases` and re-apply when databases are added. Being a Lake Formation admin does not give data
  access, and Glue hides databases from roles without a grant. The warehouse/cluster instance-profile role also needs
  `DESCRIBE` on the `default` database (Databricks' Glue client checks it at startup) and `CREATE_DATABASE` on the
  catalog if it creates databases.

## Deploy

1. Create the operational tables: run `sql/ddl.sql` with `${ops}` replaced (`e2e/apply_ddl.py` does this).
2. `PIP="python3 -m pip" scripts/build_lambdas.sh`
3. `cd terraform && terraform apply` with your values (see `terraform.tfvars.example`).
4. Create a UC **service credential** (purpose SERVICE) for the `uc_service_credential_role_arn` output.
5. Re-apply with `uc_service_credential_external_id = <its external ID>` and `uc_service_self_assume = true`
   (Unity Catalog requires the role to trust itself; IAM can't reference a role before it exists). Validate the
   credential in Catalog Explorer.
6. `databricks bundle deploy -t prod` with the layer 3 variables.
7. Run each job once with `--dry_run=true`, review the logged statements, then run the initial sync and unpause the
   continuous jobs.

## Operations

- **Dead-letter queues** (`dead_letter_queue_map`): permanent errors (e.g. `LOCATION_OVERLAP`, unsupported tables) are
  logged as `PERMANENT_SQL_FAILURE` / `PERMANENT_SYNC_FAILURE` and acknowledged, not retried. Anything else retries
  with backoff and lands in the DLQ after 5 receives. After fixing the cause, redrive it:
  `aws sqs start-message-move-task --source-arn <dlq arn> --destination-arn <queue arn>` (works for FIFO too).
- **Broken deploys**: if a Lambda can't start (for example a wrong handler name), its messages stay invisible for the
  queue's visibility timeout (6 × the function timeout, 1 hour for the executor) and, on a FIFO queue, hold back the
  rest of their table's messages. After fixing the deploy, wait out the timeout or purge the queue and re-run the
  initial sync for the affected databases.
- **Recovery**: in register mode a later Glue `UpdateTable` registers a table that UC never received, so touching the
  Glue table (any parameter change) re-sends it.
- **Verify a deployment** end to end with `e2e/` (see `e2e/README.md`): it derives every expected UC name from your
  `sync_config`, so it works unchanged with your own rules.
