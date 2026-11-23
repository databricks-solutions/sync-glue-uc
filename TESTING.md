# Test results

Every release candidate is checked two ways: unit tests (CI) and a live end-to-end run on real AWS and Databricks
with the [`e2e/`](e2e/README.md) harness. This page records the latest live run of the code in this repository.

**Run:** November 2026 · AWS us-east-2 · Databricks on AWS (classic workspace, legacy DBFS disabled) · Unity Catalog ·
strict Lake Formation (no default IAM-only permissions) · FIFO SQL queue · warehouse size Small · all Databricks jobs
on serverless, deployed with the Asset Bundle · OAuth M2M service principal · no metastore-admin rights for the sync.

**Mapping rules under test:** default catalog with `_raw` / `_curated` suffix stripping, a `sbx_` prefix rule routed to
a second catalog with `strip_prefix`, a schema override with a rename, and exclusions at both the EventBridge and
configuration layers.

## Glue → Unity Catalog

| Scenario | Result |
|---|---|
| Delta, Parquet, partitioned Hive-serde Parquet, hyphenated table name, cross-database view, created in Glue | ✅ all arrived through CloudTrail → EventBridge → Lambda → SQS; row counts equal Glue; view SQL rewritten to the UC names |
| Excluded databases (EventBridge filter and configuration) | ✅ never reached UC |
| Initial sync of a database that was created while events were off | ✅ registered in 47 s (serverless job), existing tables skipped |
| Create Delta table / add column / drop / drop-then-recreate / 2,500-column table | ✅ 14 s / 20 s / 25 s / survives / 14 s |
| Table UC never received (Parquet and Delta), recovered by a later Glue update | ✅ 31 s / 11 s |
| Database whose UC schema is missing (missed `CreateDatabase` event) | ✅ schema and table created on the next table event (35 s) |
| Dead-letter queue redrive after a fix | ✅ applied |
| `SYNC TABLE` mode (dry run) | ⚠️ `DBFS_ROOT_LOCATION`: SYNC does not work when legacy DBFS is disabled; use the default `register` mode |

## Unity Catalog → Glue

| Scenario | Result |
|---|---|
| Column added in each catalog (including the `strip_prefix` reverse mapping) | ✅ reached the right Glue databases |
| Table created in UC | ✅ appeared in Glue and was readable from a Glue-backed cluster |
| Echo suppression | ✅ nothing synced back to UC |
| Idle pass | ✅ 2.7 s |
| New partition written in UC, routed by `sync_config` only (no mapping-table rows) | ✅ appeared in Glue and was readable |

## Scale

| Load | Result |
|---|---|
| Initial sync of 500 tables | ✅ all registered 114 s after the job started (≈263 tables/min including start-up) |
| Burst of 200 Glue `CreateTable` calls | ✅ all in UC in 86 s |

All three dead-letter queues were empty at the end of the run.

## Not covered

Cross-account Glue catalogs and Lake Formation resource links (not supported), a Terraform-created CloudTrail trail
(`create_cloudtrail = true`), GovCloud, more than ~1,300 tables in scope, and multi-day continuous operation.
