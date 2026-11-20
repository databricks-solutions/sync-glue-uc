# End-to-end test harness

Builds a throwaway environment, deploys the sync exactly as a customer would (`terraform/` + `databricks.yml`), and
runs both directions against real Glue, Lambda, SQS and Unity Catalog. Expected UC names are computed from your
`sync_config` with the product's own name mapper, so the scenarios work with any naming rules.

## Inputs

Copy `inputs.example.json` to `inputs.json` (gitignored) and fill in your values. Nothing else is hard-coded.

| Key | Meaning |
|---|---|
| `aws_profile`, `aws_region` | Sandbox account/region (the Databricks metastore must be in the same region) |
| `databricks_account_profile`, `databricks_account_id`, `metastore_id`, `admin_user` | Account used to create the test workspace and service principal |
| `name_prefix`, `tags` | Prefix for every AWS and Databricks object; tags on AWS resources |
| `uc_catalogs`, `ops_schema` | Catalogs to create, and where the operational tables go |
| `sync_config` | The mapping rules under test (see `../CONFIGURATION.md`) |
| `excluded_glue_schemas_eventbridge`, `sql_queue_fifo`, `create_cloudtrail`, `glue_to_uc_mode` | Stack options under test |
| `lakeformation_databases` | Databases to grant the sync roles (only matters if Lake Formation enforces permissions); keep the scenario databases listed |
| `warehouse_size`, `job_spark_version`, `cluster_node_type` | Test compute |

## Run

```bash
python3 -I e2e/configure.py            # writes every stage's inputs from inputs.json (+ outputs so far)
e2e/stage.sh phase1                    # workspace, SP, buckets, IAM
# grant the SP CREATE_CATALOG, CREATE_EXTERNAL_LOCATION, CREATE_STORAGE_CREDENTIAL, CREATE_SERVICE_CREDENTIAL
# on the metastore (as a metastore admin), then:
e2e/stage.sh phase2                    # storage credential, external location, catalogs, cluster, warehouse
e2e/stage.sh phase1                    # storage role trusts itself with the credential's external id
PIP="python3 -m pip" scripts/build_lambdas.sh
e2e/stage.sh stack                     # the customer sync stack (terraform/)
.venv/bin/python -I e2e/svc_cred.py    # UC service credential for the stack's role
e2e/stage.sh stack                     # service role trusts itself
.venv/bin/python -I e2e/apply_ddl.py   # operational tables (sql/ddl.sql)
source e2e/out/bundle.env && databricks bundle deploy -t prod
cd e2e/run && ../../.venv/bin/python -I scenarios.py seed_dbs        # then, with strict Lake Formation:
cd ../.. && e2e/stage.sh stack && cd e2e/run                          #   grants on the new databases
../../.venv/bin/python -I scenarios.py seed g2u_events g2u_initial g2u_events_live recovery u2g tracker sync_mode scale
# to run again from scratch: scenarios.py reset, then seed_dbs / stage.sh stack / the steps above
```

Results accumulate in `out/results.json`; job outputs are saved as `out/job_*.json`. `out/` holds generated
credentials (mode 600) and is gitignored.

## Scenarios

| Step | Checks |
|---|---|
| `seed_dbs`, `seed` | Glue databases and tables covering every rule in `sync_config`, an excluded database at each filter layer, a hyphenated table name, a legacy partitioned Parquet table and a cross-database view. One database is seeded with the event rule off |
| `g2u_events` | Everything arrives in UC through CloudTrail → EventBridge → Lambda → SQS, row counts equal Glue, excluded databases never appear, the view is rewritten |
| `g2u_initial` | The bundle's initial-sync job registers the database seeded while events were off |
| `g2u_events_live` | Create, add column, drop, drop-then-recreate, and a 2,500-column (oversized CloudTrail) table |
| `recovery` | Tables created while events were off (Parquet and Delta) are registered by a later Glue update; a dead-lettered message is redriven and applied |
| `u2g` | Column changes in each catalog reach Glue (reverse mapping), a UC-created table appears in Glue and is readable, nothing echoes back |
| `tracker` | A partition added in UC reaches Glue, routed by `sync_config` alone |
| `sync_mode` | Dry-run `SYNC TABLE` probe (reports whether SYNC works on this workspace) |
| `scale` | 500-table initial sync and a 200-table event burst, with throughput |
| `reset` | Deletes the scenario Glue databases, their UC schemas and the sync state, with events off |

## Teardown

```bash
source e2e/out/bundle.env && databricks bundle destroy -t prod --auto-approve
e2e/stage.sh destroy-stack && e2e/stage.sh destroy-phase2 && e2e/stage.sh destroy-phase1
```

Then delete the test Glue databases, revoke the metastore grants, and drop the Lake Formation grants given to the
test operator (`seed_dbs` records the principal).
