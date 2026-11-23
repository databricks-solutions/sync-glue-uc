"""Generate every stage's inputs from e2e/inputs.json plus the outputs of the stages already applied.

    python3 -I e2e/configure.py            # (re)write all inputs that can be derived so far

Outputs land in e2e/out/ (gitignored):  phase1.json, phase2.json, stack.json, svc_cred.json  (written by e2e/stage.sh)
Generated inputs:
  e2e/phase1/e2e.auto.tfvars.json   workspace, IAM, buckets (+ storage-role self-trust once phase2 has run)
  e2e/phase2/e2e.auto.tfvars.json   external location, catalogs, cluster, warehouse   (+ out/phase2.env)
  terraform/e2e.auto.tfvars.json    the customer sync stack                            (+ out/stack.env)
  e2e/out/bundle.env                --var flags for `databricks bundle deploy`
  e2e/out/env.json                  everything the test driver needs
Secrets never go into *.tfvars.json: they are passed as TF_VAR_/DATABRICKS_ env vars from out/*.env (mode 600).
"""
import json, os, stat, subprocess, sys

E2E = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(E2E)
OUT = os.path.join(E2E, "out")
os.makedirs(OUT, exist_ok=True)
inp = json.load(open(os.path.join(E2E, "inputs.json")))


def out(name):
    p = os.path.join(OUT, f"{name}.json")
    return json.load(open(p)) if os.path.exists(p) else None


def val(o, k):
    v = o[k]
    return v["value"] if isinstance(v, dict) and "value" in v else v


def write_json(path, data):
    with open(path, "w") as f:
        json.dump(data, f, indent=2)
    print("wrote", os.path.relpath(path, ROOT))


def write_secret_env(path, kv):
    with open(path, "w") as f:
        for k, v in kv.items():
            f.write(f"export {k}={json.dumps(str(v))}\n")
    os.chmod(path, stat.S_IRUSR | stat.S_IWUSR)
    print("wrote", os.path.relpath(path, ROOT), "(600)")


p1, p2, stack, svc = out("phase1"), out("phase2"), out("stack"), out("svc_cred")

# ---------------------------------------------------------------- phase 1
v1 = {k: inp[k] for k in ("aws_region", "aws_profile", "metastore_id", "databricks_account_id",
                          "databricks_account_profile", "admin_user", "name_prefix", "tags")}
if p2:   # second apply: UC requires the storage role to trust itself, with the credential's external id
    v1.update(self_assume=True, uc_external_id=val(p2, "storage_credential_external_id"))
write_json(os.path.join(E2E, "phase1", "e2e.auto.tfvars.json"), v1)

if not p1:
    sys.exit(0)
host = "https://" + val(p1, "workspace_url").removeprefix("https://")
sp_id = val(p1, "sp_client_id")
sp_secret = subprocess.run(["terraform", f"-chdir={os.path.join(E2E, 'phase1')}", "output", "-raw", "sp_secret"],
                           capture_output=True, text=True, check=True).stdout

# ---------------------------------------------------------------- phase 2
write_json(os.path.join(E2E, "phase2", "e2e.auto.tfvars.json"), {
    "aws_region": inp["aws_region"], "name_prefix": inp["name_prefix"],
    "data_bucket": val(p1, "data_bucket"), "glue_instance_profile_arn": val(p1, "glue_instance_profile_arn"),
    "sp_client_id": sp_id, "uc_storage_role_arn": val(p1, "uc_storage_role_arn"),
    "uc_catalogs": inp["uc_catalogs"], "ops_schema": inp["ops_schema"],
    "warehouse_size": inp.get("warehouse_size", "2X-Small"),
    "job_spark_version": inp.get("job_spark_version", "17.3.x-scala2.13"),
    "cluster_node_type": inp.get("cluster_node_type", "m5d.xlarge")})
write_secret_env(os.path.join(OUT, "phase2.env"), {"DATABRICKS_HOST": host, "DATABRICKS_CLIENT_ID": sp_id,
                                                    "DATABRICKS_CLIENT_SECRET": sp_secret})
if not p2:
    sys.exit(0)
wsid = str(val(p1, "workspace_id"))
cluster_id, warehouse_id = val(p2, "cluster_id"), val(p2, "warehouse_id")

# ---------------------------------------------------------------- customer sync stack (terraform/)
tv = {"aws_region": inp["aws_region"], "name_prefix": inp["name_prefix"], "tags": inp["tags"],
      "databricks_host": host, "databricks_sp_client_id": sp_id, "databricks_warehouse_id": warehouse_id,
      "databricks_cluster_http_path": f"sql/protocolv1/o/{wsid}/{cluster_id}",
      "sync_history_table": f"{inp['ops_schema']}.sync_query_history", "sync_config": inp["sync_config"],
      "excluded_glue_schemas": inp.get("excluded_glue_schemas_eventbridge", []),
      "create_cloudtrail": inp.get("create_cloudtrail", False), "sql_queue_fifo": inp.get("sql_queue_fifo", False),
      "glue_to_uc_mode": inp.get("glue_to_uc_mode", "sync")}
for k in ("executor_max_concurrency", "executor_batch_size", "lakeformation_databases"):
    if k in inp:
        tv[k] = inp[k]
if svc:   # second apply: the service-credential role must trust itself, with the credential's external id
    tv.update(uc_service_credential_external_id=svc["external_id"], uc_service_self_assume=True)
write_json(os.path.join(ROOT, "terraform", "e2e.auto.tfvars.json"), tv)
write_secret_env(os.path.join(OUT, "stack.env"), {"AWS_PROFILE": inp["aws_profile"],
                                                  "TF_VAR_databricks_sp_client_secret": sp_secret})

# ---------------------------------------------------------------- env for the test driver (+ bundle vars)
env = {"inputs": inp, "host": host, "workspace_id": wsid, "sp_client_id": sp_id, "cluster_id": cluster_id,
       "warehouse_id": warehouse_id, "data_bucket": val(p1, "data_bucket"),
       "glue_instance_profile_arn": val(p1, "glue_instance_profile_arn")}
if stack:
    env.update({k: val(stack, k) for k in stack})
if svc:
    env["uc_service_credential"] = svc["name"]
write_json(os.path.join(OUT, "env.json"), env)
write_secret_env(os.path.join(OUT, "sp.env"), {"SP_SECRET": sp_secret})

if stack and svc:
    catalogs = list(inp["uc_catalogs"].values())
    bvars = {"aws_region": inp["aws_region"], "ops_schema": inp["ops_schema"],
             "sync_config_json": json.dumps(inp["sync_config"], separators=(",", ":")),
             "catalog_schemas": json.dumps({c: "all" for c in catalogs}, separators=(",", ":")),
             "uc_catalogs": ",".join(catalogs), "uc_service_credential": svc["name"],
             "columns_queue_url": val(stack, "columns_queue_url"), "sql_queue_url": val(stack, "sql_queue_url"),
             "query_history_warehouse_id": warehouse_id,
             "glue_to_uc_mode": inp.get("glue_to_uc_mode", "sync"), "uc_to_glue_loop_seconds": str(inp.get("uc_to_glue_loop_seconds", 60))}
    write_json(os.path.join(OUT, "bundle_vars.json"), bvars)
    write_secret_env(os.path.join(OUT, "bundle.env"), {"DATABRICKS_HOST": host, "DATABRICKS_CLIENT_ID": sp_id,
                                                        "DATABRICKS_CLIENT_SECRET": sp_secret,
                                                        **{f"BUNDLE_VAR_{k}": v for k, v in bvars.items()}})
