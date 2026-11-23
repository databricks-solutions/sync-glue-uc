"""Config-driven end-to-end scenarios for the Glue <-> UC sync.

    ../../.venv/bin/python -I scenarios.py <step> [...]
    steps: seed  g2u_initial  g2u_events  u2g  tracker  scale  sync_mode  all

Expected Unity Catalog names are computed with the product's own NameMapper from e2e/inputs.json sync_config,
so the scenarios work unchanged for any customer's naming rules. Results accumulate in e2e/out/results.json.
"""
import json, os, sys, time, uuid
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from lib import (api, sql, py, uc_table, wait_for, lambda_logs, queue_depth, ensure_cluster,
                 glue, sqs, S, OUT, INP, ENVJ, TF, PREFIX)

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.join(ROOT, "src", "common"))
from uc_glue_sync_common.config import SyncConfig
from uc_glue_sync_common.mapping import NameMapper

MAP = NameMapper(SyncConfig.load(INP["sync_config"]))
B = TF["data_bucket"]
RES_PATH = os.path.join(OUT, "results.json")
events = S.client("events")
RULE = f"{PREFIX}-glue-changes"


def rule_on():
    """Re-enable the Glue event rule and wait: EventBridge takes a while to resume delivering after an enable,
    and events in that window are lost (seen live: a CreateDatabase event dropped)."""
    events.enable_rule(Name=RULE)
    time.sleep(75)

# Glue fixtures: database -> what it exercises
DBS = {"orders_raw": "default catalog + suffix strip",
       "sbx_shipments_curated": "prefix rule with strip_prefix + suffix strip",
       "sbx_shared_raw": "schema override (catalog + rename)",
       "reports_curated": "view over another database",
       "scratch_tmp": "excluded (EventBridge + config)",
       "finance_bkp": "excluded (config only)",
       "archive_raw": "seeded while events are off -> initial sync only"}


def uc(glue_db, table):
    return f"{MAP.target_catalog(glue_db)}.{MAP.target_schema(glue_db)}.{table}"


def q(fqn):
    return ".".join(f"`{p}`" for p in fqn.split("."))


def record(step, data):
    res = json.load(open(RES_PATH)) if os.path.exists(RES_PATH) else {}
    res[step] = {"at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), **data}
    json.dump(res, open(RES_PATH, "w"), indent=1)
    print(json.dumps({step: res[step]}, indent=1, default=str))


def count(fqn):
    r = sql(f"SELECT count(*) FROM {q(fqn)}", raise_on_error=False)
    return int(r[0][0]) if isinstance(r, list) and r else r


def cols(fqn):
    c, s, t = fqn.split(".")
    return [r[0] for r in sql("SELECT column_name FROM system.information_schema.columns "
                              f"WHERE table_catalog='{c}' AND table_schema='{s}' AND table_name='{t}' ORDER BY ordinal_position")]


def dlq_depths():
    return {k: queue_depth(u) for k, u in TF["dead_letter_queue_map"].items()}


# ------------------------------------------------------------------ bundle-deployed jobs
def bundle_job(key):
    """Settings of a job deployed by `databricks bundle deploy` (looked up by name)."""
    name = {"uc_to_glue_sync": "uc-to-glue-sync", "glue_uc_initial_sync": "glue-uc-initial-sync",
            "uc_glue_partition_tracker": "uc-glue-partition-tracker"}[key]
    jobs = api("GET", f"/api/2.2/jobs/list?name={name}").get("jobs", [])
    assert jobs, f"bundle job {name} not deployed"
    return api("GET", f"/api/2.2/jobs/get?job_id={jobs[0]['job_id']}")["settings"]


def run_bundle_job(key, overrides, timeout=3600):
    """One-time run of the bundle job's own task (same files, parameters, cluster spec), with parameter overrides.
    Continuous jobs can't be run-now'ed, so the task is submitted as a one-off run."""
    name = {"uc_to_glue_sync": "uc-to-glue-sync", "glue_uc_initial_sync": "glue-uc-initial-sync",
            "uc_glue_partition_tracker": "uc-glue-partition-tracker"}[key]
    job_id = api("GET", f"/api/2.2/jobs/list?name={name}")["jobs"][0]["job_id"]
    st = bundle_job(key)
    task = json.loads(json.dumps(st["tasks"][0]))
    params = [p for p in task["spark_python_task"]["parameters"] if p.split("=", 1)[0].lstrip("-") not in overrides]
    params += [f"--{k}={v}" for k, v in overrides.items()]
    t0 = time.time()
    if not st.get("continuous"):
        # the deployed job itself, as a customer would run it (only the parameters are overridden)
        r = api("POST", "/api/2.2/jobs/run-now", {"job_id": job_id, "python_params": params,
                                                   "idempotency_token": str(uuid.uuid4())})
    else:
        # continuous jobs can't be run-now'ed: submit the same task once, cluster spec inlined
        task["spark_python_task"]["parameters"] = params
        body = {"run_name": f"e2e-{key}", "idempotency_token": str(uuid.uuid4()), "tasks": [task]}
        if task.get("job_cluster_key"):
            task["new_cluster"] = next(c["new_cluster"] for c in st["job_clusters"] if c["job_cluster_key"] == task.pop("job_cluster_key"))
        if task.get("environment_key"):
            body["environments"] = st.get("environments", [])
        r = api("POST", "/api/2.2/jobs/runs/submit", body)
    rid = r.get("run_id"); assert rid, r
    while True:
        s = api("GET", f"/api/2.2/jobs/runs/get?run_id={rid}"); state = s.get("state", {})
        if state.get("life_cycle_state") in ("TERMINATED", "INTERNAL_ERROR", "SKIPPED") or time.time() - t0 > timeout:
            break
        time.sleep(15)
    o = api("GET", f"/api/2.2/jobs/runs/get-output?run_id={s['tasks'][0]['run_id']}")
    json.dump(o, open(os.path.join(OUT, f"job_{key}_{int(t0)}.json"), "w"))
    return {"result": state.get("result_state"), "secs": round(time.time() - t0), "error": (o.get("error") or "")[:800],
            "log_tail": (o.get("logs") or "")[-2500:]}


# ------------------------------------------------------------------ steps
ALL_DBS = list(DBS) + ["scaleinit_raw", "sbx_scaleburst_curated", "late_raw"]


def grant_operator(dbs):
    """Lake Formation admins get no data access by default: give the test operator ALL on the test databases."""
    lf = S.client("lakeformation"); me = S.client("sts").get_caller_identity()["Arn"]
    if ":assumed-role/" in me:   # LF needs the role ARN, not the session ARN
        acct, rest = me.split(":")[4], me.split(":assumed-role/")[1]
        role = rest.split("/")[0]
        path = next((r["Path"] for r in S.client("iam").list_roles(PathPrefix="/aws-reserved/")["Roles"] if r["RoleName"] == role), "/")
        me = f"arn:aws:iam::{acct}:role{path}{role}"
    for db in dbs:
        try:
            lf.grant_permissions(Principal={"DataLakePrincipalIdentifier": me}, Resource={"Database": {"Name": db}}, Permissions=["ALL"])
            lf.grant_permissions(Principal={"DataLakePrincipalIdentifier": me},
                                 Resource={"Table": {"DatabaseName": db, "TableWildcard": {}}}, Permissions=["ALL"])
        except (lf.exceptions.EntityNotFoundException, lf.exceptions.InvalidInputException):   # database gone
            pass
    return me


def seed_dbs():
    """Create the Glue databases (database events don't read Glue, so they work before Lake Formation grants)."""
    py(f'''
for db in {ALL_DBS!r}:
    spark.sql(f"CREATE DATABASE IF NOT EXISTS hive_metastore.{{db}} LOCATION 's3://{B}/glue/{{db}}'")
print("dbs ok")''')
    me = grant_operator(ALL_DBS)
    json.dump({"t0": int(time.time() * 1000) - 60000}, open(os.path.join(OUT, "run_t0.json"), "w"))
    record("seed_dbs", {"databases": ALL_DBS, "operator_lf_grants": me})


def seed():
    """Create the Glue tables from the Glue-backed cluster. archive_raw is seeded with the event rule disabled."""
    t0 = int(time.time() * 1000)
    events.disable_rule(Name=RULE)
    try:
        py(f'''
spark.range(40).selectExpr("cast(id as int) id", "concat('a', id) as note").write.format("delta").mode("overwrite").option("path", "s3://{B}/glue/archive_raw/old_orders").saveAsTable("hive_metastore.archive_raw.old_orders")
spark.range(12).selectExpr("cast(id as int) id").write.format("parquet").mode("overwrite").option("path", "s3://{B}/glue/archive_raw/old_pq").saveAsTable("hive_metastore.archive_raw.old_pq")
''')
        time.sleep(90)  # let CloudTrail deliver the archive_raw calls while the rule is still off
    finally:
        rule_on()
    time.sleep(30)
    py(f'''
B = "{B}"
w = lambda df, fmt, t: df.write.format(fmt).mode("overwrite").option("path", f"s3://{{B}}/glue/" + t.replace(".", "/")).saveAsTable("hive_metastore." + t)
w(spark.range(100).selectExpr("cast(id as int) id", "id*2 as amount"), "delta", "orders_raw.orders")
w(spark.range(50).selectExpr("cast(id as int) id", "concat('e', id) as kind"), "parquet", "orders_raw.events_pq")
spark.sql(f"CREATE TABLE IF NOT EXISTS hive_metastore.orders_raw.legacy_pq (id INT, v STRING) PARTITIONED BY (dt STRING) STORED AS PARQUET LOCATION 's3://{{B}}/glue/orders_raw/legacy_pq'")
spark.sql("INSERT INTO hive_metastore.orders_raw.legacy_pq PARTITION (dt='2026-11-01') VALUES (1,'a'),(2,'b')")
spark.sql("INSERT INTO hive_metastore.orders_raw.legacy_pq PARTITION (dt='2026-11-02') VALUES (3,'c')")
w(spark.range(10).selectExpr("cast(id as int) shipment_id", "cast(id as double) weight_kg"), "delta", "sbx_shipments_curated.shipments")
w(spark.range(5).selectExpr("cast(id as int) id", "concat('d', id) as name"), "delta", "sbx_shared_raw.shared_dim")
spark.sql("USE hive_metastore.orders_raw")
spark.sql("CREATE OR REPLACE VIEW hive_metastore.reports_curated.v_big_orders AS SELECT id, amount FROM orders WHERE amount > 100")
w(spark.range(5).selectExpr("cast(id as int) id"), "delta", "scratch_tmp.junk")
w(spark.range(5).selectExpr("cast(id as int) id"), "delta", "finance_bkp.ledger_copy")
''')
    # hyphenated name via the Glue API (Spark/HMS rejects it), over its OWN copy of the data:
    # UC refuses two tables on one location (LOCATION_OVERLAP).
    py(f'''spark.table("hive_metastore.orders_raw.events_pq").write.mode("overwrite").parquet("s3://{B}/glue/orders_raw/web_orders_data")''')
    src = glue.get_table(DatabaseName="orders_raw", Name="events_pq")["Table"]
    ti = {k: src[k] for k in ("StorageDescriptor", "Parameters", "TableType", "PartitionKeys") if k in src}
    ti["Name"] = "web-orders"
    ti["StorageDescriptor"] = {**ti["StorageDescriptor"], "Location": f"s3://{B}/glue/orders_raw/web_orders_data"}
    if "path" in (ti["StorageDescriptor"].get("SerdeInfo", {}).get("Parameters") or {}):
        ti["StorageDescriptor"]["SerdeInfo"]["Parameters"]["path"] = f"s3://{B}/glue/orders_raw/web_orders_data"
    try:
        glue.delete_table(DatabaseName="orders_raw", Name="web-orders")
        time.sleep(60)
    except glue.exceptions.EntityNotFoundException:
        pass
    glue.create_table(DatabaseName="orders_raw", TableInput=ti)
    json.dump({"t0": t0}, open(os.path.join(OUT, "seed_t0.json"), "w"))
    record("seed", {"glue_databases": DBS, "expected_uc": {db: f"{MAP.target_catalog(db)}.{MAP.target_schema(db)}"
                                                         for db in DBS if not MAP.is_schema_excluded(db)}})


EXPECT_EVENTS = {("orders_raw", "orders"): 100, ("orders_raw", "events_pq"): 50, ("orders_raw", "legacy_pq"): 3,
                 ("orders_raw", "web-orders"): 50, ("sbx_shipments_curated", "shipments"): 10,
                 ("sbx_shared_raw", "shared_dim"): 5, ("reports_curated", "v_big_orders"): 49}


def g2u_events():
    """Seeded objects must arrive through CloudTrail -> EventBridge -> Lambdas; excluded ones never."""
    t0 = json.load(open(os.path.join(OUT, "run_t0.json")))["t0"]
    def glue_count_expr(db, t):   # Spark's Hive client rejects hyphenated names: read those tables' files directly
        if "-" in t:
            loc = glue.get_table(DatabaseName=db, Name=t)["Table"]["StorageDescriptor"]["Location"]
            return f"spark.read.parquet('{loc}').count()"
        return f"spark.table('hive_metastore.{db}.`{t}`').count()"
    glue_n = json.loads(py("import json; print(json.dumps({" + ",".join(
        f"'{db}.{t}': {glue_count_expr(db, t)}" for (db, t) in EXPECT_EVENTS) + "}))"))
    want = {uc(db, t): glue_n[f"{db}.{t}"] for (db, t) in EXPECT_EVENTS}
    def present():
        missing = [t for t in want if uc_table(t).get("_http_error")]
        print(time.strftime("%H:%M:%S"), "missing:", missing, "sql queue:", queue_depth(TF["sql_queue_url"]), flush=True)
        return not missing
    ok, secs = wait_for(present, timeout=900, every=30)
    counts = {t: (count(t), n) for t, n in want.items()}
    excluded = sql("SELECT catalog_name, schema_name FROM system.information_schema.schemata WHERE schema_name IN "
                   f"('{MAP.target_schema('scratch_tmp')}', '{MAP.target_schema('finance_bkp')}', 'scratch_tmp', 'finance_bkp')")
    archive_in_uc = not uc_table(uc("archive_raw", "old_orders")).get("_http_error")
    h = lambda_logs("handler", t0)
    view = uc_table(uc("reports_curated", "v_big_orders"))
    record("g2u_seed_via_events", {
        "all_present": bool(ok), "poll_secs": secs, "counts_uc_vs_glue": counts,
        "counts_match": all(a == b for a, b in counts.values()),
        "excluded_schemas_in_uc": excluded,
        "excluded_handler_lines": [l[:120] for l in h if "Ignoring" in l],
        "scratch_tmp_reached_handler (expect False, EventBridge filter)": any("scratch_tmp" in l for l in h),
        "archive_raw_arrived_via_events (expect False)": archive_in_uc,
        "view_definition": view.get("view_definition"),
        "legacy_pq_partitions": sql(f"SELECT DISTINCT dt FROM {q(uc('orders_raw', 'legacy_pq'))} ORDER BY dt", raise_on_error=False),
        "formats": {t: (uc_table(t).get("table_type"), uc_table(t).get("data_source_format")) for t in want},
        "dlq": dlq_depths()})


def g2u_initial():
    """Initial sync job (from the bundle) registers archive_raw, which was seeded while events were off."""
    r = run_bundle_job("glue_uc_initial_sync", {"dry_run": "false", "schemas": "archive_raw,orders_raw"})
    want = {uc("archive_raw", "old_orders"): 40, uc("archive_raw", "old_pq"): 12}
    ok, secs = wait_for(lambda: all(not uc_table(t).get("_http_error") for t in want), timeout=900, every=15)
    record("g2u_initial_sync", {"job": {k: r[k] for k in ("result", "secs", "error")},
                                "summary": [l for l in r["log_tail"].splitlines() if "enqueued" in l.lower() or "skipp" in l.lower()][-6:],
                                "arrived": bool(ok), "wait_secs": secs, "counts": {t: (count(t), n) for t, n in want.items()},
                                "dlq": dlq_depths()})


def g2u_events_live():
    """Individual Glue changes after seeding: create, add column, drop, drop+recreate, oversized event."""
    R = {}
    t = time.time()
    py(f'spark.range(7).selectExpr("cast(id as int) id").write.format("delta").option("path","s3://{B}/glue/sbx_shipments_curated/live_delta").saveAsTable("hive_metastore.sbx_shipments_curated.live_delta")')
    ok, _ = wait_for(lambda: uc_table(uc("sbx_shipments_curated", "live_delta")).get("name"), timeout=900, every=5)
    R["create_delta"] = {"ok": bool(ok), "latency_s": round(time.time() - t, 1), "rows": count(uc("sbx_shipments_curated", "live_delta"))}
    t = time.time()
    py('spark.sql("ALTER TABLE hive_metastore.orders_raw.legacy_pq ADD COLUMNS (note STRING)")')
    ok, _ = wait_for(lambda: "note" in cols(uc("orders_raw", "legacy_pq")), timeout=900, every=5)
    R["add_column"] = {"ok": bool(ok), "latency_s": round(time.time() - t, 1), "cols": cols(uc("orders_raw", "legacy_pq"))}
    t = time.time()
    py('spark.sql("DROP TABLE hive_metastore.sbx_shipments_curated.live_delta")')
    ok, _ = wait_for(lambda: uc_table(uc("sbx_shipments_curated", "live_delta")).get("_http_error") == 404, timeout=900, every=5)
    R["drop"] = {"ok": bool(ok), "latency_s": round(time.time() - t, 1)}
    py(f'spark.range(3).selectExpr("cast(id as int) id").write.format("delta").option("path","s3://{B}/glue/orders_raw/flip").saveAsTable("hive_metastore.orders_raw.flip")')
    wait_for(lambda: uc_table(uc("orders_raw", "flip")).get("name"), timeout=900, every=5)
    py(f'''spark.sql("DROP TABLE hive_metastore.orders_raw.flip")
spark.range(3).selectExpr("cast(id as int) id").write.format("delta").mode("overwrite").option("path","s3://{B}/glue/orders_raw/flip").saveAsTable("hive_metastore.orders_raw.flip")''')
    time.sleep(150)
    R["drop_then_recreate_survives"] = bool(uc_table(uc("orders_raw", "flip")).get("name"))
    t = time.time()
    py(f'''cols = ", ".join(f"c{{i}} STRING" for i in range(2500))
spark.sql(f"CREATE TABLE hive_metastore.orders_raw.wide ({{cols}}) STORED AS PARQUET LOCATION 's3://{B}/glue/orders_raw/wide'")''')
    ok, _ = wait_for(lambda: uc_table(uc("orders_raw", "wide")).get("name"), timeout=900, every=10)
    R["oversized_2500_cols"] = {"ok": bool(ok), "latency_s": round(time.time() - t, 1),
                                "uc_cols": len(uc_table(uc("orders_raw", "wide")).get("columns") or [])}
    R["dlq"] = dlq_depths()
    record("g2u_events_live", R)


U2G_BASE = {"dry_run": "false", "max_iterations": "3", "loop_interval_seconds": "20"}


def u2g():
    """UC -> Glue via the bundle job: column add on a synced table (both catalogs, reverse mapping incl. strip_prefix),
    a table created in UC, and no echo back to UC."""
    run_bundle_job("uc_to_glue_sync", {**U2G_BASE, "max_iterations": "1"})   # baseline snapshot
    t0 = int(time.time() * 1000)
    sql(f"ALTER TABLE {q(uc('orders_raw', 'events_pq'))} ADD COLUMNS (channel STRING)")
    sql(f"ALTER TABLE {q(uc('sbx_shipments_curated', 'shipments'))} ADD COLUMNS (city STRING)")
    tgt = uc("orders_raw", "uc_born")
    sql(f"CREATE TABLE {q(tgt)} (id INT, label STRING) USING PARQUET LOCATION 's3://{B}/glue/orders_raw/uc_born'")
    sql(f"INSERT INTO {q(tgt)} VALUES (1, 'x'), (2, 'y')")
    r = run_bundle_job("uc_to_glue_sync", U2G_BASE)
    def glue_cols(db, t):
        try:
            return [c["Name"] for c in glue.get_table(DatabaseName=db, Name=t)["Table"]["StorageDescriptor"]["Columns"]]
        except glue.exceptions.EntityNotFoundException:
            return None
    ok1, s1 = wait_for(lambda: "channel" in (glue_cols("orders_raw", "events_pq") or []), timeout=600, every=10)
    ok2, s2 = wait_for(lambda: "city" in (glue_cols("sbx_shipments_curated", "shipments") or []), timeout=600, every=10)
    ok3, s3 = wait_for(lambda: glue_cols("orders_raw", "uc_born") is not None, timeout=900, every=15)
    glue_read = py('print(spark.table("hive_metastore.orders_raw.uc_born").count())') if ok3 else None
    time.sleep(120)   # would any of these Glue writes echo back to UC?
    ex = lambda_logs("executor", t0)
    h = lambda_logs("handler", t0)
    echo = [l[:200] for l in h if "orders_raw" in l and "events_pq" in l and "ENQUEUE" in l.upper()]
    record("u2g", {"job": {k: r[k] for k in ("result", "secs", "error")},
                   "glue_col_added_core": bool(ok1), "glue_col_added_sbx_strip_prefix": bool(ok2),
                   "uc_created_table_in_glue": bool(ok3), "glue_reads_uc_created": glue_read,
                   "events_pq_glue_cols": glue_cols("orders_raw", "events_pq"),
                   "shipments_glue_cols": glue_cols("sbx_shipments_curated", "shipments"),
                   "handler_echo_lines": echo, "executor_lines_after": len(ex), "dlq": dlq_depths(),
                   "publish_summary": [l for l in r["log_tail"].splitlines() if "publish" in l.lower() or "in_sync" in l.lower()][-8:]})
    r2 = run_bundle_job("uc_to_glue_sync", {**U2G_BASE, "max_iterations": "2"})
    record("u2g_no_change_pass", {"job": {k: r2[k] for k in ("result", "secs")},
                                  "lines": [l for l in r2["log_tail"].splitlines() if "change" in l.lower() or "publish" in l.lower()][-8:]})


def tracker():
    """New partition written in UC reaches Glue using only sync_config rules (no mapping-table row)."""
    sql(f"DELETE FROM {INP['ops_schema']}.glue_uc_schema_mapping WHERE true")
    t = uc("orders_raw", "legacy_pq")
    sql(f"INSERT INTO {q(t)} PARTITION (dt='2026-11-19') VALUES (9, 'z', 'new')")
    r = run_bundle_job("uc_glue_partition_tracker", {"dry_run": "false", "max_iterations": "1"})
    parts = lambda: [p["Values"][0] for p in glue.get_partitions(DatabaseName="orders_raw", TableName="legacy_pq")["Partitions"]]
    ok, secs = wait_for(lambda: "2026-11-19" in parts(), timeout=600, every=10)
    glue_rows = py("print(spark.table('hive_metastore.orders_raw.legacy_pq').where(\"dt = '2026-11-19'\").count())") if ok else None
    record("partition_tracker", {"job": {k: r[k] for k in ("result", "secs", "error")}, "glue_partitions": parts(),
                                 "new_partition_in_glue": bool(ok), "wait_secs": secs, "glue_reads_new_partition": glue_rows,
                                 "routing_lines": [l for l in r["log_tail"].splitlines() if "->" in l or "Skipping" in l][-6:],
                                 "dlq": dlq_depths()})


def scale(n=500, burst=200):
    """Initial sync of n tables and a burst of `burst` Glue creates, through the FIFO queue."""
    db_init, db_burst = "scaleinit_raw", "sbx_scaleburst_curated"
    events.disable_rule(Name=RULE)
    try:
        sd = {"Columns": [{"Name": "id", "Type": "int"}, {"Name": "v", "Type": "string"}],
              "InputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
              "OutputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat",
              "SerdeInfo": {"SerializationLibrary": "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"}}
        t = time.time()
        for i in range(n):
            glue.create_table(DatabaseName=db_init, TableInput={"Name": f"t{i:04d}", "TableType": "EXTERNAL_TABLE",
                              "Parameters": {"classification": "parquet"},
                              "StorageDescriptor": {**sd, "Location": f"s3://{B}/glue/{db_init}/t{i:04d}"}})
        seeded = round(time.time() - t, 1)
        time.sleep(90)
    finally:
        rule_on()
    t = time.time()
    r = run_bundle_job("glue_uc_initial_sync", {"dry_run": "false", "schemas": db_init, "max_threads": "8"})
    cat, sch = MAP.target_catalog(db_init), MAP.target_schema(db_init)
    nuc = lambda c, s: int(sql(f"SELECT count(*) FROM system.information_schema.tables WHERE table_catalog='{c}' AND table_schema='{s}'")[0][0])
    ok, _ = wait_for(lambda: nuc(cat, sch) >= n, timeout=5400, every=30)
    init_secs = round(time.time() - t)
    # burst through EventBridge -> handler -> FIFO
    t = time.time()
    for i in range(burst):
        glue.create_table(DatabaseName=db_burst, TableInput={"Name": f"b{i:04d}", "TableType": "EXTERNAL_TABLE",
                          "Parameters": {"classification": "parquet"},
                          "StorageDescriptor": {**sd, "Location": f"s3://{B}/glue/{db_burst}/b{i:04d}"}})
    bc, bs = MAP.target_catalog(db_burst), MAP.target_schema(db_burst)
    ok2, _ = wait_for(lambda: nuc(bc, bs) >= burst, timeout=3600, every=20)
    burst_secs = round(time.time() - t)
    record("scale", {"queue": "FIFO" if TF["sql_queue_url"].endswith(".fifo") else "standard",
                     "warehouse_size": INP.get("warehouse_size"),
                     "initial": {"tables": n, "glue_seed_secs": seeded, "all_in_uc": bool(ok), "uc_count": nuc(cat, sch),
                                 "secs_job_start_to_all_registered": init_secs,
                                 "tables_per_min": round(n / max(init_secs, 1) * 60, 1), "job": r["result"]},
                     "burst": {"tables": burst, "all_in_uc": bool(ok2), "uc_count": nuc(bc, bs), "secs": burst_secs,
                               "tables_per_min": round(burst / max(burst_secs, 1) * 60, 1), "target": f"{bc}.{bs}"},
                     "dlq": dlq_depths()})


def sync_mode():
    """Is SYNC TABLE still blocked on a workspace without legacy DBFS? Dry run on the Glue-backed cluster, into a
    schema where the table doesn't exist yet (SYNC needs identical source and target table names)."""
    tgt = f"`{MAP.target_catalog('sbx_shipments_curated')}`.`{MAP.target_schema('sbx_shipments_curated')}`.`events_pq`"
    out = py(f'''r = spark.sql("SYNC TABLE {tgt} AS EXTERNAL FROM hive_metastore.orders_raw.events_pq DRY RUN").collect()
print([(x.status_code, (x.description or "")[:200]) for x in r])''')
    record("sync_mode_probe", {"statement": f"SYNC TABLE {tgt} AS EXTERNAL FROM hive_metastore.orders_raw.events_pq DRY RUN",
                               "result": out, "note": "DBFS_ROOT_LOCATION = still blocked; DRY_RUN_SUCCESS = fixed"})


def recovery():
    """A table UC never received (created while events were off) is registered by a later Glue update,
    for both Parquet and Delta; then a dead-lettered message is redriven back to the queue."""
    events.disable_rule(Name=RULE); time.sleep(20)
    try:
        py(f'''
w = lambda df, fmt, t: df.write.format(fmt).mode("overwrite").option("path", "s3://{B}/glue/" + t.replace(".", "/")).saveAsTable("hive_metastore." + t)
w(spark.range(6).selectExpr("cast(id as int) id"), "delta", "orders_raw.missed_delta")
w(spark.range(8).selectExpr("cast(id as int) id"), "parquet", "orders_raw.missed_pq")''')
        time.sleep(90)
    finally:
        rule_on()
    time.sleep(30)
    out = {}
    for name, n in (("missed_delta", 6), ("missed_pq", 8)):
        t = uc("orders_raw", name)
        before = uc_table(t).get("_http_error") == 404
        g = glue.get_table(DatabaseName="orders_raw", Name=name)["Table"]
        ti = {k: g[k] for k in ("StorageDescriptor", "Parameters", "TableType", "PartitionKeys", "Name") if k in g}
        ti["Parameters"] = {**ti.get("Parameters", {}), "e2e_touch": str(int(time.time()))}
        t0 = time.time(); glue.update_table(DatabaseName="orders_raw", TableInput=ti)
        ok, _ = wait_for(lambda: uc_table(t).get("name"), timeout=600, every=10)
        out[name] = {"missing_before": before, "registered": bool(ok), "secs": round(time.time() - t0),
                     "rows_uc_vs_glue": (count(t) if ok else None, n)}
    # missed CreateDatabase: the Glue database exists (with grants) but its UC schema doesn't
    sql(f"DROP SCHEMA IF EXISTS `{MAP.target_catalog('late_raw')}`.`{MAP.target_schema('late_raw')}` CASCADE")
    t = uc("late_raw", "t1"); t0 = time.time()
    py(f'spark.range(3).selectExpr("cast(id as int) id").write.format("delta").option("path","s3://{B}/glue/late_raw/t1").saveAsTable("hive_metastore.late_raw.t1")')
    ok, _ = wait_for(lambda: uc_table(t).get("name"), timeout=900, every=10)
    out["missed_create_database"] = {"schema_and_table_created": bool(ok), "secs": round(time.time() - t0),
                                     "rows": count(t) if ok else None}
    # DLQ redrive: park a harmless statement in the DLQ, then move it back
    dlq, q = TF["dead_letter_queue_map"]["sql"], TF["sql_queue_url"]
    kw = {"MessageGroupId": "e2e-redrive", "MessageDeduplicationId": str(uuid.uuid4())} if dlq.endswith(".fifo") else {}
    sqs.send_message(QueueUrl=dlq, MessageBody=json.dumps({"query": f"COMMENT ON SCHEMA {q_(uc('orders_raw', 'x'))} IS 'redriven'",
                     "tags": {"source": "e2e"}, "target": [MAP.target_catalog("orders_raw"), MAP.target_schema("orders_raw"), "x"]}), **kw)
    time.sleep(10)
    arn = lambda u: sqs.get_queue_attributes(QueueUrl=u, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
    sqs.start_message_move_task(SourceArn=arn(dlq), DestinationArn=arn(q))
    ok, secs = wait_for(lambda: (sql(f"DESCRIBE SCHEMA EXTENDED {q_(uc('orders_raw', 'x'))}", raise_on_error=False) or [[""]])
                        and any("redriven" in " ".join(map(str, r)) for r in sql(f"DESCRIBE SCHEMA EXTENDED {q_(uc('orders_raw', 'x'))}")),
                        timeout=300, every=10)
    out["dlq_redrive"] = {"applied": bool(ok), "secs": secs}
    out["dlq"] = dlq_depths()
    record("recovery", out)


def q_(fqn3):
    """`catalog`.`schema` from a catalog.schema.table name."""
    c, s, _ = fqn3.split(".", 2)
    return f"`{c}`.`{s}`"


def reset():
    """Remove all scenario data (Glue databases, their UC schemas, sync state) so the suite can run from scratch."""
    grant_operator(ALL_DBS)
    events.disable_rule(Name=RULE)
    try:
        time.sleep(20)
        dropped = []
        for db in ALL_DBS:
            cat, sch = MAP.target_catalog(db), MAP.target_schema(db)
            if not MAP.is_schema_excluded(db):
                sql(f"DROP SCHEMA IF EXISTS `{cat}`.`{sch}` CASCADE"); dropped.append(f"{cat}.{sch}")
            try:
                for page in glue.get_paginator("get_tables").paginate(DatabaseName=db):
                    names = [t["Name"] for t in page.get("TableList", [])]
                    for i in range(0, len(names), 100):
                        glue.batch_delete_table(DatabaseName=db, TablesToDelete=names[i:i + 100])
                glue.delete_database(Name=db)
            except glue.exceptions.EntityNotFoundException:
                pass
        s3r = S.resource("s3").Bucket(B)            # scenario data files, so every run starts from empty folders
        for db in ALL_DBS:
            s3r.objects.filter(Prefix=f"glue/{db}/").delete()
        ops = INP["ops_schema"]
        for t in ("uc_schema_snapshots_store", "uc_schema_changes_log_store", "uc_sqs_publish_results_store",
                  "sync_query_history", "glue_uc_schema_mapping"):
            sql(f"DROP TABLE IF EXISTS {ops}.{t}") if t.startswith("uc_") else sql(f"DELETE FROM {ops}.{t} WHERE true", raise_on_error=False)
        for u in [TF["sql_queue_url"], TF["columns_queue_url"], *TF["dead_letter_queue_map"].values()]:
            sqs.purge_queue(QueueUrl=u)
        time.sleep(60)
    finally:
        rule_on()
    record("reset", {"uc_schemas_dropped": dropped, "glue_databases_deleted": ALL_DBS})


STEPS = {"reset": reset, "recovery": recovery, "seed_dbs": seed_dbs, "seed": seed, "g2u_events": g2u_events, "g2u_initial": g2u_initial, "g2u_events_live": g2u_events_live,
         "u2g": u2g, "tracker": tracker, "scale": scale, "sync_mode": sync_mode}
if __name__ == "__main__":
    for step in sys.argv[1:]:
        if step == "all":
            for s in ("seed_dbs", "seed", "g2u_events", "g2u_initial", "g2u_events_live", "recovery", "u2g", "tracker",
                      "sync_mode", "scale"):
                STEPS[s]()
        else:
            STEPS[step]()
