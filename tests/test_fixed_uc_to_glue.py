"""Fixed UC->Glue columns Lambda, executor Lambda, partition tracker."""
import json, os, sys, types
import pytest
from conftest import load, stub_module

def cols(aws):
    return load("ucgc_fixed", "uc-glue/uc-glue-columns/uc-glue-columns.py")

def mk(aws, db, name, params, table_type="EXTERNAL_TABLE", parts=(), **extra):
    try: aws.glue.create_database(DatabaseInput={"Name": db})
    except Exception: pass
    ti = {"Name": name, "TableType": table_type, "Parameters": params, "PartitionKeys": list(parts),
          "StorageDescriptor": {"Columns": [{"Name": "id", "Type": "int"}], "Location": f"s3://b/{db}/{name}"}}
    ti.update(extra); aws.glue.create_table(DatabaseName=db, TableInput=ti)

def schema(*f):
    return json.dumps({"type": "struct", "fields": [{"name": n, "type": t, "nullable": True, "metadata": {}} for n, t in f]})

def test_columns_ntz_maps_variant_fails_loudly(aws):
    m = cols(aws); mk(aws, "s", "t", {"spark.sql.sources.provider": "delta"})
    assert m.update_table("s", "t", schema(("id", "integer"), ("ts", "timestamp_ntz")), [], "2") == "updated"
    assert aws.glue.get_table(DatabaseName="s", Name="t")["Table"]["StorageDescriptor"]["Columns"][1] == {"Name": "ts", "Type": "timestamp"}
    from uc_glue_sync_common.hive_types import UnsupportedTypeError
    with pytest.raises(UnsupportedTypeError):
        m.update_table("s", "t", schema(("v", "variant")), [], "3")

def test_columns_no_provider_ok(aws):
    m = cols(aws); mk(aws, "h", "legacy", {"classification": "csv"})
    assert m.update_table("h", "legacy", schema(("id", "integer"), ("x", "string")), [], "1") == "updated"

def test_columns_never_touch_views(aws):
    m = cols(aws); mk(aws, "r", "v", {}, table_type="VIRTUAL_VIEW", ViewOriginalText="SELECT 1 AS id", ViewExpandedText="SELECT 1 AS id")
    assert m.update_table("r", "v", schema(("id", "integer")), [], "1") == "view"
    assert aws.glue.get_table(DatabaseName="r", Name="v")["Table"]["ViewOriginalText"] == "SELECT 1 AS id"

def test_columns_partition_cols_not_duplicated(aws):
    m = cols(aws); mk(aws, "p", "t", {"spark.sql.sources.provider": "parquet"}, parts=[{"Name": "dt", "Type": "string"}])
    m.update_table("p", "t", schema(("id", "integer"), ("dt", "string")), ["dt"], "1")
    t = aws.glue.get_table(DatabaseName="p", Name="t")["Table"]
    assert [c["Name"] for c in t["StorageDescriptor"]["Columns"]] == ["id"]
    assert t["Parameters"]["spark.sql.sources.schema.partCol.0"] == "dt"

def test_columns_preserve_owner_retention(aws):
    m = cols(aws); mk(aws, "o", "t", {"spark.sql.sources.provider": "delta"}, Owner="x", Retention=9, Description="d")
    m.update_table("o", "t", schema(("id", "integer")), [], "1")
    t = aws.glue.get_table(DatabaseName="o", Name="t")["Table"]
    assert t["Owner"] == "x" and t["Description"] == "d"

# ---------------- executor
def exec_mod(rows=None, wh_state="SUCCEEDED"):
    calls = types.SimpleNamespace(sql=[], ws=[])
    rows = rows if rows is not None else [{"source_schema": "s", "source_name": "t", "target_catalog": "main",
                                           "target_schema": "s", "target_name": "t", "status_code": "SUCCESS"}]
    class Cur:
        def execute(self, q, p=None): calls.sql.append((q, p))
        def fetchall(self): return [types.SimpleNamespace(asDict=lambda r=r: r) for r in rows]
        def close(self): pass
    class Conn:
        def cursor(self): return Cur()
        def close(self): pass
    stub_module("databricks"); stub_module("databricks.sql", connect=lambda **kw: Conn()); sys.modules["databricks"].sql = sys.modules["databricks.sql"]
    St = types.SimpleNamespace(RUNNING="RUNNING", PENDING="PENDING", SUCCEEDED="SUCCEEDED", FAILED="FAILED")
    class SE:
        def execute_statement(self, **kw):
            calls.ws.append(kw)
            return types.SimpleNamespace(statement_id="s1", status=types.SimpleNamespace(
                state=getattr(St, wh_state), error=types.SimpleNamespace(message="boom")))
    stub_module("databricks.sdk", WorkspaceClient=lambda **kw: types.SimpleNamespace(statement_execution=SE()))
    stub_module("databricks.sdk.core", Config=lambda **kw: types.SimpleNamespace(authenticate=lambda: {"Authorization": "Bearer t"}))
    stub_module("databricks.sdk.service"); stub_module("databricks.sdk.service.sql",
        ExecuteStatementRequestOnWaitTimeout=types.SimpleNamespace(CONTINUE="CONTINUE"),
        QueryTag=lambda key, value: {"key": key, "value": value}, StatementState=St)
    os.environ.update(DATABRICKS_HOST="https://x", DATABRICKS_SECRET_ID="databricks_token_secret", WAREHOUSE_ID="w",
                      CLUSTER_HTTP_PATH="sql/protocolv1/o/1/c", SYNC_HISTORY_TABLE="ops.sync.sync_query_history")
    return load("exec_fixed", "glue-uc/glue-uc-execute-databricks-query/glue-uc-execute-databricks-query.py"), calls

def sqs_event(*bodies):
    return {"Records": [{"messageId": f"m{i}", "receiptHandle": "r", "body": b, "attributes": {}, "messageAttributes": {},
             "md5OfBody": "", "eventSource": "aws:sqs", "eventSourceARN": "arn:aws:sqs:eu-central-1:1:q", "awsRegion": "eu-central-1"}
            for i, b in enumerate(bodies)]}

class Ctx:
    function_name = "f"; memory_limit_in_mb = 128; invoked_function_arn = "a"; aws_request_id = "1"
    def get_remaining_time_in_millis(self): return 60000

SYNC = json.dumps({"query": "SYNC TABLE `main`.`s`.`t` AS EXTERNAL FROM `hive_metastore`.`s`.`t`", "tags": {"source": "x", "eventID": "e1"}})

def test_exec_history_has_created_and_event_id(aws):
    m, c = exec_mod()
    assert m.lambda_handler(sqs_event(SYNC), Ctx()) == {"batchItemFailures": []}
    ins = [x for x in c.sql if x[0].startswith("INSERT")][0]
    assert "created" in ins[0] and ins[1][-1] == "e1"

def test_exec_sync_row_failure_fails_only_that_message(aws):
    m, c = exec_mod(rows=[{"status_code": "INTERNAL_ERROR", "description": "x"}])
    drop = json.dumps({"query": "DROP TABLE IF EXISTS `main`.`s`.`gone`", "tags": {}})
    assert m.lambda_handler(sqs_event(SYNC, drop), Ctx()) == {"batchItemFailures": [{"itemIdentifier": "m0"}]}

def test_exec_dry_run_not_logged(aws):
    m, c = exec_mod(rows=[{"status_code": "DRY_RUN_SUCCESS"}])
    dry = json.dumps({"query": "SYNC TABLE `a`.`b`.`c` AS EXTERNAL FROM `hive_metastore`.`b`.`c` DRY RUN", "tags": {}})
    m.lambda_handler(sqs_event(dry), Ctx())
    assert not any(x[0].startswith("INSERT") for x in c.sql)

def test_exec_warehouse_error_message_surfaces(aws, capsys):
    m, c = exec_mod(wh_state="FAILED")
    from aws_lambda_powertools.utilities.batch.exceptions import BatchProcessingError
    with pytest.raises(BatchProcessingError, match="boom"):   # whole batch failed -> invocation error -> SQS retry
        m.lambda_handler(sqs_event(json.dumps({"query": "CREATE SCHEMA x", "tags": {"source": "s"}})), Ctx())
    assert c.ws[0]["query_tags"] == [{"key": "source", "value": "s"}]

def test_exec_drop_skipped_when_glue_table_recreated(aws):
    m, c = exec_mod()
    aws.glue.create_database(DatabaseInput={"Name": "s"})
    aws.glue.create_table(DatabaseName="s", TableInput={"Name": "t", "StorageDescriptor": {"Columns": []}})
    drop = json.dumps({"query": "DROP TABLE IF EXISTS `main`.`s`.`t`", "tags": {}, "metadata": {"source_schema": "s", "source_table": "t"}})
    m.lambda_handler(sqs_event(drop), Ctx())
    assert c.ws == []

# ---------------- partition tracker
def pt():
    sys.path.insert(0, str(__import__("pathlib").Path(__file__).resolve().parents[1] / "src/uc-glue/uc_glue_partition_tracker"))
    from uc_glue_partition_tracker.partition_tracker import PartitionTracker
    return PartitionTracker

class FI:
    def __init__(s, name, path): s.name, s.path = name, path
    def isDir(s): return True

def fake(spark_parts):
    dbutils = types.SimpleNamespace(fs=types.SimpleNamespace(ls=lambda p: [FI("dt=2026-11-01/", "s3://b/t/dt=2026-11-01/"),
                                                                            FI("dt=2026-11-02/", "s3://b/t/dt=2026-11-02/")]))
    spark = types.SimpleNamespace(sql=lambda q: types.SimpleNamespace(collect=lambda: [(p,) for p in spark_parts])
        if q.startswith("SHOW PARTITIONS") else types.SimpleNamespace(collect=lambda: [['{"partition_columns":["dt"]}']]))
    return spark, dbutils

def test_tracker_sends_when_not_dry_run():
    P = pt(); spark, dbu = fake(["dt=2026-11-01"]); sent = []
    t = P(spark, dbu, types.SimpleNamespace(send_message=lambda **kw: sent.append(kw["MessageBody"])), None, "q", "m", "c", None, None, "false")
    t._analyse_table("`c`.`s`.`t`", "hive_metastore.`s`.`t`", "s3://b/t")
    assert [json.loads(x)["query"] for x in sent] == ["ALTER TABLE hive_metastore.`s`.`t` ADD IF NOT EXISTS PARTITION (`dt`='2026-11-02') LOCATION 's3://b/t/dt=2026-11-02'"]

def test_tracker_no_drops_by_default_and_respects_custom_locations():
    P = pt(); spark, dbu = fake(["dt=2026-11-01", "dt=2026-11-02", "dt=2025-01-01", "dt=2024-01-01"])
    glue = types.SimpleNamespace(get_paginator=lambda n: types.SimpleNamespace(paginate=lambda **kw: [{"Partitions": [
        {"Values": ["2026-11-01"], "StorageDescriptor": {"Location": "s3://b/t/dt=2026-11-01"}},
        {"Values": ["2026-11-02"], "StorageDescriptor": {"Location": "s3://b/t/dt=2026-11-02"}},
        {"Values": ["2025-01-01"], "StorageDescriptor": {"Location": "s3://archive/t/dt=2025-01-01"}},
        {"Values": ["2024-01-01"], "StorageDescriptor": {"Location": "s3://b/t/dt=2024-01-01"}}]}]))
    sent = []; sqs = types.SimpleNamespace(send_message=lambda **kw: sent.append(kw["MessageBody"]))
    P(spark, dbu, sqs, None, "q", "m", "c", None, None, False)._analyse_table("`c`.`s`.`t`", "hive_metastore.`s`.`t`", "s3://b/t")
    assert sent == []
    P(spark, dbu, sqs, None, "q", "m", "c", None, None, False, glue=glue, allow_partition_drops=True)._analyse_table(
        "`c`.`s`.`t`", "hive_metastore.`s`.`t`", "s3://b/t")
    assert [json.loads(x)["query"] for x in sent] == ["ALTER TABLE hive_metastore.`s`.`t` DROP IF EXISTS PARTITION (`dt`='2024-01-01')"]

def test_exec_permanent_sync_status_acknowledged(aws, capsys):
    m, c = exec_mod(rows=[{"status_code": "DBFS_ROOT_LOCATION", "description": "x"}])
    assert m.lambda_handler(sqs_event(SYNC), Ctx()) == {"batchItemFailures": []}
    assert "PERMANENT_SYNC_FAILURE" in capsys.readouterr().out

def fifo_event(*bodies_groups):
    return {"Records": [{"messageId": f"m{i}", "receiptHandle": "r", "body": b,
                         "attributes": {"MessageGroupId": g, "SequenceNumber": str(i), "MessageDeduplicationId": f"d{i}"},
                         "messageAttributes": {}, "md5OfBody": "", "eventSource": "aws:sqs",
                         "eventSourceARN": "arn:aws:sqs:eu-central-1:1:q.fifo", "awsRegion": "eu-central-1"}
                        for i, (b, g) in enumerate(bodies_groups)]}

def test_exec_fifo_failure_holds_back_rest_of_same_table(aws):
    """On a FIFO queue a failed statement must not be overtaken by later statements for the same table."""
    m, c = exec_mod(rows=[{"status_code": "INTERNAL_ERROR", "description": "x"}])
    drop_same = json.dumps({"query": "DROP TABLE IF EXISTS `main`.`s`.`t`", "tags": {}})
    drop_other = json.dumps({"query": "DROP TABLE IF EXISTS `main`.`s`.`other`", "tags": {}})
    r = m.lambda_handler(fifo_event((SYNC, "g-t"), (drop_same, "g-t"), (drop_other, "g-other")), Ctx())
    assert r == {"batchItemFailures": [{"itemIdentifier": "m0"}, {"itemIdentifier": "m1"}]}
    ran = [w["statement"] for w in c.ws if w["statement"].startswith("DROP")]
    assert ran == ["DROP TABLE IF EXISTS `main`.`s`.`other`"]   # the same-table DROP never ran

# ---------------- partition tracker: rule-based routing (no mapping-table row needed)
CFG = json.dumps({"default_catalog": "acme_core", "catalog_rules": [{"glue_schema_prefix": "sbx_", "catalog": "acme_sbx", "strip_prefix": True}],
                  "strip_schema_suffixes": ["_raw"], "exclude_glue_schemas": ["scratch_*"]})

def _glue_dbs(*names):
    return types.SimpleNamespace(get_paginator=lambda n: types.SimpleNamespace(
        paginate=lambda **kw: [{"DatabaseList": [{"Name": x} for x in names] + [{"Name": "link", "TargetDatabase": {}}]}]))

def test_tracker_routes_by_sync_config_when_no_mapping_row():
    P = pt(); spark, dbu = fake([])
    t = P(spark, dbu, None, None, "q", "", "acme_core,acme_sbx", None, None, "true",
          glue=_glue_dbs("orders_raw", "sbx_events_raw", "scratch_x_raw"), sync_config_json=CFG)
    assert t._resolve_glue_schema("acme_core", "orders") == ("orders_raw", "sync_config rules")
    assert t._resolve_glue_schema("acme_sbx", "events") == ("sbx_events_raw", "sync_config rules")
    assert t._resolve_glue_schema("acme_core", "scratch_x")[0] is None          # excluded schema never targeted
    t.mapping_cache = {("acme_core", "orders"): "legacy_orders"}
    assert t._resolve_glue_schema("ACME_CORE", "Orders") == ("legacy_orders", "mapping table")   # explicit row wins

def test_tracker_ambiguous_mapping_is_skipped_not_guessed():
    P = pt(); spark, dbu = fake([])
    t = P(spark, dbu, None, None, "q", "", "acme_core", None, None, "true",
          glue=_glue_dbs("orders", "orders_raw"), sync_config_json=CFG)
    g, why = t._resolve_glue_schema("acme_core", "orders")
    assert g is None and "ambiguous" in why

def test_tracker_requires_target_catalogs_and_quotes_filters():
    P = pt(); seen = []
    spark = types.SimpleNamespace(sql=lambda q: seen.append(q) or types.SimpleNamespace(collect=lambda: []))
    P(spark, None, None, None, "q", "", "acme_core", "o'brien", None, "true")._get_source_tables()
    assert "IN ('acme_core')" in seen[0] and "'o\\'brien'" in seen[0]
    import pytest
    with pytest.raises(ValueError):
        P(spark, None, None, None, "q", "", " , ", None, None, "true")._get_source_tables()

# ---------------- sync_config sources
def test_sync_config_from_file_secret_and_inline(tmp_path):
    from uc_glue_sync_common.config import SyncConfig, resolve_config_text
    f = tmp_path / "cfg.json"; f.write_text(CFG)
    assert SyncConfig.load(str(f)).default_catalog == "acme_core"
    dbu = types.SimpleNamespace(secrets=types.SimpleNamespace(get=lambda scope, key: CFG if (scope, key) == ("s", "k") else None))
    assert SyncConfig.load("{{secrets/s/k}}", dbu).catalog_rules[0].catalog == "acme_sbx"
    assert resolve_config_text(CFG) == CFG
    import pytest
    with pytest.raises(ValueError):
        resolve_config_text("{{secrets/s/k}}")      # no dbutils
    with pytest.raises(ValueError):
        resolve_config_text("/nope/missing.json")

def test_strip_prefix_rule_both_directions():
    from uc_glue_sync_common.config import SyncConfig
    from uc_glue_sync_common.mapping import NameMapper
    keep = NameMapper(SyncConfig.load({"default_catalog": "main", "catalog_rules": [{"glue_schema_prefix": "dev_", "catalog": "dev"}], "strip_schema_suffixes": ["_spark"]}))
    assert (keep.target_catalog("dev_orders_spark"), keep.target_schema("dev_orders_spark")) == ("dev", "dev_orders")   # original behaviour
    strip = NameMapper(SyncConfig.load(CFG))
    assert (strip.target_catalog("sbx_events_raw"), strip.target_schema("sbx_events_raw")) == ("acme_sbx", "events")
    assert strip.target_schema("sbx_") == "sbx_"                                  # never strips to an empty name
    assert strip.glue_candidates("acme_sbx", "events", ["sbx_events_raw", "events_raw"]) == ["sbx_events_raw"]
    import pytest
    with pytest.raises(ValueError):
        SyncConfig.load({"default_catalog": "m", "catalog_rules": [{"glue_schema_prefix": "x_", "catalog": "c", "strip": True}]})

def test_exec_reconcile_registers_table_missing_from_uc(aws):
    """register mode: an UpdateTable for a table UC never got (its create failed) registers it instead of retrying forever."""
    m, c = exec_mod(rows=[])
    class R:  # information_schema lookup returns no columns -> table missing
        result = types.SimpleNamespace(data_array=[])
    body = json.dumps({"query": "-- reconcile columns `main`.`s`.`t`", "tags": {}, "target": ["main", "s", "t"],
                       "op": "reconcile_columns", "columns": [["id", "int"]],
                       "register_sql": "CREATE TABLE IF NOT EXISTS `main`.`s`.`t` (`id` int) USING PARQUET LOCATION 's3://b/t'"})
    orig = m.workspace
    def ws():
        w = orig()
        se = w.statement_execution; real = se.execute_statement
        def ex(**kw):
            if kw["statement"].startswith("SELECT lower(column_name)"):
                return R()
            return real(**kw)
        se.execute_statement = ex
        return w
    m.workspace = ws
    assert m.lambda_handler(sqs_event(body), Ctx()) == {"batchItemFailures": []}
    assert [w["statement"] for w in c.ws if w["statement"].startswith("CREATE")] == [
        "CREATE TABLE IF NOT EXISTS `main`.`s`.`t` (`id` int) USING PARQUET LOCATION 's3://b/t'"]


def test_tracker_reads_glue_partitions_via_api_with_hive_escaping():
    P = pt(); spark, dbu = fake([])
    glue = types.SimpleNamespace(get_paginator=lambda n: types.SimpleNamespace(paginate=lambda **kw: [{"Partitions": [
        {"Values": ["2026-11-01"]}, {"Values": ["a:b"]}]}]))
    t = P(spark, dbu, None, None, "q", "", "c", None, None, "true", glue=glue)
    assert t._get_glue_partitions("hive_metastore.`s`.`t`", ["dt"]) == {"dt=2026-11-01", "dt=a%3Ab"}


def test_uc_to_glue_config_requires_inputs_and_derives_state_tables():
    import pytest
    sys.path.insert(0, str(__import__("pathlib").Path(__file__).resolve().parents[1] / "src/uc-glue/databricks_uc_to_glue_sync"))
    from databricks_uc_to_glue_sync.config import load_config
    with pytest.raises(ValueError) as e:
        load_config({})
    assert "catalog_schemas" in str(e.value) and "ops_schema" in str(e.value)
    c = load_config({"catalog_schemas": '{"core": "all"}', "aws_region": "eu-central-1", "sync_config_json": CFG, "ops_schema": "core.ops"})
    assert c.sync_query_history_table == "core.ops.sync_query_history"
    assert c.schema_change_snapshot_table == "core.ops.uc_schema_snapshots_store"
    assert c.glue_schema_mapping_table == "core.ops.glue_uc_schema_mapping"

def test_sync_config_requires_default_catalog():
    import pytest
    from uc_glue_sync_common.config import SyncConfig
    with pytest.raises(ValueError):
        SyncConfig.load({"catalog_rules": []})


def test_exec_creates_missing_uc_schema_then_retries(aws):
    """A missed CreateDatabase event must not leave the database unsyncable: on SCHEMA_NOT_FOUND the executor
    creates the schema from the Glue database and retries the CREATE TABLE once."""
    m, c = exec_mod()
    aws.glue.create_database(DatabaseInput={"Name": "sbx_shipments_raw", "LocationUri": "s3://b/glue/sbx_shipments_raw"})
    calls = {"n": 0}
    real = m.run_on_warehouse
    def flaky(query, tags):
        if query.startswith("CREATE TABLE") and calls["n"] == 0:
            calls["n"] += 1
            raise RuntimeError("StatementState.FAILED: [SCHEMA_NOT_FOUND] The schema `sbx`.`shipments` cannot be found")
        return real(query, tags)
    m.run_on_warehouse = flaky
    body = json.dumps({"query": "CREATE TABLE IF NOT EXISTS `sbx`.`shipments`.`t` USING DELTA LOCATION 's3://b/t'", "tags": {},
                       "target": ["sbx", "shipments", "t"], "metadata": {"source_schema": "sbx_shipments_raw", "source_table": "t"}})
    assert m.lambda_handler(sqs_event(body), Ctx()) == {"batchItemFailures": []}
    ran = [w["statement"] for w in c.ws]
    assert ran == ["CREATE SCHEMA IF NOT EXISTS `sbx`.`shipments` MANAGED LOCATION 's3://b/glue/sbx_shipments_raw'",
                   "CREATE TABLE IF NOT EXISTS `sbx`.`shipments`.`t` USING DELTA LOCATION 's3://b/t'"]
