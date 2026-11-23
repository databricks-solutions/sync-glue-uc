"""Fixed Glue -> UC Lambda + initial sync."""
import json, os, sys, types
from conftest import drain, load, stub_module

CFG = {"default_catalog": "main", "catalog_rules": [{"glue_schema_prefix": "dev_", "catalog": "dev"}],
       "strip_schema_suffixes": ["_spark"], "exclude_glue_schemas": ["tmp", "tmp_*", "test_*"],
       "include_tables": ["tmp_scratch.keep"], "table_owner": "data-platform"}

def mod(aws, **env):
    env.setdefault("SYNC_MODE", "sync")   # most tests below exercise SYNC statements; register tests pass it explicitly
    os.environ.update({"QUEUE_URL": aws.queue_url, "SYNC_CONFIG_JSON": json.dumps(CFG),
                       "IGNORED_PRINCIPAL_ARNS": "arn:aws:iam::1:role/uc-glue-columns-lambda-role", **env})
    return load("hgcc_fixed", "glue-uc/handle-glue-catalog-change/handle-glue-catalog-change.py")

def ev(name, params, **extra):
    d = {"eventName": name, "requestParameters": params, "eventID": "ev-1", "userAgent": "aws-cli"}; d.update(extra)
    return {"detail": d}

def q(aws):
    return [json.loads(b)["query"] for b in drain(aws.sqs, aws.queue_url)]

def mk(aws, db, name, loc=None, **kw):
    try: aws.glue.create_database(DatabaseInput={"Name": db})
    except Exception: pass
    ti = {"Name": name, "TableType": kw.pop("table_type", "EXTERNAL_TABLE"), "Parameters": kw.pop("params", {}),
          "StorageDescriptor": {"Columns": kw.pop("cols", [{"Name": "id", "Type": "int"}]),
                                "Location": loc if loc is not None else f"s3://b/{db}/{name}",
                                "SerdeInfo": kw.pop("serde", {})}, "PartitionKeys": kw.pop("parts", [])}
    ti.update(kw); aws.glue.create_table(DatabaseName=db, TableInput=ti)

def test_sync_sql_fully_quoted_with_owner(aws):
    m = mod(aws); mk(aws, "sales_spark", "web-orders")
    m.lambda_handler(ev("CreateTable", {"databaseName": "sales_spark", "tableInput": {"name": "web-orders"}}), None)
    assert q(aws) == ["SYNC TABLE `main`.`sales`.`web-orders` AS EXTERNAL FROM `hive_metastore`.`sales_spark`.`web-orders` SET OWNER `data-platform`"]

def test_location_literal_escaped(aws):
    m = mod(aws)
    m.lambda_handler(ev("CreateDatabase", {"databaseInput": {"name": "crm", "locationUri": "s3://b/o'neil"}}), None)
    assert q(aws) == ["CREATE SCHEMA IF NOT EXISTS `main`.`crm` MANAGED LOCATION 's3://b/o\\'neil'"]

def test_glob_exclusions_keep_normal_schemas(aws):
    m = mod(aws)
    for s in ("customers", "payments", "atmp_metrics", "customer_tmpl"):
        assert m.mapper().schema_mapping(s) is not None
    assert m.mapper().schema_mapping("tmp_scratch") is None

def test_delete_of_excluded_table_is_ignored_not_crash(aws):
    m = mod(aws)
    r = m.lambda_handler(ev("DeleteTable", {"databaseName": "tmp_scratch", "name": "x"}), None)
    assert r["statusCode"] == 204 and q(aws) == []
    m.lambda_handler(ev("BatchDeleteTable", {"databaseName": "tmp_scratch", "tablesToDelete": ["x", "keep"]}), None)
    assert q(aws) == ["DROP TABLE IF EXISTS `main`.`tmp_scratch`.`keep`"]

def test_view_uses_creation_db_and_leaves_system_refs(aws):
    m = mod(aws)
    mk(aws, "reporting_spark", "v", loc="", table_type="VIRTUAL_VIEW",
       ViewOriginalText="SELECT o.id FROM orders o JOIN system.information_schema.tables t ON 1=1",
       ViewExpandedText="x", params={"view.catalogAndNamespace.numParts": "2",
       "view.catalogAndNamespace.part.0": "spark_catalog", "view.catalogAndNamespace.part.1": "sales_spark"})
    m.lambda_handler(ev("CreateTable", {"databaseName": "reporting_spark", "tableInput": {"name": "v"}}), None)
    (sql,) = q(aws)
    print(sql)
    assert "`main`.`sales`.`orders`" in sql and "system.information_schema.tables" in sql

def test_legacy_parquet_upgrade_preserves_fields_and_partitions(aws):
    m = mod(aws)
    mk(aws, "raw", "events", Description="business critical", Owner="data-eng", Retention=7,
       cols=[{"Name": "id", "Type": "bigint", "Comment": "pk"}, {"Name": "v", "Type": "varchar(10)"}],
       parts=[{"Name": "dt", "Type": "string"}],
       serde={"SerializationLibrary": "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"})
    m.lambda_handler(ev("CreateTable", {"databaseName": "raw", "tableInput": {"name": "events"}}), None)
    t = aws.glue.get_table(DatabaseName="raw", Name="events")["Table"]
    p = t["Parameters"]
    assert t["Description"] == "business critical" and t["Owner"] == "data-eng"
    assert p["spark.sql.sources.schema.partCol.0"] == "dt" and p["spark.sql.sources.provider"] == "parquet"
    fields = json.loads(p["spark.sql.sources.schema"])["fields"]
    assert [f["type"] for f in fields] == ["long", "string", "string"] and fields[0]["metadata"] == {"comment": "pk"}

def test_unsupported_hive_type_skips_upgrade_but_still_syncs(aws):
    m = mod(aws)
    mk(aws, "raw", "odd", cols=[{"Name": "u", "Type": "uniontype<int,string>"}],
       serde={"SerializationLibrary": "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"})
    m.lambda_handler(ev("CreateTable", {"databaseName": "raw", "tableInput": {"name": "odd"}}), None)
    assert "spark.sql.sources.provider" not in aws.glue.get_table(DatabaseName="raw", Name="odd")["Table"]["Parameters"]

def test_ignored_principal_in_code(aws):
    m = mod(aws); mk(aws, "s", "t")
    r = m.lambda_handler(ev("UpdateTable", {"databaseName": "s", "tableInput": {"name": "t"}},
        userIdentity={"sessionContext": {"sessionIssuer": {"arn": "arn:aws:iam::1:role/uc-glue-columns-lambda-role"}}}), None)
    assert r["statusCode"] == 204 and q(aws) == []

def test_omitted_request_parameters_bool_or_string(aws):
    m = mod(aws); mk(aws, "big", "wide")
    for omitted in (True, "true"):
        m.lambda_handler(ev("UpdateTable", {"omitted": omitted, "reason": "requestParameters too large"},
            resources=[{"type": "AWS::Glue::Table", "ARN": "arn:aws:glue:eu-central-1:1:table/big/wide"}]), None)
    assert len(q(aws)) == 2

def test_fifo_group_per_table(aws):
    fifo = aws.sqs.create_queue(QueueName="q.fifo", Attributes={"FifoQueue": "true"})["QueueUrl"]
    m = mod(aws, QUEUE_URL=fifo); mk(aws, "s", "a"); mk(aws, "s", "b")
    for t in ("a", "b", "a"):
        m.lambda_handler(ev("CreateTable", {"databaseName": "s", "tableInput": {"name": t}}, eventID=f"e-{t}-{id(t)}"), None)
    r = aws.sqs.receive_message(QueueUrl=fifo, MaxNumberOfMessages=10, AttributeNames=["MessageGroupId"])
    groups = [x["Attributes"]["MessageGroupId"] for x in r["Messages"]]
    assert len(set(groups)) == 2

# ---------------- initial sync
class FakeSpark:
    def __init__(self, ext=("s3://b",)):
        self.ext = ext; self.sqls = []
    def sql(self, q):
        self.sqls.append(q)
        if q.startswith("SHOW EXTERNAL LOCATIONS"):
            return types.SimpleNamespace(collect=lambda: [types.SimpleNamespace(url=u) for u in self.ext])
        return types.SimpleNamespace(collect=lambda: [])

def test_initial_sync_end_to_end(aws):
    sys.modules.pop("initsync_fixed", None)
    m = load("initsync_fixed", "glue-uc/glue_unity_catalog_initial_sync/glue_unity_catalog_initial_sync/main.py")
    from uc_glue_sync_common.config import SyncConfig
    from uc_glue_sync_common.mapping import NameMapper
    for db in ("customers", "payments_spark", "tmp_x", "dev_orders_spark"):
        aws.glue.create_database(DatabaseInput={"Name": db, "LocationUri": f"s3://b/{db}"})
        mk(aws, db, "t1")
    mk(aws, "customers", "legacy", serde={"SerializationLibrary": "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"},
       parts=[{"Name": "dt", "Type": "string"}])
    mk(aws, "customers", "outside", loc="s3://other-bucket/x")
    spark = FakeSpark()
    enq = m.Enqueuer(aws.sqs, aws.queue_url, dry_run=False)
    s = m.InitialSync(spark, NameMapper(SyncConfig.from_dict(CFG)), aws.glue, enq, False, True)
    s.run(set(), skip_existing=True, skip_schema_creation=False, max_threads=4)
    msgs = [json.loads(b) for b in drain(aws.sqs, aws.queue_url)]
    qs = sorted(x["query"] for x in msgs)
    print(json.dumps(s.stats), *qs, sep="\n")
    assert len(qs) == 4 and all(x["tags"]["source"] == "glue-uc-initial-sync" for x in msgs)
    assert any("`dev`.`dev_orders`.`t1`" in x for x in qs) and any("`main`.`payments`.`t1`" in x for x in qs)
    assert not any("tmp_x" in x for x in qs) and not any("outside" in x for x in qs)
    p = aws.glue.get_table(DatabaseName="customers", Name="legacy")["Table"]["Parameters"]
    assert p["spark.sql.sources.schema.partCol.0"] == "dt"
    assert any(x.startswith("CREATE SCHEMA IF NOT EXISTS `main`.`customers` MANAGED LOCATION 's3://b/customers'") for x in spark.sqls)

def test_register_mode_sql(aws):
    m = mod(aws, SYNC_MODE="register")
    mk(aws, "sales_spark", "pq", loc="s3://b/x-__PLACEHOLDER__", params={"spark.sql.sources.provider": "parquet"},
       serde={"Parameters": {"path": "s3://b/real/pq"}}, parts=[{"Name": "dt", "Type": "string"}],
       cols=[{"Name": "id", "Type": "int"}, {"Name": "amt", "Type": "decimal(10,2)"}])
    mk(aws, "sales_spark", "dl", params={"spark.sql.sources.provider": "delta"}, serde={"Parameters": {"path": "s3://b/real/dl"}})
    m.lambda_handler(ev("CreateTable", {"databaseName": "sales_spark", "tableInput": {"name": "pq"}}), None)
    m.lambda_handler(ev("CreateTable", {"databaseName": "sales_spark", "tableInput": {"name": "dl"}}), None)
    m.lambda_handler(ev("UpdateTable", {"databaseName": "sales_spark", "tableInput": {"name": "pq"}}), None)
    msgs = [json.loads(b) for b in drain(aws.sqs, aws.queue_url)]
    print(*[x["query"] for x in msgs], sep="\n")
    assert msgs[0]["query"] == "CREATE TABLE IF NOT EXISTS `main`.`sales`.`pq` (`id` int, `amt` decimal(10,2), `dt` string) USING PARQUET PARTITIONED BY (`dt`) LOCATION 's3://b/real/pq'"
    assert msgs[1]["query"] == "CREATE TABLE IF NOT EXISTS `main`.`sales`.`dl` USING DELTA LOCATION 's3://b/real/dl'"
    assert msgs[2]["op"] == "reconcile_columns" and msgs[2]["columns"] == [["id", "int"], ["amt", "decimal(10,2)"]]
    assert msgs[2]["register_sql"] == msgs[0]["query"]   # lets the executor create the table if UC never got it

def test_register_mode_delta_update_is_idempotent_create(aws):
    m = mod(aws, SYNC_MODE="register")
    mk(aws, "sales_spark", "dl", params={"spark.sql.sources.provider": "delta"}, serde={"Parameters": {"path": "s3://b/real/dl"}})
    m.lambda_handler(ev("UpdateTable", {"databaseName": "sales_spark", "tableInput": {"name": "dl"}}), None)
    msgs = [json.loads(b) for b in drain(aws.sqs, aws.queue_url)]
    assert [x["query"] for x in msgs] == ["CREATE TABLE IF NOT EXISTS `main`.`sales`.`dl` USING DELTA LOCATION 's3://b/real/dl'"]

def test_sync_mode_delta_update_still_ignored(aws):
    m = mod(aws, SYNC_MODE="sync")
    mk(aws, "sales_spark", "dl", params={"spark.sql.sources.provider": "delta"}, serde={"Parameters": {"path": "s3://b/real/dl"}})
    assert m.lambda_handler(ev("UpdateTable", {"databaseName": "sales_spark", "tableInput": {"name": "dl"}}), None)["statusCode"] == 204
