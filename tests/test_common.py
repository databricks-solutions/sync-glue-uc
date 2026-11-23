"""Shared package: mapping symmetry, exclusions, types round-trip, view rewrite."""
import json, sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src" / "common"))
import pytest
from uc_glue_sync_common.config import SyncConfig
from uc_glue_sync_common.mapping import NameMapper
from uc_glue_sync_common import hive_types as ht, glue_tables as gt, sql
from uc_glue_sync_common.views import rewrite_view_sql, ViewRewriteError

EXAMPLE_CFG = SyncConfig.from_dict({
    "default_catalog": "main", "catalog_rules": [{"glue_schema_prefix": "dev_", "catalog": "dev"}],
    "strip_schema_suffixes": ["_spark"], "schema_overrides": {"dev_meta": {"catalog": "main"}},
    "exclude_glue_schemas": ["tmp", "tmp_*", "*_tmp", "test_*"], "include_tables": ["tmp_scratch.keep"]})
M = NameMapper(EXAMPLE_CFG)

def test_forward_mapping():
    assert M.schema_mapping("web_analytics_spark") == ("main", "web_analytics")
    assert M.schema_mapping("dev_orders_spark") == ("dev", "dev_orders")
    assert M.schema_mapping("dev_meta") == ("main", "dev_meta")
    for s in ("customers", "payments", "events", "audit", "marketing", "attempts"):
        assert M.schema_mapping(s) == ("main", s)
    for s in ("tmp", "tmp_scratch", "orders_tmp", "test_x"):
        assert M.schema_mapping(s) is None
    assert M.table_mapping("tmp_scratch", "keep") == ("main", "tmp_scratch", "keep")

def test_reverse_mapping_is_derived_from_forward():
    dbs = ["sales", "sales_spark", "dev_x_spark", "tmp_sales"]
    assert M.glue_candidates("main", "sales", dbs) == ["sales", "sales_spark"]   # ambiguous -> caller must error
    assert M.glue_candidates("dev", "dev_x", dbs) == ["dev_x_spark"]
    assert M.glue_candidates("main", "tmp_sales", dbs) == []

def test_unknown_config_key_rejected():
    with pytest.raises(ValueError):
        SyncConfig.from_dict({"defualt_catalog": "x"})

@pytest.mark.parametrize("hive,spark", [
    ("int", "integer"), ("bigint", "long"), ("varchar(10)", "string"), ("char(3)", "string"),
    ("decimal(38,18)", "decimal(38,18)"), ("decimal", "decimal(10,0)"), ("timestamp_ntz", "timestamp_ntz")])
def test_hive_to_spark(hive, spark):
    assert ht.hive_to_spark(hive) == spark

def test_unknown_types_raise_both_ways():
    with pytest.raises(ht.UnsupportedTypeError):
        ht.hive_to_spark("uniontype<int,string>")
    with pytest.raises(ht.UnsupportedTypeError):
        ht.spark_to_hive("variant")

def test_nested_roundtrip():
    h = "array<struct<a:int,b:map<string,array<decimal(10,2)>>>>"
    assert ht.spark_to_hive(ht.hive_to_spark(h)) == h

def test_set_spark_schema_keeps_partition_cols_and_chunks():
    p = {"spark.sql.sources.schema.part.0": "old", "spark.sql.sources.schema.numParts": "9", "keep": "1"}
    big = json.dumps({"type": "struct", "fields": [{"name": f"c{i}", "type": "string"} for i in range(400)]})
    gt.set_spark_schema(p, big, ["dt", "hr"])
    assert p["keep"] == "1" and p["spark.sql.sources.schema.partCol.1"] == "hr"
    assert gt.stored_spark_schema(p) == big and int(p["spark.sql.sources.schema.numParts"]) > 1

def test_table_input_preserves_fields():
    t = {"Name": "t", "DatabaseName": "d", "Description": "x", "Owner": "o", "Retention": 3, "TableType": "VIRTUAL_VIEW",
         "ViewOriginalText": "SELECT 1", "ViewExpandedText": "SELECT 1", "CreateTime": "x", "CatalogId": "1",
         "StorageDescriptor": {"Columns": []}, "Parameters": {}}
    ti = gt.table_input_from(t)
    assert {"Description", "Owner", "Retention", "ViewOriginalText"} <= set(ti) and "CreateTime" not in ti

def test_view_default_db():
    t = {"DatabaseName": "reporting_spark", "Parameters": {"view.catalogAndNamespace.numParts": "2",
         "view.catalogAndNamespace.part.0": "spark_catalog", "view.catalogAndNamespace.part.1": "sales_spark"}}
    assert gt.view_default_database(t) == "sales_spark"
    assert gt.view_default_database({"DatabaseName": "x", "Parameters": {}}) == "x"

@pytest.mark.parametrize("src,expect,absent", [
    ("SELECT id FROM orders", "`main`.`sales`.`orders`", None),
    ("SELECT * FROM hive_metastore.dev_x_spark.t", "`dev`.`dev_x`.`t`", "hive_metastore"),
    ("SELECT * FROM spark_catalog.sales_spark.`web-orders`", "`main`.`sales`.`web-orders`", None),
    ("SELECT * FROM system.information_schema.tables", "system.information_schema.tables", "`main`"),
    ("SELECT * FROM gold.dim JOIN main.gold.fact f ON 1=1", "main.gold.fact", None),
    ("SELECT * FROM range(10)", "RANGE(10)", "`main`"),
    ("SELECT * FROM parquet.`s3://b/p`", "parquet.`s3://b/p`", "`main`"),
    ("WITH c AS (SELECT 1 x) SELECT * FROM c", "FROM c", "`main`"),
    ("SELECT /*+ BROADCAST(d) */ * FROM f JOIN d ON f.k = d.k", "BROADCAST(d)", None),
])
def test_view_rewrite(src, expect, absent):
    out = rewrite_view_sql(src, "sales_spark", M)
    print(out)
    assert expect in out
    if absent:
        assert absent not in out

def test_view_over_excluded_table_raises():
    with pytest.raises(ViewRewriteError):
        rewrite_view_sql("SELECT * FROM tmp_x.t", "sales_spark", M)

def test_sql_quoting():
    assert sql.fqn("hive_metastore", "s", "web-orders") == "`hive_metastore`.`s`.`web-orders`"
    assert sql.ident("a`b") == "`a``b`"
    assert sql.literal("s3://b/o'neil") == "'s3://b/o\\'neil'"


def test_get_table_or_none_lake_formation_semantics():
    import boto3, pytest
    from moto import mock_aws
    from botocore.exceptions import ClientError
    from uc_glue_sync_common.glue_tables import get_table_or_none
    with mock_aws():
        g = boto3.client("glue", region_name="eu-central-1")
        g.create_database(DatabaseInput={"Name": "d"})
        g.create_table(DatabaseName="d", TableInput={"Name": "t"})
        assert get_table_or_none(g, "d", "t")["Name"] == "t"
        assert get_table_or_none(g, "d", "gone") is None
        denied = ClientError({"Error": {"Code": "AccessDeniedException", "Message": "Insufficient Lake Formation permission(s)"}}, "GetTable")
        real = g.get_table
        g.get_table = lambda **kw: (_ for _ in ()).throw(denied)
        assert get_table_or_none(g, "d", "gone") is None        # LF hides a deleted table as AccessDenied
        with pytest.raises(ClientError):
            get_table_or_none(g, "d", "t")                    # listed but denied -> real permission problem
