"""Helpers for safe Glue UpdateTable calls and Spark datasource metadata."""
import math

# Every field of a Glue Table that is also a valid TableInput field. Copying all of them keeps
# Description, Owner, Retention, view text, TargetTable etc. intact on every UpdateTable.
_TABLE_INPUT_FIELDS = ("Name", "Description", "Owner", "LastAccessTime", "LastAnalyzedTime", "Retention",
                       "StorageDescriptor", "PartitionKeys", "ViewOriginalText", "ViewExpandedText", "TableType",
                       "Parameters", "TargetTable", "ViewDefinition")
SCHEMA_PART_LENGTH = 4000  # Spark's spark.sql.sources.schemaStringLengthThreshold default


def table_input_from(table: dict) -> dict:
    import copy
    return {k: copy.deepcopy(table[k]) for k in _TABLE_INPUT_FIELDS if k in table}


def set_spark_schema(params: dict, schema_json: str, partition_cols=()) -> None:
    """Replace the spark.sql.sources.schema* keys. Removal happens FIRST so the partition-column
    keys written below survive."""
    for k in [k for k in params if k.startswith("spark.sql.sources.schema")]:
        del params[k]
    if len(schema_json) <= SCHEMA_PART_LENGTH:
        params["spark.sql.sources.schema"] = schema_json
    else:
        n = math.ceil(len(schema_json) / SCHEMA_PART_LENGTH)
        params["spark.sql.sources.schema.numParts"] = str(n)
        for i in range(n):
            params[f"spark.sql.sources.schema.part.{i}"] = schema_json[i * SCHEMA_PART_LENGTH:(i + 1) * SCHEMA_PART_LENGTH]
    if partition_cols:
        params["spark.sql.sources.schema.numPartCols"] = str(len(partition_cols))
        for i, c in enumerate(partition_cols):
            params[f"spark.sql.sources.schema.partCol.{i}"] = c


def stored_spark_schema(params: dict):
    if "spark.sql.sources.schema" in params:
        return params["spark.sql.sources.schema"]
    try:
        n = int(params["spark.sql.sources.schema.numParts"])
        return "".join(params[f"spark.sql.sources.schema.part.{i}"] for i in range(n))
    except (KeyError, ValueError, TypeError):
        return None


def is_view(table: dict) -> bool:
    return table.get("TableType") == "VIRTUAL_VIEW"


def is_presto_view(table: dict) -> bool:
    return (table.get("Parameters") or {}).get("presto_view") == "true"


def provider(table: dict) -> str:
    return ((table.get("Parameters") or {}).get("spark.sql.sources.provider") or "").lower()


def is_legacy_parquet(table: dict) -> bool:
    serde = ((table.get("StorageDescriptor") or {}).get("SerdeInfo") or {}).get("SerializationLibrary")
    return serde == "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe" and provider(table) != "parquet"


def view_default_database(table: dict) -> str:
    """The database Spark used to resolve unqualified names when the view was created."""
    p = table.get("Parameters") or {}
    n = p.get("view.catalogAndNamespace.numParts")
    if n and n.isdigit() and int(n) >= 2:
        return p.get(f"view.catalogAndNamespace.part.{int(n) - 1}") or table["DatabaseName"]
    return p.get("view.currentDatabase") or table["DatabaseName"]


def table_location(table: dict):
    sd = table.get("StorageDescriptor") or {}
    path = ((sd.get("SerdeInfo") or {}).get("Parameters") or {}).get("path")
    return path or sd.get("Location")


_REGISTERABLE = ("delta", "parquet", "orc", "json", "csv", "avro", "text")


def register_sql(table: dict, target_fqn: str, quote_ident, quote_literal):
    """CREATE TABLE IF NOT EXISTS <uc> ... LOCATION <path> built from Glue metadata.
    Alternative to SYNC for workspaces where SYNC cannot be used (SYNC reports DBFS_ROOT_LOCATION when legacy DBFS
    is disabled). Needs no DBFS: the table is registered at its own S3 location through a UC external location."""
    prov = provider(table) or ("parquet" if is_legacy_parquet(table) else "")
    if prov not in _REGISTERABLE:
        raise ValueError(f"provider {prov or 'hive-serde'!r} cannot be registered as a UC external table")
    loc = table_location(table)
    if prov == "delta":
        return f"CREATE TABLE IF NOT EXISTS {target_fqn} USING DELTA LOCATION {quote_literal(loc)}"
    sd = table.get("StorageDescriptor") or {}
    parts = table.get("PartitionKeys") or []
    cols = ", ".join(f"{quote_ident(c['Name'])} {c['Type']}" for c in list(sd.get("Columns") or []) + list(parts))
    part = f" PARTITIONED BY ({', '.join(quote_ident(p['Name']) for p in parts)})" if parts else ""
    return f"CREATE TABLE IF NOT EXISTS {target_fqn} ({cols}) USING {prov.upper()}{part} LOCATION {quote_literal(loc)}"


def get_table_or_none(glue, database: str, name: str):
    """Glue GetTable that returns None for a missing table, including under Lake Formation, where GetTable on a
    table that no longer exists fails with AccessDenied (grants only cover existing tables). On AccessDenied the
    database is listed (Lake Formation filters it to what the caller may see) to tell 'gone' from 'not permitted'.
    If even the listing is denied, the error propagates so the caller retries instead of acting on a guess."""
    from botocore.exceptions import ClientError
    try:
        return glue.get_table(DatabaseName=database, Name=name)["Table"]
    except ClientError as e:
        code = e.response.get("Error", {}).get("Code")
        if code == "EntityNotFoundException":
            return None
        if code != "AccessDeniedException":
            raise
        for page in glue.get_paginator("get_tables").paginate(DatabaseName=database, Expression=name):
            for t in page.get("TableList", []):
                if t["Name"].lower() == name.lower():
                    raise   # visible in the listing but GetTable denied: a real permission problem
        return None
