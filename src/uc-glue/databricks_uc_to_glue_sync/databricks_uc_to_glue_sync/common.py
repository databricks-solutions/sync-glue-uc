import hashlib

from pyspark.sql import DataFrame
from pyspark.sql.functions import col, concat, lit, sha2


def is_table_not_found_error(err: Exception) -> bool:
    msg = str(err)
    return "TABLE_OR_VIEW_NOT_FOUND" in msg or "cannot be found" in msg


def sql_literal(value: str) -> str:
    # Spark SQL concatenates adjacent literals ('o''hare' == 'ohare'); escape with backslashes instead.
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"


def sql_ident(value: str) -> str:
    return "`" + value.replace("`", "``") + "`"


def sha256_hex(s: str) -> str:
    return hashlib.sha256(s.encode("utf-8")).hexdigest()


def with_publish_event_id(df: DataFrame) -> DataFrame:
    """Add publish_event_id column = SHA256(catalog.schema.table|schema_hash) if not present."""
    if "publish_event_id" in df.columns:
        return df
    return df.withColumn(
        "publish_event_id",
        sha2(
            concat(col("catalog"), lit("."), col("schema"), lit("."), col("table_name"), lit("|"), col("schema_hash")),
            256,
        ),
    )


def table_exists(spark, fqn: str) -> bool:
    """Spark Connect (serverless) resolves spark.read.table() lazily, so TABLE_OR_VIEW_NOT_FOUND only surfaces
    at the first action - outside the callers' try/except. Check explicitly instead."""
    try:
        return bool(fqn) and spark.catalog.tableExists(fqn)
    except Exception:
        return False


def maybe_persist(df: DataFrame) -> DataFrame:
    """persist()/cache() raise NOT_SUPPORTED_WITH_SERVERLESS on serverless; correctness must not depend on them."""
    from pyspark.storagelevel import StorageLevel
    try:
        return df.persist(StorageLevel.MEMORY_AND_DISK)
    except Exception as e:
        if "NOT_SUPPORTED_WITH_SERVERLESS" in str(e) or "PERSIST" in str(e).upper():
            return df
        raise
