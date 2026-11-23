"""Rewrite a Glue (Spark) view body so every Hive-metastore table reference points at its UC name."""
import sqlglot
from sqlglot import exp

from .mapping import NameMapper


class ViewRewriteError(ValueError):
    pass


def rewrite_view_sql(view_sql: str, default_db: str, mapper: NameMapper) -> str:
    """* Unqualified names resolve against `default_db` (the view's creation-time current database,
         see glue_tables.view_default_database), not the database the view lives in.
       * Only references with no catalog or an HMS alias (hive_metastore/spark_catalog) are rewritten;
         system.*, other UC catalogs and path-based sources (parquet.`s3://...`) are left alone.
       * Table-valued functions (range(), explode() in FROM, read_files()) are not tables.
       * References to excluded Glue schemas raise, instead of producing a view over a table that was never synced."""
    try:
        parsed = sqlglot.parse_one(view_sql, read="databricks")
    except sqlglot.errors.ParseError as e:
        raise ViewRewriteError(f"cannot parse view SQL: {e}") from e
    if parsed is None:
        raise ViewRewriteError("empty view SQL")

    cte_names = {cte.alias_or_name.lower() for cte in parsed.find_all(exp.CTE)}
    hms = {c.lower() for c in mapper.cfg.hms_catalog_names}
    path_formats = {"parquet", "delta", "json", "csv", "orc", "avro", "text", "binaryfile"}

    for t in list(parsed.find_all(exp.Table)):
        if isinstance(t.this, (exp.Anonymous, exp.Func)) or t.args.get("this") is None:
            continue                                   # table-valued function
        name = t.name
        db = t.db
        catalog = t.catalog
        if not db and name.lower() in cte_names:
            continue
        if catalog and catalog.lower() not in hms:
            continue                                   # already a UC/system/foreign reference
        if not catalog and db and db.lower() in path_formats and ("/" in name or ":" in name):
            continue                                   # parquet.`s3://bucket/path`
        if isinstance(t.parent, exp.Hint) or t.find_ancestor(exp.Hint):
            continue
        source_db = db or default_db
        mapped = mapper.table_mapping(source_db, name)
        if mapped is None:
            raise ViewRewriteError(f"view references excluded table {source_db}.{name}")
        cat, sch, tbl = mapped
        t.set("catalog", exp.to_identifier(cat, quoted=True))
        t.set("db", exp.to_identifier(sch, quoted=True))
        t.set("this", exp.to_identifier(tbl, quoted=True))
    return parsed.sql(dialect="databricks")
