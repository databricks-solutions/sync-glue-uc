import json
import time

from pyspark.sql import SparkSession

from .common import sql_ident, sql_literal
from .runtime import AwsClientFactory


class UcMetadataService:
    def __init__(self, spark: SparkSession, aws_client_factory: AwsClientFactory) -> None:
        self._spark = spark
        self._aws_client_factory = aws_client_factory
        self._glue_client = None

    def _glue(self):
        if self._glue_client is None:
            self._glue_client = self._aws_client_factory.create_client("glue")
        return self._glue_client

    def glue_table_exists(self, glue_schema_name: str, table_name: str) -> bool:
        glue = self._glue()
        try:
            glue.get_table(DatabaseName=glue_schema_name, Name=table_name)
            return True
        except glue.exceptions.EntityNotFoundException:
            return False
        except Exception as e:
            if "EntityNotFoundException" in str(e):
                return False
            raise

    def glue_columns(self, glue_schema_name: str, table_name: str):
        """[(name, type)] of the Glue table's data + partition columns, lower-cased; None if unavailable."""
        try:
            t = self._glue().get_table(DatabaseName=glue_schema_name, Name=table_name)["Table"]
        except Exception:
            return None
        cols = (t.get("StorageDescriptor") or {}).get("Columns", []) + (t.get("PartitionKeys") or [])
        return sorted((c["Name"].lower(), c["Type"].lower().replace(" ", "")) for c in cols)

    def uc_columns_as_glue(self, uc_catalog_name: str, uc_schema_name: str, uc_table_name: str):
        """UC schema rendered with the same type mapping the columns Lambda applies; None if not representable."""
        import json as _json
        from uc_glue_sync_common.hive_types import UnsupportedTypeError, spark_to_hive
        table_fqn = f"{sql_ident(uc_catalog_name)}.{sql_ident(uc_schema_name)}.{sql_ident(uc_table_name)}"
        try:
            fields = _json.loads(self._spark.table(table_fqn).schema.json())["fields"]
            return sorted((f["name"].lower(), spark_to_hive(f["type"])) for f in fields)
        except UnsupportedTypeError:
            return None

    def list_glue_databases(self) -> list[str]:
        names: list[str] = []
        for page in self._glue().get_paginator("get_databases").paginate():
            names.extend(d["Name"] for d in page.get("DatabaseList", []))
        return names

    def batch_glue_databases_exist(self, database_names: set[str]) -> dict[str, bool]:
        """Return whether each requested Glue database exists."""
        glue = self._glue()
        result: dict[str, bool] = {}
        for database_name in database_names:
            try:
                glue.get_database(Name=database_name)
                result[database_name] = True
            except glue.exceptions.EntityNotFoundException:
                result[database_name] = False
        return result

    def _get_tables_in_database(self, db_name: str) -> set[str] | None:
        """Fetch all table names in a Glue database via paginated get_tables.

        Returns None if the database doesn't exist (caller should mark all tables as False).
        """
        glue = self._glue()
        table_names: set[str] = set()
        try:
            paginator = glue.get_paginator("get_tables")
            for page in paginator.paginate(DatabaseName=db_name):
                for t in page.get("TableList", []):
                    table_names.add(t["Name"])
        except Exception as e:
            if "EntityNotFoundException" in str(e):
                return None
            raise
        return table_names

    def _check_tables_individually(
        self, db_name: str, table_names: list[str], result: dict[tuple[str, str], bool]
    ) -> None:
        for t in table_names:
            try:
                result[(db_name, t)] = self.glue_table_exists(db_name, t)
            except Exception as e:
                print(f"⚠️ glue_table_exists failed for {db_name}.{t}: {e}")
                result[(db_name, t)] = False

    def batch_glue_tables_exist(self, tables_by_database: dict[str, list[str]]) -> dict[tuple[str, str], bool]:
        """Check existence of multiple Glue tables, choosing strategy per database.

        - < 15 tables to check: individual get_table calls (avoids listing large databases)
        - >= 15 tables to check: list all tables via get_tables paginator, then check membership

        Args:
            tables_by_database: {glue_database_name: [table_name, ...]}

        Returns:
            {(database, table): exists_bool} for every input pair.
        """
        _LIST_ALL_THRESHOLD = 15
        result: dict[tuple[str, str], bool] = {}

        for db_name, table_names in tables_by_database.items():
            if len(table_names) < _LIST_ALL_THRESHOLD:
                self._check_tables_individually(db_name, table_names, result)
            else:
                try:
                    existing = self._get_tables_in_database(db_name)
                    if existing is None:
                        # Database doesn't exist — all tables are absent
                        for t in table_names:
                            result[(db_name, t)] = False
                    else:
                        for t in table_names:
                            result[(db_name, t)] = t in existing
                except Exception as e:
                    print(f"⚠️ get_tables failed for {db_name}, falling back to individual checks: {e}")
                    self._check_tables_individually(db_name, table_names, result)

        return result

    def describe_table_extended_json(self, uc_catalog_name: str, uc_schema_name: str, uc_table_name: str) -> dict:
        table_fqn = f"{sql_ident(uc_catalog_name)}.{sql_ident(uc_schema_name)}.{sql_ident(uc_table_name)}"
        row = self._spark.sql(f"DESCRIBE TABLE EXTENDED {table_fqn} AS JSON").collect()[0]
        payload = row.asDict(recursive=True)
        json_blob = payload.get("json_metadata")
        if json_blob is None and payload:
            json_blob = next(iter(payload.values()))
        if json_blob is None:
            raise RuntimeError(f"DESCRIBE TABLE EXTENDED AS JSON returned no payload for {table_fqn}")
        return json.loads(json_blob)

    def show_create_table_statement(self, uc_catalog_name: str, uc_schema_name: str, uc_table_name: str) -> str:
        table_fqn = f"{sql_ident(uc_catalog_name)}.{sql_ident(uc_schema_name)}.{sql_ident(uc_table_name)}"
        rows = self._spark.sql(f"SHOW CREATE TABLE {table_fqn}").collect()
        if not rows:
            raise RuntimeError(f"SHOW CREATE TABLE returned no rows for {table_fqn}")
        payload = rows[0].asDict(recursive=True)
        create_stmt = payload.get("createtab_stmt")
        if create_stmt is None and payload:
            create_stmt = next(iter(payload.values()))
        if not create_stmt:
            raise RuntimeError(f"SHOW CREATE TABLE returned empty statement for {table_fqn}")
        return create_stmt

    def construct_create_glue_table_sql(
        self,
        uc_catalog_name: str,
        uc_schema_name: str,
        uc_table_name: str,
        glue_schema_name: str,
    ) -> str:
        """Build the hive_metastore CREATE TABLE from structured metadata.

        Not parsed from SHOW CREATE TABLE: current runtimes emit clauses such as
        DEFAULT COLLATION UTF8_BINARY and CLUSTER BY AUTO that sqlglot cannot parse (it falls back to an
        opaque Command)."""
        details = self.describe_table_extended_json(uc_catalog_name, uc_schema_name, uc_table_name)
        provider = (details.get("provider") or "").lower()
        location = details.get("location")
        if not location:
            raise RuntimeError("table has no storage location (views are not supported)")
        if provider not in ("delta", "parquet", "orc", "json", "csv", "avro", "text"):
            raise RuntimeError(f"provider {provider!r} cannot be registered in the Hive metastore")
        target = f"hive_metastore.{sql_ident(glue_schema_name)}.{sql_ident(uc_table_name)}"
        comment = details.get("comment")
        comment_sql = f" COMMENT {sql_literal(comment)}" if comment else ""
        if provider == "delta":
            # Schema, partitioning and properties come from the Delta log.
            return f"CREATE TABLE IF NOT EXISTS {target} USING DELTA LOCATION {sql_literal(location)}{comment_sql}"
        table_fqn = f"{sql_ident(uc_catalog_name)}.{sql_ident(uc_schema_name)}.{sql_ident(uc_table_name)}"
        fields = self._spark.table(table_fqn).schema.fields
        cols = ", ".join(
            f"{sql_ident(f.name)} {f.dataType.simpleString()}"
            + (f" COMMENT {sql_literal(f.metadata['comment'])}" if f.metadata.get("comment") else "")
            for f in fields)
        parts = details.get("partition_columns") or []
        part_sql = f" PARTITIONED BY ({', '.join(sql_ident(p) for p in parts)})" if parts else ""
        return (f"CREATE TABLE IF NOT EXISTS {target} ({cols}) USING {provider.upper()}{part_sql} "
                f"LOCATION {sql_literal(location)}{comment_sql}")

    def build_table_update_message(
        self,
        uc_catalog_name: str,
        uc_schema_name: str,
        uc_table_name: str,
        glue_schema_name: str,
    ) -> dict:
        table_fqn = f"{sql_ident(uc_catalog_name)}.{sql_ident(uc_schema_name)}.{sql_ident(uc_table_name)}"
        spark_schema = self._spark.table(table_fqn).schema.json()
        table_metadata = self.describe_table_extended_json(uc_catalog_name, uc_schema_name, uc_table_name)

        return {
            "schema_name": glue_schema_name,
            "table_name": uc_table_name,
            "spark_schema": spark_schema,
            "partition_columns": table_metadata.get("partition_columns", []),
            "table_comment": table_metadata.get("comment"),
            "updated_at": str(time.time_ns() // 1_000_000),
        }
