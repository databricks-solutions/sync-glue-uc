import json
import logging
import sys
import time

from botocore.exceptions import ClientError

from uc_glue_sync_common.config import SyncConfig
from uc_glue_sync_common.mapping import NameMapper
from uc_glue_sync_common.sql import literal


class PartitionTracker:
    def __init__(
        self,
        spark,
        dbutils,
        sqs,
        s3,
        sqs_queue_url,
        mapping_table,
        target_catalogs,
        target_schemas,
        skip_schemas,
        dry_run,
        glue=None,
        sync_config_json=None,
        allow_partition_drops=False,
    ):
        self.spark = spark
        self.dbutils = dbutils
        self.sqs = sqs
        self.s3 = s3
        self.sqs_queue_url = sqs_queue_url
        self.mapping_table = mapping_table
        self.target_catalogs = target_catalogs
        self.target_schemas = target_schemas
        self.skip_schemas = skip_schemas
        # argparse hands us strings: "false" must not be truthy
        self.dry_run = dry_run if isinstance(dry_run, bool) else str(dry_run).strip().lower() in ("1", "true", "yes", "y")
        self.glue = glue
        self.allow_partition_drops = allow_partition_drops

        self.logger = logging.getLogger(__name__)
        self.logger.setLevel(logging.INFO)

        if not self.logger.handlers:
            handler = logging.StreamHandler(sys.stdout)
            handler.setLevel(logging.INFO)
            handler.setFormatter(logging.Formatter("%(asctime)s - %(levelname)s - %(message)s"))
            self.logger.addHandler(handler)

        self.s3_requests_counter = 0

        self.mapping_cache = {}
        self.recent_actions = set()
        # Rule-based fallback (same sync_config as every other component) for UC schemas without an explicit row.
        self.mapper = NameMapper(SyncConfig.load(sync_config_json, dbutils)) if sync_config_json else None
        self._glue_databases = None

    def _build_mapping_cache(self):
        self._glue_databases = None   # re-list each pass so new Glue databases are picked up
        if not self.mapping_table:
            self.mapping_cache = {}
            return None
        try:
            df = (
                self.spark.table(self.mapping_table)
                .where("table_name IS NULL")   # schema-level rows; table-level overrides don't apply to partitions
                .select("unity_catalog_catalog", "unity_catalog_schema", "glue_schema")
                .collect()
            )
            self.mapping_cache = {(r["unity_catalog_catalog"].lower(), r["unity_catalog_schema"].lower()): r["glue_schema"]
                                  for r in df}
        except Exception as e:
            self.logger.warning(f"Mapping table {self.mapping_table} not readable ({e!r}); using sync_config rules only")
            self.mapping_cache = {}
        return None

    def _list_glue_databases(self):
        if self._glue_databases is None:
            names = []
            if self.glue is not None:
                for page in self.glue.get_paginator("get_databases").paginate():
                    names += [d["Name"] for d in page.get("DatabaseList", []) if not d.get("TargetDatabase")]
            self._glue_databases = names
        return self._glue_databases

    def _resolve_glue_schema(self, uc_cat, uc_sch):
        """Explicit mapping row first, then the forward sync_config rules applied in reverse."""
        explicit = self.mapping_cache.get((uc_cat.lower(), uc_sch.lower()))
        if explicit:
            return explicit, "mapping table"
        if self.mapper is None:
            return None, "no mapping row and no sync_config"
        candidates = self.mapper.glue_candidates(uc_cat, uc_sch, self._list_glue_databases())
        if len(candidates) == 1:
            return candidates[0], "sync_config rules"
        if not candidates:
            return None, "no Glue database maps to this schema"
        return None, f"ambiguous: Glue databases {candidates} all map here; add a mapping-table row"

    def _send_to_sqs(self, message_body):
        try:
            if self.dry_run:
                self.logger.info(f"DRY RUN: Message would be sent to SQS: {message_body}")
            else:
                self.logger.info(f"Sending message to SQS: {message_body}")
                kwargs = {"QueueUrl": self.sqs_queue_url,
                          "MessageBody": json.dumps({"query": message_body, "tags": {"source": "uc-glue-partition-tracker"}})}
                if self.sqs_queue_url.endswith(".fifo"):
                    import hashlib
                    kwargs["MessageGroupId"] = hashlib.sha256(message_body.split(" PARTITION ")[0].encode()).hexdigest()
                    kwargs["MessageDeduplicationId"] = hashlib.sha256(message_body.encode()).hexdigest()
                self.sqs.send_message(**kwargs)
        except ClientError as e:
            self.logger.error(f"Error sending message to SQS: {repr(e)}")
            pass

    def _get_s3_partitions(self, root_path, partition_columns):
        self.logger.info(f" Getting partitions for {root_path}")

        partitions = set()
        paths = [root_path]

        for level in range(len(partition_columns)):
            next_level_paths = []

            for path in paths:
                self.s3_requests_counter += 1
                for item in self.dbutils.fs.ls(path):
                    if item.name.startswith(f"{partition_columns[level]}="):
                        if item.isDir():
                            if level == len(partition_columns) - 1:
                                partition_path = item.path.removeprefix(root_path)
                                partitions.add(partition_path.strip("/"))
                            else:
                                next_level_paths.append(item.path)

            paths = next_level_paths

        return partitions

    def _get_uc_partition_columns(self, full_table_name):
        df = self.spark.sql(f"DESCRIBE TABLE EXTENDED {full_table_name} AS JSON")
        table_metadata = json.loads(df.collect()[0][0])

        return table_metadata.get("partition_columns", [])

    def _get_glue_partitions(self, target_hive_table, partition_columns):
        """Existing Glue partitions as 'k=v/k2=v2'. Uses the Glue API when available (no Glue-backed cluster needed);
        falls back to SHOW PARTITIONS on hive_metastore."""
        if self.glue is None:
            return self._get_hive_partitions(target_hive_table)
        db, tbl = [p.strip("`") for p in target_hive_table.split(".", 1)[1].split("`.`")]
        out = set()
        for page in self.glue.get_paginator("get_partitions").paginate(DatabaseName=db, TableName=tbl):
            for part in page.get("Partitions", []):
                # compare in the same form as the S3 listing: Hive path-escaping of partition values
                out.add("/".join(f"{c}={_hive_escape(v)}" for c, v in zip(partition_columns, part["Values"])))
        return out

    def _get_hive_partitions(self, full_table_name):
        rows = self.spark.sql(f"SHOW PARTITIONS {full_table_name}").collect()
        return {r[0] for r in rows}

    def _parse_partition_to_sql(self, partition_path):
        from urllib.parse import unquote
        sql_parts = []
        for p in partition_path.split("/"):
            if "=" in p:
                k, v = p.split("=", 1)
                v = unquote(v).replace("\\", "\\\\").replace("'", "\\'")   # Hive path-escapes values
                sql_parts.append(f"`{k.replace('`', '``')}`='{v}'")
        return ", ".join(sql_parts)

    def _glue_partition_locations(self, glue_schema, table_name, partition_columns):
        """{ 'k=v/k2=v2': location } for every Glue partition (None if Glue access is not configured)."""
        if self.glue is None:
            return None
        out = {}
        for page in self.glue.get_paginator("get_partitions").paginate(DatabaseName=glue_schema, TableName=table_name):
            for part in page.get("Partitions", []):
                spec = "/".join(f"{c}={v}" for c, v in zip(partition_columns, part["Values"]))
                out[spec] = (part.get("StorageDescriptor") or {}).get("Location")
        return out

    def _get_source_tables(self):
        where_clauses = [
            "t.data_source_format IS DISTINCT FROM 'DELTA'",
            "t.table_type = 'EXTERNAL'",
            "t.storage_path IS NOT NULL",
        ]

        catalogs = [c.strip() for c in self.target_catalogs.split(",") if c.strip()]
        if not catalogs:
            raise ValueError("--target_catalogs must list at least one Unity Catalog catalog")
        where_clauses.append(f"t.table_catalog IN ({','.join(literal(c) for c in catalogs)})")

        if self.target_schemas:
            schemas = [s.strip() for s in self.target_schemas.split(",") if s.strip()]
            where_clauses.append(f"t.table_schema IN ({','.join(literal(s) for s in schemas)})")

        if self.skip_schemas:
            for skip_schema in (s.strip() for s in self.skip_schemas.split(",") if s.strip()):
                where_clauses.append(f"t.table_schema NOT LIKE {literal(skip_schema)}")

        query = f"""
            SELECT DISTINCT
                t.table_catalog,
                t.table_schema,
                t.table_name,
                t.storage_path
            FROM
                system.information_schema.tables t
            JOIN system.information_schema.columns c
                ON c.table_catalog = t.table_catalog
                AND c.table_schema = t.table_schema
                AND c.table_name = t.table_name
                AND c.partition_index IS NOT NULL
            WHERE {' AND '.join(where_clauses)}
        """

        self.logger.info(f"Source tables query: {query}")
        return self.spark.sql(query).collect()

    def _analyse_table(self, source_uc_table, target_hive_table, storage_path):
        partition_columns = self._get_uc_partition_columns(source_uc_table)

        if not partition_columns:
            self.logger.info(f" No partition columns found for {source_uc_table}")
            return

        s3_partitions = set(self._get_s3_partitions(storage_path, partition_columns))
        if not s3_partitions:
            self.logger.info(f" No partitions found in S3 for {storage_path}")
            return

        self.logger.info(f" Number of partitions found in S3: {len(s3_partitions)}")

        hive_partitions = self._get_glue_partitions(target_hive_table, partition_columns)
        self.logger.info(f" Number of existing partitions in Glue: {len(hive_partitions)}")

        to_add = s3_partitions - hive_partitions
        to_remove = hive_partitions - s3_partitions

        if not to_add and not to_remove:
            self.logger.info(" No partitions to add or remove")
            return

        self.logger.info(f" Number of partitions to add: {len(to_add)}")
        self.logger.info(f" Number of partitions to remove: {len(to_remove)}")

        for part_spec in to_add:
            sql_vals = self._parse_partition_to_sql(part_spec)
            location = f"{storage_path.rstrip('/')}/{part_spec}"
            sql = f"ALTER TABLE {target_hive_table} ADD IF NOT EXISTS PARTITION ({sql_vals}) LOCATION '{location}'"

            self._send_to_sqs(sql)

        if to_remove and not self.allow_partition_drops:
            self.logger.info(f" Not dropping {len(to_remove)} Glue partition(s) missing under the table root "
                             f"(allow_partition_drops is off; they may use custom locations)")
            to_remove = set()
        elif to_remove:
            glue_schema, table_name = [x.strip("`") for x in target_hive_table.split(".")[1:3]]
            locations = self._glue_partition_locations(glue_schema, table_name, partition_columns)
            root = storage_path.rstrip("/") + "/"
            if locations is None:
                self.logger.info(" Glue client not configured; refusing to drop partitions")
                to_remove = set()
            else:
                # Only drop partitions whose registered location is under the table root, i.e. really gone.
                to_remove = {p for p in to_remove if (locations.get(p) or root).rstrip("/").startswith(root.rstrip("/"))}

        for part_spec in to_remove:
            sql_vals = self._parse_partition_to_sql(part_spec)
            sql = f"ALTER TABLE {target_hive_table} DROP IF EXISTS PARTITION ({sql_vals})"

            self._send_to_sqs(sql)

    def execute(self):
        run_start_time = time.time_ns() / 1000_000
        self._build_mapping_cache()

        source_tables_start_time = time.time_ns() / 1000_000

        source_tables = self._get_source_tables()

        source_tables_end_time = time.time_ns() / 1000_000
        source_tables_millis = round(source_tables_end_time - source_tables_start_time)
        self.logger.info(f"Found {len(source_tables)} partitioned Unity Catalog tables to analyze.")
        self.logger.info(f"Time taken to find source tables: {source_tables_millis} miliseconds")

        success_count = 0
        error_count = 0

        for row in source_tables:
            uc_cat = row["table_catalog"]
            uc_sch = row["table_schema"]
            table_name = row["table_name"]
            storage_path = row["storage_path"]

            source_uc_table = f"`{uc_cat}`.`{uc_sch}`.`{table_name}`"

            try:
                glue_schema, how = self._resolve_glue_schema(uc_cat, uc_sch)
                if not glue_schema:
                    self.logger.info(f"Skipping {source_uc_table}: {how}.")
                    continue

                target_hive_table = f"hive_metastore.`{glue_schema}`.`{table_name}`"

                table_start_time = time.time_ns() / 1000_000
                self.logger.info(f"Analyzing: {source_uc_table} -> {target_hive_table}")

                self._analyse_table(source_uc_table, target_hive_table, storage_path)
                success_count += 1

                table_end_time = time.time_ns() / 1000_000
                table_millis = round(table_end_time - table_start_time)
                self.logger.info(f" Time taken: {table_millis} miliseconds")

                self.logger.info(f"Done analyzing: {source_uc_table}")
            except Exception as e:
                self.logger.error(f"Error analyzing table {source_uc_table}: {e!r}")
                error_count += 1
                continue

        run_end_time = time.time_ns() / 1000_000
        run_millis = round(run_end_time - run_start_time)

        self.logger.info(f"Total tables analyzed: {len(source_tables)}")
        self.logger.info(f"Error count: {error_count}")
        self.logger.info(f"Success count: {success_count}")
        self.logger.info(f"Total time taken: {run_millis} miliseconds")
        self.logger.info(f"Total S3 requests: {self.s3_requests_counter}")


# Characters Hive escapes in partition directory names (FileUtils.escapePathName).
_HIVE_ESCAPE = set('"#%\'*/:=?\\\x7f{[]^') | {chr(i) for i in range(1, 32)}


def _hive_escape(value: str) -> str:
    return "".join(f"%{ord(ch):02X}" if ch in _HIVE_ESCAPE else ch for ch in value)
