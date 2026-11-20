import json
import time
import traceback
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from datetime import datetime

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, lit, row_number, when
from pyspark.sql.types import StringType, StructField, StructType
from pyspark.sql.window import Window

from .common import sha256_hex, with_publish_event_id
from .config import AppConfig
from .query_history_service import QueryHistoryService
from .runtime import AwsClientFactory
from .uc_metadata_service import UcMetadataService

# Max messages per SQS SendMessageBatch call
_SQS_BATCH_SIZE = 8

_RESULT_SCHEMA = StructType(
    [
        StructField("publish_timestamp", StringType(), False),
        StructField("event_id", StringType(), False),
        StructField("catalog", StringType(), False),
        StructField("schema", StringType(), False),
        StructField("table_name", StringType(), False),
        StructField("change_type", StringType(), False),
        StructField("publish_status", StringType(), False),
        StructField("message_id", StringType(), True),
        StructField("detail", StringType(), True),
    ]
)


@dataclass(frozen=True)
class PublishSummary:
    total: int
    published: int
    errors: int
    skipped_query_history: int
    dry_run: int
    unroutable: int = 0
    in_sync: int = 0


class PublishService:
    def __init__(
        self,
        spark: SparkSession,
        cfg: AppConfig,
        aws_client_factory: AwsClientFactory,
        metadata_service: UcMetadataService,
        query_history_service: QueryHistoryService,
    ) -> None:
        self._spark = spark
        self._cfg = cfg
        self._aws_client_factory = aws_client_factory
        self._metadata_service = metadata_service
        self._query_history_service = query_history_service
        self._sqs_client = None
        self.last_results: list[dict] = []
        self._mapper = None
        if cfg.sync_config_json:
            from uc_glue_sync_common.config import SyncConfig
            from uc_glue_sync_common.mapping import NameMapper
            self._mapper = NameMapper(SyncConfig.load(cfg.sync_config_json))
        self._glue_databases: list[str] | None = None

    def _empty_results(self) -> DataFrame:
        return self._spark.createDataFrame([], schema=_RESULT_SCHEMA)

    @staticmethod
    def _result(event_id, catalog, schema, table_name, change_type, status, message_id=None, detail=None):
        return {
            "publish_timestamp": datetime.utcnow().isoformat(),
            "event_id": event_id,
            "catalog": catalog,
            "schema": schema,
            "table_name": table_name,
            "change_type": change_type,
            "publish_status": status,
            "message_id": message_id,
            "detail": detail,
        }

    def _build_summary(self, results: list[dict]) -> PublishSummary:
        return PublishSummary(
            total=len(results),
            published=sum(1 for r in results if r.get("publish_status") == "published"),
            errors=sum(1 for r in results if r.get("publish_status") == "error"),
            skipped_query_history=sum(1 for r in results if r.get("publish_status") == "skipped_query_history"),
            unroutable=sum(1 for r in results if r.get("publish_status") == "unroutable"),
            in_sync=sum(1 for r in results if r.get("publish_status") == "in_sync"),
            dry_run=sum(1 for r in results if r.get("publish_status") == "dry_run"),
        )

    def _empty_summary(self) -> PublishSummary:
        return PublishSummary(0, 0, 0, 0, 0)

    def _status_result(
        self,
        change: dict,
        event_id: str,
        status: str,
        message_id: str | None = None,
        detail: str | None = None,
    ) -> dict:
        return self._result(
            event_id,
            change.get("catalog"),
            change.get("schema"),
            change.get("table_name"),
            change.get("change_detected"),
            status=status,
            message_id=message_id,
            detail=detail,
        )

    def _join_glue_schema_mapping(self, changes: DataFrame) -> DataFrame:
        from .common import table_exists
        if not self._cfg.glue_schema_mapping_table or not table_exists(self._spark, self._cfg.glue_schema_mapping_table):
            if self._cfg.glue_schema_mapping_table:
                print(f"⚠️ mapping table {self._cfg.glue_schema_mapping_table} not found; using rule-based routing only")
            return changes.withColumn("has_explicit_glue_mapping", lit(False)).withColumn("glue_schema_name", lit(None).cast("string"))
        mapping_df = self._spark.read.table(self._cfg.glue_schema_mapping_table).select(
            col("unity_catalog_catalog").alias("_map_catalog"),
            col("unity_catalog_schema").alias("_map_schema"),
            col("table_name").alias("_map_table"),
            col("glue_schema").alias("_mapped_glue_schema_name"),
            lit(True).alias("_has_explicit_glue_mapping"),
        )

        # Join on catalog+schema; match both schema-level (NULL) and table-level overrides
        changes = changes.join(
            mapping_df,
            (changes["catalog"] == mapping_df["_map_catalog"])
            & (changes["schema"] == mapping_df["_map_schema"])
            & (mapping_df["_map_table"].isNull() | (changes["table_name"] == mapping_df["_map_table"])),
            how="left",
        )

        # Prefer table-level match (NOT NULL) over schema-level default (NULL).
        priority_window = Window.partitionBy(changes["catalog"], changes["schema"], changes["table_name"]).orderBy(
            col("_map_table").isNull().asc()
        )

        return (
            changes.withColumn("_rn", row_number().over(priority_window))
            .filter(col("_rn") == 1)
            .withColumn("has_explicit_glue_mapping", col("_has_explicit_glue_mapping").isNotNull())
            .withColumn(
                "glue_schema_name",
                when(col("has_explicit_glue_mapping"), col("_mapped_glue_schema_name")),
            )
            .drop(
                "_rn",
                "_map_catalog",
                "_map_schema",
                "_map_table",
                "_mapped_glue_schema_name",
                "_has_explicit_glue_mapping",
            )
        )

    def _get_sqs_client(self):
        if not (self._cfg.sqs_queue_url or self._cfg.execute_sql_queue_url) or self._cfg.dry_run:
            return None
        if self._sqs_client is None:
            self._sqs_client = self._aws_client_factory.create_client("sqs")
        return self._sqs_client

    def _build_publish_request(
        self,
        catalog: str,
        schema: str,
        table_name: str,
        glue_schema_name: str,
        glue_exists: bool,
    ) -> tuple[str, str, str]:
        if glue_exists:
            return (
                "table_update",
                self._cfg.sqs_queue_url,
                json.dumps(
                    self._metadata_service.build_table_update_message(catalog, schema, table_name, glue_schema_name),
                    default=str,
                ),
            )

        return (
            "create_sql",
            self._cfg.execute_sql_queue_url,
            self._metadata_service.construct_create_glue_table_sql(
                catalog,
                schema,
                table_name,
                glue_schema_name,
            ),
        )

    def _prepare_change(
        self,
        change: dict,
        query_history_rows: list[dict],
        glue_exists_map: dict[tuple[str, str], bool],
        tracking_table_keys: set[tuple[str, str, str]] | None = None,
    ) -> dict:
        """Prepare a change for publishing: check filters, resolve metadata, build message.

        Returns a result dict. If the change should be sent to SQS, the result includes
        '_pending_send' with queue_url and body (stripped before final output).
        """
        catalog = change.get("catalog")
        schema = change.get("schema")
        table_name = change.get("table_name")
        schema_hash = change.get("schema_hash")
        event_id = change.get("publish_event_id") or sha256_hex(f"{catalog}.{schema}.{table_name}|{schema_hash}")

        skip_reason = self._query_history_service.skip_reason_for_change(
            catalog,
            schema,
            table_name,
            query_history_rows,
            tracking_table_keys,
        )
        if skip_reason:
            return self._status_result(
                change,
                event_id,
                status="skipped_query_history",
                detail=f"Skipped because query history matched {skip_reason} "
                f"in warehouse {self._cfg.query_history_warehouse_id}",
            )

        routing_error = (change.get("_glue_routing_error") or "").strip()
        if routing_error:
            return self._status_result(change, event_id, status="unroutable", detail=routing_error)

        glue_schema_name = (change.get("glue_schema_name") or "").strip()
        if not glue_schema_name:
            return self._status_result(
                change,
                event_id,
                status="unroutable",
                detail=f"No glue schema mapping found for {catalog}.{schema} "
                f"in {self._cfg.glue_schema_mapping_table}",
            )

        glue_exists = glue_exists_map.get((glue_schema_name, table_name), False)

        # Content-based echo suppression: if Glue already has exactly these columns there is nothing to
        # publish. Unlike the time-window guards (sync history / query history lookback), this cannot be
        # defeated by an executor backlog, so a Glue->UC->Glue loop cannot form.
        if glue_exists and self._cfg.skip_when_glue_matches:
            try:
                uc_cols = self._metadata_service.uc_columns_as_glue(catalog, schema, table_name)
                if uc_cols is not None and uc_cols == self._metadata_service.glue_columns(glue_schema_name, table_name):
                    return self._status_result(change, event_id, status="in_sync",
                                               detail=f"Glue {glue_schema_name}.{table_name} already matches")
            except Exception as e:
                print(f"⚠️ content comparison failed for {catalog}.{schema}.{table_name}: {e}")

        try:
            publish_path, queue_url, body = self._build_publish_request(
                catalog,
                schema,
                table_name,
                glue_schema_name,
                glue_exists,
            )
        except Exception as e:
            return self._status_result(
                change,
                event_id,
                status="error",
                detail=f"Failed to build {('update payload' if glue_exists else 'create SQL')} "
                f"for {catalog}.{schema}.{table_name}: {e}",
            )

        body_size = len(body.encode("utf-8"))

        detail_json = json.dumps(
            {"path": publish_path, "queue_url": queue_url, "message_body_size": body_size, "message_body": body},
            default=str,
        )[:2000]

        if self._cfg.dry_run:
            return self._status_result(change, event_id, status="dry_run", detail=detail_json)

        if not queue_url:
            return self._status_result(
                change,
                event_id,
                status="error",
                detail=f"Target queue URL is not set for publishing path {publish_path}. "
                f"Required config: "
                f"{'sqs_queue_url' if publish_path == 'table_update' else 'execute_sql_queue_url'}",
            )

        # Mark for batch SQS send
        result = self._status_result(change, event_id, status="published", detail=detail_json)
        result["_pending_send"] = {"queue_url": queue_url, "body": body}
        return result

    def _prepare_changes_parallel(
        self,
        change_dicts: list[dict],
        query_history_rows: list[dict],
        glue_exists_map: dict[tuple[str, str], bool],
        tracking_table_keys: set[tuple[str, str, str]] | None = None,
    ) -> list[dict]:
        """Prepare all changes, using threads when len(change_dicts) >= _PARALLEL_THRESHOLD.

        Each _prepare_change call is I/O-bound (Spark SQL metastore queries),
        so threads provide real concurrency via GIL release.
        """
        _PARALLEL_THRESHOLD = 15
        workers = self._cfg.publish_parallel_workers
        if len(change_dicts) < _PARALLEL_THRESHOLD:
            return [
                self._prepare_change(cd, query_history_rows, glue_exists_map, tracking_table_keys)
                for cd in change_dicts
            ]

        chunk_results: list[dict | None] = [None] * len(change_dicts)
        with ThreadPoolExecutor(max_workers=workers) as executor:
            futures = {
                executor.submit(
                    self._prepare_change,
                    cd,
                    query_history_rows,
                    glue_exists_map,
                    tracking_table_keys,
                ): idx
                for idx, cd in enumerate(change_dicts)
            }
            for future in as_completed(futures):
                idx = futures[future]
                try:
                    chunk_results[idx] = future.result()
                except Exception as e:
                    # Safety net: convert unexpected exceptions to error results
                    cd = change_dicts[idx]
                    tb = traceback.format_exc()
                    err_msg = f"Unexpected error in parallel prepare: {type(e).__name__}: {e}"
                    print(f"❌ {err_msg}\n{tb}")
                    chunk_results[idx] = self._status_result(
                        cd,
                        cd.get("publish_event_id", "unknown"),
                        status="error",
                        detail=f"{err_msg}\n{tb}",
                    )
        return chunk_results

    def _send_sqs_batch_call(self, queue_url: str, batch: list[dict], sqs) -> None:
        """Send a single SQS batch (up to 8 messages). Falls back to individual sends on size errors."""
        entries = [self._fifo_attrs(queue_url, {"Id": str(idx), "MessageBody": item["_pending_send"]["body"]}, item)
                   for idx, item in enumerate(batch)]
        try:
            resp = sqs.send_message_batch(QueueUrl=queue_url, Entries=entries)
            for success in resp.get("Successful", []):
                batch[int(success["Id"])]["message_id"] = success["MessageId"]
            # Collect failed entries; retry individually if any hit size limits
            failed = resp.get("Failed", [])
            retryable = [f for f in failed if "TooLong" in f.get("Code", "")]
            non_retryable = [f for f in failed if "TooLong" not in f.get("Code", "")]
            for failure in non_retryable:
                item = batch[int(failure["Id"])]
                item["publish_status"] = "error"
                item["detail"] = f"SQS batch send failed: {failure.get('Message', failure.get('Code', 'unknown'))}"
            if retryable:
                retry_items = [batch[int(f["Id"])] for f in retryable]
                self._send_sqs_individually(queue_url, retry_items, sqs)
        except Exception as e:
            if "TooLong" in str(e) or "BatchRequestTooLong" in str(e):
                # Combined payload exceeded 256KB — fall back to individual sends
                self._send_sqs_individually(queue_url, batch, sqs)
            else:
                for item in batch:
                    item["publish_status"] = "error"
                    item["detail"] = f"SQS batch send error: {e}"

    def _send_sqs_individually(self, queue_url: str, batch: list[dict], sqs) -> None:
        """Fallback: send each message individually when batch payload is too large."""
        for item in batch:
            try:
                resp = sqs.send_message(**self._fifo_attrs(queue_url, {"QueueUrl": queue_url,
                                        "MessageBody": item["_pending_send"]["body"]}, item))
                item["message_id"] = resp.get("MessageId")
            except Exception as e:
                item["publish_status"] = "error"
                item["detail"] = f"SQS send error: {e}"

    @staticmethod
    def _fifo_attrs(queue_url: str, entry: dict, item: dict) -> dict:
        """FIFO queues need a group id (one per table keeps per-table order) and a dedup id."""
        if queue_url.endswith(".fifo"):
            key = f"{item.get('catalog')}.{item.get('schema')}.{item.get('table_name')}"
            entry["MessageGroupId"] = sha256_hex(key)[:128]
            entry["MessageDeduplicationId"] = sha256_hex(f"{item.get('event_id')}|{entry['MessageBody']}")
        return entry

    def _send_sqs_batches(self, pending: list[dict], sqs) -> None:
        """Send pending messages via SQS SendMessageBatch (up to 8 per call).

        Mutates each item in-place: sets message_id on success, flips status to 'error' on failure.
        Falls back to individual sends if combined batch payload exceeds 256KB.
        """
        # Group by queue_url since each batch call targets one queue
        by_queue: dict[str, list[dict]] = {}
        for item in pending:
            url = item["_pending_send"]["queue_url"]
            by_queue.setdefault(url, []).append(item)

        for queue_url, items in by_queue.items():
            for i in range(0, len(items), _SQS_BATCH_SIZE):
                batch = items[i : i + _SQS_BATCH_SIZE]  # noqa: E203
                self._send_sqs_batch_call(queue_url, batch, sqs)

    def _write_results(self, results: list[dict]) -> tuple[DataFrame, PublishSummary]:
        self.last_results = results
        df = self._spark.createDataFrame(results, schema=_RESULT_SCHEMA)
        if results:
            print(
                f"💾 Appending {len(results)} publish result(s) to durable store: {self._cfg.sqs_publish_results_table}"
            )
            df.write.mode("append").saveAsTable(self._cfg.sqs_publish_results_table)
        return df, self._build_summary(results)

    @staticmethod
    def _collect_glue_lookup_keys(change_dicts: list[dict]) -> dict[str, list[str]]:
        """Group (glue_schema_name, table_name) pairs by database for batch lookup."""
        tables_by_db: dict[str, list[str]] = {}
        seen: set[tuple[str, str]] = set()
        for cd in change_dicts:
            if cd.get("_glue_routing_error"):
                continue
            glue_schema = (cd.get("glue_schema_name") or "").strip()
            table = cd.get("table_name", "")
            if glue_schema and table and (glue_schema, table) not in seen:
                seen.add((glue_schema, table))
                tables_by_db.setdefault(glue_schema, []).append(table)
        return tables_by_db

    def _eligible_fallback_glue_databases(self, change: dict) -> tuple[str, ...]:
        """Glue databases whose forward (Glue->UC) mapping lands on this UC schema. Uses the same
        uc_glue_sync_common rules as the Glue->UC Lambda, so the two directions cannot disagree."""
        if self._mapper is None:
            return ()
        if self._glue_databases is None:
            self._glue_databases = self._metadata_service.list_glue_databases()
        return tuple(self._mapper.glue_candidates(change.get("catalog") or "", change.get("schema") or "",
                                                  self._glue_databases))

    def _collect_glue_database_lookup_names(self, change_dicts: list[dict]) -> set[str]:
        """Return explicit targets or both possible targets for unmapped schemas."""
        database_names: set[str] = set()
        for cd in change_dicts:
            glue_schema = (cd.get("glue_schema_name") or "").strip()
            if cd.get("has_explicit_glue_mapping"):
                if glue_schema:
                    database_names.add(glue_schema)
            else:
                database_names.update(self._eligible_fallback_glue_databases(cd))
        return database_names

    def _resolve_glue_routing(self, change: dict, glue_database_exists_map: dict[str, bool]) -> dict:
        """Return a copy with one resolved Glue database or a routing error."""
        resolved = dict(change)
        resolved.pop("_glue_routing_error", None)

        catalog = (change.get("catalog") or "").strip()
        schema = (change.get("schema") or "").strip()
        table_name = (change.get("table_name") or "").strip()
        table_fqn = f"{catalog}.{schema}.{table_name}"

        if change.get("has_explicit_glue_mapping"):
            glue_schema = (change.get("glue_schema_name") or "").strip()
            resolved["glue_schema_name"] = glue_schema or None
            if not glue_schema:
                resolved["_glue_routing_error"] = (
                    f"Explicit Glue schema mapping for {table_fqn} has an empty Glue database"
                )
            elif not glue_database_exists_map.get(glue_schema, False):
                resolved["_glue_routing_error"] = f"Mapped Glue database {glue_schema} does not exist for {table_fqn}"
            return resolved

        candidates = self._eligible_fallback_glue_databases(change)
        if not candidates:
            resolved["glue_schema_name"] = None
            resolved["_glue_routing_error"] = (
                f"Fallback Glue database candidates for {table_fqn} do not map to {catalog}.{schema}"
            )
            return resolved

        existing_candidates = [name for name in candidates if glue_database_exists_map.get(name, False)]
        if len(existing_candidates) == 1:
            resolved["glue_schema_name"] = existing_candidates[0]
        elif len(existing_candidates) > 1:
            resolved["glue_schema_name"] = None
            resolved["_glue_routing_error"] = (
                f"Ambiguous Glue routing for {table_fqn}: both {existing_candidates[0]} and "
                f"{existing_candidates[1]} exist without an explicit mapping"
            )
        else:
            resolved["glue_schema_name"] = None
            missing_detail = f"none of {list(candidates)} exist"
            resolved["_glue_routing_error"] = f"No Glue database found for {table_fqn}: {missing_detail}"

        return resolved

    def sqs_publish_results(self, current_changes: DataFrame) -> tuple[DataFrame, PublishSummary]:
        changes_with_id = with_publish_event_id(current_changes)
        changes_with_mapping = self._join_glue_schema_mapping(changes_with_id)
        all_changes = changes_with_mapping.collect()
        self._glue_databases = None          # refresh the Glue database list every iteration
        if not all_changes:
            self.last_results = []
            return self._empty_results(), self._empty_summary()

        sqs = self._get_sqs_client()
        tracking_table_keys = self._query_history_service.recent_tracking_table_keys()
        query_history_rows = (
            self._query_history_service.recent_query_history_rows() if self._cfg.use_query_history_filter else []
        )

        chunk_size = self._cfg.publish_max_events_per_iteration
        total_chunks = (len(all_changes) + chunk_size - 1) // chunk_size
        results: list[dict] = []
        for i in range(0, len(all_changes), chunk_size):
            chunk = all_changes[i : i + chunk_size]  # noqa: E203
            chunk_num = i // chunk_size + 1
            change_dicts = [row.asDict(recursive=True) for row in chunk]

            # Phase 1: Resolve Glue database routing before looking up tables.
            t0 = time.time()
            glue_database_exists_map = self._metadata_service.batch_glue_databases_exist(
                self._collect_glue_database_lookup_names(change_dicts)
            )
            resolved_change_dicts = [self._resolve_glue_routing(cd, glue_database_exists_map) for cd in change_dicts]

            # Phase 2: Batch-fetch Glue table existence only for routable targets.
            tables_by_db = self._collect_glue_lookup_keys(resolved_change_dicts)
            glue_exists_map = self._metadata_service.batch_glue_tables_exist(tables_by_db)
            t_glue = time.time()

            # Phase 3: Prepare changes in parallel (Spark SQL metadata per table)
            chunk_results = self._prepare_changes_parallel(
                resolved_change_dicts,
                query_history_rows,
                glue_exists_map,
                tracking_table_keys,
            )
            t_prepare = time.time()

            # Phase 4: Batch-send pending SQS messages (up to 8 per API call)
            pending = [r for r in chunk_results if "_pending_send" in r]
            if pending and sqs:
                self._send_sqs_batches(pending, sqs)
            t_sqs = time.time()

            # Clean up internal field before persisting
            for r in chunk_results:
                r.pop("_pending_send", None)

            results.extend(chunk_results)
            print(
                f"📤 Published chunk {chunk_num}/{total_chunks}: {len(chunk)} change(s) — "
                f"glue_lookup={t_glue - t0:.1f}s, prepare={t_prepare - t_glue:.1f}s, sqs_send={t_sqs - t_prepare:.1f}s"
            )

        return self._write_results(results)
