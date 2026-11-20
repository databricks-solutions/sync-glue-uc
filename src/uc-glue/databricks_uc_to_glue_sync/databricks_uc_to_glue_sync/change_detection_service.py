from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, concat, lit
from pyspark.sql.functions import max as spark_max
from pyspark.sql.functions import row_number, sha2, when
from pyspark.sql.types import StringType, StructField, StructType
from pyspark.sql.window import Window

from .common import is_table_not_found_error, maybe_persist, table_exists, with_publish_event_id
from .config import AppConfig
from .schema_scan_service import SchemaScanService

_CHANGES_SCHEMA = StructType(
    SchemaScanService.snapshot_schema().fields
    + [
        StructField("previous_hash", StringType()),
        StructField("change_detected", StringType()),
    ]
)


@dataclass(frozen=True)
class ChangeDetectionSummary:
    changes_written: int


class ChangeDetectionService:
    def __init__(self, spark: SparkSession, cfg: AppConfig) -> None:
        self._spark = spark
        self._cfg = cfg

    @staticmethod
    def empty_changes_df(spark: SparkSession) -> DataFrame:
        return spark.createDataFrame([], schema=_CHANGES_SCHEMA)

    def schema_changes(self, current_snapshots: DataFrame) -> tuple[DataFrame, ChangeDetectionSummary]:
        current_ts = current_snapshots.agg(spark_max("capture_timestamp").alias("ts")).collect()[0]["ts"]
        if current_ts is None:
            return self.empty_changes_df(self._spark), ChangeDetectionSummary(changes_written=0)

        current_only = current_snapshots.filter(col("capture_timestamp") == lit(current_ts))

        latest_state_schema = StructType(
            [
                StructField("catalog", StringType(), False),
                StructField("schema", StringType(), False),
                StructField("table_name", StringType(), False),
                StructField("previous_hash", StringType(), True),
            ]
        )

        try:
            if not table_exists(self._spark, self._cfg.schema_change_snapshot_table):
                raise RuntimeError("TABLE_OR_VIEW_NOT_FOUND (snapshot store not created yet)")
            state_window = Window.partitionBy("catalog", "schema", "table_name").orderBy(
                col("capture_timestamp").desc()
            )
            latest_state = (
                self._spark.read.table(self._cfg.schema_change_snapshot_table)
                .filter(col("capture_timestamp") != lit(current_ts))
                .withColumn("rn", row_number().over(state_window))
                .filter(col("rn") == lit(1))
                .select(
                    "catalog",
                    "schema",
                    "table_name",
                    col("schema_hash").alias("previous_hash"),
                )
            )
        except Exception as e:
            if is_table_not_found_error(e):
                latest_state = self._spark.createDataFrame([], schema=latest_state_schema)
            else:
                raise

        # A table with no previous snapshot is a "baseline" only on the very first run (empty store).
        # Afterwards it is a table that was CREATED in UC and must be published, otherwise UC-created
        # tables would never reach Glue.
        store_has_history = latest_state.limit(1).count() > 0
        changes_df = current_only.join(latest_state, on=["catalog", "schema", "table_name"], how="left").withColumn(
            "change_detected",
            when(col("previous_hash").isNull(), lit("created" if store_has_history else "baseline"))
            .when(col("schema_hash") != col("previous_hash"), lit("modified"))
            .otherwise(lit("unchanged")),
        )

        publish_kinds = ["created", "modified"] + (["baseline"] if self._cfg.sync_baseline else [])
        changed = changes_df.filter(col("change_detected").isin(publish_kinds))

        changes_for_log = with_publish_event_id(changed).withColumn(
            "change_log_event_id",
            sha2(
                concat(
                    col("catalog"),
                    lit("."),
                    col("schema"),
                    lit("."),
                    col("table_name"),
                    lit("|"),
                    col("schema_hash"),
                    lit("|"),
                    col("capture_timestamp").cast("string"),
                    lit("|"),
                    col("change_detected"),
                ),
                256,
            ),
        )

        try:
            if not table_exists(self._spark, self._cfg.schema_changes_log_table):
                raise RuntimeError("TABLE_OR_VIEW_NOT_FOUND (change log not created yet)")
            existing_log_ids = (
                self._spark.read.table(self._cfg.schema_changes_log_table).select("change_log_event_id").distinct()
            )
            new_log_rows = changes_for_log.join(existing_log_ids, on="change_log_event_id", how="left_anti")
        except Exception as e:
            if is_table_not_found_error(e):
                new_log_rows = changes_for_log
            else:
                raise

        new_log_rows = maybe_persist(new_log_rows)
        try:
            new_log_rows_count = new_log_rows.count()
            if new_log_rows_count > 0:
                print(
                    f"💾 Appending {new_log_rows_count} change event(s) to durable log:"
                    f" {self._cfg.schema_changes_log_table}"
                )
                new_log_rows.write.mode("append").option("mergeSchema", "true").saveAsTable(
                    self._cfg.schema_changes_log_table
                )
        finally:
            try:
                new_log_rows.unpersist(blocking=True)
            except Exception:
                pass

        return changed, ChangeDetectionSummary(changes_written=new_log_rows_count)
