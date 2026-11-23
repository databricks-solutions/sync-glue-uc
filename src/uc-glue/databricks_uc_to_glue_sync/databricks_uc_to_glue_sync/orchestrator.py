import time
from datetime import datetime, timezone

from pyspark.sql import DataFrame

from .change_detection_service import ChangeDetectionService
from .publish_service import PublishService
from .schema_scan_service import SchemaScanService


class SyncOrchestrator:
    def __init__(
        self,
        scan_service: SchemaScanService,
        change_detection_service: ChangeDetectionService,
        publish_service: PublishService,
    ) -> None:
        self._scan_service = scan_service
        self._change_detection_service = change_detection_service
        self._publish_service = publish_service

    @staticmethod
    def _safe_unpersist(df: DataFrame | None) -> None:
        if df is None:
            return
        try:
            df.unpersist(blocking=True)
        except Exception:
            pass

    def run_once(self, iteration: int) -> None:
        started = time.time()
        print(f"🔄 Iteration {iteration}: starting at {datetime.now(timezone.utc).isoformat()}")

        snapshots_df: DataFrame | None = None

        try:
            raw_tables_df = self._scan_service.load_raw_table_metadata()
            snapshots_df = self._scan_service.schema_snapshots(raw_tables_df)
            changes_df, change_summary = self._change_detection_service.schema_changes(snapshots_df)
            results_df, publish_summary = self._publish_service.sqs_publish_results(changes_df)
            retry_keys = [(r["catalog"], r["schema"], r["table_name"])
                          for r in self._publish_service.last_results if r.get("publish_status") == "error"]
            self._scan_service.forget_snapshots(retry_keys)

            duration = round(time.time() - started, 2)
            print(
                f"✅ Iteration {iteration}: completed in {duration}s "
                f"(changes_written={change_summary.changes_written}, "
                f"published={publish_summary.published}, errors={publish_summary.errors}, "
                f"skipped_query_history={publish_summary.skipped_query_history}, "
                f"dry_run={publish_summary.dry_run})"
            )
        finally:
            self._safe_unpersist(snapshots_df)
