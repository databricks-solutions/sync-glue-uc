import json
import re
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta

from .common import is_table_not_found_error
from .config import AppConfig
from .runtime import RuntimeContext

_QUERY_SOURCE_TAG_KEY = "source"


class QueryHistoryService:
    def __init__(self, runtime: RuntimeContext, cfg: AppConfig) -> None:
        self._runtime = runtime
        self._cfg = cfg

    @staticmethod
    def _normalize_match_text(value: str | None) -> str:
        text = (value or "").lower()
        text = text.replace("`", "").replace('"', "").replace("[", "").replace("]", "")
        text = re.sub(r"\s*\.\s*", ".", text)
        text = re.sub(r"\s+", " ", text)
        return text.strip()

    def _table_match_candidates(self, catalog: str, schema: str, table_name: str) -> list[str]:
        full_name = self._normalize_match_text(f"{catalog}.{schema}.{table_name}")
        schema_table = self._normalize_match_text(f"{schema}.{table_name}")
        return [full_name, schema_table]

    def _query_text(self, row: dict) -> str:
        return self._normalize_match_text(row.get("query_text") or "")

    def _extract_query_tags(self, row: dict) -> dict[str, str]:
        """Parse query_tags from Query History API: List[QueryTag] where QueryTag = {key, value}."""
        raw_tags = row.get("query_tags")
        if not isinstance(raw_tags, list):
            return {}
        return {
            entry["key"]: entry["value"]
            for entry in raw_tags
            if isinstance(entry, dict) and "key" in entry and "value" in entry
        }

    def _matching_query_tag_reason(
        self,
        catalog: str,
        schema: str,
        table_name: str,
        query_history_rows: list[dict],
    ) -> str | None:
        source_tag_value = (self._cfg.query_history_source_tag_value or "").strip()
        if not source_tag_value:
            return None

        table_candidates = self._table_match_candidates(catalog, schema, table_name)

        for q in query_history_rows:
            if not isinstance(q, dict):
                continue

            tags = self._extract_query_tags(q)
            if tags.get(_QUERY_SOURCE_TAG_KEY) != source_tag_value:
                continue

            # Source tag matches — check if query text references the table
            query_text = self._query_text(q)
            if not query_text or not any(c in query_text for c in table_candidates):
                continue

            return f"query tag {_QUERY_SOURCE_TAG_KEY}={self._cfg.query_history_source_tag_value}"
        return None

    def _runtime_workspace_host_and_token(self) -> tuple[str | None, str | None]:
        host = self._cfg.query_history_api_host or None
        token = self._cfg.query_history_api_token or None

        if (not host or not token) and self._runtime.dbutils is not None:
            try:
                ctx = self._runtime.dbutils.notebook.entry_point.getDbutils().notebook().getContext()
                if not host:
                    try:
                        host = ctx.apiUrl().get()
                    except Exception:
                        host = None
                if not token:
                    try:
                        token = ctx.apiToken().get()
                    except Exception:
                        token = None
            except Exception:
                pass

        if not host:
            try:
                host = (self._runtime.spark.conf.get("spark.databricks.workspaceUrl") or "").strip()
            except Exception:
                host = ""
            if host and not host.startswith("https://") and not host.startswith("http://"):
                host = f"https://{host}"

        if host:
            host = host.rstrip("/")
        return host, token

    def recent_query_history_rows(self) -> list[dict]:
        if not self._cfg.use_query_history_filter:
            return []

        if not self._cfg.query_history_warehouse_id:
            print("⚠️ query_history_warehouse_id is not set; query history filter is fail-open.")
            return []

        host, token = self._runtime_workspace_host_and_token()
        if not host or not token:
            print("⚠️ Unable to get runtime Databricks API host/token; query history filter is fail-open.")
            return []

        import time as _time
        now_ms = int(_time.time() * 1000)   # utcnow().timestamp() is wrong unless the driver TZ is UTC
        lookback_ms = max(1, self._cfg.query_history_lookback_minutes) * 60 * 1000
        start_ms = now_ms - lookback_ms
        max_results = min(max(self._cfg.query_history_max_results, 1), 1000)

        params = [
            ("include_metrics", "false"),
            ("max_results", str(max_results)),
            ("filter_by.warehouse_ids", self._cfg.query_history_warehouse_id),
            ("filter_by.query_start_time_range.start_time_ms", str(start_ms)),
            ("filter_by.query_start_time_range.end_time_ms", str(now_ms)),
        ]
        query_string = urllib.parse.urlencode(params, doseq=True)
        url = f"{host}/api/2.0/sql/history/queries?{query_string}"

        headers = {"Authorization": f"Bearer {token}", "Accept": "application/json"}
        rows: list[dict] = []
        page_url = url
        # Follow next_page_token: on a busy warehouse the Glue->UC statements fall off the first page
        # (<=1000 rows) and the echo filter would silently stop matching.
        for page_no in range(20):
            req = urllib.request.Request(url=page_url, method="GET", headers=headers)
            try:
                with urllib.request.urlopen(req, timeout=max(1, self._cfg.query_history_api_timeout_seconds)) as response:
                    page = json.loads(response.read().decode("utf-8"))
            except urllib.error.HTTPError as e:
                err_body = ""
                try:
                    err_body = e.read().decode("utf-8")[:500]
                except Exception:
                    pass
                print(f"⚠️ Query History API HTTP {e.code} on page {page_no}; fail-open with {len(rows)} row(s). {err_body}")
                break
            except Exception as e:
                print(f"⚠️ Query History API request failed on page {page_no}; fail-open with {len(rows)} row(s). Error: {e}")
                break
            page_rows = page.get("res") or []
            if not isinstance(page_rows, list):
                print("⚠️ Query History API response did not contain a valid 'res' list; fail-open.")
                break
            rows.extend(page_rows)
            token_next = page.get("next_page_token")
            if not page.get("has_next_page") or not token_next:
                break
            page_url = f"{host}/api/2.0/sql/history/queries?" + urllib.parse.urlencode(
                [("max_results", str(max_results)), ("page_token", token_next)])

        print(
            f"🔄 Query History fetched {len(rows)} row(s) from warehouse {self._cfg.query_history_warehouse_id} "
            f"for {self._cfg.query_history_lookback_minutes} minute lookback."
        )
        return rows

    def recent_tracking_table_keys(self) -> set[tuple[str, str, str]]:
        """Batch-fetch all recently synced (catalog, schema, table) from the tracking table.

        Single SQL query replaces per-table lookups. Fail-open: returns empty set on error.
        """
        table_fqn = self._cfg.sync_query_history_table
        if not table_fqn or not self._cfg.use_query_history_filter:
            return set()

        lookback_minutes = max(1, self._cfg.query_history_lookback_minutes)
        cutoff = datetime.utcnow() - timedelta(minutes=lookback_minutes)
        cutoff_str = cutoff.strftime("%Y-%m-%d %H:%M:%S")

        try:
            rows = self._runtime.spark.sql(
                f"SELECT DISTINCT target_catalog, target_schema, target_table "
                f"FROM {table_fqn} "
                f"WHERE created >= '{cutoff_str}'"
            ).collect()
        except Exception as e:
            if is_table_not_found_error(e):
                return set()
            print(f"⚠️ sync_query_history batch read failed; fail-open. Error: {e}")
            return set()

        keys = {(r["target_catalog"], r["target_schema"], r["target_table"]) for r in rows}
        print(f"🔄 Tracking table fetched {len(keys)} recently synced table(s) from {table_fqn}")
        return keys

    def skip_reason_for_change(
        self,
        catalog: str,
        schema: str,
        table_name: str,
        query_history_rows: list[dict] | None = None,
        tracking_table_keys: set[tuple[str, str, str]] | None = None,
    ) -> str | None:
        if not self._cfg.use_query_history_filter:
            return None

        # Check 1: sync_query_history tracking table (all-purpose cluster queries)
        if tracking_table_keys is not None and (catalog, schema, table_name) in tracking_table_keys:
            table_fqn = self._cfg.sync_query_history_table
            return f"sync_query_history table {table_fqn}"

        # Check 2: Query History API with tags (SQL warehouse queries)
        rows = query_history_rows if query_history_rows is not None else self.recent_query_history_rows()
        return self._matching_query_tag_reason(catalog, schema, table_name, rows)
