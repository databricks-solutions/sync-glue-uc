from dataclasses import dataclass, fields


@dataclass(frozen=True)
class AppConfig:
    catalog_schemas: dict          # {"<uc catalog>": "all" | "s1,s2"}
    include_table_types: tuple     # information_schema.tables.table_type values to sync (default EXTERNAL)
    sync_config_json: str          # shared Glue<->UC mapping rules (uc_glue_sync_common.config)
    skip_when_glue_matches: bool   # compare columns with Glue before publishing an update (echo-proof)
    aws_region: str
    uc_service_credential: str
    sync_baseline: bool
    use_query_history_filter: bool
    query_history_source_tag_value: str
    query_history_warehouse_id: str
    query_history_api_host: str
    query_history_api_token: str
    sqs_queue_url: str
    execute_sql_queue_url: str
    dry_run: bool
    schema_change_snapshot_table: str
    schema_changes_log_table: str
    sqs_publish_results_table: str
    glue_schema_mapping_table: str
    sync_query_history_table: str
    query_history_lookback_minutes: int
    query_history_max_results: int
    query_history_api_timeout_seconds: int
    aws_api_debug_logging: bool
    publish_max_events_per_iteration: int
    publish_parallel_workers: int
    loop_interval_seconds: int
    max_iterations: int
    continue_on_error: bool


def _resolve_secret_ref(value: str, dbutils) -> str:
    """Resolve {{secrets/scope/key}} references via dbutils."""
    if not value or not value.startswith("{{secrets/") or not value.endswith("}}"):
        return value
    if dbutils is None:
        print("⚠️ dbutils is not available; cannot resolve secret reference.")
        return value

    inner = value[len("{{secrets/") : -len("}}")]  # noqa: E203
    parts = inner.split("/", 1)
    if len(parts) != 2:
        return value
    scope, key = parts

    try:
        resolved = dbutils.secrets.get(scope=scope, key=key)
        print(f"🔑 Resolved secret reference from scope={scope}, key={key}.")
        return resolved
    except Exception as e:
        print(f"⚠️ Failed to resolve secret reference: {e}")
        return value


def load_config(params: dict[str, str] | None = None, dbutils=None) -> AppConfig:
    """Load config from CLI parameters dict with defaults."""
    p = params or {}

    def _get(key: str, default: str = "") -> str:
        return (p.get(key, default) or default).strip()

    import json as _json
    catalog_schemas = _json.loads(_get("catalog_schemas", "{}") or "{}")
    ops = _get("ops_schema")   # catalog.schema holding the sync's state tables; individual table names override it
    tbl = lambda key, name: _get(key) or (f"{ops}.{name}" if ops else "")
    missing = [k for k, v in {"catalog_schemas": catalog_schemas, "aws_region": _get("aws_region") or __import__("os").environ.get("AWS_REGION", ""),
                              "sync_config_json": _get("sync_config_json"),
                              "ops_schema (or each *_table parameter)": tbl("sync_query_history_table", "x")}.items() if not v]
    if missing:
        raise ValueError(f"Missing required parameters: {', '.join(missing)}")
    return AppConfig(
        catalog_schemas=catalog_schemas,
        include_table_types=tuple(t.strip().upper() for t in _get("include_table_types", "EXTERNAL").split(",") if t.strip()),
        sync_config_json=_resolve_secret_ref(_get("sync_config_json", ""), dbutils),
        skip_when_glue_matches=_get("skip_when_glue_matches", "true").lower() == "true",
        aws_region=_get("aws_region") or __import__("os").environ.get("AWS_REGION", ""),
        uc_service_credential=_get("uc_service_credential"),
        sync_baseline=_get("sync_baseline", "false").lower() == "true",
        use_query_history_filter=_get("use_query_history_filter", "true").lower() == "true",
        query_history_source_tag_value=_get("query_history_source_tag_value", "handle-glue-catalog-change-lambda"),
        query_history_warehouse_id=_get("query_history_warehouse_id"),
        query_history_api_host=_get("query_history_api_host"),
        query_history_api_token=_resolve_secret_ref(_get("query_history_api_token"), dbutils),
        sqs_queue_url=_get("sqs_queue_url"),
        execute_sql_queue_url=_get("execute_sql_queue_url"),
        dry_run=_get("dry_run", "true").lower() == "true",
        schema_change_snapshot_table=tbl("schema_change_snapshot_table", "uc_schema_snapshots_store"),
        schema_changes_log_table=tbl("schema_changes_log_table", "uc_schema_changes_log_store"),
        sqs_publish_results_table=tbl("sqs_publish_results_table", "uc_sqs_publish_results_store"),
        glue_schema_mapping_table=tbl("glue_schema_mapping_table", "glue_uc_schema_mapping"),
        sync_query_history_table=tbl("sync_query_history_table", "sync_query_history"),
        query_history_lookback_minutes=int(_get("query_history_lookback_minutes", "10")),
        query_history_max_results=int(_get("query_history_max_results", "1000")),
        query_history_api_timeout_seconds=int(_get("query_history_api_timeout_seconds", "15")),
        aws_api_debug_logging=_get("aws_api_debug_logging", "false").lower() == "true",
        publish_max_events_per_iteration=max(1, int(_get("publish_max_events_per_iteration", "500"))),
        publish_parallel_workers=max(1, int(_get("publish_parallel_workers", "10"))),
        loop_interval_seconds=max(1, int(_get("loop_interval_seconds", "120"))),
        max_iterations=max(0, int(_get("max_iterations", "0"))),
        continue_on_error=_get("continue_on_error", "true").lower() == "true",
    )


_SENSITIVE_FIELDS = {"query_history_api_token"}


def print_config(cfg: AppConfig) -> None:
    print("=" * 80)
    print("UC to Glue Sync - Configuration")
    print("=" * 80)
    for f in fields(cfg):
        value = getattr(cfg, f.name)
        if f.name in _SENSITIVE_FIELDS:
            value = "(set)" if value else "(not set)"
        print(f"  {f.name}: {value}")
    print("=" * 80)
