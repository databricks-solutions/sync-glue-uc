import argparse
import logging

JOB_PARAMETER_KEYS = (
    "dry_run",
    "aws_region",
    "catalog_schemas",
    "include_table_types",
    "glue_schema_mapping_table",
    "sync_config_json",
    "skip_when_glue_matches",
    "ops_schema",
    "sync_baseline",
    "uc_service_credential",
    "schema_change_snapshot_table",
    "schema_changes_log_table",
    "sqs_publish_results_table",
    "use_query_history_filter",
    "query_history_warehouse_id",
    "query_history_source_tag_value",
    "sync_query_history_table",
    "query_history_lookback_minutes",
    "query_history_max_results",
    "query_history_api_timeout_seconds",
    "query_history_api_host",
    "query_history_api_token",
    "execute_sql_queue_url",
    "sqs_queue_url",
    "publish_max_events_per_iteration",
    "publish_parallel_workers",
    "loop_interval_seconds",
    "max_iterations",
    "continue_on_error",
    "aws_api_debug_logging",
)


def parse_cli_overrides(argv: list[str] | None = None) -> dict[str, str]:
    parser = argparse.ArgumentParser(add_help=False)
    for key in JOB_PARAMETER_KEYS:
        parser.add_argument(f"--{key}", required=False)

    args, unknown = parser.parse_known_args(argv)
    if unknown:
        logging.getLogger(__name__).warning("Ignoring unknown CLI args: %s", unknown)

    return {key: value for key, value in vars(args).items() if value not in (None, "")}
