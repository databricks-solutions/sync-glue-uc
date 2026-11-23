import logging

from databricks_uc_to_glue_sync.change_detection_service import ChangeDetectionService
from databricks_uc_to_glue_sync.cli_args import parse_cli_overrides
from databricks_uc_to_glue_sync.config import load_config, print_config
from databricks_uc_to_glue_sync.loop_runner import LoopRunner
from databricks_uc_to_glue_sync.orchestrator import SyncOrchestrator
from databricks_uc_to_glue_sync.publish_service import PublishService
from databricks_uc_to_glue_sync.query_history_service import QueryHistoryService
from databricks_uc_to_glue_sync.runtime import AwsClientFactory, get_runtime_context
from databricks_uc_to_glue_sync.schema_scan_service import SchemaScanService
from databricks_uc_to_glue_sync.uc_metadata_service import UcMetadataService


def configure_logging(aws_api_debug_logging: bool) -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s - %(message)s")
    if aws_api_debug_logging:
        logging.getLogger("boto3").setLevel(logging.DEBUG)
        logging.getLogger("botocore").setLevel(logging.DEBUG)
        logging.getLogger("urllib3").setLevel(logging.INFO)
    else:
        logging.getLogger("boto3").setLevel(logging.WARNING)
        logging.getLogger("botocore").setLevel(logging.WARNING)


def build_loop_runner(params: dict[str, str] | None = None) -> LoopRunner:
    runtime = get_runtime_context()
    try:
        runtime.spark.conf.set("spark.sql.metadataCacheTTL", "10")
    except Exception as e:  # CONFIG_NOT_AVAILABLE on serverless
        print(f"⚠️ could not set spark.sql.metadataCacheTTL ({type(e).__name__}); continuing")
    cfg = load_config(params=params, dbutils=runtime.dbutils)
    print_config(cfg)
    configure_logging(cfg.aws_api_debug_logging)

    aws_client_factory = AwsClientFactory(runtime, cfg.aws_region, cfg.uc_service_credential)
    metadata_service = UcMetadataService(runtime.spark, aws_client_factory)
    query_history_service = QueryHistoryService(runtime, cfg)

    scan_service = SchemaScanService(runtime.spark, cfg)
    change_detection_service = ChangeDetectionService(runtime.spark, cfg)
    publish_service = PublishService(
        runtime.spark,
        cfg,
        aws_client_factory,
        metadata_service,
        query_history_service,
    )

    orchestrator = SyncOrchestrator(
        scan_service=scan_service,
        change_detection_service=change_detection_service,
        publish_service=publish_service,
    )
    return LoopRunner(cfg=cfg, orchestrator=orchestrator)


def main() -> None:
    params = parse_cli_overrides()
    build_loop_runner(params).run()


if __name__ == "__main__":
    main()
