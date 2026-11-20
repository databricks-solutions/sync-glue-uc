"""UC -> Glue: apply a Unity Catalog table's schema to the existing Glue table.

Message (from the UC->Glue job): {schema_name, table_name, spark_schema, partition_columns, table_comment, updated_at}

Preserves every TableInput field (view text, Retention, Owner, ...), never touches
views, tolerates tables without spark.sql.sources.provider, and *fails* the message (-> retry -> DLQ) on a
type Glue cannot represent instead of silently leaving stale columns.
Environment: DRY_RUN ("true" to log only).
"""
import json
import os

import boto3
from aws_lambda_powertools import Logger
from aws_lambda_powertools.utilities.batch import BatchProcessor, EventType, process_partial_response
from aws_lambda_powertools.utilities.data_classes.sqs_event import SQSRecord
from aws_lambda_powertools.utilities.typing import LambdaContext

from uc_glue_sync_common import glue_tables as gt
from uc_glue_sync_common.hive_types import spark_to_hive

processor = BatchProcessor(event_type=EventType.SQS)
logger = Logger()
glue = boto3.client("glue")
DRY_RUN = os.environ.get("DRY_RUN", "false").lower() == "true"


def build_glue_columns(spark_schema: dict, partition_columns) -> list[dict]:
    part = set(partition_columns or [])
    cols = []
    for f in spark_schema["fields"]:
        if f["name"] in part:
            continue                     # partition columns live in PartitionKeys, not Columns
        c = {"Name": f["name"], "Type": spark_to_hive(f["type"])}
        comment = (f.get("metadata") or {}).get("comment")
        if comment:
            c["Comment"] = comment[:255]
        cols.append(c)
    return cols


def update_table(database: str, table: str, spark_schema_json: str, partition_columns, updated_at: str, table_comment=None):
    try:
        existing = glue.get_table(DatabaseName=database, Name=table)["Table"]
    except glue.exceptions.EntityNotFoundException:
        logger.info(f"{database}.{table} does not exist in Glue; skipping (creates go through the SQL queue)")
        return "missing"
    if gt.is_view(existing):
        logger.info(f"{database}.{table} is a Glue view; not rewriting view metadata")
        return "view"

    ti = gt.table_input_from(existing)
    params = ti.setdefault("Parameters", {})
    if params.get("uc_updated_at", "") >= str(updated_at) and params.get("uc_updated_at"):
        logger.info(f"{database}.{table} already at {params['uc_updated_at']} >= {updated_at}")
        return "stale"

    spark_schema = json.loads(spark_schema_json)
    ti["StorageDescriptor"]["Columns"] = build_glue_columns(spark_schema, partition_columns)   # raises on unsupported types
    params["uc_updated_at"] = str(updated_at)
    if gt.provider(existing) in ("delta", "parquet", "orc", "json", "csv", "avro", "text"):
        gt.set_spark_schema(params, spark_schema_json,
                            partition_columns if gt.provider(existing) != "delta" else ())
    if table_comment:
        ti["Description"] = table_comment
    logger.info("Updating Glue table", extra={"table": f"{database}.{table}", "dry_run": DRY_RUN, "glue_request_body": ti})
    if not DRY_RUN:
        glue.update_table(DatabaseName=database, TableInput=ti)
    return "updated"


def record_handler(record: SQSRecord):
    m = record.json_body
    return update_table(m["schema_name"], m["table_name"], m["spark_schema"], m.get("partition_columns") or [],
                        str(m["updated_at"]), m.get("table_comment"))


@logger.inject_lambda_context
def lambda_handler(event, context: LambdaContext):
    return process_partial_response(event=event, record_handler=record_handler, processor=processor, context=context)
