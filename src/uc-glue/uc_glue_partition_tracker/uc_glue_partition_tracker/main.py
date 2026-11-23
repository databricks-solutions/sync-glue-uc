import argparse

import boto3
from pyspark.dbutils import DBUtils
from pyspark.sql import SparkSession
from uc_glue_partition_tracker.partition_tracker import PartitionTracker


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--target_catalogs", required=True)
    parser.add_argument("--target_schemas", required=False)
    parser.add_argument("--skip_schemas", required=False)
    parser.add_argument("--dry_run", required=True)
    parser.add_argument("--mapping_table", default="", help="optional explicit UC schema -> Glue database rows")
    parser.add_argument("--sync_config_json", default="", help="shared name-mapping rules; used when no mapping row matches")
    parser.add_argument("--uc_service_credential", required=True)
    parser.add_argument("--sqs_queue_url", required=True)
    parser.add_argument("--aws_region", required=True)
    parser.add_argument("--loop_interval_seconds", type=int, default=300)
    parser.add_argument("--max_iterations", type=int, default=0)
    parser.add_argument("--allow_partition_drops", default="false")
    args = parser.parse_args()

    spark = SparkSession.builder.getOrCreate()

    dbutils = DBUtils(spark)
    botocore_session = dbutils.credentials.getServiceCredentialsProvider(args.uc_service_credential)
    boto3_session = boto3.Session(botocore_session=botocore_session, region_name=args.aws_region)
    sqs = boto3_session.client("sqs")
    s3 = boto3_session.client("s3")
    glue = boto3_session.client("glue")

    partition_tracker = PartitionTracker(
        spark,
        dbutils,
        sqs,
        s3,
        args.sqs_queue_url,
        args.mapping_table,
        args.target_catalogs,
        args.target_schemas,
        args.skip_schemas,
        args.dry_run,
        glue=glue,
        sync_config_json=args.sync_config_json or None,
        allow_partition_drops=args.allow_partition_drops.strip().lower() == "true",
    )

    print(f"--- Starting Partition Sync (DRY_RUN={args.dry_run}) ---")

    import time
    iteration = 0
    while True:
        iteration += 1
        partition_tracker.execute()
        if args.max_iterations and iteration >= args.max_iterations:
            break
        time.sleep(args.loop_interval_seconds)   # pause between passes to spare S3 and the metastore

    print("\n--- Sync Complete ---")
