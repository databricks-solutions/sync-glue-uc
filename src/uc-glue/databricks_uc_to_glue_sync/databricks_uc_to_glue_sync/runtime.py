from dataclasses import dataclass
from typing import Any

import boto3
from pyspark.sql import SparkSession


@dataclass(frozen=True)
class RuntimeContext:
    spark: SparkSession
    dbutils: Any | None


class AwsClientFactory:
    def __init__(self, runtime: RuntimeContext, aws_region: str, uc_service_credential: str) -> None:
        self._runtime = runtime
        self._aws_region = aws_region
        self._uc_service_credential = uc_service_credential

    def create_client(self, service_name: str):
        if not self._uc_service_credential:
            return boto3.client(service_name, region_name=self._aws_region)

        if self._runtime.dbutils is None:
            raise RuntimeError(
                "dbutils is required for uc_service_credential mode, but it is not available in this runtime."
            )

        botocore_session = self._runtime.dbutils.credentials.getServiceCredentialsProvider(self._uc_service_credential)
        session = boto3.Session(botocore_session=botocore_session, region_name=self._aws_region)
        return session.client(service_name, region_name=self._aws_region)


def get_runtime_context() -> RuntimeContext:
    spark = SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()

    try:
        dbutils  # type: ignore[name-defined]
        resolved_dbutils = dbutils
    except NameError:
        try:
            from pyspark.dbutils import DBUtils

            resolved_dbutils = DBUtils(spark)
        except Exception:
            resolved_dbutils = None

    return RuntimeContext(spark=spark, dbutils=resolved_dbutils)
