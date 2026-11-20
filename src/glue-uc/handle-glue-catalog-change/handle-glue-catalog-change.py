"""Glue -> Unity Catalog: translate Glue Data Catalog CloudTrail events (via EventBridge) into SQL
statements and enqueue them for the executor Lambda.

Configuration (environment variables; nothing customer-specific is hard-coded):
  QUEUE_URL                SQS queue for SQL statements (FIFO recommended: per-table ordering).
  SYNC_CONFIG_JSON         Name-mapping rules, see uc_glue_sync_common.config.
  DATABRICKS_HOST          https://<workspace>.cloud.databricks.com (used to check UC schema existence).
  DATABRICKS_SECRET_ID     Secrets Manager secret with {"client_id": ..., "client_secret": ...} (SP OAuth M2M)
                           or {"token": ...} (PAT, legacy).
  IGNORED_PRINCIPAL_ARNS   Comma-separated role ARNs whose Glue writes must not be synced back
                           (defence in depth; the EventBridge rule should filter them too).
  UPGRADE_LEGACY_PARQUET   "true" to add Spark datasource metadata to Hive-serde Parquet tables (default true).
  LOG_EVENT_ONLY / DRY_RUN "true" for troubleshooting.
"""
import hashlib
import json
import os
from datetime import datetime, timezone
from functools import lru_cache

import boto3
from botocore.exceptions import ClientError

from uc_glue_sync_common import glue_tables as gt
from uc_glue_sync_common import hive_types
from uc_glue_sync_common.config import SyncConfig
from uc_glue_sync_common.mapping import NameMapper
from uc_glue_sync_common.sql import fqn, ident, literal
from uc_glue_sync_common.views import ViewRewriteError, rewrite_view_sql

SOURCE_TAG = "handle-glue-catalog-change-lambda"


def _env_bool(name, default="false"):
    return os.environ.get(name, default).strip().lower() in ("1", "true", "yes", "y")


LOG_EVENT_ONLY = _env_bool("LOG_EVENT_ONLY")
DRY_RUN = _env_bool("DRY_RUN")
UPGRADE_LEGACY_PARQUET = _env_bool("UPGRADE_LEGACY_PARQUET", "true")
# "sync"     : SYNC TABLE on the all-purpose cluster (records upgraded_from; needs a Glue-backed cluster)
# "register" : CREATE TABLE ... LOCATION from Glue metadata on the SQL warehouse (no cluster; works where SYNC
#              reports DBFS_ROOT_LOCATION; non-Delta schema changes are reconciled with ALTER TABLE ADD COLUMNS)
SYNC_MODE = os.environ.get("SYNC_MODE", "register").strip().lower()   # register works on every workspace
IGNORED_PRINCIPALS = {a.strip() for a in os.environ.get("IGNORED_PRINCIPAL_ARNS", "").split(",") if a.strip()}


@lru_cache(maxsize=1)
def mapper() -> NameMapper:
    return NameMapper(SyncConfig.load())


@lru_cache(maxsize=None)
def client(name):
    return boto3.client(name)


def queue_url():
    return os.environ["QUEUE_URL"]


# ------------------------------------------------------------------ Databricks (only UpdateDatabase needs it)
@lru_cache(maxsize=1)
def _databricks_auth_header():
    secret = json.loads(client("secretsmanager").get_secret_value(SecretId=os.environ["DATABRICKS_SECRET_ID"])["SecretString"])
    host = os.environ["DATABRICKS_HOST"].rstrip("/")
    if secret.get("client_id"):
        import urllib.parse
        import urllib.request
        body = urllib.parse.urlencode({"grant_type": "client_credentials", "scope": "all-apis"}).encode()
        req = urllib.request.Request(f"{host}/oidc/v1/token", data=body, method="POST")
        import base64
        basic = base64.b64encode(f"{secret['client_id']}:{secret['client_secret']}".encode()).decode()
        req.add_header("Authorization", f"Basic {basic}")
        with urllib.request.urlopen(req, timeout=30) as r:
            return {"Authorization": "Bearer " + json.loads(r.read())["access_token"]}
    return {"Authorization": "Bearer " + secret["token"]}


def uc_schema_exists(catalog: str, schema: str) -> bool:
    import urllib.error
    import urllib.parse
    import urllib.request
    host = os.environ["DATABRICKS_HOST"].rstrip("/")
    name = urllib.parse.quote(f"{catalog}.{schema}", safe="")
    req = urllib.request.Request(f"{host}/api/2.1/unity-catalog/schemas/{name}", headers=_databricks_auth_header())
    try:
        with urllib.request.urlopen(req, timeout=30):
            return True
    except urllib.error.HTTPError as e:
        if e.code == 404:
            return False
        if e.code == 401:
            _databricks_auth_header.cache_clear()   # token expired in a warm container
        raise


# ------------------------------------------------------------------ queue
def save_query_to_queue(query: str, target: tuple, event_id: str | None = None,
                        source_schema: str | None = None, source_table: str | None = None, extra: dict | None = None):
    """FIFO queues get one message group per target object, so statements for the same table stay
    ordered (CREATE before DROP) while different tables are processed in parallel."""
    print(f"Enqueue (event {event_id}): {query[:2000]}")
    tags = {"source": SOURCE_TAG}
    if event_id:
        tags["eventID"] = event_id
    payload = {"query": query, "tags": tags, "target": list(target)}
    if source_schema and source_table:
        payload["metadata"] = {"source_schema": source_schema, "source_table": source_table}
    if extra:
        payload.update(extra)
    body = json.dumps(payload)
    kwargs = {"QueueUrl": queue_url(), "MessageBody": body}
    if queue_url().endswith(".fifo"):
        group = ".".join(target)
        kwargs["MessageGroupId"] = hashlib.sha256(group.encode()).hexdigest()[:128]
        kwargs["MessageDeduplicationId"] = hashlib.sha256(f"{event_id}|{query}".encode()).hexdigest()
    if DRY_RUN:
        print("[DRY RUN] not sent")
        return
    client("sqs").send_message(**kwargs)


# ------------------------------------------------------------------ Glue helpers
def get_glue_table(schema: str, table: str):
    return gt.get_table_or_none(client("glue"), schema, table)   # Lake Formation-aware


def upgrade_legacy_parquet(table: dict) -> bool:
    """Give a Hive-serde Parquet table the Spark datasource metadata SYNC needs, preserving every
    other TableInput field (Description, Owner, Retention, ...)."""
    ti = gt.table_input_from(table)
    params = ti.setdefault("Parameters", {})
    try:
        schema_json = hive_types.glue_columns_to_spark_schema_json(
            ti["StorageDescriptor"].get("Columns", []), ti.get("PartitionKeys", []))
    except hive_types.UnsupportedTypeError as e:
        print(f"Not upgrading {table['DatabaseName']}.{table['Name']}: {e}")
        return False
    gt.set_spark_schema(params, schema_json, [p["Name"] for p in ti.get("PartitionKeys", [])])
    params["spark.sql.sources.provider"] = "parquet"
    params.setdefault("spark.sql.partitionProvider", "catalog")
    params["uc_glue_sync.metadata_upgraded_at"] = datetime.now(timezone.utc).isoformat()
    sd = ti["StorageDescriptor"]
    if sd.get("Location"):
        sd.setdefault("SerdeInfo", {}).setdefault("Parameters", {}).setdefault("path", sd["Location"])
    if DRY_RUN:
        print(f"[DRY RUN] would upgrade {table['DatabaseName']}.{table['Name']}")
        return True
    client("glue").update_table(DatabaseName=table["DatabaseName"], TableInput=ti)
    print(f"Upgraded legacy parquet metadata {table['DatabaseName']}.{table['Name']}")
    return True


# ------------------------------------------------------------------ statements
def sync_table_sql(source_schema: str, source_table: str):
    m = mapper().table_mapping(source_schema, source_table)
    if m is None:
        return None, None
    q = f"SYNC TABLE {fqn(*m)} AS EXTERNAL FROM {fqn('hive_metastore', source_schema, source_table)}"
    if mapper().cfg.table_owner:
        q += f" SET OWNER {ident(mapper().cfg.table_owner)}"
    return q, m


def view_sql(table: dict):
    src = (table.get("ViewOriginalText") or table.get("ViewExpandedText") or "").strip()
    if not src:
        raise ViewRewriteError("no view SQL")
    cols = [c["Name"] for c in (table.get("StorageDescriptor") or {}).get("Columns") or []]
    if not cols:
        stored = gt.stored_spark_schema(table.get("Parameters") or {})
        if stored:
            cols = [f["name"] for f in json.loads(stored).get("fields", [])]
    if not cols:
        raise ViewRewriteError("no view columns")
    m = mapper().table_mapping(table["DatabaseName"], table["Name"])
    if m is None:
        return None, None
    body = rewrite_view_sql(src, gt.view_default_database(table), mapper())
    return f"CREATE OR REPLACE VIEW {fqn(*m)} ({', '.join(ident(c) for c in cols)}) AS {body}", m


def _valid_location(loc):
    return loc is None or str(loc).lower().startswith(("s3://", "s3a://", "s3n://"))


# ------------------------------------------------------------------ event handlers
def _create_database(params, event_id):
    db = params.get("databaseInput") or {}
    name, loc = db.get("name"), db.get("locationUri")
    m = mapper().schema_mapping(name) if name else None
    if m is None or not _valid_location(loc):
        print(f"Ignoring CreateDatabase {name} (excluded or non-S3 location {loc})")
        return {"statusCode": 204}
    q = f"CREATE SCHEMA IF NOT EXISTS {fqn(*m)}" + (f" MANAGED LOCATION {literal(loc)}" if loc else "")
    save_query_to_queue(q, m, event_id)
    return {"statusCode": 200, "body": json.dumps(f"Schema created {m[0]}.{m[1]}")}


def _update_database(params, event_id):
    db = params.get("databaseInput") or {}
    name, loc = params.get("name") or db.get("name"), db.get("locationUri")
    m = mapper().schema_mapping(name) if name else None
    if m is None or not loc or not _valid_location(loc):
        print(f"Ignoring UpdateDatabase {name} (excluded or no S3 location)")
        return {"statusCode": 204}
    if not uc_schema_exists(*m):
        return _create_database({"databaseInput": {"name": name, "locationUri": loc}}, event_id)
    save_query_to_queue(f"ALTER SCHEMA {fqn(*m)} SET MANAGED LOCATION {literal(loc)}", m, event_id)
    return {"statusCode": 200, "body": json.dumps(f"Schema location updated {m[0]}.{m[1]} -> {loc}")}


def _delete_tables(params, event_name, event_id):
    schema = params.get("databaseName")
    if not schema:
        print(f"Skipping {event_name}: requestParameters omitted ({params.get('reason')}), event_id={event_id}")
        return {"statusCode": 204}
    names = [params.get("name")] if event_name == "DeleteTable" else (params.get("tablesToDelete") or [])
    dropped = []
    for t in names:
        m = mapper().table_mapping(schema, t)
        if m is None:
            continue
        # The executor re-checks Glue before dropping (the table may have been re-created).
        save_query_to_queue(f"DROP TABLE IF EXISTS {fqn(*m)}", m, event_id, schema, t)
        dropped.append(t)
    return {"statusCode": 200 if dropped else 204, "body": json.dumps(f"Tables deleted in {schema}: {dropped}")}


def _names_from_resources(detail):
    schema = table = None
    for r in detail.get("resources", []) or []:
        path = r.get("ARN", "").rsplit(":", 1)[-1]
        if r.get("type") == "AWS::Glue::Database":
            schema = schema or path.removeprefix("database/")
        elif r.get("type") == "AWS::Glue::Table":
            parts = path.removeprefix("table/").split("/", 1)
            if len(parts) == 2:
                schema, table = parts
    return schema, table


def _principal(detail):
    ui = detail.get("userIdentity") or {}
    return ((ui.get("sessionContext") or {}).get("sessionIssuer") or {}).get("arn") or ui.get("arn")


def lambda_handler(event, context):
    if LOG_EVENT_ONLY:
        print(json.dumps(event))
        return {"statusCode": 204}

    detail = event.get("detail", {}) or {}
    event_name, event_id = detail.get("eventName"), detail.get("eventID")
    params = detail.get("requestParameters") or {}

    if detail.get("errorCode"):
        print(f"Discarding failed API call {event_name}: {detail.get('errorCode')} {detail.get('errorMessage')}")
        return {"statusCode": 204}
    if detail.get("userAgent") == "glue.amazonaws.com" or _principal(detail) in IGNORED_PRINCIPALS:
        print(f"Discarding {event_name} from sync principal / Glue service (event {event_id})")
        return {"statusCode": 204}

    if event_name == "CreateDatabase":
        return _create_database(params, event_id)
    if event_name == "UpdateDatabase":
        return _update_database(params, event_id)
    if event_name in ("DeleteTable", "BatchDeleteTable"):
        return _delete_tables(params, event_name, event_id)
    if event_name not in ("CreateTable", "UpdateTable"):
        return {"statusCode": 204}

    schema = params.get("databaseName")
    name = (params.get("tableInput") or {}).get("name")
    if (not schema or not name) and str(params.get("omitted", "")).lower() == "true":
        schema, name = _names_from_resources(detail)
        print(f"requestParameters omitted ({params.get('reason')}); resources -> {schema}.{name}")
    if not schema or not name:
        print(f"Cannot determine table for event {event_id}")
        return {"statusCode": 204}

    table = get_glue_table(schema, name)
    if table is None:
        print(f"{schema}.{name} no longer exists in Glue")
        return {"statusCode": 204}
    if gt.is_presto_view(table) or mapper().table_mapping(schema, name) is None:
        print(f"Ignoring {schema}.{name}")
        return {"statusCode": 204}

    if gt.is_view(table):
        try:
            q, m = view_sql(table)
        except ViewRewriteError as e:
            print(f"Skipping view {schema}.{name}: {e}")
            return {"statusCode": 204}
        save_query_to_queue(q, m, event_id, schema, name)
        return {"statusCode": 200, "body": json.dumps(f"View synced {'.'.join(m)}")}

    loc = (table.get("StorageDescriptor") or {}).get("Location")
    if not _valid_location(loc):
        print(f"Ignoring {schema}.{name}: non-S3 location {loc}")
        return {"statusCode": 204}
    if event_name == "UpdateTable" and gt.provider(table) == "delta" and SYNC_MODE != "register":
        return {"statusCode": 204}          # UC reads the Delta log; nothing to do
    if SYNC_MODE == "register":
        m = mapper().table_mapping(schema, name)
        if event_name == "UpdateTable" and gt.provider(table) == "delta":
            # UC reads schema changes from the Delta log; CREATE ... IF NOT EXISTS is a no-op unless UC never got
            # the table (e.g. its create failed), in which case it registers it.
            try:
                save_query_to_queue(gt.register_sql(table, fqn(*m), ident, literal), m, event_id, schema, name)
            except ValueError as e:
                print(f"Skipping {schema}.{name}: {e}")
                return {"statusCode": 204}
            return {"statusCode": 200, "body": json.dumps(f"Delta table ensured {'.'.join(m)}")}
        if event_name == "UpdateTable":
            cols = [[c["Name"], c["Type"]] for c in (table.get("StorageDescriptor") or {}).get("Columns") or []]
            try:   # lets the executor (re)create the table if UC never got it, e.g. an earlier create failed
                create = gt.register_sql(table, fqn(*m), ident, literal)
            except ValueError:
                create = None
            save_query_to_queue(f"-- reconcile columns {fqn(*m)}", m, event_id, schema, name,
                                extra={"op": "reconcile_columns", "columns": cols, "register_sql": create})
            return {"statusCode": 200, "body": json.dumps(f"Columns reconcile queued {'.'.join(m)}")}
        try:
            q = gt.register_sql(table, fqn(*m), ident, literal)
        except ValueError as e:
            print(f"Skipping {schema}.{name}: {e}")
            return {"statusCode": 204}
        save_query_to_queue(q, m, event_id, schema, name)
        return {"statusCode": 200, "body": json.dumps(f"Table registered {'.'.join(m)}")}
    if UPGRADE_LEGACY_PARQUET and gt.is_legacy_parquet(table):
        upgrade_legacy_parquet(table)       # our own UpdateTable is filtered by IGNORED_PRINCIPAL_ARNS / EventBridge
    q, m = sync_table_sql(schema, name)
    save_query_to_queue(q, m, event_id, schema, name)
    return {"statusCode": 200, "body": json.dumps(f"Table synced {'.'.join(m)}")}
