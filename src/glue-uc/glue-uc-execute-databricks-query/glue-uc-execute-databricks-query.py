"""Glue -> Unity Catalog: execute queued SQL against Databricks.

* SYNC statements run on an all-purpose cluster with spark.databricks.sync.command.disableSourceTableWrites=true
  (a SQL warehouse would write sync metadata back to the Glue table). Everything else runs on a SQL warehouse
  with query tags, so the UC->Glue job can recognise its own echo.
* Every successful (non dry-run) SYNC is recorded in SYNC_HISTORY_TABLE with a `created` timestamp; the
  UC->Glue job reads that table to avoid publishing the change back to Glue.
* Failures are reported per message (ReportBatchItemFailures), so only failed messages are retried / dead-lettered.

Environment:
  DATABRICKS_HOST, DATABRICKS_SECRET_ID ({"client_id","client_secret"} for SP OAuth M2M, or {"token"})
  WAREHOUSE_ID, CLUSTER_HTTP_PATH (sql/protocolv1/o/<org-id>/<cluster-id>)
  SYNC_HISTORY_TABLE (catalog.schema.table, see sql/ddl.sql)
"""
import json
import os
import time
import uuid
from functools import lru_cache

import boto3
from aws_lambda_powertools.utilities.batch import (BatchProcessor, EventType, SqsFifoPartialProcessor,
                                                   process_partial_response)
from aws_lambda_powertools.utilities.data_classes.sqs_event import SQSRecord

processor = BatchProcessor(event_type=EventType.SQS)
# FIFO queue: once a statement fails, later statements for the same table (same message group) must not run
# ahead of it. skip_group_on_error fails the rest of that group in the batch and lets other tables proceed.
fifo_processor = SqsFifoPartialProcessor(skip_group_on_error=True)


def _processor_for(event):
    records = (event or {}).get("Records") or []
    return fifo_processor if records and str(records[0].get("eventSourceARN", "")).endswith(".fifo") else processor


@lru_cache(maxsize=None)
def client(name):
    return boto3.client(name)


def _host():
    return os.environ["DATABRICKS_HOST"].rstrip("/")


@lru_cache(maxsize=1)
def _secret():
    return json.loads(client("secretsmanager").get_secret_value(SecretId=os.environ["DATABRICKS_SECRET_ID"])["SecretString"])


def _sdk_config():
    from databricks.sdk.core import Config
    s = _secret()
    if s.get("client_id"):
        return Config(host=_host(), client_id=s["client_id"], client_secret=s["client_secret"])
    return Config(host=_host(), token=s["token"])


@lru_cache(maxsize=1)
def workspace():
    from databricks.sdk import WorkspaceClient
    return WorkspaceClient(config=_sdk_config())


def _bearer() -> str:
    return _sdk_config().authenticate()["Authorization"].split(" ", 1)[1]


_conn = None


def cluster_cursor():
    """One connection per warm container; re-created if it breaks. Tokens are refreshed on reconnect."""
    global _conn
    from databricks import sql
    if _conn is None:
        _conn = sql.connect(server_hostname=_host().removeprefix("https://"),
                            http_path=os.environ["CLUSTER_HTTP_PATH"], access_token=_bearer(),
                            _socket_timeout=None)
    return _conn.cursor()


def _reset_conn():
    global _conn
    try:
        if _conn is not None:
            _conn.close()
    except Exception:
        pass
    _conn = None


def glue_table_exists(schema: str, table: str) -> bool:
    from uc_glue_sync_common.glue_tables import get_table_or_none
    return get_table_or_none(client("glue"), schema, table) is not None


def parse_message(record: SQSRecord):
    try:
        p = json.loads(record.body)
        if isinstance(p, dict) and "query" in p:
            meta = dict(p.get("metadata") or {})
            if p.get("op"):
                meta.update(op=p["op"], columns=p.get("columns"), register_sql=p.get("register_sql"))
            return p["query"], p.get("tags") or {}, meta, p.get("target")
    except ValueError:
        pass
    return record.body, {}, {}, None   # legacy raw-string messages


def reconcile_columns(target, glue_columns, tags, register_sql=None):
    """register mode: add Glue columns missing from the UC external (non-Delta) table.
    If the table isn't in UC at all (its create failed or was never seen), register it instead."""
    from uc_glue_sync_common.sql import fqn, ident, literal
    cat, sch, tbl = target
    w = workspace()
    rows = w.statement_execution.execute_statement(
        warehouse_id=os.environ["WAREHOUSE_ID"], wait_timeout="30s",
        statement=(f"SELECT lower(column_name) FROM system.information_schema.columns WHERE table_catalog = {literal(cat)} "
                   f"AND table_schema = {literal(sch)} AND table_name = {literal(tbl)}"))
    have = {r[0] for r in (rows.result.data_array or [])} if rows.result else set()
    missing = [(n, t) for n, t in glue_columns if n.lower() not in have]
    if not have:
        if register_sql:
            print(f"{'.'.join(target)} not in UC; registering it from the Glue definition")
            return run_on_warehouse(register_sql, tags)
        raise RuntimeError(f"{'.'.join(target)} not found in UC yet")
    if not missing:
        print(f"Columns already in sync for {'.'.join(target)}")
        return
    run_on_warehouse(f"ALTER TABLE {fqn(*target)} ADD COLUMNS ({', '.join(f'{ident(n)} {t}' for n, t in missing)})", tags)


# SYNC outcomes that will never succeed on retry (managed/DBFS tables, unsupported formats, name clashes with
# non-synced UC tables). Retrying them only clogs the queue and ends in the DLQ, so log once and acknowledge.
PERMANENT_SYNC_STATUSES = {
    "DBFS_ROOT_LOCATION", "HIVE_SERDE", "UNSUPPORTED_FILE_SCHEME", "NOT_EXTERNAL", "UNSUPPORTED_TABLE_TYPE",
    "VIEWS_NOT_SUPPORTED", "TABLE_ALREADY_EXISTS", "INVALID_TABLE_PROVIDER", "LOCATION_OVERLAP",
}


def run_sync(query: str, tags: dict, target):
    is_dry_run = query.rstrip().rstrip(";").upper().endswith("DRY RUN")
    for attempt in (1, 2):
        try:
            cur = cluster_cursor()
            cur.execute(query)
            rows = [r.asDict() for r in cur.fetchall()]
            break
        except Exception as e:
            _reset_conn()
            if attempt == 2:
                raise
            print(f"SYNC attempt failed ({type(e).__name__}: {e}); reconnecting")
    bad = [r for r in rows if r.get("status_code") not in ("SUCCESS", "DRY_RUN_SUCCESS")]
    if bad and all(r.get("status_code") in PERMANENT_SYNC_STATUSES for r in bad):
        print("PERMANENT_SYNC_FAILURE " + json.dumps({"query": query, "event_id": tags.get("eventID"), "rows": bad}, default=str))
        return
    if bad or not rows:
        raise RuntimeError(f"SYNC failed: {query} -> {bad or 'no result rows'}")
    if is_dry_run:
        print(f"SYNC dry run ok: {rows}")
        return
    hist = os.environ.get("SYNC_HISTORY_TABLE")
    if hist:
        for r in rows:
            cur.execute(
                f"INSERT INTO {hist} (id, source_schema, source_table, target_catalog, target_schema, target_table, "
                f"source, event_id, event_timestamp, created) VALUES (?, ?, ?, ?, ?, ?, ?, ?, current_timestamp(), current_timestamp())",
                [str(uuid.uuid4()), r.get("source_schema"), r.get("source_name"), r.get("target_catalog"),
                 r.get("target_schema"), r.get("target_name"), tags.get("source"), tags.get("eventID")])
    cur.close()
    print(f"SYNC ok: {query}")


def run_on_warehouse(query: str, tags: dict):
    from databricks.sdk.service.sql import (ExecuteStatementRequestOnWaitTimeout, QueryTag, StatementState)
    w = workspace()
    resp = w.statement_execution.execute_statement(
        warehouse_id=os.environ["WAREHOUSE_ID"], statement=query, wait_timeout="30s",
        on_wait_timeout=ExecuteStatementRequestOnWaitTimeout.CONTINUE,
        query_tags=[QueryTag(key=k, value=str(v)) for k, v in tags.items()])
    sid, state = resp.statement_id, resp.status.state
    while state in (StatementState.PENDING, StatementState.RUNNING):
        time.sleep(1)
        resp = w.statement_execution.get_statement(sid)
        state = resp.status.state
    if state != StatementState.SUCCEEDED:
        err = resp.status.error.message if resp.status and resp.status.error else state
        raise RuntimeError(f"Statement {sid} {state}: {err} :: {query[:500]}")
    print(f"Statement {sid} succeeded: {query[:300]}")


# Warehouse errors that a retry cannot fix (e.g. two Glue tables sharing one path: UC allows one external table per path).
PERMANENT_SQL_ERRORS = ("LOCATION_OVERLAP", "UNSUPPORTED_FEATURE", "INVALID_SCHEMA_OR_RELATION_NAME", "PARSE_SYNTAX_ERROR")


def _backoff(record: SQSRecord):
    """Failed messages would otherwise stay invisible for the whole visibility timeout (6x the function timeout =
    1 h). Shorten it with exponential backoff so dependent statements (view after its table) retry quickly."""
    try:
        n = int(record.attributes.approximate_receive_count or 1)
        region, acct, name = record.event_source_arn.split(":")[3:6]
        url = f"https://sqs.{region}.amazonaws.com/{acct}/{name}"
        client("sqs").change_message_visibility(QueueUrl=url, ReceiptHandle=record.receipt_handle,
                                                VisibilityTimeout=min(900, 30 * 2 ** (n - 1)))
    except Exception as e:
        print(f"could not shorten visibility: {e}")


def record_handler(record: SQSRecord):
    try:
        return _handle(record)
    except Exception as e:
        if any(code in str(e) for code in PERMANENT_SQL_ERRORS):
            print("PERMANENT_SQL_FAILURE " + json.dumps({"error": str(e)[:1500]}))
            return
        _backoff(record)
        raise


def ensure_uc_schema(target, source_schema, tags):
    """Create the target UC schema from its Glue database (same location the CreateDatabase path uses). Covers a
    missed CreateDatabase event, e.g. a database that existed before the sync was deployed or an event dropped while
    the EventBridge rule was being changed."""
    from uc_glue_sync_common.sql import fqn, literal
    loc = (client("glue").get_database(Name=source_schema)["Database"].get("LocationUri") or "").strip()
    managed = f" MANAGED LOCATION {literal(loc)}" if loc.startswith("s3://") else ""
    print(f"UC schema {target[0]}.{target[1]} missing; creating it from Glue database {source_schema}")
    run_on_warehouse(f"CREATE SCHEMA IF NOT EXISTS {fqn(target[0], target[1])}{managed}", tags)


def _handle(record: SQSRecord):
    query, tags, metadata, target = parse_message(record)
    try:
        return _dispatch(query, tags, metadata, target)
    except Exception as e:
        q = query.lstrip().lower()
        creates = q.startswith(("create table", "create or replace view", "create view")) or metadata.get("op") == "reconcile_columns"
        if "SCHEMA_NOT_FOUND" in str(e) and creates and target and len(target) >= 2 and metadata.get("source_schema"):
            ensure_uc_schema(target, metadata["source_schema"], tags)
            return _dispatch(query, tags, metadata, target)
        raise


def _dispatch(query, tags, metadata, target):
    if metadata.get("op") == "reconcile_columns":
        return reconcile_columns(target, metadata.get("columns") or [], tags, metadata.get("register_sql"))
    q = query.lstrip().lower()
    if q.startswith("sync "):
        return run_sync(query, tags, target)
    if q.startswith("drop "):
        s, t = metadata.get("source_schema"), metadata.get("source_table")
        if s and t and glue_table_exists(s, t):
            print(f"Skipping DROP: {s}.{t} exists again in Glue ({query})")
            return
    return run_on_warehouse(query, tags)


def lambda_handler(event, context):
    try:
        return process_partial_response(event=event, record_handler=record_handler, processor=_processor_for(event),
                                        context=context)
    finally:
        _reset_conn()
