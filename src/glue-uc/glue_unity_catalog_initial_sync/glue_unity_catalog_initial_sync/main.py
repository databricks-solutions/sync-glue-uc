"""Glue -> Unity Catalog initial sync. Reads Glue with boto3 (UC service credential, or the cluster role) and runs
only Unity Catalog SQL, so serverless works. mode=sync emits SYNC statements that the executor runs on a Glue-backed cluster.

Scans Glue databases, creates the target UC schemas, upgrades legacy Hive-serde Parquet metadata, and
enqueues SYNC TABLE / CREATE OR REPLACE VIEW statements (same JSON message format and SQL as the
handle-glue-catalog-change Lambda, built from the same uc_glue_sync_common code) for the executor Lambda.

Parameters: --sync_config_json (or {{secrets/scope/key}}) --queue_url --aws_region [--dry_run] [--schemas a,b]
            [--skip_existing_tables true] [--skip_schema_creation false] [--max_threads 8] [--upgrade_legacy_parquet true]
"""
import argparse
import hashlib
import json
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from urllib.parse import urlparse

import boto3

from uc_glue_sync_common import glue_tables as gt
from uc_glue_sync_common import hive_types
from uc_glue_sync_common.config import SyncConfig
from uc_glue_sync_common.mapping import NameMapper
from uc_glue_sync_common.sql import fqn, ident, literal
from uc_glue_sync_common.views import ViewRewriteError, rewrite_view_sql

SOURCE_TAG = "glue-uc-initial-sync"


def _bool(v) -> bool:
    return str(v).strip().lower() in ("1", "true", "yes", "y")


def _norm_s3(path):
    if not path:
        return None
    p = urlparse(str(path).strip())
    if p.scheme.lower() not in ("s3", "s3a", "s3n") or not p.netloc:
        return None
    return f"s3://{p.netloc.lower()}" + (f"/{p.path.strip('/')}" if p.path.strip("/") else "")


def covered(path, ext_urls) -> bool:
    t = _norm_s3(path)
    return t is not None and any(t == u or t.startswith(u + "/") for u in ext_urls)


class Enqueuer:
    """Buffers messages and sends them with SendMessageBatch (10 per call)."""

    def __init__(self, sqs, queue_url, dry_run):
        self.sqs, self.url, self.dry_run = sqs, queue_url, dry_run
        self.buf, self.sent, self.failed = [], 0, 0
        self.fifo = queue_url.endswith(".fifo")
        self.lock = threading.Lock()

    def add(self, query, target, metadata=None):
        body = {"query": query, "tags": {"source": SOURCE_TAG}, "target": list(target)}
        if metadata:
            body["metadata"] = metadata
        e = {"MessageBody": json.dumps(body)}
        if self.fifo:
            e["MessageGroupId"] = hashlib.sha256(".".join(target).encode()).hexdigest()
            e["MessageDeduplicationId"] = hashlib.sha256(query.encode()).hexdigest()
        with self.lock:
            e["Id"] = str(len(self.buf))
            self.buf.append(e)
            if len(self.buf) == 10:
                self._flush_locked()

    def flush(self):
        with self.lock:
            self._flush_locked()

    def _flush_locked(self):
        if not self.buf:
            return
        if self.dry_run:
            for e in self.buf:
                print("DRY RUN:", json.loads(e["MessageBody"])["query"][:400])
            self.sent += len(self.buf)
        else:
            r = self.sqs.send_message_batch(QueueUrl=self.url, Entries=self.buf)
            self.sent += len(r.get("Successful", []))
            for f in r.get("Failed", []):
                self.failed += 1
                print(f"SQS send failed: {f}")
        self.buf = []


class InitialSync:
    def __init__(self, spark, mapper: NameMapper, glue, enq: Enqueuer, dry_run: bool, upgrade_parquet: bool, mode: str = "sync"):
        self.spark, self.m, self.glue, self.enq, self.mode = spark, mapper, glue, enq, mode
        self.dry_run, self.upgrade_parquet = dry_run, upgrade_parquet
        self.stats = {"tables": 0, "views": 0, "skipped": 0, "upgraded": 0, "errors": 0}
        self._stats_lock = threading.Lock()

    def bump(self, key):
        with self._stats_lock:
            self.stats[key] += 1

    # -------- Glue
    def glue_databases(self):
        out = []
        for page in self.glue.get_paginator("get_databases").paginate():
            out.extend(page["DatabaseList"])
        return out

    def glue_tables(self, db):
        out = []
        for page in self.glue.get_paginator("get_tables").paginate(DatabaseName=db):
            out.extend(page["TableList"])
        return out

    def existing_uc_tables(self, catalog, schema):
        rows = self.spark.sql(
            f"SELECT table_name FROM system.information_schema.tables "
            f"WHERE table_catalog = {literal(catalog)} AND table_schema = {literal(schema)}").collect()
        return {r.table_name.lower() for r in rows}

    def upgrade_legacy_parquet(self, t):
        ti = gt.table_input_from(t)
        params = ti.setdefault("Parameters", {})
        schema_json = hive_types.glue_columns_to_spark_schema_json(
            ti["StorageDescriptor"].get("Columns", []), ti.get("PartitionKeys", []))
        gt.set_spark_schema(params, schema_json, [p["Name"] for p in ti.get("PartitionKeys", [])])
        params["spark.sql.sources.provider"] = "parquet"
        params.setdefault("spark.sql.partitionProvider", "catalog")
        params["uc_glue_sync.metadata_upgraded_at"] = datetime.now(timezone.utc).isoformat()
        sd = ti["StorageDescriptor"]
        sd.setdefault("SerdeInfo", {}).setdefault("Parameters", {}).setdefault("path", sd["Location"])
        if not self.dry_run:
            self.glue.update_table(DatabaseName=t["DatabaseName"], TableInput=ti)
        self.bump("upgraded")

    # -------- per object
    def process(self, t, existing, skip_existing):
        db, name = t["DatabaseName"], t["Name"]
        try:
            m = self.m.table_mapping(db, name)
            if m is None or gt.is_presto_view(t):
                self.bump("skipped")
                return
            if skip_existing and name.lower() in existing:
                self.bump("skipped")
                return
            if gt.is_view(t):
                src = (t.get("ViewOriginalText") or t.get("ViewExpandedText") or "").strip()
                cols = [c["Name"] for c in (t.get("StorageDescriptor") or {}).get("Columns") or []]
                if not cols and gt.stored_spark_schema(t.get("Parameters") or {}):
                    cols = [f["name"] for f in json.loads(gt.stored_spark_schema(t["Parameters"]))["fields"]]
                if not src or not cols:
                    raise ViewRewriteError("no view SQL or columns")
                body = rewrite_view_sql(src, gt.view_default_database(t), self.m)
                self.enq.add(f"CREATE OR REPLACE VIEW {fqn(*m)} ({', '.join(ident(c) for c in cols)}) AS {body}", m)
                self.bump("views")
                return
            if self.mode == "register":
                try:
                    q = gt.register_sql(t, fqn(*m), ident, literal)
                except ValueError as e:
                    print(f"Skipping {db}.{name}: {e}")
                    self.bump("skipped")
                    return
                self.enq.add(q, m, {"source_schema": db, "source_table": name})
                self.bump("tables")
                return
            if self.upgrade_parquet and gt.is_legacy_parquet(t):
                self.upgrade_legacy_parquet(t)
            q = f"SYNC TABLE {fqn(*m)} AS EXTERNAL FROM {fqn('hive_metastore', db, name)}"
            if self.m.cfg.table_owner:
                q += f" SET OWNER {ident(self.m.cfg.table_owner)}"
            self.enq.add(q, m, {"source_schema": db, "source_table": name})
            self.bump("tables")
        except Exception as e:
            self.bump("errors")
            print(f"ERROR {db}.{name}: {type(e).__name__}: {e}")

    def run(self, only_schemas, skip_existing, skip_schema_creation, max_threads):
        ext_urls = {_norm_s3(r.url) for r in self.spark.sql("SHOW EXTERNAL LOCATIONS").collect()} - {None}
        print(f"{len(ext_urls)} external locations")
        dbs = [d for d in self.glue_databases() if not only_schemas or d["Name"] in only_schemas]
        print(f"{len(dbs)} Glue databases in scope")

        def one_db(d):
            try:
                _one_db(d)
            except Exception as e:   # one bad database (permissions, resource link, throttling) must not stop the run
                self.bump("errors")
                print(f"ERROR database {d.get('Name')}: {type(e).__name__}: {str(e)[:300]}")

        def _one_db(d):
            name, loc = d["Name"], d.get("LocationUri")
            if d.get("TargetDatabase"):
                print(f"Skipping resource link {name} -> {d['TargetDatabase']}")
                return
            sm = self.m.schema_mapping(name)
            if sm is None:
                print(f"Excluded schema {name}")
                return
            if not skip_schema_creation:
                if loc and not covered(loc, ext_urls):
                    print(f"Skipping {name}: location {loc} not covered by an external location")
                    return
                q = f"CREATE SCHEMA IF NOT EXISTS {fqn(*sm)}" + (f" MANAGED LOCATION {literal(loc)}" if _norm_s3(loc) else "")
                print(("DRY RUN: " if self.dry_run else "") + q)
                if not self.dry_run:
                    self.spark.sql(q)
            existing = self.existing_uc_tables(*sm) if skip_existing else set()
            for t in self.glue_tables(name):
                loc_t = gt.table_location(t)
                if not gt.is_view(t) and not covered(loc_t, ext_urls):
                    print(f"Skipping {name}.{t['Name']}: location {loc_t!r} not covered by an external location")
                    self.bump("skipped")
                    continue
                self.process(t, existing, skip_existing)

        # Parallelise across databases (large catalogs have many small databases).
        with ThreadPoolExecutor(max_workers=max_threads) as ex:
            list(ex.map(one_db, dbs))
        self.enq.flush()
        print(json.dumps({**self.stats, "enqueued": self.enq.sent, "send_failures": self.enq.failed}))


def main():
    p = argparse.ArgumentParser(description="Glue -> Unity Catalog initial sync")
    p.add_argument("--sync_config_json", required=True)
    p.add_argument("--queue_url", required=True)
    p.add_argument("--aws_region", required=True)
    p.add_argument("--uc_service_credential", default="")
    p.add_argument("--dry_run", default="true")
    p.add_argument("--schemas", default="")
    p.add_argument("--skip_existing_tables", default="true")
    p.add_argument("--skip_schema_creation", default="false")
    p.add_argument("--upgrade_legacy_parquet", default="true")
    p.add_argument("--max_threads", type=int, default=8)
    p.add_argument("--mode", default="sync", choices=["sync", "register"])
    a, _ = p.parse_known_args()

    from pyspark.sql import SparkSession
    spark = SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()
    from uc_glue_sync_common.config import resolve_config_text
    dbu = None
    if a.sync_config_json.strip().startswith("{{secrets/"):
        from pyspark.dbutils import DBUtils
        dbu = DBUtils(spark)
    cfg_json = resolve_config_text(a.sync_config_json, dbu)   # inline JSON, secret reference, or file path
    if a.uc_service_credential:
        from pyspark.dbutils import DBUtils
        session = boto3.Session(botocore_session=DBUtils(spark).credentials.getServiceCredentialsProvider(a.uc_service_credential),
                                region_name=a.aws_region)
    else:
        session = boto3.Session(region_name=a.aws_region)
    dry = _bool(a.dry_run)
    sync = InitialSync(spark, NameMapper(SyncConfig.load(cfg_json)), session.client("glue"),
                       Enqueuer(session.client("sqs"), a.queue_url, dry), dry, _bool(a.upgrade_legacy_parquet), a.mode)
    sync.run({s.strip() for s in a.schemas.split(",") if s.strip()}, _bool(a.skip_existing_tables),
             _bool(a.skip_schema_creation), a.max_threads)


if __name__ == "__main__":
    main()
