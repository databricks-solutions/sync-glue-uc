-- Operational tables for the Glue <-> UC sync. Replace ${ops} with a catalog.schema you own.
-- The original repo shipped no DDL. These match what the code reads and writes.
CREATE SCHEMA IF NOT EXISTS ${ops};

-- Written by the executor Lambda after every successful SYNC, read by the UC->Glue job (WHERE created >= now - lookback)
-- to recognise UC changes that were caused by Glue->UC and must not be echoed back.
CREATE TABLE IF NOT EXISTS ${ops}.sync_query_history (
  id STRING, source_schema STRING, source_table STRING,
  target_catalog STRING, target_schema STRING, target_table STRING,
  source STRING, event_id STRING, event_timestamp TIMESTAMP, created TIMESTAMP)
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'false');

-- Optional explicit UC -> Glue routing, table_name NULL = schema-level default. Rule-based routing
-- (sync_config) is used when no row matches.
CREATE TABLE IF NOT EXISTS ${ops}.glue_uc_schema_mapping (
  unity_catalog_catalog STRING, unity_catalog_schema STRING, table_name STRING, glue_schema STRING);

-- The UC->Glue job creates its own state tables (snapshots, change log, publish results) on first run.
-- Retention: the snapshot store is append-only, schedule e.g. weekly
--   DELETE FROM ${ops}.uc_schema_snapshots_store WHERE capture_timestamp < current_timestamp() - INTERVAL 30 DAYS
--     AND (catalog, schema, table_name, capture_timestamp) NOT IN (SELECT catalog, schema, table_name, max(capture_timestamp) FROM ... GROUP BY ALL)
-- and expire sync_query_history rows older than a day.
