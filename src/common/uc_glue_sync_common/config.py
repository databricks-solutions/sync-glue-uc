"""Customer-specific mapping rules. Load from JSON (env var SYNC_CONFIG_JSON, a file path in
SYNC_CONFIG_PATH, or a dict) so nothing customer-specific is hard-coded in the components.

Example:
{
  "default_catalog": "main",
  "catalog_rules": [{"glue_schema_prefix": "dev_", "catalog": "dev"},
                    {"glue_schema_prefix": "sbx_", "catalog": "sandbox", "strip_prefix": true}],
  "strip_schema_suffixes": ["_spark"],
  "schema_overrides": {"dev_meta": {"catalog": "main"}, "legacy_x_spark": {"catalog": "main", "schema": "x"}},
  "exclude_glue_schemas": ["tmp_*", "*_tmp", "test_*"],
  "include_tables": ["tmp_reports.keep_me"],
  "hms_catalog_names": ["hive_metastore", "spark_catalog"],
  "table_owner": null
}"""
import json
import os
from dataclasses import dataclass, field


@dataclass(frozen=True)
class CatalogRule:
    glue_schema_prefix: str
    catalog: str
    strip_prefix: bool = False   # True: sbx_orders -> <catalog>.orders; False (original behaviour): <catalog>.sbx_orders


@dataclass(frozen=True)
class SyncConfig:
    default_catalog: str = ""   # required: UC catalog for Glue databases that match no rule
    catalog_rules: tuple = ()
    strip_schema_suffixes: tuple = ()
    schema_overrides: dict = field(default_factory=dict)
    exclude_glue_schemas: tuple = ()
    include_tables: tuple = ()
    hms_catalog_names: tuple = ("hive_metastore", "spark_catalog")
    table_owner: str | None = None

    @staticmethod
    def from_dict(d: dict) -> "SyncConfig":
        d = dict(d or {})
        rules = []
        for r in d.pop("catalog_rules", []) or []:
            bad = set(r) - {"glue_schema_prefix", "catalog", "strip_prefix"}
            if bad or not r.get("glue_schema_prefix") or not r.get("catalog"):
                raise ValueError(f"Invalid catalog rule {r}: needs glue_schema_prefix and catalog (optional strip_prefix)")
            rules.append(CatalogRule(r["glue_schema_prefix"].lower(), r["catalog"], bool(r.get("strip_prefix", False))))
        rules = tuple(rules)
        overrides = {k.lower(): dict(v) for k, v in (d.pop("schema_overrides", {}) or {}).items()}
        known = {f for f in SyncConfig.__dataclass_fields__}
        unknown = set(d) - known
        if unknown:
            raise ValueError(f"Unknown sync config keys: {sorted(unknown)}")
        if not d.get("default_catalog"):
            raise ValueError("sync config needs default_catalog (UC catalog for Glue databases that match no rule)")
        tup = {k: tuple(v) if isinstance(v, list) else v for k, v in d.items()}
        return SyncConfig(catalog_rules=rules, schema_overrides=overrides, **tup)

    @staticmethod
    def load(value: str | dict | None = None, dbutils=None) -> "SyncConfig":
        """value: a dict, a JSON string, a {{secrets/scope/key}} reference (needs dbutils), or a file path
        (for example /Workspace/Shared/sync_config.json) holding the JSON."""
        if isinstance(value, dict):
            return SyncConfig.from_dict(value)
        if value:
            return SyncConfig.from_dict(json.loads(resolve_config_text(value, dbutils)))
        if os.environ.get("SYNC_CONFIG_JSON"):
            return SyncConfig.from_dict(json.loads(os.environ["SYNC_CONFIG_JSON"]))
        if os.environ.get("SYNC_CONFIG_PATH"):
            with open(os.environ["SYNC_CONFIG_PATH"]) as f:
                return SyncConfig.from_dict(json.load(f))
        raise ValueError("No sync config: set SYNC_CONFIG_JSON or SYNC_CONFIG_PATH")


def resolve_config_text(value: str, dbutils=None) -> str:
    """Return the JSON text behind a sync_config parameter: inline JSON, {{secrets/scope/key}}, or a file path."""
    v = (value or "").strip()
    if v.startswith("{{secrets/") and v.endswith("}}"):
        if dbutils is None:
            raise ValueError("sync_config is a secret reference but dbutils is not available")
        scope, key = v[len("{{secrets/"):-2].split("/", 1)
        return dbutils.secrets.get(scope=scope, key=key)
    if v.startswith(("{", "[")):
        return v
    if os.path.exists(v):
        with open(v) as f:
            return f.read()
    raise ValueError(f"sync_config is neither JSON, a {{{{secrets/...}}}} reference nor an existing file: {v[:80]!r}")
