"""Glue database/table <-> Unity Catalog catalog/schema/table mapping, used by BOTH directions."""
from fnmatch import fnmatchcase

from .config import SyncConfig


class NameMapper:
    def __init__(self, cfg: SyncConfig):
        self.cfg = cfg

    # ---------------- Glue -> UC
    def target_schema(self, glue_schema: str) -> str:
        s = glue_schema.lower()
        ov = self.cfg.schema_overrides.get(s, {})
        if ov.get("schema"):
            return ov["schema"]
        out = s
        for suffix in self.cfg.strip_schema_suffixes:
            if suffix and s.endswith(suffix.lower()):
                out = s[: -len(suffix)]
                break
        rule = self._rule_for(s)
        if rule and rule.strip_prefix and out.startswith(rule.glue_schema_prefix) and len(out) > len(rule.glue_schema_prefix):
            out = out[len(rule.glue_schema_prefix):]
        return out

    def _rule_for(self, glue_schema: str):
        s = glue_schema.lower()
        return next((r for r in self.cfg.catalog_rules if s.startswith(r.glue_schema_prefix)), None)

    def target_catalog(self, glue_schema: str) -> str:
        s = glue_schema.lower()
        ov = self.cfg.schema_overrides.get(s) or self.cfg.schema_overrides.get(self.target_schema(s)) or {}
        if ov.get("catalog"):
            return ov["catalog"]
        rule = self._rule_for(s)
        return rule.catalog if rule else self.cfg.default_catalog

    def is_schema_excluded(self, glue_schema: str) -> bool:
        s = glue_schema.lower()
        return any(fnmatchcase(s, pat.lower()) for pat in self.cfg.exclude_glue_schemas)

    def is_table_included(self, glue_schema: str, table: str) -> bool:
        """Explicit table allow-list overrides schema exclusion."""
        key = f"{glue_schema.lower()}.{table.lower()}"
        return key in {t.lower() for t in self.cfg.include_tables}

    def schema_mapping(self, glue_schema: str):
        if self.is_schema_excluded(glue_schema):
            return None
        return self.target_catalog(glue_schema), self.target_schema(glue_schema)

    def table_mapping(self, glue_schema: str, table: str):
        if self.is_schema_excluded(glue_schema) and not self.is_table_included(glue_schema, table):
            return None
        return self.target_catalog(glue_schema), self.target_schema(glue_schema), table

    # ---------------- UC -> Glue
    def glue_candidates(self, uc_catalog: str, uc_schema: str, glue_databases) -> list[str]:
        """Glue databases whose forward mapping lands on (uc_catalog, uc_schema).
        The reverse direction is *derived* from the forward rules, so the two can never disagree."""
        want = (uc_catalog.lower(), uc_schema.lower())
        return sorted(db for db in glue_databases
                      if not self.is_schema_excluded(db)
                      and (self.target_catalog(db).lower(), self.target_schema(db).lower()) == want)
