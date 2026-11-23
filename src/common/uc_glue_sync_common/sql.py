"""SQL quoting helpers. Glue allows names that are not valid bare Databricks identifiers
(hyphens, dots, leading digits), so every identifier must be back-quoted and every literal escaped."""


def ident(name: str) -> str:
    return "`" + str(name).replace("`", "``") + "`"


def fqn(*parts: str) -> str:
    return ".".join(ident(p) for p in parts)


def literal(value: str) -> str:
    return "'" + str(value).replace("\\", "\\\\").replace("'", "\\'") + "'"
