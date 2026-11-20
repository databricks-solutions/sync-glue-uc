"""Hive/Glue type strings <-> Spark JSON schema types, shared by both directions.
Unknown types raise instead of silently becoming 'string' (Glue->UC) or skipping the column update (UC->Glue)."""


class UnsupportedTypeError(ValueError):
    pass


_HIVE_TO_SPARK = {
    "boolean": "boolean", "tinyint": "byte", "smallint": "short", "int": "integer", "integer": "integer",
    "bigint": "long", "float": "float", "double": "double", "string": "string", "date": "date",
    "timestamp": "timestamp", "timestamp_ntz": "timestamp_ntz", "binary": "binary", "void": "void",
}
_SPARK_TO_HIVE = {
    "boolean": "boolean", "byte": "tinyint", "short": "smallint", "integer": "int", "long": "bigint",
    "float": "float", "double": "double", "string": "string", "date": "date", "timestamp": "timestamp",
    # Glue/Athena have no NTZ type; Spark writes TIMESTAMP_NTZ to Hive as timestamp.
    "timestamp_ntz": "timestamp", "binary": "binary", "void": "void",
}


def _split_top(text: str, sep: str):
    depth = 0
    for i, ch in enumerate(text):
        if ch in "<(":
            depth += 1
        elif ch in ">)":
            depth -= 1
        elif ch == sep and depth == 0:
            return text[:i].strip(), text[i + 1:].strip()
    return text.strip(), ""


def _split_list(text: str):
    parts, cur, depth = [], [], 0
    for ch in text:
        if ch in "<(":
            depth += 1
        elif ch in ">)":
            depth -= 1
        if ch == "," and depth == 0:
            parts.append("".join(cur).strip()); cur = []
        else:
            cur.append(ch)
    if cur:
        parts.append("".join(cur).strip())
    return parts


def hive_to_spark(type_str: str):
    t = type_str.strip()
    low = t.lower()
    if low in _HIVE_TO_SPARK:
        return _HIVE_TO_SPARK[low]
    if low.startswith(("varchar(", "char(")):
        return "string"          # what Spark's HiveExternalCatalog stores in the schema JSON
    if low.startswith("decimal"):
        return low.replace(" ", "") if "(" in low else "decimal(10,0)"
    if low.startswith("array<") and low.endswith(">"):
        return {"type": "array", "elementType": hive_to_spark(t[6:-1]), "containsNull": True}
    if low.startswith("map<") and low.endswith(">"):
        k, v = _split_top(t[4:-1], ",")
        return {"type": "map", "keyType": hive_to_spark(k), "valueType": hive_to_spark(v), "valueContainsNull": True}
    if low.startswith("struct<") and low.endswith(">"):
        fields = []
        for raw in _split_list(t[7:-1]):
            name, ftype = _split_top(raw, ":")
            fields.append({"name": name.strip("`"), "type": hive_to_spark(ftype), "nullable": True, "metadata": {}})
        return {"type": "struct", "fields": fields}
    raise UnsupportedTypeError(f"Unsupported Hive type: {type_str!r}")


def spark_to_hive(spark_type) -> str:
    if isinstance(spark_type, dict):
        kind = spark_type["type"]
        if kind == "array":
            return f"array<{spark_to_hive(spark_type['elementType'])}>"
        if kind == "map":
            return f"map<{spark_to_hive(spark_type['keyType'])},{spark_to_hive(spark_type['valueType'])}>"
        if kind == "struct":
            return "struct<" + ",".join(f"{f['name']}:{spark_to_hive(f['type'])}" for f in spark_type["fields"]) + ">"
        if kind == "udt":
            return spark_to_hive(spark_type["sqlType"])
        raise UnsupportedTypeError(f"Unsupported Spark complex type: {kind}")
    low = str(spark_type).lower()
    if low in _SPARK_TO_HIVE:
        return _SPARK_TO_HIVE[low]
    if low.startswith("decimal"):
        return low.replace(" ", "")
    if low.startswith(("varchar(", "char(")):
        return low
    raise UnsupportedTypeError(f"Unsupported Spark type for Glue: {spark_type!r}")


def glue_columns_to_spark_schema_json(columns, partition_keys=()) -> str:
    import json
    fields = [{"name": c["Name"], "type": hive_to_spark(c["Type"]), "nullable": True,
               "metadata": ({"comment": c["Comment"]} if c.get("Comment") else {})}
              for c in list(columns) + list(partition_keys or [])]
    return json.dumps({"type": "struct", "fields": fields}, separators=(",", ":"))
