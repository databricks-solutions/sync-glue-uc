"""Run sql/ddl.sql against the warehouse with ${ops} replaced by inputs.json ops_schema."""
import os, re, sys
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "run"))
from lib import sql, INP
text = open(os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "sql", "ddl.sql")).read()
text = "\n".join(l for l in text.splitlines() if not l.strip().startswith("--")).replace("${ops}", INP["ops_schema"])
for stmt in (s.strip() for s in text.split(";")):
    if stmt:
        sql(stmt); print("OK:", re.sub(r"\s+", " ", stmt)[:90])
