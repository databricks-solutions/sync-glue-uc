"""Databricks job entry point: makes the repo's packages importable and runs databricks_uc_to_glue_sync.main.main()."""
import os, sys
here = os.path.dirname(os.path.abspath(globals().get("__file__") or sys.argv[0]))
root = os.path.dirname(here)
sys.path[:0] = [os.path.join(root, "src", "common"), os.path.join(root, "src", "uc-glue/databricks_uc_to_glue_sync")]
from databricks_uc_to_glue_sync.main import main  # noqa: E402
main()
