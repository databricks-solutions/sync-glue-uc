"""Databricks job entry point: makes the repo's packages importable and runs glue_unity_catalog_initial_sync.main.main()."""
import os, sys
here = os.path.dirname(os.path.abspath(globals().get("__file__") or sys.argv[0]))
root = os.path.dirname(here)
sys.path[:0] = [os.path.join(root, "src", "common"), os.path.join(root, "src", "glue-uc/glue_unity_catalog_initial_sync")]
from glue_unity_catalog_initial_sync.main import main  # noqa: E402
main()
