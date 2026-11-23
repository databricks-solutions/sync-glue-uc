"""Databricks job entry point: makes the repo's packages importable and runs uc_glue_partition_tracker.main.main()."""
import os, sys
here = os.path.dirname(os.path.abspath(globals().get("__file__") or sys.argv[0]))
root = os.path.dirname(here)
sys.path[:0] = [os.path.join(root, "src", "common"), os.path.join(root, "src", "uc-glue/uc_glue_partition_tracker")]
from uc_glue_partition_tracker.main import main  # noqa: E402
main()
