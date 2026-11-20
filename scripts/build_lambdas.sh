#!/usr/bin/env bash
# Build Lambda deployment directories under build/ (terraform zips them).
# Each function gets its handler + the shared uc_glue_sync_common package + its pip dependencies,
# built for the Lambda runtime (manylinux, arm64). Powertools comes from the public AWS layer.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"; OUT="$ROOT/build"; PY="${LAMBDA_PYTHON:-3.13}"
PIP="${PIP:-python3 -m pip}"   # override, e.g. PIP="uv pip" or a venv's pip
rm -rf "$OUT"; mkdir -p "$OUT"
build() {  # name handler_relpath deps...
  local name=$1 handler=$2; shift 2
  local d="$OUT/$name"; mkdir -p "$d"
  cp "$ROOT/src/$handler" "$d/"
  cp -R "$ROOT/src/common/uc_glue_sync_common" "$d/"
  if [ $# -gt 0 ]; then
    $PIP install --quiet --target "$d" --platform manylinux2014_aarch64 --implementation cp \
      --python-version "$PY" --only-binary=:all: "$@"
  fi
  find "$d" -name '__pycache__' -prune -exec rm -rf {} +
  echo "built $name ($(du -sh "$d" | cut -f1))"
}
build handle-glue-catalog-change glue-uc/handle-glue-catalog-change/handle-glue-catalog-change.py "sqlglot>=25"
build glue-uc-execute-databricks-query glue-uc/glue-uc-execute-databricks-query/glue-uc-execute-databricks-query.py \
  "databricks-sdk>=0.40" "databricks-sql-connector>=4"
build uc-glue-columns uc-glue/uc-glue-columns/uc-glue-columns.py
