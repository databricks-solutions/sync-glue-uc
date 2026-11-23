#!/bin/zsh
# Remove everything the E2E run created, in reverse order. Safe to re-run.
#   e2e/teardown.sh [--yes]
set -uo pipefail
E2E=${0:A:h}; ROOT=${E2E:h}; OUT=$E2E/out; PY=$ROOT/.venv/bin/python
[[ ${1:-} == --yes ]] || { read -q "?Tear down the E2E environment described by e2e/inputs.json? [y/N] " || exit 1; echo; }
unset DATABRICKS_WORKSPACE_ID DATABRICKS_CONFIG_PROFILE
INP=$E2E/inputs.json
j() { python3 -I -c "import json,sys;print(json.load(open('$INP'))$1)"; }
export AWS_PROFILE=$(j "['aws_profile']") AWS_REGION=$(j "['aws_region']")

echo "== Databricks jobs (bundle)"
[[ -f $OUT/bundle.env ]] && (source $OUT/bundle.env && cd $ROOT && databricks bundle destroy -t prod --auto-approve 2>&1 | tail -2)

echo "== UC service credential"
[[ -f $OUT/svc_cred.json ]] && (cd $E2E/run && $PY -I -c "
import json, sys; sys.path.insert(0, '.'); from lib import api, OUT
n = json.load(open(OUT + '/svc_cred.json'))['name']
print(n, api('DELETE', f'/api/2.1/unity-catalog/credentials/{n}?force=true') or 'deleted')")

echo "== sync stack (terraform/)"
[[ -f $OUT/stack.json ]] && TAIL=3 $E2E/stage.sh destroy-stack

echo "== Glue test databases"
for db in $(python3 -I -c "
import json; d=json.load(open('$INP'))
print(' '.join(sorted(set(d.get('lakeformation_databases', []) + ['scratch_tmp', 'finance_bkp', 'archive_raw']))))"); do
  aws glue delete-database --name $db 2>/dev/null && echo "deleted $db"
done

echo "== phase 2 (catalogs, external location, cluster, warehouse)"
[[ -f $OUT/phase2.json ]] && TAIL=3 $E2E/stage.sh destroy-phase2

echo "== metastore grants for the test SP"
if [[ -f $OUT/phase1.json ]]; then
  SP=$(python3 -I -c "import json;print(json.load(open('$OUT/phase1.json'))['sp_client_id'])")
  MS=$(j "['metastore_id']")
  P=${E2E_ADMIN_PROFILE:-$(j "['name_prefix']")-e2e}
  databricks grants update metastore $MS -p $P --json "{\"changes\":[{\"principal\":\"$SP\",\"remove\":[\"CREATE_CATALOG\",\"CREATE_EXTERNAL_LOCATION\",\"CREATE_STORAGE_CREDENTIAL\",\"CREATE_SERVICE_CREDENTIAL\"]}]}" >/dev/null 2>&1 \
    && echo "revoked" || echo "revoke manually (profile $P): metastore grants for $SP"
fi

echo "== phase 1 (workspace, SP, IAM, buckets)"
[[ -f $OUT/phase1.json ]] && TAIL=3 $E2E/stage.sh destroy-phase1

echo "Done. Lake Formation grants to the test operator on the deleted databases are removed with the databases."
