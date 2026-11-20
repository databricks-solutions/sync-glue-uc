#!/bin/zsh
# Apply one E2E stage, capturing outputs to e2e/out/<stage>.json, then regenerate downstream inputs.
#   stage.sh phase1 | phase2 | stack | destroy-<phase1|phase2|stack>
set -euo pipefail
# never inherit a different workspace/profile from the caller's shell
unset DATABRICKS_WORKSPACE_ID DATABRICKS_CONFIG_PROFILE DATABRICKS_TOKEN DATABRICKS_HOST DATABRICKS_CLIENT_ID DATABRICKS_CLIENT_SECRET 2>/dev/null || true
E2E=${0:A:h}; ROOT=${E2E:h}; OUT=$E2E/out
st=$1; act=apply; [[ $st == destroy-* ]] && { act=destroy; st=${st#destroy-}; }
case $st in
  phase1) dir=$E2E/phase1 ;;
  phase2) dir=$E2E/phase2; source $OUT/phase2.env ;;
  stack)  dir=$ROOT/terraform; source $OUT/stack.env ;;
  *) echo "unknown stage $st"; exit 2 ;;
esac
python3 -I $E2E/configure.py >/dev/null
terraform -chdir=$dir init -input=false -upgrade >/dev/null
terraform -chdir=$dir $act -input=false -auto-approve -no-color 2>&1 | tail -n ${TAIL:-25}
if [[ $act == apply ]]; then
  terraform -chdir=$dir output -json | python3 -I -c 'import json,sys; d=json.load(sys.stdin); json.dump({k:(None if v.get("sensitive") else v["value"]) for k,v in d.items()}, open(sys.argv[1],"w"), indent=1)' $OUT/$st.json
  echo "outputs -> e2e/out/$st.json"
else
  rm -f $OUT/$st.json
fi
python3 -I $E2E/configure.py
