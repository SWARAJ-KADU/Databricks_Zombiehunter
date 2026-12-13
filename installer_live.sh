#!/usr/bin/env bash
# Optional first live monitoring installation. Keep installer.sh for synthetic evaluation.
set -Eeuo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
stage=preflight
trap 'rc=$?; printf "\nLive installation stopped during %s (exit %s). No cleanup was performed. See LIVE_MODE.md.\n" "$stage" "$rc" >&2; exit "$rc"' ERR
fail() { printf 'ERROR [%s]: %s\n' "$stage" "$*" >&2; exit 1; }
step() { stage="$1"; printf '\n=== %s ===\n' "$stage"; }
db() { if [[ -n ${DATABRICKS_CONFIG_PROFILE:-} ]]; then databricks --profile "$DATABRICKS_CONFIG_PROFILE" "$@"; else databricks "$@"; fi; }

[[ $# -eq 0 ]] || fail 'Usage: bash installer_live.sh'
command -v databricks >/dev/null || fail 'Databricks CLI >= 1.3.0 is required.'
if command -v python3 >/dev/null; then PY=python3; elif command -v python >/dev/null; then PY=python; else fail 'Python 3.10+ is required.'; fi
"$PY" - "$(databricks --version)" <<'PY'
import re, sys
m = re.search(r'\bv?(\d+)\.(\d+)\.(\d+)', sys.argv[1])
if sys.version_info < (3, 10) or not m or tuple(map(int, m.groups())) < (1, 3, 0):
    sys.exit('Python >= 3.10 and Databricks CLI >= 1.3.0 required')
PY
[[ -f databricks.yml && -f scripts/bootstrap_namespace.py ]] || fail 'Place this script at the root of the SQL-bootstrap ZombieHunter project.'
[[ ! -f .databricks/bundle/live/variable-overrides.json ]] || fail 'Live configuration already exists. For an existing live deployment, use bundle run -t live refresh, not this fresh installer.'

# Keep live outputs separate. Use a dedicated, authorized namespace.
export BUNDLE_VAR_catalog="${BUNDLE_VAR_catalog:-hackathon}"
export BUNDLE_VAR_schema="${BUNDLE_VAR_schema:-zombiehunter_live}"
export BUNDLE_VAR_demo_schema="${BUNDLE_VAR_demo_schema:-zombiehunter_demo}"
export BUNDLE_VAR_source_mode=live
export BUNDLE_VAR_notification_mode=inbox
# No outbound notification or remediation in this installation.
export BUNDLE_VAR_notification_secret_scope='' BUNDLE_VAR_notification_secret_key=''
for value in "$BUNDLE_VAR_catalog" "$BUNDLE_VAR_schema" "$BUNDLE_VAR_demo_schema"; do
    [[ $value =~ ^[A-Za-z_][A-Za-z0-9_]*$ ]] || fail 'Use simple catalog/schema names.'
done
[[ ${BUNDLE_VAR_schema,,} != zombiehunter && ${BUNDLE_VAR_schema,,} != zombiehunter_demo && ${BUNDLE_VAR_schema,,} != ${BUNDLE_VAR_demo_schema,,} ]] || fail 'Use a dedicated live schema, not a synthetic or demo schema.'
# If a synthetic configuration is persisted in this copy, also protect its namespace.
"$PY" - <<'PY'
import json, os
from pathlib import Path
p = Path('.databricks/bundle/dev/variable-overrides.json')
if p.exists():
    d = json.loads(p.read_text())
    c, s = os.environ['BUNDLE_VAR_catalog'].lower(), os.environ['BUNDLE_VAR_schema'].lower()
    if str(d.get('catalog', '')).lower() == c and s in {str(d.get(k, '')).lower() for k in ('schema', 'demo_schema')}:
        sys.exit('Live namespace overlaps the saved synthetic/demo namespace.')
PY

step 'Verify workspace identity and discover warehouse'
db current-user me
if [[ -z ${BUNDLE_VAR_warehouse_id:-} ]]; then
    BUNDLE_VAR_warehouse_id=$(db warehouses list --output json | "$PY" -c '
import json,sys
x=json.load(sys.stdin)
if isinstance(x,dict): x=x.get("warehouses",[])
print(next((w["id"] for w in (x or []) if isinstance(w,dict) and w.get("id")),""))')
fi
[[ -n ${BUNDLE_VAR_warehouse_id:-} ]] || fail 'No SQL warehouse found.'
export BUNDLE_VAR_warehouse_id
db warehouses get "$BUNDLE_VAR_warehouse_id" >/dev/null
printf 'Warehouse: %s\n' "$BUNDLE_VAR_warehouse_id"

step 'Generate isolated live dashboard'
# Preserve the original dashboard, including its synthetic configuration.
# Recognizes physical tables/views in the supplied original and redesigned dashboards.
"$PY" - <<'PY'
import json, os, re
from pathlib import Path
p = Path('src/dashboards/zombiehunter.lvdash.json')
dest = p.with_name('zombiehunter_live.lvdash.json')
doc = json.loads(p.read_text(encoding='utf-8'))
c, s = (os.environ['BUNDLE_VAR_'+k] for k in ('catalog','schema'))
tables = {'optimization_recommendations_gold','asset_health_gold','dead_dependency_chains_gold','review_status_view'}
ident = r'(?:`[A-Za-z_][A-Za-z0-9_]*`|[A-Za-z_][A-Za-z0-9_]*)'
pattern = re.compile(r'(?i)(\b(?:FROM|JOIN)\s+)((?:'+ident+r'\s*\.\s*){0,2})('+ '|'.join('`?'+t+'`?' for t in sorted(tables))+r')(?![A-Za-z0-9_])')
for ds in doc['datasets']:
    ds['catalog'], ds['schema'] = c, s
    sql = ''.join(ds['queryLines'])
    sql, n = pattern.subn(lambda m: m[1]+f'`{c}`.`{s}`.`{m[3].strip(chr(96)).lower()}`', sql)
    if not n:
        raise SystemExit(f'Unrecognized dataset {ds["name"]}; inspect its SQL before live deployment.')
    ds['queryLines'] = sql.splitlines(keepends=True)
dest.write_text(json.dumps(doc, indent=2, ensure_ascii=False)+'\n', encoding='utf-8')
print(dest)
PY

step 'Validate live target and isolated dashboard configuration'
# Require the live target described in the companion YAML; never deploy dev here.
resolved=$(db bundle validate -t live --output json)
printf '%s' "$resolved" | "$PY" -c '
import json,os,sys
x=json.load(sys.stdin)
resources=x.get("resources",{})
d=resources.get("dashboards",{}).get("optimization",{})
if not str(d.get("file_path", "")).endswith("zombiehunter_live.lvdash.json"):
    sys.exit("Configure the live target dashboard file_path to zombiehunter_live.lvdash.json (see live_target.yml).")
for key in ("bronze_silver","gold"):
    p=resources.get("pipelines",{}).get(key,{})
    if p.get("catalog")!=os.environ["BUNDLE_VAR_catalog"] or p.get("schema")!=os.environ["BUNDLE_VAR_schema"] or p.get("configuration",{}).get("zombiehunter.source_mode")!="live":
        sys.exit("Resolved live pipeline configuration does not match requested namespace/mode: "+key)
print("Live target and pipeline namespace verified.")'

step 'Create catalog and dedicated live schema using SQL'
# Reuse the existing SQL API helper, but do not create/check the demo schema.
"$PY" - <<'PY'
import os
from scripts.bootstrap_namespace import execute_sql, verify_empty
c,s,w=(os.environ['BUNDLE_VAR_'+k] for k in ('catalog','schema','warehouse_id'))
ns=f'`{c}`.`{s}`'
execute_sql(f'CREATE CATALOG IF NOT EXISTS `{c}`',w)
execute_sql(f'CREATE SCHEMA IF NOT EXISTS {ns}',w)
verify_empty(ns,w)
PY

step 'Persist live bundle variables'
"$PY" - <<'PY'
import os,json
from pathlib import Path
p=Path('.databricks/bundle/live/variable-overrides.json')
p.parent.mkdir(parents=True,exist_ok=True)
# Persist all supplied bundle variables, including policy overrides.
values={k[len('BUNDLE_VAR_'):]:v for k,v in os.environ.items() if k.startswith('BUNDLE_VAR_')}
with p.open('x',encoding='utf-8') as f: json.dump(values,f,indent=2); f.write('\n')
PY

step 'Deploy live monitoring job and pipelines only'
db bundle deploy -t live --select jobs.refresh --select pipelines.bronze_silver --select pipelines.gold
step 'Run live monitoring'
db bundle run -t live refresh
step 'Deploy live dashboard only'
db bundle deploy -t live --select dashboards.optimization
printf '\nLive monitoring installed in %s.%s.\n' "$BUNDLE_VAR_catalog" "$BUNDLE_VAR_schema"
printf '%s\n' 'Open the live dashboard and verify outputs. Evidence coverage and storage metrics require administrator verification. No demo resources, Genie, App or action executor were deployed by this script.'
