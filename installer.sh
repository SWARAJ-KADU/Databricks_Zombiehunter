# No interactive input is required, even if several warehouses exist.
if [[ -z ${BUNDLE_VAR_warehouse_id:-} ]]; then
    warehouses=$(db warehouses list --output json)
    BUNDLE_VAR_warehouse_id=$(printf '%s' "$warehouses" | "$PY" -c '
import json, sys
x = json.load(sys.stdin)
if isinstance(x, dict): x = x.get("warehouses", [])
if x is None: x = []
if not isinstance(x, list): sys.exit(2)
print(next((w["id"].strip() for w in x if isinstance(w, dict) and isinstance(w.get("id"), str) and w["id"].strip()), ""))
') || fail 'Unable to parse SQL warehouse list. Set BUNDLE_VAR_warehouse_id explicitly.'
fi
[[ -n ${BUNDLE_VAR_warehouse_id:-} ]] || fail 'No SQL warehouse found. Provide an existing authorized warehouse via BUNDLE_VAR_warehouse_id or ask the organizer to provision one.'
export BUNDLE_VAR_warehouse_id
db warehouses get "$BUNDLE_VAR_warehouse_id" >/dev/null || fail 'Selected warehouse cannot be accessed. Set BUNDLE_VAR_warehouse_id to an authorized warehouse.'
printf 'Selected SQL warehouse ID: %s\n' "$BUNDLE_VAR_warehouse_id"

step 'Create or reuse evaluation catalog and schemas'
if db catalogs get "$BUNDLE_VAR_catalog" >/dev/null 2>&1; then
    printf 'Using existing catalog: %s\n' "$BUNDLE_VAR_catalog"
else
    db catalogs create "$BUNDLE_VAR_catalog" >/dev/null || fail "Cannot create catalog $BUNDLE_VAR_catalog. Verify CREATE CATALOG permission and managed storage; see README.md."
fi
for schema in "$BUNDLE_VAR_schema" "$BUNDLE_VAR_demo_schema"; do
    if db schemas get "$BUNDLE_VAR_catalog.$schema" >/dev/null 2>&1; then
        printf 'Using existing schema: %s.%s\n' "$BUNDLE_VAR_catalog" "$schema"
    else
        db schemas create "$schema" "$BUNDLE_VAR_catalog" >/dev/null || fail "Cannot create schema $BUNDLE_VAR_catalog.$schema. Verify USE CATALOG and CREATE SCHEMA permissions."
    fi
done

step 'Verify dedicated empty schemas'
for schema in "$BUNDLE_VAR_schema" "$BUNDLE_VAR_demo_schema"; do
    db schemas get "$BUNDLE_VAR_catalog.$schema" >/dev/null || fail "Cannot access $BUNDLE_VAR_catalog.$schema; verify permissions."
    # CLI lists tables/views visible to the caller. Installer must own these
    # dedicated schemas (or have full visibility); this is not a security proof.
    db tables list "$BUNDLE_VAR_catalog" "$schema" --output json | "$PY" -c '
import json, sys
x = json.load(sys.stdin)
if isinstance(x, dict):
    if "tables" not in x and x: sys.exit(2)
    x = x.get("tables")
if x is not None and not isinstance(x, list): sys.exit(2)
sys.exit(1 if x else 0)
' || fail "Schema $BUNDLE_VAR_catalog.$schema is not empty or its contents cannot be verified. Use fresh dedicated schemas; for partial-install recovery see README.md."
done

step 'Render Genie and validate bundle'
"$PY" scripts/render_genie.py
db bundle validate -t dev

step 'Deploy and run core monitoring'
db bundle deploy -t dev --select jobs.refresh --select pipelines.bronze_silver --select pipelines.gold
db bundle run -t dev refresh

step 'Deploy and run isolated demo assets'
db bundle deploy -t dev --select jobs.demo_prepare --select jobs.demo_active --select jobs.demo_unused --select jobs.demo_shared --select jobs.demo_pause --select pipelines.demo_pipeline
db bundle run -t dev demo_prepare

step 'Deploy all resources'
db bundle deploy -t dev

step 'Run runtime validation jobs'
db bundle run -t dev validate_scenarios
db bundle run -t dev validate_demo_assets

step 'Start owner review application'
db bundle run -t dev review_app

step 'Check application readiness'
# bundle run initiates startup; it does not guarantee the app is ready.
# Resolve the deployed app name from the CLI's bundle summary if available;
# resource ID is the app name. Fall back to the explicitly configured name.
app_name=$BUNDLE_VAR_app_name
if summary=$(db bundle summary -t dev --output json 2>/dev/null); then
    resolved=$(printf '%s' "$summary" | "$PY" -c 'import json,sys; a=json.load(sys.stdin).get("resources",{}).get("apps",{}).get("review_app",{}); print(a.get("id") or a.get("name") or "")')
    if [[ -n $resolved ]]; then app_name=$resolved; fi
fi
# Poll for at most ten minutes, without repeatedly running any compute jobs.
for ((attempt=1; attempt<=40; attempt++)); do
    app_json=$(db apps get "$app_name" --output json)
    state=$(printf '%s' "$app_json" | "$PY" -c 'import json,sys; print((json.load(sys.stdin).get("app_status") or {}).get("state", "UNKNOWN"))')
    printf 'App state: %s (check %s/40)\n' "$state" "$attempt"
    case "$state" in
        RUNNING)
            printf '%s' "$app_json" | "$PY" -c 'import json,sys; print("App URL:", json.load(sys.stdin).get("url", "See Apps workspace page"))'
            printf '\nMonitoring schema: %s.%s\nDemo schema: %s.%s\n' "$BUNDLE_VAR_catalog" "$BUNDLE_VAR_schema" "$BUNDLE_VAR_catalog" "$BUNDLE_VAR_demo_schema"
            printf '\nInstallation and automated runtime checks completed. Open Genie and the app as the installing user to verify answers, permissions and review functionality. See README.md and DEMO_RUNBOOK.md.\n'
            exit 0 ;;
        CRASHED|FAILED|ERROR|UNAVAILABLE) fail 'App startup failed. Inspect app logs and resource grants.' ;;
    esac
    if [[ $attempt -lt 40 ]]; then sleep 15; fi
done
fail 'App did not report RUNNING within the readiness polling window. Inspect app status/logs; both validation jobs have already completed.'
