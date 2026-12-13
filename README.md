# zombiehunter_ldp_genie_apps

## Summary
ZombieHunter identifies unused Databricks data assets and workloads, traces protected and abandoned dependency chains, estimates conditional savings, and routes recommendations to verified owners for review. A separate disposable job demonstrates real, approval-gated schedule pause and rollback; other asset changes are intentionally review-only. All sample business data and historical metadata are fictional.

## Components used
| Component | Resource key | File in the DAB | How the solution uses it |
|---|---|---|---|
| Lakeflow Declarative Pipelines | pipelines | resources/pipeline.yml, resources/demo.yml | Bronze/Silver, Gold and a separate sample pipeline |
| Genie Agents | genie_spaces | resources/genie.yml | Explanations grounded in Gold and current review status |
| Databricks Apps | apps | resources/app.yml | Authenticated owner inbox, dependency explorer and action history |
| AI/BI dashboards | dashboards | resources/dashboard.yml | Optimization overview and two sample business dashboards |
| Lakeflow Jobs | jobs | resources/job.yml, resources/demo.yml | Sequential refresh, owner resolution, notifications, tests and guarded demo actions |

## Variables
| Name | Meaning | Example |
|---|---|---|
| catalog | UC catalog; created if missing | hackathon |
| schema | Dedicated empty monitoring schema; created if missing | zombiehunter |
| demo_schema | Separate dedicated empty schema for real sample assets; created if missing | zombiehunter_demo |
| warehouse_id | Existing SQL warehouse; first listed valid ID selected automatically unless overridden | auto-discovered |
| app_name | Unique lowercase/hyphenated app name | zombiehunter-review (configurable default) |
| source_mode | synthetic or live (fresh schema when changing) | synthetic |
| notification_mode | inbox or webhook | inbox |
| notification_secret_scope / notification_secret_key | Optional preconfigured secret containing HTTPS gateway URL; not the URL itself | unset |
| demo_rows | Rows in real sample source | 100 |
| demo_cron / demo_timezone | Schedule for disposable pause demo (initially paused) | weekly / UTC |
| job_inactivity_days / pipeline_inactivity_days / table_inactivity_days | Detection thresholds | 90 / 90 / 60 |
| new_asset_grace_days | Protect new/recently changed assets | 30 |
| evidence_lag_hours | Maximum verified evidence age and review age | 48 |
| max_graph_nodes / max_graph_edges | Fail-closed local graph bounds | 10000 / 50000 |
| billing_window_days / billing_lag_days | Historical list-cost window | 30 / 2 |
| internal_node_ids | Optional comma-separated canonical IDs of additional monitoring entities to exclude | empty |

All workspace-specific values come from bundle variables or the Databricks SDK/runtime. Fixture IDs, table names and detection labels are part of the test model, not workspace IDs. The Genie source ships with `__CATALOG__.__SCHEMA__` tokens, sorted by identifier. Run the provided renderer (or replace both tokens as the playbook specifies) before deployment. The renderer also supports re-rendering for a different namespace. No real email, token, host, or personal workspace path is bundled.

## Install steps

### Recommended: single-command installer (synthetic evaluation)

1. Extract `zombiehunter_ldp_genie_apps.zip` and enter its top-level project folder. Use Bash (Linux, macOS, WSL or Git Bash), Python 3.10+ and Databricks CLI >= 1.3.0. Authenticate to the **destination** workspace as a human user with access to serverless compute, Genie, dashboards, Apps and the chosen SQL warehouse. Use a compatible CLI supporting the direct deployment engine, selective deployment and app UC resources.
2. Reuse the evaluator's authenticated Databricks CLI session; do not use the developer's workspace or credentials. If authentication is missing, authenticate to the destination workspace using `databricks auth login --host "<workspace-url>" --profile "<profile-name>"` and set `DATABRICKS_CONFIG_PROFILE` to that profile. Verify the identity with `databricks current-user me`. The installer uses these namespace defaults:
   - Catalog: `hackathon`
   - Monitoring schema: `hackathon.zombiehunter` (synthetic metadata, Bronze/Silver/Gold, graph results and review/audit tables)
   - Disposable demo schema: `hackathon.zombiehunter_demo` (real sample tables and pipeline outputs; required for action isolation)

   The installer creates missing catalog/schema objects automatically and reuses existing ones only for dedicated fresh evaluation with empty target schemas. The installing identity needs `CREATE CATALOG` on the metastore if the catalog is absent, and `USE CATALOG` / `CREATE SCHEMA` if schemas are absent, plus permissions to create the required tables, views and pipelines. Catalog creation requires suitable managed storage in the destination environment. If creation is restricted, ask the organizer to provision the namespace or supply an authorized existing catalog and two distinct empty schemas using `BUNDLE_VAR_catalog`, `BUNDLE_VAR_schema` and `BUNDLE_VAR_demo_schema`. The DAB itself remains variable-driven as required by the playbook. Never use an existing business schema. Jobs, pipelines, Genie, dashboards and the app are workspace resources, not objects inside a UC schema.

   The installer automatically selects the first valid SQL warehouse ID returned by `databricks warehouses list -o json`, even if multiple warehouses exist. No manual warehouse input is required. An explicit `BUNDLE_VAR_warehouse_id` always takes precedence. If no warehouse is listed, the installer stops with an error. The selected warehouse must be authorized for evaluation, compatible with Genie and Apps, and the evaluator needs `CAN USE`. If necessary, override the selected ID with an approved warehouse. Discovery uses Python, not jq. If the default app name is taken, set `BUNDLE_VAR_app_name` to an unused lowercase/hyphenated name. Do not set other policy overrides or a local dev variable override file for the default evaluation.
3. From the extracted project root run:
   ```bash
   bash installer.sh
   ```
   No warehouse ID or namespace input is required when using the defaults. The script checks CLI/Python, authentication and warehouse, creates missing namespaces, verifies that the two target schemas are empty, enforces synthetic/inbox mode and default policy variables, renders the Genie namespace, validates the bundle, deploys and runs core monitoring, creates disposable demo assets, deploys remaining resources, executes both runtime validation jobs, starts the owner app and checks its running state. It stops at the first failed stage. It does not grant broad permissions, run real pause/rollback operations, or destroy resources. Namespace creation is not rolled back on failure.
4. When the script completes, open Genie **ZombieHunter**, the optimization dashboard and the app as the installing user. Verify the expected results below. App RUNNING status does not establish that user authorization and SQL access work; test the app interactively. Follow `DEMO_RUNBOOK.md` only for explicitly approved, isolated real-action demonstrations.

### Manual installation and recovery (equivalent commands)

If Bash is unavailable, or an installation stops, use these commands from the same extracted directory with the same profile and variables. The installer intentionally rejects non-empty schemas on a fresh run; after a partial install, inspect the failed stage and existing bundle state and resume manually. Do not blindly rerun the installer, delete schemas, or change the bundle variables to recover. Only resume against the verified, dedicated schemas for this deployment. If a fresh deployment is needed, use an independent workspace or a separately isolated bundle deployment; do not repoint an existing deployment at new schemas without reviewing its state.

1. Use a Databricks CLI supporting direct deployment, selective deploy, Genie, dashboard and app UC resources (see `databricks.yml`). Authenticate to the destination workspace. Create or reuse the catalog and the two **empty, different** dedicated schemas; the installing identity needs permission to create tables, views and pipelines and to use the selected SQL warehouse. Use the default synthetic mode. Do not deploy into your earlier project's schemas; changed table contracts need fresh schemas. The app requires user authorization with the SQL scope and resource grants.
2. For a fresh manual installation, set the same namespace defaults and automatically resolve the first listed warehouse unless an explicit ID is already set. Ensure the selected warehouse is authorized for evaluation. Run create commands only for missing objects; verify both schemas are empty before deploying. For recovery, reuse the exact original profile and variables and skip completed stages. Then render Genie and validate:
   ```bash
   export BUNDLE_VAR_catalog=hackathon
   export BUNDLE_VAR_schema=zombiehunter
   export BUNDLE_VAR_demo_schema=zombiehunter_demo
   # Automatically discover an existing warehouse unless explicitly configured.
   if [ -z "${BUNDLE_VAR_warehouse_id:-}" ]; then
       BUNDLE_VAR_warehouse_id=$(databricks warehouses list -o json | python -c 'import json,sys; x=json.load(sys.stdin); x=x.get("warehouses",[]) if isinstance(x,dict) else x; print(next((w["id"].strip() for w in (x or []) if isinstance(w,dict) and isinstance(w.get("id"),str) and w["id"].strip()),""))')
   fi
   # Stop if discovery failed or returned no warehouse.
   if [ -z "${BUNDLE_VAR_warehouse_id:-}" ]; then
       echo "No SQL warehouse found; configure an authorized warehouse." >&2
       exit 1
   fi
   export BUNDLE_VAR_warehouse_id
   databricks warehouses get "$BUNDLE_VAR_warehouse_id" || exit 1
   # Only create objects that do not already exist:
   databricks catalogs create "$BUNDLE_VAR_catalog"
   databricks schemas create "$BUNDLE_VAR_schema" "$BUNDLE_VAR_catalog"
   databricks schemas create "$BUNDLE_VAR_demo_schema" "$BUNDLE_VAR_catalog"
   python scripts/render_genie.py
   databricks bundle validate -t dev
   ```
   Use `python3` if your system exposes Python under that name.
3. Deploy and run core monitoring first. Staging is necessary because Genie and the app refer to tables created at runtime.
   ```bash
   databricks bundle deploy -t dev --select jobs.refresh --select pipelines.bronze_silver --select pipelines.gold
   databricks bundle run -t dev refresh
   ```
   Verify synthetic results before proceeding (optional early check):
   ```bash
   databricks bundle deploy -t dev --select jobs.validate_scenarios
   databricks bundle run -t dev validate_scenarios
   ```
   The refresh job runs setup -> Bronze/Silver pipeline -> graph notebook -> Gold pipeline -> owner review requests -> review status view -> notifications. The two triggered pipelines are sequential.
4. Deploy and run real demo assets (optional for first core check, required for the real-asset demo). This job references its dependent jobs and pipeline; it does not create or publish dashboards yet.
   ```bash
   databricks bundle deploy -t dev --select jobs.demo_prepare --select jobs.demo_active --select jobs.demo_unused --select jobs.demo_shared --select jobs.demo_pause --select pipelines.demo_pipeline
   databricks bundle run -t dev demo_prepare
   ```
5. Deploy all resources now that the source datasets exist. Run validation jobs and start the app.
   ```bash
   databricks bundle deploy -t dev
   databricks bundle run -t dev validate_scenarios
   databricks bundle run -t dev validate_demo_assets
   databricks bundle run -t dev review_app
   # Check the app status in Apps or with: databricks apps get "<app-name>"
   ```
   Open Genie **ZombieHunter**, the optimization dashboard, and the owner app. Share/publish the dashboards only to appropriate users; use viewer credentials, not embedded shared credentials, for sensitive data. The app uses its own service principal for the review queue and audit log, with a verified on-behalf-of-user SQL identity to restrict review actions to the assigned owner. For evidence exploration the viewer needs `USE CATALOG`, `USE SCHEMA`, `SELECT` on the necessary Gold/Silver data and warehouse `CAN USE`. App resource grants are defined in the DAB; if the workspace does not grant them automatically, an authorized installer must grant the app principal `USE CATALOG`, `USE SCHEMA`, `SELECT, MODIFY` on `review_requests`, `SELECT` on `action_history` and warehouse `CAN USE`. Do **not** grant review users direct `MODIFY` on control tables. Group and service-principal owners require a delegated human workflow; unresolved owners are not notified. Do not use a shared service principal as the synthetic demo user unless you configure a matching human-review workflow.
6. On Windows PowerShell, use the following equivalent configuration before running the same deployment commands above. `databricks auth login --host "<workspace-url>" --profile "<profile-name>"` authenticates a named profile; set `DATABRICKS_CONFIG_PROFILE` or pass `--profile` consistently. Verify with `databricks current-user me`. Keep variables in the same terminal or set them again in each new terminal.
   ```powershell
   $env:DATABRICKS_CONFIG_PROFILE = Read-Host "Authenticated CLI profile"
   $env:BUNDLE_VAR_catalog = "hackathon"
   $env:BUNDLE_VAR_schema = "zombiehunter"
   $env:BUNDLE_VAR_demo_schema = "zombiehunter_demo"
   if (-not $env:BUNDLE_VAR_warehouse_id) {
       $warehouseJson = databricks warehouses list -o json
       if ($LASTEXITCODE -ne 0) { throw "Warehouse discovery failed." }
       $warehouses = $warehouseJson | ConvertFrom-Json
       if ($warehouses.PSObject.Properties.Name -contains 'warehouses') {
           $warehouses = $warehouses.warehouses
       }
       $warehouse = $warehouses | Where-Object { $_.id } | Select-Object -First 1
       if (-not $warehouse) { throw "No SQL warehouse found." }
       $env:BUNDLE_VAR_warehouse_id = $warehouse.id
   }
   databricks warehouses get $env:BUNDLE_VAR_warehouse_id
   if ($LASTEXITCODE -ne 0) { throw "Selected warehouse cannot be accessed." }
   $env:BUNDLE_VAR_source_mode = "synthetic"
   $env:BUNDLE_VAR_notification_mode = "inbox"
   # Create the catalog and schemas only if they do not already exist:
   databricks catalogs create $env:BUNDLE_VAR_catalog
   databricks schemas create $env:BUNDLE_VAR_schema $env:BUNDLE_VAR_catalog
   databricks schemas create $env:BUNDLE_VAR_demo_schema $env:BUNDLE_VAR_catalog
   python scripts/render_genie.py
   databricks bundle validate -t dev
   ```
7. Optional local preflight (Python 3.10+):
   ```bash
   python -m pip install -r requirements-dev.txt
   python -m unittest discover -s tests -v
   ```
   These checks do not need workspace credentials and do not replace `databricks bundle validate` or the runtime jobs.
8. Review `VALIDATION.sql`, `DEMO_RUNBOOK.md`, `CHANGELOG.md` and `TEST_RESULTS.txt`. Do not start the three pipelines concurrently, especially in Free Edition. Keep the app running for judging (Free Edition may stop it after 24 hours).

## Data
The default setup notebook generates synthetic system-table metadata, lineage, job/pipeline runs, query history and historical billing prices. It includes a shared source, an active chain, an unused running chain, a dormant job, a deleted job, new/protected/unknown assets, cycles, a shared job with one active output, a missing price and a signed billing correction. The synthetic timestamps are relative to execution so 60/90-day policies work immediately. It never reads the real system tables or sends fictional records to an external endpoint. Separately, `demo_prepare` generates actual Delta tables and views, runs disposable notebook jobs and a triggered pipeline with materialized views and a streaming table. Its outputs are small and use fictional sales data. The demo schema marker prevents use of unrelated schemas. The unused business dashboard is deployed but should not be opened during the active-only test. Real assets created today cannot have 90-day historical inactivity; the test modes are intentionally separate.

## Demo and expected results
1. Run `refresh` and `validate_scenarios` in synthetic mode with default thresholds and billing window. Expect the active job/shared source protected, one running unused five-asset chain, a dormant job candidate, a protected table, an uncertain external consumer requiring review, cycles flagged, and a shared job with active output protected. Signed billing corrections and historical pricing give $52 job + $30 pipeline + $2.50 storage = $84.50 known conditional monthly savings on the main chain. Missing prices remain null. This is fixture arithmetic, not actual charges.
2. Ask Genie: “Why is the shared source protected?”, “Which jobs run but have unused outputs?”, “What are known monthly savings by currency?” and “Which owner requests are pending?” Expect explanations consistent with Gold and `review_status_view`. Never add chain totals to per-asset totals. Unknown costs are not zero.
3. Open the optimization AI/BI dashboard: recommendations, health, dead chains, savings by currency and current review state. Open the app as the installing user, approve one synthetic recommendation and reject another. Re-run refresh; the same recommendation should not create duplicate review requests. Run `simulate_approved` and inspect app history. Approved synthetic requests become `SIMULATED`; rejected requests remain unchanged. No real asset is modified.
4. Open only the **Demo - active sales** business dashboard to create real query evidence. `validate_demo_assets` verifies actual relation types, job/pipeline/dashboard resources. The active/unused/shared scenarios are illustrative until real lineage appears and coverage is verified. The other demo dashboard is intentionally unused; opening it changes its activity evidence.
5. Follow `DEMO_RUNBOOK.md` for the explicitly approved real pause/rollback cycle on the isolated `demo_pause` job. This is an independent sandbox action, not a claim of historical zombie detection. Never execute general Gold recommendations automatically.

## Known limits
- Namespace creation requires destination privileges and managed storage. Existing non-empty target schemas are rejected; no data is removed. Warehouse discovery selects the first listed valid ID, not necessarily the cheapest or most suitable warehouse. Listing/getting a warehouse does not prove all runtime grants; use an explicit authorized warehouse ID if necessary. No warehouse is created automatically.
- The installer is a convenience wrapper around the documented CLI stages; its syntax and mocked command flow have been checked locally, but it has not been run against a real Databricks workspace. The working predecessor was deployed in the author’s Databricks workspace: core refresh, synthetic assertions, demo preparation and app startup succeeded in supplied logs. See `TEST_RESULTS.txt` for evidence levels. This cleaned archive has been checked locally, not installed in an independent workspace. Run both validation jobs in the destination workspace. CLI/API availability, quotas, SDK versions and app OBO access remain environment-dependent.
- Live system-table access depends on edition, permissions and region. Use the isolated optional target described in `LIVE_MODE.md` with a new monitoring schema and `source_mode=live`; the graph requires explicit fresh verified coverage in `evidence_coverage`, and storage estimation requires verified `storage_metrics`. The code does not certify coverage from event timestamps. Missing evidence fails closed. Real sample assets are not a way to fabricate historical runs, pricing, or coverage. See `LIVE_MODE.md`.
- The owner inbox is functional code, not a native email service. Optional webhook delivery sends real live recommendations to a configured, trusted HTTPS routing service which must route to the owner and honor the idempotency key. Free Edition outbound access may block it. Synthetic records never leave the workspace. A 2xx response means gateway acceptance, not confirmed email delivery. Ambiguous attempts are held for reconciliation, not blindly retried.
- Ownership is re-resolved using UC or same-workspace job/pipeline ACLs. Observed dashboards/notebooks/Genie remain graph consumers, not actionable lifecycle candidates. No broad owner impersonation; group/SP assignment needs human delegation. Complete current configured orchestration/API discovery is beyond this version.
- Only the isolated disposable scheduled job can be paused/resumed using the demo executor; it checks the deployment marker, expected notebook and schema, verified current owner, fresh explicit approval, no active run and unchanged schedule. There is no general production action executor, DROP, table archive, pipeline disable, or automated rollback of deleted data. Production changes require a separately validated policy and fresh dependency/side-effect checks. Pause/rollback API and audit updates are not transactional; ambiguous state is flagged and requires operator reconciliation.
- Review/notification tasks are sequential within the refresh job. Run demo/action/simulation jobs separately from refresh while testing; Delta/API operations cannot guarantee distributed exactly-once semantics. Request fingerprints deduplicate the same material recommendation; decision snapshots are retained even when newer observations arrive. Review Gold and current status separately. Do not treat previous review as authorization for a real action.
- This is the source/DAB package, not the submission slide deck. The official Cognizant template must be used for the separately submitted deck. See the Hackathon Playbook for the 4–8 slide requirement.
