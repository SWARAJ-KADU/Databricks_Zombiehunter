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

   The installer calls `scripts/bootstrap_namespace.py` before bundle validation/deployment. It executes `CREATE CATALOG IF NOT EXISTS` and `CREATE SCHEMA IF NOT EXISTS` on the selected SQL warehouse via the authenticated Databricks SQL Statement Execution API, waits for each statement to succeed, and checks both dedicated schemas with `SHOW TABLES`. It does not use the direct `databricks catalogs create` or `databricks schemas create` commands. Existing schemas are accepted only for dedicated fresh evaluation when no tables/views are visible to the installing identity, which must have full visibility. The installing identity needs `CREATE CATALOG` on the metastore if the catalog is absent, and `USE CATALOG` / `CREATE SCHEMA` if schemas are absent, plus permissions to create the required tables, views and pipelines. Catalog creation requires suitable managed storage in the destination environment. If creation is restricted, ask the organizer to provision the namespace or supply an authorized existing catalog and two distinct empty schemas using `BUNDLE_VAR_catalog`, `BUNDLE_VAR_schema` and `BUNDLE_VAR_demo_schema`. The DAB itself remains variable-driven as required by the playbook. Never use an existing business schema. Jobs, pipelines, Genie, dashboards and the app are workspace resources, not objects inside a UC schema.

   The installer automatically selects the first valid SQL warehouse ID returned by `databricks warehouses list -o json`, even if multiple warehouses exist. No manual warehouse input is required. An explicit `BUNDLE_VAR_warehouse_id` always takes precedence. If no warehouse is listed, the installer stops with an error. The selected warehouse must be authorized for evaluation, compatible with Genie and Apps, and the evaluator needs `CAN USE`. If necessary, override the selected ID with an approved warehouse. Discovery uses Python, not jq. If the default app name is taken, set `BUNDLE_VAR_app_name` to an unused lowercase/hyphenated name. Do not set other policy overrides or supply a pre-existing local dev variable override file for a fresh installation. The installer generates its own override file after the namespace checks.
3. From the extracted project root run:
   ```bash
   bash installer.sh
   ```
   No warehouse ID or namespace input is required when using the defaults. The script checks CLI/Python, authentication and warehouse, executes the SQL bootstrap helper to create missing namespaces and verify that the two target schemas are empty, enforces synthetic/inbox mode and default policy variables, persists the resolved bundle variables in `.databricks/bundle/dev/variable-overrides.json`, generates `app/app.yaml` with the App runtime environment, renders the Genie namespace, validates the bundle, deploys and runs core monitoring, creates disposable demo assets, deploys remaining resources, executes both runtime validation jobs, starts the owner app and checks its running state. It stops at the first failed stage. It does not grant broad permissions, run real pause/rollback operations, or destroy resources. Namespace creation is not rolled back on failure.
4. When the script completes, open Genie **ZombieHunter**, the optimization dashboard and the app as the installing user. Verify the expected results below. App RUNNING status does not establish that user authorization and SQL access work; test the app interactively. Follow `DEMO_RUNBOOK.md` only for explicitly approved, isolated real-action demonstrations.

### Persistent configuration

The installer generates two local configuration files using the destination workspace values before bundle validation and deployment:

| File | Purpose |
|---|---|
| `.databricks/bundle/dev/variable-overrides.json` | Stores `catalog`, `schema`, `demo_schema`, `warehouse_id`, `source_mode`, `notification_mode` and `app_name` for later CLI commands targeting `dev`. |
| `app/app.yaml` | Supplies `CATALOG`, `SCHEMA`, `DATABRICKS_WAREHOUSE_ID` (via `valueFrom: warehouse`) and `EVIDENCE_LAG_HOURS` to the deployed Streamlit App. |

The shell exports are temporary. Bundle commands in a later terminal can reuse the override file as long as the same project directory is on persistent storage. Authenticate to the same destination workspace with the same identity/profile and use the same target. CLI `--var` arguments and `BUNDLE_VAR_*` environment variables take precedence over the file; avoid conflicting overrides. The App receives its own environment from the generated `app/app.yaml`, not from the installer shell. `resources/app.yml` must retain the named `warehouse` resource and its `CAN_USE` permission, with `id: ${var.warehouse_id}`; do not duplicate the environment configuration in its `config.env` block.

Do not submit the generated `.databricks/` directory, warehouse IDs, credentials or a workspace-specific generated `app/app.yaml`. Keep the original portable App YAML template in the source ZIP. The generated configuration belongs only to the destination installation.

### Manual installation and recovery (equivalent commands)

If Bash is unavailable, or an installation stops, use these commands from the same extracted directory with the same profile and variables. The installer intentionally rejects non-empty schemas on a fresh run; after a partial install, inspect the failed stage and existing bundle state and resume manually. Do not blindly rerun the installer, delete schemas, or change the bundle variables to recover. Only resume against the verified, dedicated schemas for this deployment. If the persistent override file already exists, reuse it and the generated App YAML; do not rediscover a different warehouse or overwrite the saved values. The override file is not a credential store; authentication must still be available. If a fresh deployment is needed, use an independent workspace or a separately isolated bundle deployment; do not repoint an existing deployment at new schemas without reviewing its state.

1. Use a Databricks CLI supporting direct deployment, selective deploy, Genie, dashboard and app UC resources (see `databricks.yml`). Authenticate to the destination workspace. Create or reuse the catalog and the two **empty, different** dedicated schemas; the installing identity needs permission to create tables, views and pipelines and to use the selected SQL warehouse. Use the default synthetic mode. Do not deploy into your earlier project's schemas; changed table contracts need fresh schemas. The app requires user authorization with the SQL scope and resource grants.
2. For a fresh manual installation, set the same namespace defaults and automatically resolve the first listed warehouse unless an explicit ID is already set. Ensure the selected warehouse is authorized for evaluation. Run the SQL bootstrap helper, which creates missing objects and checks that both dedicated schemas are empty before deploying. For recovery, reuse the exact original profile and variables and skip completed stages. Generate the persistent configuration and App YAML before rendering Genie and validating:
   ```bash
   export BUNDLE_VAR_catalog="${BUNDLE_VAR_catalog:-hackathon}"
   export BUNDLE_VAR_schema="${BUNDLE_VAR_schema:-zombiehunter}"
   export BUNDLE_VAR_demo_schema="${BUNDLE_VAR_demo_schema:-zombiehunter_demo}"
   export BUNDLE_VAR_source_mode=synthetic
   export BUNDLE_VAR_notification_mode=inbox
   export BUNDLE_VAR_app_name="${BUNDLE_VAR_app_name:-zombiehunter-review}"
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
   # Create missing namespaces via SQL, and verify they are empty.
   python scripts/bootstrap_namespace.py || exit 1
   # Save bundle variables and generate the App runtime configuration.
   python - <<'PY' || exit 1
   import json, os
   from pathlib import Path

   keys = ("catalog", "schema", "demo_schema", "warehouse_id",
           "source_mode", "notification_mode", "app_name")
   values = {key: os.environ["BUNDLE_VAR_" + key] for key in keys}
   path = Path(".databricks/bundle/dev/variable-overrides.json")
   path.parent.mkdir(parents=True, exist_ok=True)
   # Do not silently replace a previous deployment's configuration.
   if path.exists() and json.loads(path.read_text(encoding="utf-8")) != values:
       raise SystemExit("Existing bundle overrides differ; verify original deployment values.")
   path.write_text(json.dumps(values, indent=2) + "\n", encoding="utf-8")

   app_config = {
       "command": ["streamlit", "run", "app.py"],
       "env": [
           {"name": "CATALOG", "value": values["catalog"]},
           {"name": "SCHEMA", "value": values["schema"]},
           {"name": "DATABRICKS_WAREHOUSE_ID", "valueFrom": "warehouse"},
           {"name": "EVIDENCE_LAG_HOURS", "value": "48"},
       ],
   }
   # JSON is valid YAML; use JSON serialization to safely quote values.
   Path("app/app.yaml").write_text(json.dumps(app_config, indent=2) + "\n", encoding="utf-8")
   PY
   python scripts/render_genie.py || exit 1
   databricks bundle validate -t dev || exit 1
   ```
   Use `python3` if your system exposes Python under that name. If the SQL Statement Execution API is unavailable but SQL Editor works, an authorized evaluator can manually execute the following statements (substitute the configured names if overridden), then confirm both dedicated schemas contain no tables/views before manually continuing with the configuration-generation block, Genie rendering and bundle validation. Do not skip the check or use an existing business schema.
   ```sql
   CREATE CATALOG IF NOT EXISTS hackathon;
   CREATE SCHEMA IF NOT EXISTS hackathon.zombiehunter;
   CREATE SCHEMA IF NOT EXISTS hackathon.zombiehunter_demo;
   SHOW TABLES IN hackathon.zombiehunter;
   SHOW TABLES IN hackathon.zombiehunter_demo;
   ```
   SQL creation uses the same Unity Catalog privileges as other creation mechanisms. It can help when a direct CLI create operation fails due to API or default-storage behavior, but cannot bypass missing permissions or storage requirements. If SQL also fails, ask the organizer to provision the namespace or supply an authorized alternative.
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
6. On Windows PowerShell, use the following equivalent configuration before running the same deployment commands above. `databricks auth login --host "<workspace-url>" --profile "<profile-name>"` authenticates a named profile; set `DATABRICKS_CONFIG_PROFILE` or pass `--profile` consistently. Verify with `databricks current-user me`. For a fresh installation only, initialize the variables below; the generated override file persists them for later bundle commands. For recovery, reuse the exact original values and skip completed stages.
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
   if (-not $env:BUNDLE_VAR_app_name) { $env:BUNDLE_VAR_app_name = "zombiehunter-review" }
   # Create missing namespaces via SQL, and verify they are empty.
   python scripts/bootstrap_namespace.py
   if ($LASTEXITCODE -ne 0) { throw "Namespace bootstrap failed." }
   # Save the bundle variables and generate App configuration.
   @'
   import json, os
   from pathlib import Path

   keys = ("catalog", "schema", "demo_schema", "warehouse_id",
           "source_mode", "notification_mode", "app_name")
   values = {key: os.environ["BUNDLE_VAR_" + key] for key in keys}
   path = Path(".databricks/bundle/dev/variable-overrides.json")
   path.parent.mkdir(parents=True, exist_ok=True)
   # Do not silently replace a previous deployment's configuration.
   if path.exists() and json.loads(path.read_text(encoding="utf-8")) != values:
       raise SystemExit("Existing bundle overrides differ; verify original deployment values.")
   path.write_text(json.dumps(values, indent=2) + "\n", encoding="utf-8")

   app_config = {
       "command": ["streamlit", "run", "app.py"],
       "env": [
           {"name": "CATALOG", "value": values["catalog"]},
           {"name": "SCHEMA", "value": values["schema"]},
           {"name": "DATABRICKS_WAREHOUSE_ID", "valueFrom": "warehouse"},
           {"name": "EVIDENCE_LAG_HOURS", "value": "48"},
       ],
   }
   # JSON is valid YAML; use JSON serialization to safely quote values.
   Path("app/app.yaml").write_text(json.dumps(app_config, indent=2) + "\n", encoding="utf-8")
   '@ | python -
   if ($LASTEXITCODE -ne 0) { throw "Configuration generation failed." }
   python scripts/render_genie.py
   if ($LASTEXITCODE -ne 0) { throw "Genie rendering failed." }
   databricks bundle validate -t dev
   if ($LASTEXITCODE -ne 0) { throw "Bundle validation failed." }
   ```
7. Optional local preflight (Python 3.10+):
   ```bash
   python -m pip install -r requirements-dev.txt
   python -m unittest discover -s tests -v
   ```
   These checks do not need workspace credentials and do not replace `databricks bundle validate` or the runtime jobs.
8. Review `VALIDATION.sql`, `DEMO_RUNBOOK.md`, `CHANGELOG.md` and `TEST_RESULTS.txt`. Do not start the three pipelines concurrently, especially in Free Edition. Keep the app running for judging (Free Edition may stop it after 24 hours).

### Redeploy only the App after installation

After updating the App code or its runtime configuration, reopen an authenticated terminal in the same project directory. Confirm the saved `.databricks/bundle/dev/variable-overrides.json` exists, the generated `app/app.yaml` contains the intended catalog and schema, and the `warehouse` App resource is attached. Verify `databricks current-user me` is the original deployment identity and that the CLI points to the original workspace. Do not rerun the fresh installer or the SQL bootstrap against populated schemas.

```bash
databricks bundle validate -t dev
databricks bundle deploy -t dev --select apps.review_app
databricks bundle run -t dev review_app
```

The persisted bundle values eliminate the need to export the catalog, schema and warehouse ID again, provided the same configuration and authentication are available. Check the App logs and verify the owner inbox, dependency explorer and action history interactively. Redeploying only the App does not regenerate the synthetic data. If `KeyError: 'CATALOG'` appears, verify the deployed source contains the generated `app/app.yaml` and that the App has been redeployed from that source. If warehouse resolution fails, verify the named warehouse resource and its grants; do not substitute an unrelated warehouse.

For an already deployed older version without the generated files, recover the original bundle values (including the warehouse ID and App name) from the existing deployment or workspace configuration, export those exact values, and run only the configuration-generation block from the manual instructions. Then redeploy only the App as above. Do not repeat the namespace bootstrap, refresh or demo preparation simply to repair App configuration.

## Data
The default setup notebook generates synthetic system-table metadata, lineage, job/pipeline runs, query history and historical billing prices. It includes a shared source, an active chain, an unused running chain, a dormant job, a deleted job, new/protected/unknown assets, cycles, a shared job with one active output, a missing price and a signed billing correction. The synthetic timestamps are relative to execution so 60/90-day policies work immediately. It never reads the real system tables or sends fictional records to an external endpoint. Separately, `demo_prepare` generates actual Delta tables and views, runs disposable notebook jobs and a triggered pipeline with materialized views and a streaming table. Its outputs are small and use fictional sales data. The demo schema marker prevents use of unrelated schemas. The unused business dashboard is deployed but should not be opened during the active-only test. Real assets created today cannot have 90-day historical inactivity; the test modes are intentionally separate.

## Demo and expected results
1. Run `refresh` and `validate_scenarios` in synthetic mode with default thresholds and billing window. Expect the active job/shared source protected, one running unused five-asset chain, a dormant job candidate, a protected table, an uncertain external consumer requiring review, cycles flagged, and a shared job with active output protected. Signed billing corrections and historical pricing give $52 job + $30 pipeline + $2.50 storage = $84.50 known conditional monthly savings on the main chain. Missing prices remain null. This is fixture arithmetic, not actual charges.
2. Ask Genie: “Why is the shared source protected?”, “Which jobs run but have unused outputs?”, “What are known monthly savings by currency?” and “Which owner requests are pending?” Expect explanations consistent with Gold and `review_status_view`. Never add chain totals to per-asset totals. Unknown costs are not zero.
3. Open the optimization AI/BI dashboard: recommendations, health, dead chains, savings by currency and current review state. Open the app as the installing user, approve one synthetic recommendation and reject another. Re-run refresh; the same recommendation should not create duplicate review requests. Run `simulate_approved` and inspect app history. Approved synthetic requests become `SIMULATED`; rejected requests remain unchanged. No real asset is modified.
4. Open only the **Demo - active sales** business dashboard to create real query evidence. `validate_demo_assets` verifies actual relation types, job/pipeline/dashboard resources. The active/unused/shared scenarios are illustrative until real lineage appears and coverage is verified. The other demo dashboard is intentionally unused; opening it changes its activity evidence.
5. Follow `DEMO_RUNBOOK.md` for the explicitly approved real pause/rollback cycle on the isolated `demo_pause` job. This is an independent sandbox action, not a claim of historical zombie detection. Never execute general Gold recommendations automatically.

## Known limits
- SQL namespace bootstrap requires an accessible SQL Statement Execution API, a working warehouse, destination privileges and managed storage. It waits for each statement and stops on failure. Existing non-empty target schemas are rejected; no data is removed. Warehouse discovery selects the first listed valid ID, not necessarily the cheapest or most suitable warehouse. Listing/getting a warehouse does not prove all runtime grants; use an explicit authorized warehouse ID if necessary. No warehouse is created automatically.
- The generated bundle override file persists only while the project directory is retained; it does not persist shell exports or authenticate future CLI sessions. The App runtime configuration must be generated before deploying the App. These persistence and App configuration changes require a fresh integration test in the destination workspace.
- The installer is a convenience wrapper around the documented CLI stages; its syntax and mocked command flow have been checked locally, but it has not been run against a real Databricks workspace. The working predecessor was deployed in the author’s Databricks workspace: core refresh, synthetic assertions, demo preparation and app startup succeeded in supplied logs. See `TEST_RESULTS.txt` for evidence levels. This cleaned archive has been checked locally, not installed in an independent workspace. Run both validation jobs in the destination workspace. CLI/API availability, quotas, SDK versions and app OBO access remain environment-dependent.
- Live system-table access depends on edition, permissions and region. Use the isolated optional target described in `LIVE_MODE.md` with a new monitoring schema and `source_mode=live`; the graph requires explicit fresh verified coverage in `evidence_coverage`, and storage estimation requires verified `storage_metrics`. The code does not certify coverage from event timestamps. Missing evidence fails closed. Real sample assets are not a way to fabricate historical runs, pricing, or coverage. See `LIVE_MODE.md`.
- The owner inbox is functional code, not a native email service. Optional webhook delivery sends real live recommendations to a configured, trusted HTTPS routing service which must route to the owner and honor the idempotency key. Free Edition outbound access may block it. Synthetic records never leave the workspace. A 2xx response means gateway acceptance, not confirmed email delivery. Ambiguous attempts are held for reconciliation, not blindly retried.
- Ownership is re-resolved using UC or same-workspace job/pipeline ACLs. Observed dashboards/notebooks/Genie remain graph consumers, not actionable lifecycle candidates. No broad owner impersonation; group/SP assignment needs human delegation. Complete current configured orchestration/API discovery is beyond this version.
- Only the isolated disposable scheduled job can be paused/resumed using the demo executor; it checks the deployment marker, expected notebook and schema, verified current owner, fresh explicit approval, no active run and unchanged schedule. There is no general production action executor, DROP, table archive, pipeline disable, or automated rollback of deleted data. Production changes require a separately validated policy and fresh dependency/side-effect checks. Pause/rollback API and audit updates are not transactional; ambiguous state is flagged and requires operator reconciliation.
- Review/notification tasks are sequential within the refresh job. Run demo/action/simulation jobs separately from refresh while testing; Delta/API operations cannot guarantee distributed exactly-once semantics. Request fingerprints deduplicate the same material recommendation; decision snapshots are retained even when newer observations arrive. Review Gold and current status separately. Do not treat previous review as authorization for a real action.
- This is the source/DAB package, not the submission slide deck. The official Cognizant template must be used for the separately submitted deck. See the Hackathon Playbook for the 4–8 slide requirement.
