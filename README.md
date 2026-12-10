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
| catalog | Existing UC catalog | supplied by installer |
| schema | Dedicated empty monitoring schema | supplied by installer |
| demo_schema | Different dedicated empty schema for real sample assets | supplied by installer |
| warehouse_id | Existing SQL warehouse | supplied by installer |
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

### 0. Read before starting

This guide starts with a fresh copy of the ZIP and ends with a working synthetic demonstration. The optional live-mode and remediation instructions below are separate tests. Run each command block in order, one command at a time, and stop at the first error. Do not concatenate commands into a single line. The examples use a dedicated CLI profile named `zombiehunter`; this is a local profile label, not a credential or a workspace name.

**Prerequisites:** A Unity Catalog-enabled Databricks workspace, serverless Jobs and Lakeflow Declarative Pipelines, an existing SQL warehouse, access to Genie, AI/BI dashboards and Databricks Apps, and a human installer with permission to create and run the resources and assign the required grants. Use an authorized sandbox. A Free Edition workspace may have capacity limits. Use Python 3.10 or newer locally; Spark and Streamlit execute in Databricks, not on your laptop. The bundle requires Databricks CLI **1.3.0 or newer** (`engine: direct`), with selective deployment and support for all declared resource fields. Prefer the current stable CLI. Do not install the legacy `databricks-cli` Python package.

### 1. Install Databricks CLI and check Python

**Windows (PowerShell)**

```powershell
winget search databricks
winget install --id Databricks.DatabricksCLI --exact
```

The first command finds the package; the second installs the official CLI. Close and reopen PowerShell after installation so that PATH is refreshed. If an older WinGet installation exists, use `winget upgrade --id Databricks.DatabricksCLI --exact` instead.

```powershell
databricks version
python --version
```

These verify that the CLI and Python are available. If `python` is not found, install Python 3.10+ from [python.org](https://www.python.org/downloads/) and enable its PATH option, then reopen the terminal. The Windows `py -3` launcher may be used instead of `python` throughout this guide.

**Linux / macOS (Bash)**

```bash
curl -fsSL https://raw.githubusercontent.com/databricks/setup-cli/main/install.sh | sh
databricks version
python3 --version
```

The official installer downloads the CLI; follow your organization's software installation policy and inspect the script before executing it. Install Python 3.10+ using your OS package manager or python.org if necessary. On macOS with Homebrew, `brew tap databricks/tap` followed by `brew install databricks` is another installation option. On Bash use `python3` wherever this guide uses `python`.

Reference: [Official CLI installation instructions](https://docs.databricks.com/aws/en/dev-tools/cli/install).

### 2. Authenticate to your Databricks workspace

Copy the base URL from your authorized Databricks workspace in a browser (scheme and hostname only, no notebook/job path or query string). Do not copy a token. The following OAuth login opens your browser and stores authentication in a local CLI profile.

**PowerShell**

```powershell
$workspace = Read-Host "Enter Databricks workspace base URL"
databricks auth login --host "$workspace" --profile zombiehunter
$env:DATABRICKS_CONFIG_PROFILE = "zombiehunter"
```

**Bash**

```bash
read -r -p 'Databricks workspace base URL: ' workspace
databricks auth login --host "$workspace" --profile zombiehunter
export DATABRICKS_CONFIG_PROFILE=zombiehunter
```

**Both shells**

```text
databricks auth profiles
databricks current-user me --profile zombiehunter
```

`auth profiles` lists local profiles; `current-user me` verifies that the selected credentials work and identifies the installing user. Check that the hostname and identity match your intended workspace. Use that same human identity to open the synthetic owner inbox later. Do not include profile files, passwords, OAuth tokens or personal access tokens in the submission.

Reference: [CLI authentication](https://docs.databricks.com/aws/en/dev-tools/cli/authentication).

### 3. Discover the catalog and warehouse, and configure variables

Before entering the extracted bundle folder, run these discovery commands so an incomplete local bundle configuration cannot interfere:

```text
databricks catalogs list --profile zombiehunter
databricks warehouses list --profile zombiehunter
```

The first lists accessible Unity Catalog catalogs. Choose an existing writable catalog. The second lists SQL warehouses; record the ID (not the display name) of an existing warehouse you can use. You can also find the warehouse ID in the SQL Warehouses UI under its connection details. Reuse an existing warehouse rather than provisioning unnecessary compute.

Configure all four required variables and the two execution-mode variables. Choose new dedicated schema names, for example `zombiehunter` and `zombiehunter_demo`, that are different and not used by an unrelated deployment. Use simple identifiers matching `[A-Za-z_][A-Za-z0-9_]*` because the code validates namespaces. The app name is configurable and must be unique within the workspace; the default is `zombiehunter-review`.

**PowerShell**

```powershell
$env:BUNDLE_VAR_catalog = Read-Host "Existing catalog name"
$env:BUNDLE_VAR_schema = Read-Host "New monitoring schema name"
$env:BUNDLE_VAR_demo_schema = Read-Host "Different new demo schema name"
$env:BUNDLE_VAR_warehouse_id = Read-Host "Existing SQL warehouse ID"
$env:BUNDLE_VAR_source_mode = "synthetic"
$env:BUNDLE_VAR_notification_mode = "inbox"
$env:BUNDLE_VAR_app_name = "zombiehunter-review"
Get-ChildItem Env:BUNDLE_VAR_*
```

**Bash**

```bash
read -r -p 'Existing catalog name: ' BUNDLE_VAR_catalog
read -r -p 'New monitoring schema name: ' BUNDLE_VAR_schema
read -r -p 'Different new demo schema name: ' BUNDLE_VAR_demo_schema
read -r -p 'Existing SQL warehouse ID: ' BUNDLE_VAR_warehouse_id
export BUNDLE_VAR_catalog BUNDLE_VAR_schema BUNDLE_VAR_demo_schema BUNDLE_VAR_warehouse_id
export BUNDLE_VAR_source_mode=synthetic BUNDLE_VAR_notification_mode=inbox
export BUNDLE_VAR_app_name=zombiehunter-review
env | grep '^BUNDLE_VAR_'
```

The `BUNDLE_VAR_` prefix tells the CLI which bundle variable to override. `synthetic` selects fictional historical metadata; `inbox` means owner-specific in-app notifications only. The app name must be changed here if the default is already taken by an unrelated app. Inspect the output and ensure no required value is blank. Environment variables are local to the current terminal; repeat these assignments in any new terminal. Do not set optional notification secrets for this demo.

### 4. Create the two dedicated schemas

Only create schemas that do not exist. If resuming the same deployment, verify that both schemas belong to this installation; do not reuse a schema from a different bundle or earlier version with incompatible table contracts. The demo marker intentionally rejects unrelated pre-existing objects.

**PowerShell**

```powershell
databricks schemas list "$env:BUNDLE_VAR_catalog" --profile zombiehunter
databricks schemas create "$env:BUNDLE_VAR_schema" "$env:BUNDLE_VAR_catalog" --profile zombiehunter
databricks schemas create "$env:BUNDLE_VAR_demo_schema" "$env:BUNDLE_VAR_catalog" --profile zombiehunter
databricks schemas list "$env:BUNDLE_VAR_catalog" --profile zombiehunter
databricks warehouses get "$env:BUNDLE_VAR_warehouse_id" --profile zombiehunter
```

**Bash**

```bash
databricks schemas list "$BUNDLE_VAR_catalog" --profile zombiehunter
databricks schemas create "$BUNDLE_VAR_schema" "$BUNDLE_VAR_catalog" --profile zombiehunter
databricks schemas create "$BUNDLE_VAR_demo_schema" "$BUNDLE_VAR_catalog" --profile zombiehunter
databricks schemas list "$BUNDLE_VAR_catalog" --profile zombiehunter
databricks warehouses get "$BUNDLE_VAR_warehouse_id" --profile zombiehunter
```

The first list checks for existing schemas, the two create commands provision the separate destinations, the second list verifies creation, and `warehouses get` checks that the chosen warehouse exists. The warehouse need not be running for this metadata call. The monitoring schema holds the mock inputs, Bronze/Silver/Gold outputs and persistent control tables; the demo schema holds real disposable business objects. The installer needs `USE CATALOG`, `CREATE SCHEMA` (if creating schemas), `USE SCHEMA`, object-creation permissions and warehouse `CAN USE`, together with the appropriate workspace permissions for jobs, pipelines, dashboards, Genie and Apps.

### 5. Extract the ZIP and enter the bundle root

**PowerShell** (run from the directory containing the ZIP; change the path if your download is elsewhere):

```powershell
Expand-Archive -Path .\zombiehunter_ldp_genie_apps.zip -DestinationPath .\zh_install
Set-Location .\zh_install\zombiehunter_ldp_genie_apps
Get-ChildItem
```

**Bash**

```bash
unzip zombiehunter_ldp_genie_apps.zip -d zh_install
cd zh_install/zombiehunter_ldp_genie_apps
ls
```

You should see `databricks.yml`, `resources/`, `src/`, `app/`, `scripts/`, `tests/` and this README. All following bundle commands run from this directory. Do not extract over a different or existing deployment's working copy.

### 6. Optional local preflight

```text
python -m pip install -r requirements-dev.txt
python -m unittest discover -s tests -v
```

The first command installs local test dependencies (prefer a virtual environment); the second runs the graph, pricing, bundle, review and portability tests. The submission baseline is 39 passing tests. No workspace credentials are needed. These tests are not a substitute for CLI validation or execution in Databricks. Use `python3` on Bash if necessary. The clean archive is not independently installed in another workspace.

### 7. Render Genie and validate the DAB

```text
python scripts/render_genie.py
databricks bundle validate -t dev --profile zombiehunter
```

The renderer replaces the portable catalog/schema tokens in `src/genie/zombiehunter.geniespace.json` with your configured namespace and sorts its table identifiers. It also works if rerun for a different namespace. The five printed identifiers must use the monitoring schema, not the demo schema. `bundle validate` resolves configuration, paths and resource references for target `dev`; check for errors and confirm the workspace path ends with `/dev`. It does not execute Spark code or prove that every server-side API operation will succeed.

### 8. Deploy and execute the core engine

```text
databricks bundle deploy -t dev --select jobs.refresh --profile zombiehunter
```

Uploads the source files and creates the refresh job plus its two dependent pipelines (`bronze_silver` and `gold`). Selective deployment is essential on first installation: Genie, dashboards and App resources reference data that the pipelines must create first.

```text
databricks bundle run -t dev refresh --profile zombiehunter
```

Starts the refresh orchestration job and reports its run URL and terminal status. In the Jobs & Pipelines UI verify all seven tasks: `setup` (mock inputs and control tables), `bronze_silver` (ingestion and normalization), `graph_analysis` (bounded graph analysis), `gold` (health and cost outputs), `review_requests` (owner assignment), `publish_reviews` (review status view), and `notify` (inbox notification workflow). A successful run ends with `TERMINATED SUCCESS`. Check the monitoring schema in Catalog Explorer. Do not run competing pipelines or refresh/action jobs simultaneously.

### 9. Validate the synthetic detection scenarios

```text
databricks bundle deploy -t dev --select jobs.validate_scenarios --profile zombiehunter
databricks bundle run -t dev validate_scenarios --profile zombiehunter
```

The first command creates the validation job. The second executes assertions against the actual Gold and control tables with the default detection thresholds and billing window. Inspect the notebook output for `PASS: synthetic detection, chain membership, pricing, and owner inbox assertions`. It checks classifications, a five-member chain, $84.50 known conditional monthly savings, missing prices and unique owner requests. Stop if an assertion fails.

### 10. Deploy and execute real disposable demo assets

```text
databricks bundle deploy -t dev --select jobs.demo_prepare --profile zombiehunter
databricks bundle run -t dev demo_prepare --profile zombiehunter
```

The first deploys the preparation job, four referenced demo workload jobs and the demo pipeline. The second creates fictional sales data and actual Databricks objects, runs the active, unused, shared and pause-demo workloads sequentially, then executes the triggered demo pipeline. It creates eight business tables plus the marker, three views, two materialized views and one streaming table. The dormant job is deployed later and is intentionally not run. In Catalog Explorer, confirm these objects appear in the dedicated demo schema. Do not open the unused business outputs to generate activity accidentally.

### 11. Deploy all remaining resources

```text
databricks bundle deploy -t dev --profile zombiehunter
```

Now that the source tables exist, deploy the full bundle. This creates or updates the Genie Space, three AI/BI dashboards, App resource, remaining jobs and validation resources. Check the output for failures. If only one resource fails, correct its error and selectively redeploy it; do not delete successful resources. For example, after correcting a Genie export issue, use `databricks bundle deploy -t dev --select genie_spaces.zombiehunter --profile zombiehunter`.

```text
databricks bundle summary -t dev --profile zombiehunter
```

Lists deployed bundle resources and their links. This verifies that you are operating in the intended target and workspace.

### 12. Deploy and start the App source code

```text
databricks bundle run -t dev review_app --profile zombiehunter
```

Starts the app compute when necessary and deploys the Streamlit source code. The CLI prints an application URL after successful deployment. Open it as the same authenticated human user. The initial provisioning may take time; repeated `App is starting...` messages alone do not imply a code error.

**PowerShell status check (in a second terminal if needed)**

```powershell
$app = databricks apps get "$env:BUNDLE_VAR_app_name" --profile zombiehunter -o json | ConvertFrom-Json
$app.compute_status
$app.app_status
$app.active_deployment
$app.url
```

**Bash status check**

```bash
databricks apps get "$BUNDLE_VAR_app_name" --profile zombiehunter -o json
```

The API reports compute and application states separately. Expect active compute and a running app after deployment. Use the configured app name (default `zombiehunter-review`) if the second terminal lacks the variable. Check App Overview, Deployments and Logs in the workspace UI for failures. `databricks apps logs` may also be used; run `databricks apps logs --help` for syntax supported by your CLI.

**Authorization:** The App verifies the viewer using the forwarded on-behalf-of-user SQL token. Its service principal reads/writes the review queue and reads audit history. The DAB declares the SQL warehouse `CAN USE`, review table `MODIFY` and audit table `SELECT` resources. If grants are not provisioned automatically, an authorized installer must grant the app service principal `USE CATALOG`, `USE SCHEMA`, `SELECT, MODIFY` on `review_requests`, `SELECT` on `action_history` and warehouse `CAN USE`. Enable user authorization with SQL scope; viewers need warehouse `CAN USE`, `USE CATALOG`, `USE SCHEMA`, and `SELECT` on the required Gold/Silver evidence tables for Dependency explorer. Never grant ordinary reviewers direct `MODIFY` on the control tables. Synthetic requests are assigned to the installing/running human identity; group and service-principal owners in live mode require a verified human delegation workflow.

### 13. Final runtime validation

```text
databricks bundle run -t dev validate_scenarios --profile zombiehunter
databricks bundle run -t dev validate_demo_assets --profile zombiehunter
```

The first reruns synthetic assertions; the second validates actual relation types, the deployment marker, five workload job configurations, the demo pipeline and both sample dashboard objects. It deliberately does not read unused business outputs or assert 90-day historical inactivity. Inspect the validation notebook output and confirm both jobs terminate successfully. Open `VALIDATION.sql` in a Databricks SQL editor; bind named parameters `catalog` and `schema` to your monitoring namespace and execute statements individually. The SQL checks canonical IDs, graph endpoints, pricing, chain totals, duplicate requests and audit state.

At this point the basic synthetic installation is complete. Continue to **Demo and expected results** for UI, approval, simulation and controlled remediation testing. Live mode is optional and must be isolated. Keep the App running for evaluation subject to workspace limits; do not run competing pipelines concurrently.

Reference: [Bundle commands and selective deployment](https://docs.databricks.com/aws/en/dev-tools/cli/bundle-commands).

## Data
The default setup notebook generates synthetic system-table metadata, lineage, job/pipeline runs, query history and historical billing prices. It includes a shared source, an active chain, an unused running chain, a dormant job, a deleted job, new/protected/unknown assets, cycles, a shared job with one active output, a missing price and a signed billing correction. The synthetic timestamps are relative to execution so 60/90-day policies work immediately. It never reads the real system tables or sends fictional records to an external endpoint. Separately, `demo_prepare` generates actual Delta tables and views, runs disposable notebook jobs and a triggered pipeline with materialized views and a streaming table. Its outputs are small and use fictional sales data. The demo schema marker prevents use of unrelated schemas. The unused business dashboard is deployed but should not be opened during the active-only test. Real assets created today cannot have 90-day historical inactivity; the test modes are intentionally separate.

## Demo and expected results
1. Run `refresh` and `validate_scenarios` in synthetic mode with default thresholds and billing window. Expect the active job/shared source protected, one running unused five-asset chain, a dormant job candidate, a protected table, an uncertain external consumer requiring review, cycles flagged, and a shared job with active output protected. Signed billing corrections and historical pricing give $52 job + $30 pipeline + $2.50 storage = $84.50 known conditional monthly savings on the main chain. Missing prices remain null. This is fixture arithmetic, not actual charges.
2. Ask Genie: “Why is the shared source protected?”, “Which jobs run but have unused outputs?”, “What are known monthly savings by currency?” and “Which owner requests are pending?” Expect explanations consistent with Gold and `review_status_view`. Never add chain totals to per-asset totals. Unknown costs are not zero.
3. Open the optimization AI/BI dashboard: recommendations, health, dead chains, savings by currency and current review state. Open the app as the installing user, approve one synthetic recommendation and reject another. Re-run refresh; the same recommendation should not create duplicate review requests. Run `simulate_approved` and inspect app history. Approved synthetic requests become `SIMULATED`; rejected requests remain unchanged. No real asset is modified.
4. Open only the **Demo - active sales** business dashboard to create real query evidence. `validate_demo_assets` verifies actual relation types, job/pipeline/dashboard resources. The active/unused/shared scenarios are illustrative until real lineage appears and coverage is verified. The other demo dashboard is intentionally unused; opening it changes its activity evidence.
5. Follow `DEMO_RUNBOOK.md` for the explicitly approved real pause/rollback cycle on the isolated `demo_pause` job. This is an independent sandbox action, not a claim of historical zombie detection. Never execute general Gold recommendations automatically.

### 14. Test the dashboard and Genie

Open **ZombieHunter - recommendations** from the workspace Dashboards list; development deployments may prefix names with the installer and target. Refresh using the configured warehouse. Verify health, recommendations, chain members, costs by currency and current review status. Use viewer credentials when publishing/sharing sensitive results and share only with authorized users.

Open the **ZombieHunter** Genie Space and ask, one question at a time:

- Which running jobs have unused outputs and why?
- Why is the shared source protected?
- What is the known monthly savings for each dead chain, by currency?
- Which recommendations have unknown prices?
- Which owner reviews are pending, approved or rejected?

Verify answers against Gold tables. For the main five-member synthetic chain, the known conditional savings are $84.50/month ($1,014/year); this is not actual spend or realized savings. Do not add chain totals to asset-level totals. Open and refresh **Demo - active sales** to generate genuine business query activity. Do not open **Demo - unused legacy**, and do not run `demo_dormant`.

### 15. Test the owner inbox and simulate approved actions

In the App, open **My inbox**. Select `running_unused_job` (`JOB:1001:502`), choose `APPROVED`, enter a note confirming simulation and click **Save decision**. Select the synthetic `isolated_view` request, choose `REJECTED` and save. In **Dependency explorer**, select the running unused job and inspect its immediate edges. The App shows direct dependencies, not a full recursive graph. In **My action history**, verify decisions.

```text
databricks bundle run -t dev simulate_approved --profile zombiehunter
```

Processes only current approved synthetic requests; records a deterministic simulation audit event and marks eligible requests `SIMULATED`. Rejected requests stay `NOT_EXECUTED`. No real asset is modified. Run it a second time to test idempotency, then refresh to test persistence:

```text
databricks bundle run -t dev simulate_approved --profile zombiehunter
databricks bundle run -t dev refresh --profile zombiehunter
```

The repeated simulation should not duplicate the same audit event. Refresh should retain decisions for the same material evidence. In a SQL editor, set named parameters `catalog` and `schema` to the monitoring namespace, then run:

```sql
USE CATALOG IDENTIFIER(:catalog);
USE SCHEMA IDENTIFIER(:schema);

SELECT asset_name, recommended_action, decision, reviewer, action_status
FROM review_requests
WHERE is_current AND decision IN ('APPROVED', 'REJECTED');

SELECT asset_id, operation, status, actor, recorded_at, detail
FROM action_history ORDER BY recorded_at DESC;

SELECT action_id, COUNT(*) AS duplicate_count
FROM action_history GROUP BY action_id HAVING COUNT(*) > 1;
```

The first query verifies decision state, the second shows the audit trail, and the third should return zero rows. See `VALIDATION.sql` for further checks. Restrict direct control-table queries to authorized administrators.

### 16. Optional: real pause and rollback of the disposable job

**Never use this procedure on a production job.** It is a separate explicit action demonstration, not an automatic real-world zombie recommendation. Verify the job is this bundle's `demo_pause` job, it writes only `pause_demo_output`, has no real downstream consumers or active runs, and you are its verified owner. In Jobs & Pipelines, open its schedule and manually unpause it. It is initially `PAUSED` to avoid costs. The default cron is `0 0 9 ? * MON` (Monday 09:00 UTC); check your actual configured schedule. Do not redeploy or run refresh concurrently during the cycle.

```text
databricks bundle run -t dev --profile zombiehunter --params "operation=request_pause,confirm_demo_isolation=true" demo_action
```

Creates a `DEMO_PAUSE` review request and captures the exact before/after schedule. It does not yet change the job. Open the App, approve this actual demo job request (not the synthetic ID), and save the decision.

```text
databricks bundle run -t dev --profile zombiehunter --params "operation=pause,confirm_demo_isolation=true" demo_action
```

Executes the guarded schedule change after verifying the marker, ownership, approval freshness, notebook path, active runs and unchanged schedule. Confirm `PAUSE verified for the disposable demo job only.` and inspect the Jobs UI for `PAUSED`. If the result is ambiguous, reconcile job settings and audit history manually; do not blindly retry.

```text
databricks bundle run -t dev --profile zombiehunter --params "operation=request_rollback,confirm_demo_isolation=true" demo_action
```

Creates a new `DEMO_ROLLBACK` request to restore the recorded original schedule. Approve that distinct request in the App before execution.

```text
databricks bundle run -t dev --profile zombiehunter --params "operation=rollback,confirm_demo_isolation=true" demo_action
```

Restores the original schedule only if current state matches the verified paused state. Inspect the actual schedule for restored cron, timezone and `UNPAUSED` status. In the monitoring namespace, inspect `action_history`:

```sql
SELECT asset_id, operation, status, actor, previous_configuration,
       new_configuration, recorded_at, detail
FROM action_history WHERE operation IN ('PAUSE', 'ROLLBACK')
ORDER BY recorded_at;
```

Expect `REQUESTED`, `STARTED`, `SUCCEEDED` for each operation. After verifying rollback, manually pause the disposable schedule again. This executor supports one pause/rollback demonstration per deployed demo job. Use a fresh authorized deployment for another cycle. For more detail see `DEMO_RUNBOOK.md`.

## Optional live monitoring and notification integration

The submission starts in synthetic mode. Live monitoring is an optional, read-only-from-source workflow writing to a **new monitoring schema**. Never overwrite the synthetic schema. Do not deploy a live action executor. Only proceed in an authorized environment because the visible system-table scope may extend beyond the current workspace.

### 17. Check real system-table access

In a Databricks Python notebook on serverless compute, run this read-only check:

```python
system_tables = [
    'system.information_schema.tables',
    'system.information_schema.table_tags',
    'system.access.table_lineage',
    'system.query.history',
    'system.lakeflow.jobs',
    'system.lakeflow.job_run_timeline',
    'system.lakeflow.pipelines',
    'system.lakeflow.pipeline_update_timeline',
    'system.billing.usage',
    'system.billing.list_prices',
]
results = []
for name in system_tables:
    try:
        rows = spark.table(name).limit(1).collect()
        results.append((name, 'AVAILABLE' if rows else 'AVAILABLE_BUT_EMPTY', ''))
    except Exception as exc:
        results.append((name, 'UNAVAILABLE', str(exc)[:500]))
display(spark.createDataFrame(results, ['system_table', 'status', 'error']))
```

This verifies read access and whether at least one record exists. It does not establish complete historical coverage. Resolve unavailable sources before attempting live refresh. Do not fabricate system records or coverage.

### 18. Configure and run an isolated live target

In a working copy of `databricks.yml`, append the following sibling under `targets`, retaining the original `dev` target:

```yaml
  live:
    mode: development
    workspace:
      sync_mode: overwrite
    variables:
      source_mode: live
      notification_mode: inbox
    resources:
      dashboards:
        optimization:
          display_name: ZombieHunter - Live Monitoring
```

In a new terminal, reconfigure the profile, catalog, existing demo schema and warehouse as in Step 3. For the monitoring schema choose a new name different from both existing schemas (for example `zombiehunter_live`). Use these additional assignments, **not** the synthetic values from Step 3:

**PowerShell**

```powershell
$env:BUNDLE_VAR_schema = Read-Host "New live monitoring schema"
$env:BUNDLE_VAR_source_mode = "live"
$env:BUNDLE_VAR_notification_mode = "inbox"
databricks schemas create "$env:BUNDLE_VAR_schema" "$env:BUNDLE_VAR_catalog" --profile zombiehunter
Get-ChildItem Env:BUNDLE_VAR_*
```

**Bash**

```bash
read -r -p 'New live monitoring schema: ' BUNDLE_VAR_schema
export BUNDLE_VAR_schema BUNDLE_VAR_source_mode=live BUNDLE_VAR_notification_mode=inbox
databricks schemas create "$BUNDLE_VAR_schema" "$BUNDLE_VAR_catalog" --profile zombiehunter
env | grep '^BUNDLE_VAR_'
```

Create the live schema only if it does not already exist. Verify all variables; environment variables override target defaults. Do not re-render Genie with live parameters. Run:

```text
databricks bundle validate -t live --profile zombiehunter
databricks bundle deploy -t live --select jobs.refresh --profile zombiehunter
databricks bundle run -t live refresh --profile zombiehunter
databricks bundle deploy -t live --select dashboards.optimization --profile zombiehunter
```

Validation checks the separate `/live` deployment path; selective deployment creates only the core engine; refresh ingests actual system evidence; the last command creates a separate monitoring dashboard. Open it and verify its datasets reference the live schema. Do not deploy the entire live bundle, run demo actions in live, or overwrite the synthetic App/Genie. Run pipelines sequentially.

Use `VALIDATION.sql` with the live catalog/schema and inspect `asset_health_gold`, `silver_dependency_edges`, `silver_workload_cost`, `asset_cost_impact_gold` and `evidence_coverage`. Check that `source_mode` is `live`. `UNKNOWN` and `REVIEW_REQUIRED` are expected where verified evidence is insufficient; newly created fixtures cannot demonstrate historical 60/90-day inactivity. `evidence_coverage` and `storage_metrics` start empty. Only an authorized administrator can certify genuine source coverage and supply verified storage pricing as specified in `LIVE_MODE.md`. Never fill those tables just to force a positive demo. Known costs are not guaranteed savings.

### 19. Optional outbound notifications (not required for installation)

The default App inbox is fully self-contained. This package does **not** send native email or Teams messages and does not include an external gateway. Only eligible current live-mode requests can be sent by the optional HTTPS relay; synthetic and disposable demo-action requests remain inbox-only.

If your organization already provides an approved, authenticated HTTPS notification gateway, store the endpoint securely in a Databricks secret and configure the existing secret scope and key. The gateway must accept the documented request JSON and `Idempotency-Key`, resolve approved recipients and return a 2xx response when accepted. See `LIVE_MODE.md` for the contract and reconciliation behavior. Never store a secret URL or token in this README or bundle configuration. For the authorized live terminal only, the optional variable settings are:

**PowerShell**

```powershell
$env:BUNDLE_VAR_notification_secret_scope = Read-Host "Existing approved secret scope"
$env:BUNDLE_VAR_notification_secret_key = Read-Host "Existing gateway secret key name"
$env:BUNDLE_VAR_notification_mode = "webhook"
```

**Bash**

```bash
read -r -p 'Existing approved secret scope: ' BUNDLE_VAR_notification_secret_scope
read -r -p 'Existing gateway secret key name: ' BUNDLE_VAR_notification_secret_key
export BUNDLE_VAR_notification_secret_scope BUNDLE_VAR_notification_secret_key
export BUNDLE_VAR_notification_mode=webhook
```

These set secret references only, not secret values. An administrator must verify secret access, network connectivity, approved scope and gateway ownership before redeploying the live refresh resource and running it. A `GATEWAY_ACCEPTED` status is not proof of email delivery; `SENDING` or `DELIVERY_UNCERTAIN` requires reconciliation. For normal hackathon evaluation keep `notification_mode=inbox`.

## Troubleshooting

| Symptom | Cause and resolution |
|---|---|
| `databricks` not recognized | Reopen terminal after CLI installation. Run `databricks version`; update to the current CLI (minimum 1.3.0). Do not use the legacy Python CLI. |
| `403 Invalid access token` or incorrect workspace | Verify `databricks auth profiles` and `databricks current-user me --profile zombiehunter`; reauthenticate to the original workspace using Step 2. Check stale host/token/auth environment overrides without printing secret values. |
| `no value assigned to required variable` | Repeat Step 3 in the current terminal. Environment variables are session-local. Verify all four required values. |
| `schemas create accepts 2 args, received 1` | Catalog or schema variable is empty. Set both and use the quoted commands in Step 4. |
| Duplicate resource keys `demo_active`/`demo_unused` | Fixed in this archive: dashboard keys are `demo_active_dashboard` and `demo_unused_dashboard`; dependent references use those names. Do not revert. |
| Deprecated `source_linked_deployment` | Fixed: `workspace.sync_mode: overwrite`. |
| Pipeline rejects single-asterisk glob `*.py` | Fixed: Bronze/Silver/Gold library includes use recursive `/**`. Use the supplied YAML. |
| Unity Catalog tag contains reserved characters | Fixed: actual table tag `zombiehunter_protect` uses an underscore. Silver recognizes both spellings for compatibility with historical fixtures. Do not replace it with a dotted UC tag. |
| Genie export `data_sources.tables must be sorted by identifier` | Run `python scripts/render_genie.py` with correct synthetic variables; it sorts identifiers. Deploy only `genie_spaces.zombiehunter` if other resources succeeded. |
| App repeats `App is starting...` | Inspect `apps get` compute and app status separately. Compute `STARTING` is not a Python error. If provisioning fails, check workspace capacity/status; if app crashes after compute is active, inspect deployment logs. Do not recreate the app blindly. |
| App cannot verify identity or access data | Confirm SQL user authorization and viewer warehouse permission, then check App service-principal and viewer UC grants described in Step 12. |
| Inbox empty | Confirm refresh success, assigned identity, current review rows and that the App is connected to the intended schema. In live mode no eligible owner may exist. |
| Pause request says explicitly unpause schedule first | Expected guard: manually unpause only the verified disposable `demo_pause` job and confirm no active runs. Do not bypass guard or redeploy mid-cycle. |
| Live results mostly UNKNOWN or no recommendations | Expected if history/coverage is incomplete. Review `LIVE_MODE.md`; do not invent coverage or shorten policy just to force results. |
| Serverless quota or concurrent pipeline error | Let running workloads finish; trigger the pipelines sequentially and check workspace quota. |

If a bundle command fails after partially creating resources, retain the successful resources and inspect `databricks bundle summary -t dev --profile zombiehunter` before retrying the relevant selective deployment. Do not use `bundle destroy` as a troubleshooting shortcut. If authentication fails because a stale environment variable overrides the profile, clear only those overrides you do not need (PowerShell: `Remove-Item Env:DATABRICKS_HOST, Env:DATABRICKS_TOKEN, Env:DATABRICKS_AUTH_TYPE -ErrorAction SilentlyContinue`; Bash: `unset DATABRICKS_HOST DATABRICKS_TOKEN DATABRICKS_AUTH_TYPE`), then repeat Step 2. Do not share authentication output containing secrets.

## Project structure

```text
zombiehunter_ldp_genie_apps/
  databricks.yml          Bundle name, engine, targets and variables
  resources/              Job, pipeline, demo, dashboard, Genie and App YAML
  src/setup/              Synthetic metadata and control initialization
  src/bronze/             Source ingestion
  src/silver/             Asset IDs, activity, lineage and cost attribution
  src/graph/              Reverse BFS, cycle and dead-chain analysis
  src/gold/               Health, candidates, chain and cost recommendations
  src/actions/            Review, notification, simulation and guarded actions
  src/demo/               Real disposable fixtures and validation notebooks
  src/genie/              Portable Genie export JSON
  src/dashboards/         AI/BI dashboard definitions
  app/                    Streamlit application and runtime dependencies
  scripts/render_genie.py Namespace rendering and table sorting
  tests/                  Local automated regression tests
  VALIDATION.sql          SQL verification queries
  DEMO_RUNBOOK.md         Demonstration and real pause/rollback procedure
  LIVE_MODE.md            Live evidence and outbound notification contract
  TEST_RESULTS.txt        Evidence levels and test results
  CHANGELOG.md            Implementation and runtime fixes
  requirements-dev.txt    Local test dependencies
```

Architecture: synthetic fixtures or visible system tables → Bronze → Silver → graph analysis → Gold → dashboards/Genie/owner inbox. Lakeflow Jobs orchestrate the sequential refresh. Reverse reachability protects upstream dependencies of active or governance-protected assets, then weakly connected candidate components form dead chains; cycles and unknown evidence are flagged instead of authorizing destructive actions. Review decisions and audit records are persisted separately in Delta tables.

## Known limits
- The working predecessor was deployed in the author’s Databricks workspace: core refresh, synthetic assertions, demo preparation and app startup succeeded in supplied logs. See `TEST_RESULTS.txt` for evidence levels. This cleaned archive has been checked locally, not installed in an independent workspace. Run both validation jobs in the destination workspace. CLI/API availability, quotas, SDK versions and app OBO access remain environment-dependent.
- Live system-table access depends on edition, permissions and region. Use the isolated optional target described in `LIVE_MODE.md` with a new monitoring schema and `source_mode=live`; the graph requires explicit fresh verified coverage in `evidence_coverage`, and storage estimation requires verified `storage_metrics`. The code does not certify coverage from event timestamps. Missing evidence fails closed. Real sample assets are not a way to fabricate historical runs, pricing, or coverage. See `LIVE_MODE.md`.
- The owner inbox is functional code, not a native email service. Optional webhook delivery sends real live recommendations to a configured, trusted HTTPS routing service which must route to the owner and honor the idempotency key. Free Edition outbound access may block it. Synthetic records never leave the workspace. A 2xx response means gateway acceptance, not confirmed email delivery. Ambiguous attempts are held for reconciliation, not blindly retried.
- Ownership is re-resolved using UC or same-workspace job/pipeline ACLs. Observed dashboards/notebooks/Genie remain graph consumers, not actionable lifecycle candidates. No broad owner impersonation; group/SP assignment needs human delegation. Complete current configured orchestration/API discovery is beyond this version.
- Only the isolated disposable scheduled job can be paused/resumed using the demo executor; it checks the deployment marker, expected notebook and schema, verified current owner, fresh explicit approval, no active run and unchanged schedule. There is no general production action executor, DROP, table archive, pipeline disable, or automated rollback of deleted data. Production changes require a separately validated policy and fresh dependency/side-effect checks. Pause/rollback API and audit updates are not transactional; ambiguous state is flagged and requires operator reconciliation.
- Review/notification tasks are sequential within the refresh job. Run demo/action/simulation jobs separately from refresh while testing; Delta/API operations cannot guarantee distributed exactly-once semantics. Request fingerprints deduplicate the same material recommendation; decision snapshots are retained even when newer observations arrive. Review Gold and current status separately. Do not treat previous review as authorization for a real action.
- This is the source/DAB package, not the submission slide deck. The official Cognizant template must be used for the separately submitted deck. See the Hackathon Playbook for the 4–8 slide requirement.
