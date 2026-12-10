# Optional live mode and owner notifications

Use a new empty monitoring schema and `BUNDLE_VAR_source_mode=live`. Do not overwrite synthetic outputs or deploy a live action executor. Source system tables may be unavailable in Free Edition. The source scope is the visible account/region/metastore; graph logic refuses mixed accounts/metastores and bounded-input overflow. Review scope before certifying completeness. Monitoring output schema is excluded from live relation inventory/lineage; configured internal asset IDs and job/pipeline tags provide additional exclusion. Real fixtures must reside outside that monitoring schema.

## Isolated live deployment (optional after the synthetic demo)
The submission deliberately includes only the portable `dev` target. In a **working copy**, append the following sibling target under `targets` in `databricks.yml` (not inside `dev`):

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

Create a new empty monitoring schema, different from the synthetic and demo schemas. In a separate terminal, configure `BUNDLE_VAR_catalog`, `BUNDLE_VAR_schema` (new monitoring schema), `BUNDLE_VAR_demo_schema` (existing demo schema), `BUNDLE_VAR_warehouse_id`, `BUNDLE_VAR_source_mode=live` and `BUNDLE_VAR_notification_mode=inbox`. Environment variables override target defaults; verify the target and namespace carefully. Do not render Genie for live mode or deploy the complete live bundle. The original synthetic app and Genie remain attached to dev.

```bash
 databricks bundle validate -t live
 databricks bundle deploy -t live --select jobs.refresh
 databricks bundle run -t live refresh
 databricks bundle deploy -t live --select dashboards.optimization
```

Run jobs sequentially. The live engine may see the synthetic monitoring schema as an ordinary asset because only its own monitoring schema is automatically excluded. Do not certify coverage or act on assets outside the authorized scope. The optional live dashboard uses the live namespace; do not mistake it for the original synthetic dashboard.

`evidence_coverage` is initially empty in live mode. A responsible administrator may populate exactly one record per source only after confirming real availability, retention, scope, gaps and ingestion freshness: `lineage`, `query_history`, `inventory`, `consumer_visibility`, `job_runs`, `pipeline_updates`, `billing`. Required fields: `source_name`, `coverage_start`, `coverage_end`, `verified_at`, `is_complete`, `verification_note`. Do not certify coverage based on oldest observed event. Without adequate verified evidence the engine returns UNKNOWN/REVIEW_REQUIRED, not fake zombies. Positive observed business activity still protects assets. Do not force historical coverage by setting shorter thresholds alone.

`storage_metrics` is empty in live mode. Supply verified size, rate and reclaimable fraction in matching GiB/month units only when storage is exclusive and evidence is current. List-price estimates do not equal a negotiated invoice; shared/unknown workloads are not assigned arbitrary savings.

## Notification delivery
Default `notification_mode=inbox` persists one assigned review per material recommendation. The signed-in verified owner sees it immediately in the app. For actual outbound delivery, configure an existing trusted HTTPS routing service (for example a company-approved email or Teams relay). Store its authenticated HTTPS endpoint in an existing Databricks secret; set `notification_mode=webhook`, `notification_secret_scope` and `notification_secret_key`. The job identity needs secret READ and outbound connectivity. Do not put a URL, token or personal recipient in bundle files. Only current live requests with a resolved owner and fresh evidence are eligible; synthetic and demo action requests remain inbox-only.

The service must accept JSON with `request_id`, `owner`, `asset_id`, `asset_name`, `recommended_action`, `estimated_monthly_savings`, `cost_currency`, honor `Idempotency-Key` (request ID), resolve the owner's approved destination, and return 2xx when accepted. The bundle does not include or operate an external email/Teams service. A gateway acceptance does not prove delivery. Network error or ambiguous state is recorded as DELIVERY_UNCERTAIN, and a process interruption can leave SENDING. An administrator must reconcile with the gateway before resetting a request for retry. Free Edition outbound restrictions may prevent delivery. Never send real metadata to an unapproved endpoint.

## Access control
Only trusted service/job principals and administrators should have direct write access to the Delta control tables. The app checks the caller's SQL-authenticated identity and updates only their pending request using snapshot comparison. The app service principal needs SELECT/MODIFY on `review_requests` and SELECT on `action_history`. Reviewers should not receive direct control-table write privileges. Group/service-principal owners need a separate verified human delegate; this version does not infer one. Genie and AI/BI use the non-personal `review_status_view`; keep data access governed. Live recommendations are never executed by the demo action job.
