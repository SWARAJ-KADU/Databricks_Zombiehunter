# Five-minute demo and integration checklist

Use the default synthetic bundle for the main demonstration. All real fixtures live in the separate `demo_schema` and are optional for proving historical logic.

| Step | Action | Expected result |
|---|---|---|
| 1 | Run `refresh` then `validate_scenarios` | Five-asset abandoned chain; $84.50 known conditional monthly savings; active/shared assets protected |
| 2 | Open optimization AI/BI dashboard | Asset reasons, chain summaries and costs by currency, review status |
| 3 | Ask Genie about running unused jobs, shared assets, unknown prices | Grounded explanation, no automatic remediation |
| 4 | Open review app as deploying user | Synthetic recommendations in your inbox; no real email sent |
| 5 | Approve one request, reject another, run `simulate_approved` | Approved row marked SIMULATED, rejected row untouched; audit event appears |
| 6 | Run refresh again | Existing request IDs retained, no duplicate delivery or approval reset for same material evidence |
| 7 | Run `demo_prepare` and deploy the full bundle, then `validate_demo_assets` | Actual tables/views, MV/streaming table, jobs, pipeline and dashboards present |
| 8 | Open only active business dashboard | Query evidence should appear after platform system-table latency, when accessible |

## Real disposable pause and rollback
The `demo_pause` job is a separate fixture. It writes only `pause_demo_output`; no sample dashboard or pipeline consumes that output. It is initially schedule-paused to avoid waste. Do not attach any real consumer to it. This explicit demo request is not derived from a synthetic zombie ID or an unverified real-life recommendation.

1. Confirm the job is the bundle's `demo_pause` job and no downstream use exists. As its verified owner, manually unpause its schedule in the Jobs UI. Do not run other demo or refresh jobs concurrently. Avoid leaving it unpaused for long.
2. Run `databricks bundle run -t dev --params operation=request_pause,confirm_demo_isolation=true demo_action` (or use Run now with parameters in Jobs UI). Open the app and approve the `DEMO_PAUSE` request. The request stores its exact schedule before/after state and an audit event.
3. Run `databricks bundle run -t dev --params operation=pause,confirm_demo_isolation=true demo_action`. The action checks marker, current owner, approval age, active runs, expected notebook path and unchanged schedule. Inspect the Jobs UI and app action history: schedule should be PAUSED and the audit event SUCCEEDED. Failure/ambiguous state requires manual reconciliation; do not blindly retry.
4. Run `databricks bundle run -t dev --params operation=request_rollback,confirm_demo_isolation=true demo_action`, approve `DEMO_ROLLBACK` in the app, then run `databricks bundle run -t dev --params operation=rollback,confirm_demo_isolation=true demo_action`. It restores exactly the previous schedule only if the current schedule still matches the verified paused state.
5. Confirm restoration and manually pause the demo schedule again to avoid unintended costs. The action supports one pause/rollback demonstration per deployed demo job. Do not redeploy in the middle of this cycle because deployment may reset the schedule. For another cycle use a fresh deployment/demo schema.

## Real fixture scenarios
| Fixture | Expected behavior | Caveat |
|---|---|---|
| shared_orders → demo_active → active_output → demo_active_mv → active dashboard | Active branch protects upstream after genuine reads | Dashboard must actually execute queries |
| shared_orders → demo_unused → unused_output → demo_unused_mv / unused_view | Unused branch is visible; shared pipeline may remain protected | Absence of usage is not proof of inactivity |
| demo_shared → shared_job_active and shared_job_unused | Active dashboard on one output protects shared job | No claim of full job savings |
| demo_dormant → dormant_output | Job exists but initially never runs | No 90-day history; synthetic fixture tests dormant classification |
| protected_table | Governance tag | Tag permission required |
| demo_unused_stream | Streaming table inventory and lineage | Pipeline must run successfully |
| demo_pause → pause_demo_output | Explicit disposable real pause/restore | Not a production zombie classification |

Actual integration tests validate object existence/type, not historical inactivity. Never modify system-table records or mark coverage complete to force candidates. If you want to test active lineage in live mode, use a fresh monitoring schema and wait for genuine platform metadata; keep the same demo schema and resources. See LIVE_MODE.md.
