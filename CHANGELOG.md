# Submission revision — 10 December 2026

- Preserved working direct-deployment fixes: unique dashboard resource keys and matching references, recursive pipeline globs, `workspace.sync_mode: overwrite`, valid Unity Catalog protection tags, sorted Genie renderer.
- Added compatibility for both protection-tag spellings in workload inventory; UC creation uses only `zombiehunter_protect`. Kept workload internal/demo tags and Spark configuration keys unchanged.
- Removed local deployment state, editor settings and workspace-specific live target; restored sorted Genie placeholders. Optional isolated live instructions remain in `LIVE_MODE.md`.
- Updated portable installation steps and runtime evidence report; added regression and clean-render tests. No changes to the graph, pricing, approval or real-action algorithms.
- The final archive requires an independent workspace install test. Runtime evidence applies to the working predecessor, not the cleaned archive.

## Earlier implementation history
# Changes from zombiehunter_ldp_genie

- Retain type-specific IDs, normalized workload inventory, reverse BFS, connected components, cost attribution and evidence-first classification from the previous package.
- `src/actions/`: persistent review and action tables, ACL/UC owner enrichment, deduplicated inbox, optional HTTPS notification gateway, current review status view, simulated action notebook and guarded real demo pause/rollback.
- `app/`: Streamlit owner inbox, approve/reject/request evidence, user-authorized dependency explorer, action history. Identity checked with forwarded SQL token, no personal tokens or fake owner emails.
- `src/dashboards/` and `resources/dashboard.yml`: optimization AI/BI dashboard and two real sample business dashboards, deployment-time namespaces/warehouse.
- `src/demo/` and `resources/demo.yml`: separate protected demo schema marker; actual Delta tables, views, materialized views, streaming table, disposable jobs and pipeline; integration assertion notebooks. A dedicated isolated job is used for real pause/rollback.
- `src/setup/setup_notebook.py`: adds shared-output job and missing SKU price fixture; persistent control tables are initialized once. Fictional owners are assigned to the installing user for the in-app demo only.
- `src/gold/optimization_recommendations.py`: separates snapshot recommendation from mutable review state; `review_status_view` is the source for current decisions rather than refreshing an approval field in a Gold MV.
- `resources/job.yml`, `resources/app.yml`, `databricks.yml`: sequential owner review tasks, separate simulation/validation jobs, app OBO scopes and least-privilege resource declarations, all workspace-specific values dynamic.
- Genie: more sample questions and explicit distinction between conditional costs, current approvals, synthetic actions and verified actual schedule updates.
- Docs: staged deployment, test scenarios, real pause/rollback steps, live evidence/notification requirements. No extra monitoring-statistics tables.

Limitations: No live workspace execution performed; owner inbox and external gateway integration require workspace permissions and connectivity. Actual email/Teams relay is externally configured, not bundled. Only the explicit isolated demo job can be modified. Production archival/deletion and full remediation are not implemented; no automatic destructive action is enabled.
