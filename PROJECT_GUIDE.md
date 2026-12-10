# ZombieHunter — Project guide

**A simple explanation of the architecture, source code and data tables**  
Companion to `README.md` | Bundle: `zombiehunter_ldp_genie_apps`

This guide explains **what the project does and why each part exists**. Use `README.md` for installation commands, `DEMO_RUNBOOK.md` for the demonstration steps and `LIVE_MODE.md` for real workspace monitoring. The reference for this guide is the final corrected submission ZIP (63 original files), not an imagined production version.

## 1. What problem are we solving?

A company may have hundreds of Databricks tables, views, jobs, pipelines and dashboards. Some are used by business teams. Others keep running or occupy storage even though nobody needs their output anymore. These potentially unnecessary assets are called **zombie candidates** in this project.

Simply checking whether a job ran yesterday is not enough. A job may run every day and produce a table nobody reads. Equally, an old table might be essential to a dashboard used every morning. Removing that table could break the dashboard.

ZombieHunter answers four questions:

1. What assets exist and what is connected to what?
2. Which assets are used, protected, potentially unused, or not sufficiently understood?
3. What cost could potentially be avoided if an eligible asset were retired safely?
4. Who should review the recommendation, and what decision or action was recorded?

The engine provides recommendations, not permission to delete assets. It leaves uncertain cases for review. A separate tightly guarded demonstration can pause and restore the schedule of one disposable job.

### Words used in this guide

| Term | Simple meaning |
|---|---|
| Asset | An object in Databricks, such as a table, job or dashboard. |
| Metadata | Information about an asset rather than its business data: name, owner, creation date, usage, etc. |
| Lineage | A record of where data came from and where it went. |
| Dependency | One asset needs another asset to do its work. |
| Upstream / downstream | The source of data / the consumer or destination of data. |
| Zombie candidate | An asset that looks unnecessary based on the available certified evidence. It still needs human review. |
| DBU | A Databricks Unit used to measure billable platform usage. |
| DAB | Databricks Asset Bundle: the configuration and code used to deploy project resources together. |
| Unity Catalog | The platform that organizes and governs data assets and their permissions. |
| Delta table | A stored table that can be updated, such as the owner-review records. |
| View | A saved query; it reads its source when queried instead of holding a separate copy of the result. |
| Materialized view (MV) | A saved result managed and refreshed by a pipeline. The Bronze, Silver and Gold outputs here are MVs. |
| Streaming table | A table fed by incremental streaming processing. The project creates one actual streaming table for the demo. |
| NULL | The information is missing or cannot be calculated; it does not mean zero. |

## 2. Architecture of the project

### 2.1 Overall architecture

The project uses Lakeflow Declarative Pipelines (LDP) to build its data layers, Lakeflow Jobs to coordinate tasks, Unity Catalog to store and govern datasets, AI/BI dashboards and Genie to explain results, and a Streamlit Databricks App for owner decisions.

```text
                 INPUTS (choose one mode)
          ┌─────────────────┐  ┌──────────────────┐
          │ Synthetic mock  │  │ Real Databricks  │
          │ metadata tables │  │ system tables    │
          └────────┬────────┘  └────────┬─────────┘
                   └─────────┬──────────┘
                             ▼
               ┌─────────────────────────┐
               │ BRONZE: 10 raw snapshots│
               │ inventory, runs, lineage│
               │ query history, billing  │
               └────────────┬────────────┘
                            ▼
               ┌─────────────────────────┐
               │ SILVER: 13 cleaned MVs  │
               │ IDs, activity, edges,   │
               │ nodes, attributed costs │
               └────────────┬────────────┘
                            ▼
 evidence_coverage ──► ┌─────────────────────┐
                       │ Python graph engine │
                       │ protect, classify,  │
                       │ group dead chains   │
                       └──────────┬──────────┘
                                  ▼
                        graph_analysis_snapshot
                                  │
                                  ▼
 billing + storage ───► ┌────────────────────────┐
                        │ GOLD: 6 business MVs   │
                        │ health, candidates,    │
                        │ chains, costs, actions │
                        └────┬─────────────┬─────┘
                             │             ▼
                             │       Owner resolution
                             │             │
                             │             ▼
                             │       review_requests
                             │             │
                             │       review_status_view
                             │             │
                     ┌───────┴─────────────┴─────────┐
                     ▼             ▼                 ▼
                AI/BI dashboard   Genie        Databricks App
                visual results    questions    owner's inbox
                                                     │
                                                     ▼
                                           Approve / reject /
                                           need more evidence
                                                     │
                          separate simulation or guarded demo job
                                                     ▼
                                               action_history
```

The App also reads Silver dependency edges and Gold health directly for its dependency explorer. The notification task can optionally send eligible live requests to an HTTPS gateway; inbox mode does not send email. The `review_status_view` is a live SQL view of review state, so an owner decision does not require rebuilding Gold to become visible there. `action_history` records simulation and guarded demo-operation events; decision details themselves are stored in `review_requests`.

### 2.2 Why there are two kinds of demo data

| Mode / data | Where | Why it exists |
|---|---|---|
| Synthetic system metadata | Dedicated monitoring schema, e.g. `zombiehunter` | Creates fictional months of history so detection logic and cost calculations can be tested immediately. |
| Real disposable demo assets | Separate demo schema, e.g. `zombiehunter_demo` | Creates actual tables, views, MVs, a streaming table, jobs and dashboards with fictional sales data. Their activity can appear in real system tables. |
| Live monitoring | Another dedicated monitoring schema, e.g. `zombiehunter_live` | Reads visible real system-table records. Does not manufacture historical coverage or storage prices. Optional separate deployment. |

The sample schema names above are examples, not fixed requirements. Never use the same monitoring schema for synthetic and live mode. The clean submission has a portable `dev` target; a separate live target can be configured using `LIVE_MODE.md`. A live refresh does not deploy another App or Genie automatically.

### 2.3 Exact order of the main refresh job

| Task in `jobs.refresh` | What happens | Main output |
|---|---|---|
| `setup` | Create/check monitoring schema, mode marker and control tables; generate synthetic data only when requested. | Mock inputs (synthetic only), coverage, storage and review controls. |
| `bronze_silver` | Lakeflow pipeline reads the selected source, prepares normalized assets, activities, dependencies and costs. | 10 Bronze and 13 Silver MVs. |
| `graph_analysis` | Python reads bounded graph data, protects useful assets and groups possible zombies. | `graph_analysis_snapshot`. |
| `gold` | Second Lakeflow pipeline publishes readable business results and cost estimates. | 6 Gold MVs. |
| `review_requests` | Resolve owners and synchronize recommendations to persistent owner requests. | `review_requests`. |
| `publish_reviews` | Publish current review status without owner identities or notes. | `review_status_view`. |
| `notify` | Leave requests in the inbox or route eligible live requests to the optional HTTPS gateway. | Notification fields in `review_requests`. |

The tasks run in this order. If an earlier task fails, later dependent tasks should not continue using incomplete results. The actual demo pipeline is separate and is run by `demo_prepare`, not by this refresh job.

## 3. How the engine decides whether something is a zombie

### 3.1 Give every asset a clear identity

We need to know that a view, table and job are different things, even if their names are similar. Silver creates a common ID format:

| Kind | Example ID (illustrative) |
|---|---|
| Managed/external table | `TABLE:catalog.schema.orders` |
| View | `VIEW:catalog.schema.sales_view` |
| Materialized view | `MATERIALIZED_VIEW:catalog.schema.sales_mv` |
| Streaming table | `STREAMING_TABLE:catalog.schema.events` |
| Metric view | `METRIC_VIEW:catalog.schema.metrics` |
| Job | `JOB:1001:502` |
| Pipeline | `PIPELINE:1001:p001` |
| Dashboard, notebook, Genie, SQL query, alert | `DASHBOARD:1001:701`, `NOTEBOOK:1001:123`, `GENIE:1001:456`, `SQL_QUERY:1001:789`, `ALERT:1001:101` |
| Unresolved relation / file path | `UNKNOWN_RELATION:catalog.schema.object`, `PATH:<storage-path>` |

The ID prefix `TABLE` does not mean the `asset_type` column is always `TABLE`: the inventory retains normalized types such as `MANAGED` and `EXTERNAL`. Jobs and pipelines use workspace and resource IDs. Consumers are discovered from observed metadata, not a complete list of every dashboard or notebook. Unresolved objects remain visible as graph nodes rather than being silently ignored.

### 3.2 Look at actual use, not just execution

A recent job run or pipeline update is operational activity. A successful read-only query, not associated with a job or pipeline, is treated as business consumption evidence. An ambiguous read is a reason to investigate, not a reason to delete. This is a practical evidence rule, not perfect knowledge of business intent.

```text
                          ┌─► active_job ─► active_output ─► dashboard 701
shared_raw (shared input) ┤       protected       ACTIVE         recent read
                          │
                          └─► running_unused_job ─► dead_stage
                                    │                  │
                                    │                  ▼
                                    │         unused_refresh_pipeline
                                    │               ┌──┴──┐
                                    │               ▼     ▼
                                    │           dead_mv  dead_stream
                                    └── possible dead chain ────────┘
```

In the synthetic example, `shared_raw` cannot be retired merely because the unused branch reads it: the active branch still depends on it. The five candidate members are the unused job, stage table, pipeline, MV and streaming table. The shared input and active branch are not members of that chain. Silver also records direct data-to-data links; the diagram simplifies those extra edges.

### 3.3 Walk backwards from important assets (reverse BFS)

Imagine tracing a dashboard's inputs backwards, one step at a time. Start at a recently consumed object or explicitly protected asset, then visit everything that feeds it, then the sources of those sources. This is called reverse breadth-first search (BFS).

- It protects all upstream dependencies that the engine can observe.
- It records which important asset caused protection and how many graph steps away it is.
- It also walks backwards from unresolved or uncertain downstream nodes to stop unsafe upstream recommendations.

### 3.4 Check age, history and evidence

| Policy | Default | Meaning |
|---|---:|---|
| Job inactivity | 90 days | Recent runs distinguish running-unused and dormant candidates. |
| Pipeline inactivity | 90 days | Recent updates distinguish unused and dormant pipeline candidates. |
| Table inactivity | 60 days | Recent business reads are important evidence. |
| New/recently changed asset grace | 30 days | Give new or recently altered assets time before considering inactivity. |
| Evidence freshness | 48 hours | Coverage and graph evidence must be sufficiently fresh. |
| Graph capacity | 10,000 nodes; 50,000 edges | The notebook stops if configured limits are exceeded; it does not silently truncate the graph. |

All thresholds come from bundle variables. Coverage must explicitly certify the required monitoring interval and scope. The engine refuses mixed account/metastore graph scopes and duplicate inventory IDs. A newly created or unverified asset is not a proven zombie simply because its most recent use is missing.

### 3.5 Final health status

| Status | Meaning | Example |
|---|---|---|
| `ACTIVE` | Observed recent business consumption. | `active_output`. |
| `PROTECTED` | Explicit protection tag or an upstream dependency of an active/protected object. | `shared_raw`, `protected_table`. |
| `ZOMBIE_CANDIDATE` | The evidence and dependency checks support a potential inactivity finding. Owner review still required. | `running_unused_job`. |
| `REVIEW_REQUIRED` | New/changed asset, uncertain relationship, unsupported type, unfinished run, unverified consumer or no verified output, among other checks. | `new_table`, `uncertain_table`. |
| `UNKNOWN` | Evidence coverage is insufficient, or the graph snapshot is missing/stale. | Many assets in a fresh live deployment. |

The order of checks matters: positive active/protection evidence is considered even without certified historical coverage. In the graph, cycles can be candidate groups, but their recommendations are investigation-only and no removal order is proposed.

### 3.6 Group dead chains and detect circular dependencies

Once candidates are identified, the engine groups connected candidates into weakly connected components (connected when arrow direction is ignored). A chain ID is computed from the sorted member IDs, so identical membership gives the same chain ID. For non-circular chains, Kahn's topological sorting algorithm provides an order that puts downstream objects first for review. Circular dependencies have no safe automatic ordering. This is a proposed review order, not an executable deletion plan.

## 4. How the project calculates money

The project combines usage records with the price that was valid at the time of that usage, not simply today's price. It keeps signed corrections, matches the account, cloud, SKU, unit and price period, and refuses ambiguous or missing prices. A billing record is assigned to one primary cost owner: pipeline first, then job, then warehouse if present, or unattributed. This prevents charging a parent job and its pipeline twice for one usage record.

Default reporting uses a 30-day billing window ending two days before the current date, to allow recent billing records to arrive. The estimate for compute is based on measured list-price cost normalized to 30 days only when certified billing coverage is available and pricing is complete for that workload/window. Shared warehouses are not divided arbitrarily among tables. Storage estimates require separately supplied size and price data, and savings require exclusive, reclaimable storage. External tables are not assumed to release storage cost.

**Synthetic example:**

| Cost component | Calculation | Conditional monthly savings |
|---|---|---:|
| `running_unused_job` | 100 DBU original − 100 DBU retraction + 80 DBU restatement at $0.40, plus 40 DBU at $0.50 | $52.00 |
| `unused_refresh_pipeline` | 60 DBU × $0.50; not counted again under the parent job | $30.00 |
| `dead_mv` | 100 GiB × $0.025/GiB/month × 100% reclaimable fraction | $2.50 |
| **Known five-member chain total** | 52 + 30 + 2.50 | **$84.50** |

Annualized known conditional savings = $84.50 × 12 = $1,014. Two members have no priced savings, so chain savings coverage is partial. These are fictional test values, not savings realized by Cognizant or a guarantee of future savings. Do not add chain totals to individual asset totals: they represent overlapping data. Group currencies separately; never convert or add unlike currencies without an explicit conversion policy. Missing costs remain NULL. A protected or active workload is not eligible for savings just because it costs money.

## 5. Complete data dictionary — monitoring schema

The next sections describe every named persistent table/view produced by the monitoring engine. A row-level grain means what one row represents. Key information lists useful fields (not a full SQL DDL or all columns). In synthetic mode the monitoring schema contains **46 named persistent relations**: 16 Delta tables, 29 materialized views and one ordinary view. In live mode, the 10 `mock_*` tables are not created, leaving 36 relations if all tasks complete. These are definitions in the bundle, not a claim that every object is currently visible in a particular workspace. Databricks may create additional internal pipeline objects that the bundle does not define.

### 5.1 Synthetic source tables (10 Delta tables)

Created by `src/setup/setup_notebook.py` using the definitions in `src/setup/mock_schema.py`. They imitate the real system tables with small fictional test data, enabling reliable tests without waiting months.

| Table | What it contains | Why we create it / information we get |
|---|---|---|
| `mock_tables` | One fictional table/view inventory record; catalog, schema, name, type, owner, created and altered dates. | Test different asset types, old/new assets and ownership. |
| `mock_table_tags` | A tag assignment to a fictional relation; name and value. | Test `zombiehunter_protect=true` protection. |
| `mock_table_lineage` | One fictional lineage event; source, target, job/pipeline/dashboard metadata, time and record/statement IDs. | Test shared inputs, unused branches, active consumers, ambiguous reads and cycles. |
| `mock_history` | A fictional SQL statement with query source, status and timestamps. | Test successful business queries and join them to lineage. |
| `mock_jobs` | A fictional job configuration version, including name, tags, creation/change/deletion time and schedule state. | Test job discovery, latest version selection and deleted-job exclusion. |
| `mock_job_run_timeline` | A fictional interval of a job run; run ID, time range and result. | Test recent and dormant workloads. |
| `mock_pipelines` | A fictional pipeline configuration version, ID, name, tags and lifecycle dates. | Test pipeline discovery and classification. |
| `mock_pipeline_update_timeline` | A fictional update interval with pipeline/update IDs, dates and result. | Test pipeline execution activity. |
| `mock_usage` | A fictional signed billing usage record; quantity, SKU, unit, record type and workload metadata. | Test corrections, direct cost attribution and unknown prices. |
| `mock_list_prices` | A fictional SKU price version with effective dates, unit and currency. | Test historical pricing changes rather than using a single current rate. |

These records are not actual UC relations named `shared_raw`, `dead_stage`, etc. Those names inside the mock inventory are simulated objects. The mock input tables themselves are real Delta tables.

### 5.2 Setup and evidence controls (3 Delta tables)

| Table | What it contains | Why we create it / information we get |
|---|---|---|
| `zh_source_mode` | One row containing the monitoring schema's `source_mode`. | Stops accidental mixing of synthetic certification with real sources. |
| `evidence_coverage` | Source name, coverage start/end, verification time, completeness flag and note. | Confirms that monitoring history is sufficiently complete to interpret absence of activity. Synthetic mode creates fictional coverage; live mode starts empty. |
| `storage_metrics` | Per-asset size, price per GiB per month, currency, observation time, reclaimable fraction, exclusive-storage flag and location. | Calculate storage cost only from explicitly supplied evidence; avoid double-counting shared storage. Synthetic mode provides a sample MV; live starts empty. |

Coverage source names used by the engine: `lineage`, `query_history`, `inventory`, `consumer_visibility`, `job_runs`, `pipeline_updates`, `billing`. The graph requires the first four and the relevant workload history for jobs/pipelines. Billing coverage is separately checked for compute estimates. Never insert invented live completeness records just to make the dashboard show zombies.

### 5.3 Bronze layer (10 materialized views)

All are created by `src/bronze/bronze_ingestion.py`. Bronze selects only the system fields the engine needs. It is a refreshed metadata snapshot, not a full raw ingestion archive. Real sources are read-only; the code does not create or alter system tables. In live mode, relation inventory/tags exclude the system catalog and the engine's own destination schema; lineage involving that destination schema is filtered too.

| Bronze MV | Real source / synthetic source | What it contains and why |
|---|---|---|
| `bronze_table_inventory` | `system.information_schema.tables` / `mock_tables` | Relation names, types, owners, creation/alteration times. Establishes what data assets exist. |
| `bronze_table_tags` | `system.information_schema.table_tags` / `mock_table_tags` | Tag name/value and associated relation. Finds governance-protected objects. |
| `bronze_table_lineage` | `system.access.table_lineage` / `mock_table_lineage` | Observed source/target names or paths, entity metadata, event time, record IDs, statement IDs and scopes. Base evidence for the dependency graph. |
| `bronze_query_history` | `system.query.history` / `mock_history` | SQL statement ID, source, status, start/update times. Helps decide whether a read is successful business consumption. |
| `bronze_jobs` | `system.lakeflow.jobs` / `mock_jobs` | Job configuration history, tags, lifecycle, paused/trigger state. Inventory of jobs. |
| `bronze_job_run_timeline` | `system.lakeflow.job_run_timeline` / `mock_job_run_timeline` | Job run intervals and result states. Shows when jobs actually ran. |
| `bronze_pipelines` | `system.lakeflow.pipelines` / `mock_pipelines` | Pipeline configuration history, tags and lifecycle. Inventory of pipelines. |
| `bronze_pipeline_update_timeline` | `system.lakeflow.pipeline_update_timeline` / `mock_pipeline_update_timeline` | Pipeline update intervals and states. Shows pipeline execution. |
| `bronze_billing_usage` | `system.billing.usage` / `mock_usage` | Signed usage quantity, times, SKU, unit, record type and workload metadata. Measures consumption before pricing. |
| `bronze_billing_prices` | `system.billing.list_prices` / `mock_list_prices` | Pricing details, currency, SKU, cloud, unit and effective period. Supplies matching historical list prices. |

### 5.4 Silver layer (13 materialized views)

Silver turns different sources into a common vocabulary and builds the evidence needed by the graph and cost logic.

| Silver MV | Inputs | What we get / why it is useful |
|---|---|---|
| `silver_uc_asset_inventory` | Bronze table inventory and tags | One identified relation per inventory row: full name, canonical ID, asset type, owner, dates, protection flag. Distinguishes tables, views, MVs and streaming tables. |
| `silver_job_inventory` | Bronze jobs | Latest current job per account/workspace/job ID; excludes deleted and internal jobs; records name, dates, tags-derived protection, paused and trigger state. Owner is intentionally not guessed from creator. |
| `silver_pipeline_inventory` | Bronze pipelines | Latest current pipeline per account/workspace/pipeline ID; removes deleted/internal pipelines. Gives the pipeline identity and lifecycle details. |
| `silver_consumer_inventory` | Bronze query history | Observed dashboards, notebooks, Genie spaces, saved SQL queries and alerts; first/last seen time, ID and type. Not authoritative current lifecycle or ownership. |
| `silver_asset_inventory` | Four inventory MVs above | One combined list of identified assets, with type, group, owner when known, creation time, protection and inventory update time. Central starting list for analysis. |
| `silver_asset_lineage` | Bronze lineage + UC inventory | Each observed source/target resolved to canonical IDs. Unresolved names or file paths remain graph nodes. Helps avoid using a generic TABLE ID for a view. |
| `silver_lineage_events_enriched` | Silver asset lineage + Bronze query history | Joins statements to lineage, retains entities involved, marks read-only, workload, successful business and uncertain events. Separates operational reads from consumption. |
| `silver_dependency_edges` | Enriched lineage | One observed directed relationship per account/metastore/workspace/source/target/type combination. Contains first/last observation and count. Shows which object feeds another. |
| `silver_dependency_nodes` | Unified inventory + edges | All graph endpoints and inventory assets, with available identity/type/status; unresolved nodes explicitly marked. Keeps unknown dependencies visible. |
| `silver_workload_runs` | Bronze job run and pipeline update timelines | One combined run/update interval per workload/run identity, earliest start, latest end, result and success flag. Simplifies workload activity analysis. |
| `silver_asset_activity` | Unified inventory, enriched lineage, workload runs | Per asset: last read/write, last business and uncertain read, last run/successful run, unfinished-run indicator and evaluation time. Distinguishes activity types. |
| `silver_billing_cost` | Bronze usage + Bronze prices | One selected row per account/billing record ID; signed quantity, unit price, pricing status, currency and estimated list cost. Ambiguous or missing matches remain unpriced. |
| `silver_workload_cost` | Silver billing cost | Billing rows with primary `asset_id` and attribution method (`DIRECT_WORKLOAD`, `SHARED_WAREHOUSE`, `UNATTRIBUTED`). Prevents parent job/pipeline double-counting. |

Important edge examples: `DATA_DEPENDENCY` (source data to target data), `JOB_READS` (source to job), `JOB_WRITES` (job to target), `PIPELINE_READS`, `PIPELINE_WRITES`, `CONSUMED_BY` (source to dashboard/Genie/alert) and `UNKNOWN_READ`. Other observed entities can have corresponding read/write types. These links describe observed activity, not necessarily the current complete configuration of a workload.

### 5.5 Graph output (1 Delta table)

| Table | What it contains | Why we create it |
|---|---|---|
| `graph_analysis_snapshot` | Latest Python analysis per asset or protected graph-only node: health, reason, category, evidence status, inactivity threshold, last activity, age, upstream/downstream counts, protection seed/depth, chain ID, root IDs, chain size, cycle flag, proposed action order, evaluation time and source mode. | Saves the decision from graph traversal so Gold can join it to inventory and publish readable results. Overwritten with each successful graph analysis. |

A stale graph snapshot must not authorize a recommendation. Gold checks evaluation time, freshness and source mode against the latest inventory and activity evidence; invalid snapshots lead to `UNKNOWN`.

### 5.6 Gold layer (6 materialized views)

These are the main business-facing analytical datasets. They provide a readable explanation, not just a yes/no label.

| Gold MV | Inputs | What it contains / why it is useful |
|---|---|---|
| `asset_health_gold` | Silver inventory + activity + graph snapshot | One row per inventory asset: name/ID/type, owner, status, reason, activity dates, protection seed, chain details, evaluation date and mode. Main place to answer “Is this asset healthy?” |
| `zombie_candidates_gold` | Asset health | Only rows with `ZOMBIE_CANDIDATE`; adds stable candidate ID based on asset and category. Focuses review on potentially unnecessary assets. |
| `asset_cost_impact_gold` | Asset health + workload cost + coverage + storage metrics | Per asset: historical list cost, estimated monthly compute/storage cost, avoidable compute/storage, conditional monthly/annual savings, currency, cost quality and reporting dates. Answers “What could this cost us?” |
| `dead_dependency_chain_members_gold` | Zombie candidates + asset costs | One row per candidate in a multi-asset chain: chain ID, asset ID/type, roots, depth, order, cycle flag and member savings. Explains exactly which objects belong together. |
| `dead_dependency_chains_gold` | Chain members | One summary per multi-asset chain: member count, maximum depth, status, known monthly savings, currency and savings coverage. Useful for reviewing a whole branch rather than isolated objects. |
| `optimization_recommendations_gold` | Zombie candidates + asset costs | One recommendation per candidate: recommendation ID, asset, reason, proposed action, risk, approval required, savings/currency/quality, evaluation time and mode. Main input for owner requests. |

Example recommendations: `REVIEW_PAUSE_JOB`, `REVIEW_JOB_DECOMMISSION`, `REVIEW_DISABLE_PIPELINE_TRIGGER`, `REVIEW_STOP_REFRESH`, `REVIEW_STOP_STREAMING_WORKLOAD`, `REVIEW_VIEW_REMOVAL`, `REVIEW_METADATA_ARCHIVAL`, `REVIEW_TABLE_ARCHIVAL`, `INVESTIGATE_CYCLE`. None is an automatic deletion command. The Gold `recommendation_status` is `REVIEW_REQUIRED`, not the mutable approval decision.

### 5.7 Owner workflow outputs (2 Delta tables and 1 ordinary view)

| Relation | What it contains | Why we create it |
|---|---|---|
| `review_requests` (Delta table) | Request/recommendation IDs, asset, owner, action, reason, mode, estimated savings, dates/current flag, decision, reviewer, notes, notification status/error, action status. | Durable inbox. Preserves decisions across refreshes for unchanged request identities, retires disappeared recommendations, and tracks notification/operation status. The App writes owner decisions here. |
| `action_history` (Delta table) | Event/action ID, request ID, asset ID, operation, status, actor, event time, previous/new configuration and detail. | Audit record for simulated remediation and guarded demo pause/rollback, including before/after schedules. |
| `review_status_view` (ordinary view) | Current requests only: asset ID, recommended action, mode, decision, notification/action status and evaluation/last-seen times. | Lets Genie and the dashboard read current review status without including owner names, reviewer names or notes. |

`incoming_reviews` is an additional **temporary Spark view**, created only inside `review_notebook.py` to merge fresh recommendations into `review_requests`. It is not a persistent catalog object, so it is not included in the 46-object total. Dashboard query datasets and Spark DataFrames are also not extra catalog tables.

## 6. Actual demo schema — all 15 named relations

These objects are created in a separate dedicated demo schema. The data is fictional, but the Databricks objects are real. `create_demo_assets.py` creates the ordinary Delta tables/views; `run_demo_workload.py` fills selected output tables; `demo_pipeline.py` builds the MVs and streaming table. The setup checks a deployment marker so it does not take over a schema belonging to another deployment.

### 6.1 Nine Delta tables (eight business fixtures plus one control marker)

| Table | What it contains | Why we create it |
|---|---|---|
| `zh_demo_marker` | One deployment marker string, protected by tag. | Identifies the dedicated disposable schema and prevents accidental changes to unrelated data. |
| `shared_orders` | Fictional orders: `order_id`, `region` (North/South), `amount`. Default 100 rows. | Common upstream source used by active and unused demo branches. |
| `active_output` | Copy of order rows from `demo_active`. | Demonstrate output that is intended to be consumed by the active sales dashboard via an MV. |
| `unused_output` | Copy of order rows from `demo_unused`. | Demonstrate output whose dashboard is intentionally not opened. |
| `dormant_output` | Same schema as orders, empty initially because dormant job is not run by preparation. | Show an existing workload that has not been executed in the demo. Not proof of long-term inactivity. |
| `shared_job_active` | Orders written by `demo_shared`. | One output of a job that is read by the active dashboard. |
| `shared_job_unused` | Orders written by the same `demo_shared` job. | Other output is intended to remain unused; illustrates why a job with one active output cannot simply be paused. |
| `pause_demo_output` | Orders written by `demo_pause` during preparation. | Disposable output of the one job used for real schedule pause/rollback testing. |
| `protected_table` | Copy of orders with `zombiehunter_protect=true`. | Demonstrate explicit governance protection regardless of consumption. |

### 6.2 Three ordinary views

| View | Source | Purpose |
|---|---|---|
| `active_view` | `active_output` | Example standard view on the active branch. Creating a view does not by itself prove business use. |
| `unused_view` | `unused_output` | Example standard view on an intended unused branch. |
| `isolated_view` | `shared_orders` | Example view with no intended downstream consumer. |

### 6.3 Two materialized views and one streaming table

| Object | Type | Source and information | Why it exists |
|---|---|---|---|
| `demo_active_mv` | Materialized view | Aggregates `active_output` by `region`, summing `amount` into `revenue`. | Provides the active sales dashboard dataset. |
| `demo_unused_mv` | Materialized view | Aggregates `unused_output` by `region`, summing `amount` into `revenue`. | Provides the intentionally unused legacy dashboard dataset. |
| `demo_unused_stream` | Streaming table | Incrementally reads `shared_orders`; keeps the order fields. | Demonstrates a real streaming asset and its upstream dependency. The pipeline is triggered, not always running. |

### 6.4 Real demo dependency map

```text
shared_orders
   ├─► demo_active ─► active_output ─┬─► active_view
   │                               └─► demo_active_mv ─► Active sales dashboard
   ├─► demo_unused ─► unused_output ┬─► unused_view
   │                               └─► demo_unused_mv ─► Unused legacy dashboard
   ├─► demo_shared ─┬─► shared_job_active ─► Active sales dashboard
   │               └─► shared_job_unused
   ├─► demo_pause ─► pause_demo_output
   ├─► demo_dormant ─► dormant_output (not run by demo_prepare)
   ├─► demo_unused_stream
   ├─► isolated_view
   └─► protected_table (tagged)

 demo_pipeline manages demo_active_mv, demo_unused_mv and demo_unused_stream.
 zh_demo_marker identifies the isolated deployment.
```

This is the intended code-level dependency map. Actual system lineage depends on execution, query success, visibility and data arrival. Opening and refreshing the active sales dashboard generates real consumer activity. Leave the unused legacy dashboard unopened during the active-only test. Do not run the dormant job. Newly created real assets cannot honestly demonstrate 60/90-day inactivity on day one.

## 7. Owner review, notification and action workflow

```text
Gold recommendation → owner resolved? → yes → PENDING in owner inbox
                              │                      │
                              no                     ├─ APPROVED
                              │                      ├─ REJECTED
                       OWNER_UNRESOLVED              └─ NEEDS_MORE_EVIDENCE
                                                     │
                                           Approval is only a decision
                                                     │
                         ┌───────────────────────────┴───────────────────────────┐
                         ▼                                                       ▼
              Synthetic simulation                                      Explicit demo test
              (no real object changed)                           (one disposable job only)
                         │                                                       │
                         └──────────────────────► audit history ◄────────────────┘
```

In synthetic mode, the installation user's identity is assigned to fictional requests so the demo is usable. In live mode, table ownership is re-read using the SDK; job and pipeline ownership is obtained from a unique direct owner permission in the current workspace, rather than guessed from the creator. If ownership cannot be resolved, the request is marked `OWNER_UNRESOLVED`. A group or service principal identity may still require human routing in a real deployment.

The App verifies the signed-in identity through a SQL query using the user's forwarded access token. The inbox and decision updates are restricted to that owner's identity in application queries. The dependency explorer uses the user's own SQL permissions; the App's service principal reads and updates the workflow tables. The decision update checks that the request is current, pending and fresh, and that its evaluation timestamp still matches the displayed request. This reduces accidental updates to stale requests.

`PENDING`, `APPROVED`, `REJECTED` and `NEEDS_MORE_EVIDENCE` are review decisions. `NOT_EXECUTED`, `SIMULATED`, `EXECUTING`, `SUCCEEDED` and `VERIFY_REQUIRED` are examples of action status. They describe different things: approval does not prove an action has occurred. The simulation only processes current approved synthetic requests, and stable audit IDs prevent duplicate simulation events on rerun.

The actual pause/rollback notebook validates the dedicated deployment marker, exact job identity and task configuration, current owner, absence of active runs, fresh explicit approval and matching schedule settings. The operator must confirm the demo has no real dependencies. It saves the previous and proposed schedule, updates only that disposable job's schedule and checks the result. Rollback needs a separate approval and restores the saved configuration. It does not automatically decommission assets in live mode. The design permits one pause/rollback demonstration per deployed demo job.

### Does the App send email?

No actual email is sent in the default `inbox` mode. The inbox is the notification mechanism. With `webhook` mode, an external HTTPS gateway URL is read from a Databricks secret. The notification notebook only sends fresh, current, pending live requests in the inbox state; synthetic and explicit demo-action requests are not sent externally. The gateway would have to implement email or Teams delivery. `GATEWAY_ACCEPTED` means a successful gateway response, not confirmed receipt of email; `DELIVERY_UNCERTAIN` needs reconciliation. The gateway should deduplicate by request ID. Actual external delivery has not been verified.

## 8. What users see: Genie, dashboards and App

| Interface | What it does | Reads / writes |
|---|---|---|
| ZombieHunter Genie Space | Answers natural-language questions about health, recommendations, chains and decisions. Instructions say not to double-count, confuse NULL with zero, or present candidates as authorized removals. | Reads `asset_health_gold`, `dead_dependency_chain_members_gold`, `dead_dependency_chains_gold`, `optimization_recommendations_gold`, `review_status_view`. |
| ZombieHunter recommendations dashboard | Five pages: recommendations, asset health, dead chains, conditional savings by currency and owner review status. | Reads Gold recommendations, health, chain summaries, review status. Aggregates per-asset savings by currency and source mode. |
| Active sales dashboard | Two pages showing revenue by region from the active MV and shared job active output. | Reads `demo_active_mv` and `shared_job_active`. |
| Unused legacy dashboard | Revenue by region from the unused branch. | Reads `demo_unused_mv` if executed. Do not open during active-only test. |
| App — My inbox | Shows current requests assigned to the verified user and lets them record decisions and notes. | Reads and updates `review_requests`. |
| App — Dependency explorer | Displays asset health, reasons, direct incoming/outgoing edges and a small graph. | Reads `asset_health_gold` and `silver_dependency_edges` with the user's token; not a recursive full-chain visualization. |
| App — My action history | Shows that user's decisions and associated simulation/remediation audit events. | Reads `review_requests` and `action_history` using owner-scoped queries. |

## 9. Every deployed resource in the bundle

Resource keys below are the keys used by Databricks CLI, not necessarily their visible workspace display names. The complete portable dev bundle defines 19 resources: 11 jobs, 3 pipelines, 3 dashboards, 1 Genie Space and 1 App.

| Resource key | Type | Role |
|---|---|---|
| `jobs.refresh` | Job | Main seven-task monitoring workflow. |
| `jobs.validate_scenarios` | Job | Assert expected synthetic classifications, pricing, chains and request uniqueness. |
| `jobs.simulate_approved` | Job | Record simulated remediation for approved synthetic requests. |
| `jobs.demo_prepare` | Job | Create demo objects, run active, unused, shared and disposable pause workloads sequentially, then update the demo pipeline. |
| `jobs.demo_active` | Job | Populate `active_output`. |
| `jobs.demo_unused` | Job | Populate `unused_output`. |
| `jobs.demo_dormant` | Job | Would populate `dormant_output`; intentionally not run during preparation. |
| `jobs.demo_shared` | Job | Populate both shared job output tables. |
| `jobs.demo_pause` | Job | Populate disposable output; has an initially paused weekly schedule for the controlled action test. |
| `jobs.demo_action` | Job | Create/execute approved pause and rollback requests for that specific demo job. |
| `jobs.validate_demo_assets` | Job | Verify actual catalog object types and job, pipeline and dashboard existence. |
| `pipelines.bronze_silver` | Pipeline | Triggered serverless pipeline with 23 MVs (10 Bronze + 13 Silver). |
| `pipelines.gold` | Pipeline | Triggered serverless pipeline with 6 Gold MVs. |
| `pipelines.demo_pipeline` | Pipeline | Triggered serverless pipeline with two demo MVs and one streaming table. |
| `dashboards.optimization` | Dashboard | Main analytical presentation. |
| `dashboards.demo_active_dashboard` | Dashboard | Active business-consumer example. |
| `dashboards.demo_unused_dashboard` | Dashboard | Intentionally unused business-consumer example. |
| `genie_spaces.zombiehunter` | Genie Space | Natural-language interface. |
| `apps.review_app` | App | Streamlit owner review and evidence explorer. |

The dashboard keys intentionally differ from the job keys to avoid resource-key conflicts. Deployment is staged because the analytical interfaces depend on generated data objects. Use the README for commands. Deploy only selected core resources in an isolated live target, unless the other resources have been explicitly redesigned and isolated for that target.

## 10. Complete source-file guide (all 63 files in the submission ZIP)

The paths below are relative to the root folder `zombiehunter_ldp_genie_apps/`. You can use this section while opening the code in VS Code. Configuration files define what to create; Python files explain how to process the data; JSON files define what the interfaces show; test files check that the project behaves as expected.

### 10.1 Root files — documentation and global configuration (8 files)

| File | What is inside / why it exists |
|---|---|
| `databricks.yml` | Bundle name, direct deployment engine, minimum CLI version, variables, included resource files and portable development target. Main configuration entry point. |
| `README.md` | Project overview, deployment and operating instructions. The separately supplied expanded README can replace the older copy without changing code. |
| `CHANGELOG.md` | Records implementation changes and corrections made during deployment. |
| `DEMO_RUNBOOK.md` | Demonstration sequence, expected results, review process and safe pause/rollback workflow. |
| `LIVE_MODE.md` | Requirements and procedures for real system-table ingestion, evidence certification, storage metrics and isolation. |
| `TEST_RESULTS.txt` | Local test results and recorded runtime evidence, including what is not yet independently verified. |
| `VALIDATION.sql` | SQL checks to inspect the monitoring data and verify expected outcomes. |
| `requirements-dev.txt` | Local testing dependencies. Does not install or run the Databricks runtime itself. |

### 10.2 Resource YAML files (6 files)

| File | What is inside / why it exists |
|---|---|
| `resources/pipeline.yml` | Defines the Bronze/Silver and Gold serverless pipelines, catalog/schema and policy configuration, source-library paths and internal tags. |
| `resources/job.yml` | Defines the seven-step refresh job, simulation job and synthetic validation job, including task ordering and dynamic notebook parameters. |
| `resources/demo.yml` | Defines five demo workload jobs, the demo preparation orchestrator, guarded demo action job, real asset validation job and demo pipeline. |
| `resources/dashboard.yml` | Defines three dashboards and their JSON paths, SQL warehouse and target data namespace. |
| `resources/genie.yml` | Defines Genie Space, SQL warehouse and exported configuration path. |
| `resources/app.yml` | Defines the App, code path, catalog/schema/warehouse environment values, SQL user authorization and requested resources for review and audit tables. |

### 10.3 Setup and common utilities (4 files)

| File | What is inside / why it exists |
|---|---|
| `src/__init__.py` | Empty Python package marker; allows project imports. No business processing. |
| `src/common.py` | Shared helpers to validate identifier names, read bundle parameters, form fully qualified table names and check policy values. Avoids hardcoded workspace names. |
| `src/setup/setup_notebook.py` | Creates the destination schema and mode marker; builds all synthetic metadata fixtures, coverage and storage sample; initializes persistent review state. Live mode does not generate mock metadata. |
| `src/setup/mock_schema.py` | Defines the column names and data types of ten synthetic source tables. Makes generated metadata compatible with the Bronze transformations. |

### 10.4 Bronze ingestion (1 processing file)

| File | What is inside / why it exists |
|---|---|
| `src/bronze/bronze_ingestion.py` | Chooses mock or real system-table source and defines the ten Bronze materialized views. Selects the needed fields and excludes specified self-monitoring data in live mode. |

### 10.5 Silver transformations (6 processing files)

| File | What is inside / why it exists |
|---|---|
| `src/silver/silver_transformations.py` | Creates UC asset inventory, resolves lineage names into typed IDs and combines all inventory types. Reads protection tags, including the corrected tag name. |
| `src/silver/silver_workload_inventory.py` | Keeps the latest non-deleted job/pipeline configuration, removes tagged internal workloads, creates workload IDs and extracts protection flags. Supports both protection-tag spellings. |
| `src/silver/silver_consumer_inventory.py` | Finds observed dashboards, notebooks, Genie, SQL queries and alerts in query history. Records first/last observation; does not guess owner or creation time. |
| `src/silver/silver_dependency_edges.py` | Enriches lineage with SQL history, separates business and workload reads, creates directed edges and all known/unresolved graph nodes. |
| `src/silver/silver_activity.py` | Combines job runs and pipeline updates into a common format and calculates latest read/write/business/run times per asset. |
| `src/silver/silver_billing_cost.py` | Joins usage to applicable historical prices, handles duplicates/ambiguity, calculates signed list cost and assigns one primary workload or shared/unattributed category. |

### 10.6 Graph analysis (2 processing files)

| File | What is inside / why it exists |
|---|---|
| `src/graph/graph_analysis_notebook.py` | Loads Silver inventory, activity, nodes, edges and coverage; checks scope and graph-size limits; finds consumption/uncertainty seeds; runs the graph logic and writes the snapshot. Bridge between Spark and Python. |
| `src/graph/graph_logic.py` | Pure Python algorithms for reverse BFS, coverage checks, health classification, weak connected components, cycle detection and downstream-first review order. Can be tested without Databricks. |

### 10.7 Gold business datasets (5 processing files)

| File | What is inside / why it exists |
|---|---|
| `src/gold/asset_health.py` | Combines inventory, activity and graph snapshot into the main health view. Marks stale or missing analysis as unknown. |
| `src/gold/zombie_candidates.py` | Filters health to zombie candidates and generates stable candidate IDs. |
| `src/gold/asset_cost_impact.py` | Calculates historical list cost, conditional compute/storage estimates and monthly/annual potential savings with coverage and currency checks. |
| `src/gold/dead_dependency_chains.py` | Creates two views: individual chain members and chain summaries; reports partial/mixed/unavailable savings and cycle status. |
| `src/gold/optimization_recommendations.py` | Converts candidate type/category into a proposed review action, risk level and stable recommendation ID. Joins cost data. Requires approval rather than executing changes. |

### 10.8 Owner actions and review workflow (7 files)

| File | What is inside / why it exists |
|---|---|
| `src/actions/init_controls.py` | Creates persistent Delta tables `review_requests` and `action_history` if they do not exist. Protects workflow state from pipeline refreshes. |
| `src/actions/review_policy.py` | Helpers to resolve a unique direct owner, generate stable review request IDs and verify that a job is a marked, scheduled disposable demo job. |
| `src/actions/review_notebook.py` | Reads Gold recommendations, resolves owners with Databricks SDK or demo identity, creates incoming review rows and merges them without resetting unchanged decisions. Closes missing recommendations. |
| `src/actions/publish_review_view.py` | Creates/replaces `review_status_view` for current decisions and statuses, without personal owner/reviewer fields or notes. |
| `src/actions/notify_notebook.py` | Default inbox message or optional secret-backed HTTPS notification gateway. Blocks external sending for fictional requests and tracks acceptance/uncertainty. |
| `src/actions/simulate_approved.py` | Processes only approved synthetic requests; creates an idempotent audit event and marks the action simulated. Does not modify the target asset. |
| `src/actions/demo_action_notebook.py` | Explicit request-pause/pause/request-rollback/rollback workflow; validates marker, job identity, owner, task settings, running state and approval; updates and verifies only the disposable job schedule. |

### 10.9 Actual demo assets and runtime validation (5 files)

| File | What is inside / why it exists |
|---|---|
| `src/demo/create_demo_assets.py` | Verifies separate demo schema and deployment marker; creates fictional orders, output tables, views and the two protected tags. |
| `src/demo/run_demo_workload.py` | Uses a verified marker and branch parameter to copy shared orders into the corresponding output tables. Same reusable code serves five demo jobs. |
| `src/demo/demo_pipeline.py` | Defines two regional revenue MVs and the streaming table. Uses configured demo schema. |
| `src/demo/validate_scenarios.py` | Reads actual synthetic Gold results and review requests; checks expected classifications, cycles, deletion exclusion, chain size, cost arithmetic and unique/assigned requests. |
| `src/demo/validate_real_assets.py` | Checks the actual demo marker, catalog object types, marked jobs, pipeline and dashboard IDs through the SDK. Avoids reading demo business outputs merely to validate existence, so it does not intentionally create consumer evidence. Does not assert historical inactivity. |

### 10.10 Genie and dashboard definitions (5 files)

| File | What is inside / why it exists |
|---|---|
| `src/genie/zombiehunter.geniespace.json` | Exported Genie configuration with five dataset identifiers, six sample questions and instructions on evidence, costs, review and safety. Uses portable catalog/schema placeholders in the ZIP. |
| `scripts/render_genie.py` | Reads catalog/schema parameters, validates them, replaces or re-renders Genie table identifiers and sorts them alphabetically. Enables deployment to different workspaces. |
| `src/dashboards/zombiehunter.lvdash.json` | Main five-page dashboard definition: SQL datasets, fields, layouts and widgets for health, recommendations, dead chains, conditional savings and reviews. |
| `src/dashboards/demo_active.lvdash.json` | Active demo dashboard with regional revenue and shared-job active output datasets. |
| `src/dashboards/demo_unused.lvdash.json` | Unused demo dashboard with regional revenue from the unused MV. |

### 10.11 Streamlit Databricks App (3 files)

| File | What is inside / why it exists |
|---|---|
| `app/app.py` | Streamlit screens, SQL connector and user/service-principal authentication; owner inbox, decision form, direct dependency explorer and action history. |
| `app/app.yaml` | Application start command (`streamlit run app.py`). |
| `app/requirements.txt` | Python packages needed by the App, including Streamlit and Databricks SQL/SDK dependencies. |

### 10.12 Empty package marker files (5 files)

All five are intentionally empty. They mark Python package directories and have no independent data-processing logic.

| File | Package |
|---|---|
| `src/bronze/__init__.py` | Bronze |
| `src/silver/__init__.py` | Silver |
| `src/graph/__init__.py` | Graph |
| `src/gold/__init__.py` | Gold |
| `src/setup/__init__.py` | Setup |

### 10.13 Automated local tests (6 files)

| File | What it checks |
|---|---|
| `tests/test_bundle.py` | Required variables, policy configuration, resource paths/references, task ordering and Genie dataset contract. |
| `tests/test_graph_logic.py` | Reverse BFS, shared sources, protected workloads, cycles, uncertain dependencies, grace periods, missing/expired coverage, dormant workloads and unfinished runs. |
| `tests/test_pricing_reference.py` | Reference arithmetic for signed billing corrections, historical rates, one primary pipeline/job attribution and excluding active workloads from savings. |
| `tests/test_review_and_demo.py` | Unique owner resolution, stable IDs, disposable-job validation, code syntax, resource references, dashboard and App contracts and remediation safeguards. |
| `tests/test_source_contracts.py` | Python compilation, unique dataset definitions, mock source columns and absence of original hardcoded namespace. |
| `tests/test_submission.py` | Regression checks for unique resource keys, recursive pipeline globs, portable target, protection-tag compatibility and sorted/re-renderable Genie identifiers. |

The local tests are mainly Python logic and configuration checks; they are not a substitute for running Spark pipelines and the Databricks API in a new workspace. The original submission report records 39 passing tests.

## 11. Configuration in everyday language

| Variable | What it controls |
|---|---|
| `catalog` | Existing Unity Catalog catalog used by the installation. |
| `schema` | Dedicated monitoring schema for all analysis and review state. |
| `demo_schema` | Separate dedicated demo schema for disposable sales assets. |
| `warehouse_id` | Existing SQL warehouse for Genie, dashboards and the App. |
| `source_mode` | `synthetic` (default) or `live`; selects the data source. |
| `internal_node_ids` | Optional comma-separated canonical IDs to exclude from certain workload and lineage processing. |
| `job_inactivity_days`, `pipeline_inactivity_days`, `table_inactivity_days` | Default 90, 90 and 60 days. Activity thresholds. |
| `new_asset_grace_days` | Default 30 days. Grace period for new or altered assets. |
| `evidence_lag_hours` | Default 48 hours. Freshness limit. |
| `max_graph_nodes`, `max_graph_edges` | Default 10,000 and 50,000. Maximum graph input sizes. |
| `billing_window_days`, `billing_lag_days` | Default 30 and 2 days. Reporting interval and delay allowance. |
| `app_name` | Default `zombiehunter-review`; must be unique as required by workspace naming. |
| `demo_rows` | Default 100 fictional orders; allowed range 1–5,000. |
| `demo_cron`, `demo_timezone` | Default Monday 9 AM UTC, with schedule initially paused. For disposable demo job only. |
| `notification_mode` | Default `inbox`; optional `webhook` for eligible live notifications. |
| `notification_secret_scope`, `notification_secret_key` | Where to find the HTTPS gateway URL securely; empty by default. |

## 12. How to explain the project in an interview or hackathon

A simple one-minute explanation:

> ZombieHunter is an asset optimization tool for Databricks. It reads system metadata to understand what exists, what is being used and what depends on what. It cleans this information into Bronze and Silver data layers, then uses a graph algorithm to protect useful upstream objects and find potentially unused chains. The Gold layer explains the findings and estimates possible savings only where there is enough pricing and coverage evidence. Genie and dashboards help people understand the findings, while a Databricks App allows owners to approve or reject recommendations. We also demonstrate safe remediation and rollback on one disposable job. Synthetic history makes the demonstration repeatable; live monitoring uses real evidence and refuses to pretend that missing history proves inactivity.

### Quick answers to likely evaluator questions

| Question | Simple answer |
|---|---|
| Why not just use the last run time? | A job can run successfully every day while nobody reads the result. We need downstream usage and lineage. |
| Why use reverse BFS? | To protect every observed upstream dependency of something that is still needed. |
| Why use graph components? | To identify a connected unused branch, not review each related asset without context. |
| Why have two pipelines? | Bronze/Silver must finish before the Python graph notebook; Gold then publishes the graph's results. |
| Why use Delta for reviews rather than MVs? | Owner decisions and audit events must persist independently of a refresh. |
| Can ZombieHunter delete a table automatically? | No. The current code generates review recommendations. Actual changes are limited to a guarded demo job schedule. |
| Why are some live assets unknown? | Available system tables do not prove complete historical visibility. The engine requires certified evidence for inactivity. |
| Why is a cost blank? | Pricing or coverage may be incomplete, storage may be unknown, or the asset is not eligible for avoided-cost estimation. NULL is not zero. |
| Does Genie make the detection decision? | No. Graph and pipeline logic calculate the result; Genie explains/query the available datasets. |
| Does it send email? | Default is the in-App inbox. Optional HTTPS routing needs an external service; actual email delivery is not verified. |
| Why use synthetic history? | It gives known scenarios and expected answers immediately, without waiting months or exposing business data. |
| Is the live deployment production-ready? | It is a bounded proof of concept. Production use needs validated scope, permissions, coverage, costs, ownership and operational review. |

## 13. Validation and honest limitations

The original working deployment's supplied logs confirm successful core deployment, successful synthetic validation runs, successful demo preparation after the tag fix, creation of dashboards/App resources, Streamlit startup and successful pause-request generation after a safety guard rejected an already-paused schedule. All ten system tables were accessible in the supplied one-record test. The remaining walkthrough confirmations do not independently establish every individual output. See `TEST_RESULTS.txt` for the distinction.

The final clean archive has local regression-test evidence, but a fresh installation in another workspace is still an acceptance check. The documentation does not change the project logic. Actual historical coverage and storage prices in live mode are not certified merely by reading system tables. Consumer inventory is based on observed activity, not authoritative lifecycle discovery; group ownership, permissions and unknown non-data side effects need human handling. The graph is bounded and evaluated in Python on the driver, so larger installations may require a different scaling approach. Cost estimates use list prices rather than negotiated invoices and are conditional, not realized savings. No external email delivery or production decommissioning is claimed.

---

**Where to start reading the code:** `databricks.yml` → `resources/job.yml` → `src/setup/setup_notebook.py` → `src/bronze/bronze_ingestion.py` → `src/silver/` → `src/graph/graph_logic.py` → `src/gold/` → `src/actions/` → `app/app.py`. For deployment commands, return to the README.
