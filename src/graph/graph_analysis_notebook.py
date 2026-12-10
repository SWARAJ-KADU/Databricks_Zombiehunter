# Databricks notebook source
# Run after Silver succeeds and before Gold. Driver collection is strictly bounded.
import sys
from datetime import datetime, timezone, timedelta
from pyspark.sql import functions as F
# Bundle supplies the synced project directory.
dbutils.widgets.text("project_root", "")
sys.path.insert(0, dbutils.widgets.get("project_root"))
from src.common import config, table, POLICY_KEYS
from src.graph.graph_logic import analyze

settings = {}
for key in ("catalog", "schema", "source_mode", "internal_node_ids", *POLICY_KEYS):
    dbutils.widgets.text(key, "")
    settings[key] = dbutils.widgets.get(key)
cfg = config(settings)
# Spark timestamps are converted to Python UTC-naive values in this notebook.
spark.conf.set('spark.sql.session.timeZone','UTC')
now=datetime.now(timezone.utc).replace(tzinfo=None)
def read(name): return spark.read.table(table(settings, name))
def bounded(df,limit):
    rows=df.limit(limit+1).collect()
    if len(rows)>limit: raise RuntimeError('Graph input exceeds configured bound; abort Gold refresh, do not truncate')
    return [r.asDict(recursive=True) for r in rows]

inv=read('silver_asset_inventory')
if inv.groupBy('asset_id').count().filter('asset_id IS NULL OR count > 1').limit(1).count(): raise RuntimeError('Invalid/duplicate asset IDs')
# UC identifiers are only valid inside a single metastore/account. Refuse mixed scopes.
lineage=read('silver_asset_lineage')
if lineage.select('metastore_id').where('metastore_id IS NOT NULL').distinct().limit(2).count()>1: raise RuntimeError('Multiple metastores; scope the sources before graph processing')
accounts=inv.select('account_id').unionByName(lineage.select('account_id')).where('account_id IS NOT NULL').distinct().limit(2).count()
if accounts>1: raise RuntimeError('Multiple accounts; scope the sources before graph processing')
assets=bounded(inv.join(read('silver_asset_activity'),'asset_id','left'),cfg['max_graph_nodes'])
nodes=[r['node_id'] for r in bounded(read('silver_dependency_nodes').select('node_id'),cfg['max_graph_nodes'])]
edges=[(r['source_node_id'],r['target_node_id']) for r in bounded(read('silver_dependency_edges').select('source_node_id','target_node_id').distinct(),cfg['max_graph_edges'])]
recent=read('silver_lineage_events_enriched').filter(F.col('event_time')>=F.lit(now-timedelta(days=max(cfg['table_inactivity_days'],cfg['job_inactivity_days'],cfg['pipeline_inactivity_days']))))
# Positive business evidence includes path-only reads. Seed all direct consumed nodes, not operational reads.
business=[r['source_node_id'] for r in bounded(recent.filter(F.col('is_business_read') & (F.col('event_time') >= F.lit(now-timedelta(days=cfg['table_inactivity_days'])))).select('source_node_id').distinct(),cfg['max_graph_nodes'])]
business += [r['consumer_id'] for r in bounded(recent.filter(F.col('is_business_read') & (F.col('event_time') >= F.lit(now-timedelta(days=cfg['table_inactivity_days'])))).select(F.explode('entities').alias('entity')).select(F.col('entity.id').alias('consumer_id')).distinct(),cfg['max_graph_nodes'])]
uncertain=[r['source_node_id'] for r in bounded(recent.filter('is_uncertain_read').select('source_node_id').distinct(),cfg['max_graph_nodes'])]
# Recent read-only workload evidence may represent API/file side effects; protect its upstream via the workload node.
uncertain += [r['consumer_id'] for r in bounded(recent.filter('is_read_only AND is_workload_event').select(F.explode('entities').alias('entity')).filter(F.col('entity.kind').isin('JOB','PIPELINE')).select(F.col('entity.id').alias('consumer_id')).distinct(),cfg['max_graph_nodes'])]
coverage=bounded(spark.read.table(table(settings, 'evidence_coverage')),1000)
rows=analyze(assets,nodes,edges,business,uncertain,coverage,now,cfg)
schema='asset_id string, health_status string, detection_reason string, zombie_category string, inactivity_threshold_days int, evidence_status string, is_within_grace_period boolean, last_activity_at timestamp, days_since_activity int, upstream_count long, downstream_count long, is_upstream_of_active_consumer boolean, protection_seed_id string, minimum_protection_depth int, confidence_level string, chain_id string, root_asset_ids array<string>, dependency_depth int, chain_asset_count long, has_cycle boolean, proposed_action_order int'
result=spark.createDataFrame(rows,schema).withColumn('evaluated_at',F.lit(now)).withColumn('source_mode',F.lit(cfg['source_mode']))
result.write.format('delta').mode('overwrite').option('overwriteSchema','true').saveAsTable(table(settings, 'graph_analysis_snapshot'))
