"""Publish the graph decision with the relevant inventory and activity evidence."""
from pyspark import pipelines as dp
from pyspark.sql import functions as F
from src.common import table, config


@dp.materialized_view(name='asset_health_gold')
def asset_health_gold():
    inventory = spark.read.table(table(spark, 'silver_asset_inventory'))
    activity = spark.read.table(table(spark, 'silver_asset_activity'))
    graph = spark.read.table(table(spark, 'graph_analysis_snapshot'))
    cfg = config(spark)

    # An expired or stale graph cannot authorize a recommendation.
    fresh_after = F.expr(f"current_timestamp() - INTERVAL {cfg['evidence_lag_hours']} HOURS")
    valid = (F.col('evaluated_at').isNotNull()
             & (F.col('evaluated_at') >= F.col('inventory_updated_at'))
             & (F.col('evaluated_at') >= F.col('activity_evaluated_at'))
             & (F.col('evaluated_at') >= fresh_after)
             & (F.col('source_mode') == cfg['source_mode']))

    return (inventory.join(activity, 'asset_id', 'left').join(graph, 'asset_id', 'left')
            .withColumn('health_status', F.when(valid, F.coalesce('health_status', F.lit('UNKNOWN'))).otherwise('UNKNOWN'))
            .withColumn('detection_reason', F.when(valid, F.col('detection_reason')).otherwise('Graph snapshot missing, expired or stale'))
            .withColumn('zombie_category', F.when(valid, F.col('zombie_category')))
            .select('asset_id', 'asset_name', 'asset_type', 'asset_group', 'owner', 'inventory_status',
                    'created_at', 'last_run_at', 'last_read_at', 'last_write_at', 'last_business_consumption_at',
                    'health_status', 'detection_reason', 'zombie_category', 'evidence_status', 'is_protected',
                    'protection_seed_id', 'minimum_protection_depth', 'chain_id', 'root_asset_ids',
                    'dependency_depth', 'chain_asset_count', 'has_cycle', 'proposed_action_order',
                    'evaluated_at', 'source_mode'))
