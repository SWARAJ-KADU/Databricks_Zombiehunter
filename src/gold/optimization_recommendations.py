"""Create review-only recommendations. No asset is modified or deleted."""
from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(name='optimization_recommendations_gold')
def optimization_recommendations_gold():
    candidates = spark.read.table('zombie_candidates_gold')
    costs = spark.read.table('asset_cost_impact_gold').select(
        'asset_id', 'estimated_monthly_savings', 'estimated_annual_savings',
        'cost_currency', 'cost_quality', 'cost_period_start', 'cost_period_end')

    action = (F.when(F.col('has_cycle'), 'INVESTIGATE_CYCLE')
              .when(F.col('zombie_category') == 'RUNNING_UNUSED_JOB', 'REVIEW_PAUSE_JOB')
              .when(F.col('asset_type') == 'JOB', 'REVIEW_JOB_DECOMMISSION')
              .when(F.col('asset_type') == 'PIPELINE', 'REVIEW_DISABLE_PIPELINE_TRIGGER')
              .when(F.col('asset_type') == 'MATERIALIZED_VIEW', 'REVIEW_STOP_REFRESH')
              .when(F.col('asset_type') == 'STREAMING_TABLE', 'REVIEW_STOP_STREAMING_WORKLOAD')
              .when(F.col('asset_type').isin('VIEW', 'METRIC_VIEW'), 'REVIEW_VIEW_REMOVAL')
              .when(F.col('asset_type') == 'EXTERNAL', 'REVIEW_METADATA_ARCHIVAL')
              .otherwise('REVIEW_TABLE_ARCHIVAL'))
    high_risk = (F.col('has_cycle') | F.col('owner').isNull()
                 | F.col('asset_type').isin('JOB', 'PIPELINE', 'STREAMING_TABLE'))
    result = (candidates.join(costs, 'asset_id', 'left')
              .withColumn('recommended_action', action)
              .withColumn('recommendation_id', F.sha2(F.to_json(F.struct('candidate_id', 'recommended_action')), 256))
              .withColumn('risk_level', F.when(high_risk, 'HIGH').otherwise('MEDIUM'))
              .withColumn('approval_required', F.lit(True)))

    # Mutable decisions are served by review_status_view (not a Gold snapshot).
    return (result.withColumn('recommendation_status', F.lit('REVIEW_REQUIRED'))
            .select('recommendation_id', 'asset_id', 'asset_name', 'asset_type', 'owner',
                    'zombie_category', 'detection_reason', 'chain_id', 'recommended_action', 'risk_level',
                    'approval_required', 'recommendation_status', 'estimated_monthly_savings', 'estimated_annual_savings',
                    'cost_currency', 'cost_quality', 'cost_period_start', 'cost_period_end', 'evaluated_at', 'source_mode'))
