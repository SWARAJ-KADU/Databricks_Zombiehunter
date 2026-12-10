from pyspark import pipelines as dp
from pyspark.sql import functions as F, Window
from src.common import table, config

@dp.materialized_view(name='asset_cost_impact_gold')
def asset_cost_impact_gold():
    cfg=config(spark); days=cfg['billing_window_days']; lag=cfg['billing_lag_days']
    # Use a closed interval with billing lag; exclude records crossing reporting boundaries.
    end=F.to_timestamp(F.date_sub(F.current_date(),lag)); start=F.to_timestamp(F.date_sub(F.current_date(),lag+days))
    usage=spark.read.table(table(spark, 'silver_workload_cost')).filter((F.col('usage_end_time')>start)&(F.col('usage_start_time')<end)&(F.col('usage_unit')=='DBU')&(F.col('cost_attribution_method')=='DIRECT_WORKLOAD')).withColumn('_within_window',(F.col('usage_start_time')>=start)&(F.col('usage_end_time')<=end))
    spend=usage.groupBy('asset_id').agg(F.sum(F.when(F.col('_within_window'),F.col('usage_quantity'))).alias('measured_usage_quantity'),F.sum(F.when(F.col('_within_window'),F.col('estimated_list_cost'))).alias('_priced_cost'),F.sum(F.when(~F.col('_within_window'),1).otherwise(0)).alias('boundary_records'),F.countDistinct('cost_currency').alias('_currency_count'),F.min('cost_currency').alias('_compute_currency'),F.sum(F.when(F.col('estimated_list_cost').isNull(),1).otherwise(0)).alias('unpriced_records'),F.count('*').alias('billing_record_count'))
    spend=spend.withColumn('historical_list_cost',F.when((F.col('unpriced_records')==0)&(F.col('boundary_records')==0)&(F.col('_currency_count')==1),F.col('_priced_cost')))
    # Coverage certification is independent of the oldest billing event. Require unique assertion.
    coverage=spark.read.table(table(spark, 'evidence_coverage')).filter("source_name='billing'")
    billing=coverage.agg(F.count('*').alias('_billing_rows'),F.max(F.when(F.col('is_complete') & (F.col('coverage_start')<=start)&(F.col('coverage_end')>=end)&(F.col('coverage_end')<=F.current_timestamp())&(F.col('verified_at')>=F.expr(f"current_timestamp() - INTERVAL {cfg['evidence_lag_hours']} HOURS"))&(F.col('verified_at')<=F.current_timestamp()),1).otherwise(0)).alias('_billing_ok'))
    storage=spark.read.table(table(spark, 'storage_metrics'))
    w=Window.partitionBy('asset_id').orderBy(F.col('snapshot_timestamp').desc_nulls_last())
    storage=(storage.withColumn('_rn',F.row_number().over(w)).filter('_rn=1').drop('_rn')
             .filter((F.col('size_in_bytes')>=0)&(F.col('price_per_gib_month')>=0)&F.col('storage_currency').isNotNull()&(F.col('snapshot_timestamp')>=F.expr(f"current_timestamp() - INTERVAL {cfg['billing_window_days']} DAYS"))&(F.col('snapshot_timestamp')<=F.current_timestamp())))
    storage=storage.withColumn('_storage_shares',F.count('*').over(Window.partitionBy('storage_location')))
    d=spark.read.table('asset_health_gold').select('asset_id','asset_type','health_status','zombie_category','has_cycle','source_mode').join(spend,'asset_id','left').join(storage,'asset_id','left').crossJoin(billing)
    d=d.withColumn('estimated_monthly_compute_cost',F.when((F.col('_billing_rows')==1)&(F.col('_billing_ok')==1)&(F.col('historical_list_cost')>=0),F.col('historical_list_cost')*F.lit(30.0/days)))
    d=d.withColumn('estimated_monthly_storage_cost',F.when(F.col('asset_type').isin('MANAGED','EXTERNAL','MATERIALIZED_VIEW','STREAMING_TABLE'),F.col('size_in_bytes')/F.lit(1073741824.0)*F.col('price_per_gib_month')))
    eligible=(F.col('health_status')=='ZOMBIE_CANDIDATE') & ~F.coalesce('has_cycle',F.lit(True))
    # This is conditional gross avoided spend, not guaranteed or approved savings.
    d=d.withColumn('avoidable_compute_cost',F.when(eligible & F.col('zombie_category').isin('RUNNING_UNUSED_JOB','UNUSED_PIPELINE'),F.col('estimated_monthly_compute_cost')))
    d=d.withColumn('avoidable_storage_cost',F.when(eligible & F.col('reclaimable_fraction').between(0,1) & (F.col('exclusive_storage')==True) & F.col('storage_location').isNotNull() & (F.col('_storage_shares')==1) & (F.col('asset_type')!='EXTERNAL'),F.col('estimated_monthly_storage_cost')*F.col('reclaimable_fraction')))
    compute=F.col('avoidable_compute_cost'); st=F.col('avoidable_storage_cost')
    currency_conflict=F.coalesce(F.col('_compute_currency')!=F.col('storage_currency'),F.lit(False))
    d=d.withColumn('estimated_monthly_savings',F.when(~currency_conflict & (compute.isNotNull()|st.isNotNull()),F.coalesce(compute,F.lit(0))+F.coalesce(st,F.lit(0))).cast('decimal(28,6)'))
    d=d.withColumn('cost_currency',F.when(~currency_conflict,F.coalesce('_compute_currency','storage_currency')))
    d=d.withColumn('cost_quality',F.when(currency_conflict,'MIXED_CURRENCY').when(F.col('historical_list_cost').isNull() & F.col('estimated_monthly_storage_cost').isNull(),'UNAVAILABLE').when(F.col('source_mode')=='synthetic','SYNTHETIC').when(F.col('historical_list_cost').isNotNull() & F.col('estimated_monthly_storage_cost').isNotNull(),'DIRECT_PLUS_STORAGE_ESTIMATE').when(F.col('historical_list_cost').isNotNull(),'DIRECT_LIST_PRICE').when(F.col('estimated_monthly_storage_cost').isNotNull(),'STORAGE_ESTIMATE').otherwise('UNAVAILABLE'))
    return (d.withColumn("estimated_annual_savings", F.col("estimated_monthly_savings") * 12)
            .withColumn("cost_period_start", start).withColumn("cost_period_end", end)
            .select("asset_id", "historical_list_cost", "estimated_monthly_compute_cost",
                    "estimated_monthly_storage_cost", "avoidable_compute_cost", "avoidable_storage_cost",
                    "estimated_monthly_savings", "estimated_annual_savings", "cost_currency", "cost_quality",
                    "cost_period_start", "cost_period_end"))
