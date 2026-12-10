from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(name='silver_workload_runs')
def silver_workload_runs():
    def runs(name, kind, key, run, success):
        d=spark.read.table(name)
        return (d.groupBy('account_id','workspace_id',key,run)
                .agg(F.min('period_start_time').alias('run_start'),F.max('period_end_time').alias('run_end'),F.max_by('result_state',F.when(F.col('result_state').isNotNull(),F.col('period_end_time'))).alias('result_state'))
                .withColumn('asset_id',F.concat(F.lit(kind+':'),F.col('workspace_id'),F.lit(':'),F.col(key)))
                .select('asset_id',F.col(run).cast('string').alias('run_id'),'run_start','run_end','result_state',(F.col('result_state')==success).alias('is_successful')))
    return runs('bronze_job_run_timeline','JOB','job_id','run_id','SUCCESS').unionByName(runs('bronze_pipeline_update_timeline','PIPELINE','pipeline_id','update_id','COMPLETED'))


@dp.materialized_view(name='silver_asset_activity')
def silver_asset_activity():
    l=spark.read.table('silver_lineage_events_enriched')
    reads=l.filter('source_asset_id IS NOT NULL').groupBy(F.col('source_asset_id').alias('asset_id')).agg(
        F.max('event_time').alias('last_read_at'),
        F.max(F.when(F.col('is_business_read'),F.col('event_time'))).alias('last_business_consumption_at'),
        F.max(F.when(F.col('is_uncertain_read'),F.col('event_time'))).alias('last_uncertain_read_at'))
    writes=l.filter('target_asset_id IS NOT NULL').groupBy(F.col('target_asset_id').alias('asset_id')).agg(F.max('event_time').alias('last_write_at'))
    runs=spark.read.table('silver_workload_runs').groupBy('asset_id').agg(F.max('run_start').alias('last_run_at'),F.max(F.when(F.col('is_successful'),F.col('run_end'))).alias('last_successful_run_at'),F.max(F.when(F.col('result_state').isNull(),1).otherwise(0)).cast('boolean').alias('has_unfinished_run'))
    return spark.read.table('silver_asset_inventory').select('asset_id').join(reads,'asset_id','left').join(writes,'asset_id','left').join(runs,'asset_id','left').withColumn('activity_evaluated_at',F.current_timestamp())


