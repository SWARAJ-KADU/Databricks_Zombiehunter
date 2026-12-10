"""Historical signed usage ledger. Unmatched/ambiguous prices remain visible."""
from pyspark import pipelines as dp
from pyspark.sql import functions as F, Window


@dp.materialized_view(name='silver_billing_cost')
def silver_billing_cost():
    u=spark.read.table('bronze_billing_usage').dropDuplicates().alias('u')
    p=spark.read.table('bronze_billing_prices').dropDuplicates().alias('p')
    condition=((F.col('u.account_id')==F.col('p.account_id')) & (F.col('u.sku_name')==F.col('p.sku_name')) & (F.col('u.cloud')==F.col('p.cloud')) & (F.col('u.usage_unit')==F.col('p.usage_unit')) & (F.col('u.usage_start_time')>=F.col('p.price_start_time')) & ((F.col('u.usage_end_time')<=F.col('p.price_end_time')) | F.col('p.price_end_time').isNull()) & ((F.col('u.usage_start_time')<F.col('p.price_end_time')) | F.col('p.price_end_time').isNull()))
    matched=u.join(p,condition,'left').select('u.*',F.col('p.price_start_time').alias('_price_start'),F.col('p.currency_code').alias('_currency'),F.get_json_object(F.to_json(F.col('p.pricing')),'$.effective_list.default').cast('decimal(18,9)').alias('_price'))
    w=Window.partitionBy('account_id','record_id')
    matched=matched.withColumn('price_match_count',F.count('_price_start').over(w)).withColumn('_row_count',F.count(F.lit(1)).over(w))
    matched=matched.withColumn('_rn',F.row_number().over(w.orderBy(F.col('_price_start').desc_nulls_last(),F.col('_currency').asc_nulls_last(),F.col('_price').desc_nulls_last()))).filter('_rn=1')
    valid=(F.col('price_match_count')==1)&(F.col('_row_count')==1)&F.col('_price').isNotNull()&F.col('_currency').isNotNull()&(F.col('_price')>=0)
    return (matched.withColumn('unit_price',F.when(valid,F.col('_price'))).withColumn('cost_currency',F.when(valid,F.col('_currency')))
            .withColumn('pricing_status',F.when(valid,'PRICE_AVAILABLE').when(F.col('_row_count')>1,'AMBIGUOUS_RECORD_OR_PRICE').otherwise('PRICE_UNAVAILABLE'))
            .withColumn('estimated_list_cost',(F.col('usage_quantity').cast('decimal(24,9)')*F.col('unit_price')).cast('decimal(28,9)'))
            .drop('_rn','_price_start','_price','_currency','_row_count'))


@dp.materialized_view(name='silver_workload_cost')
def silver_workload_cost():
    d=spark.read.table('silver_billing_cost')
    def value(path): return F.get_json_object(F.to_json('usage_metadata'),'$.'+path)
    def key(kind,rid): return F.concat(F.lit(kind+':'),F.col('workspace_id'),F.lit(':'),rid)
    # One primary cost owner per record. Pipeline charges take precedence over a parent job.
    return (d.withColumn('asset_id',F.when(value('dlt_pipeline_id').isNotNull(),key('PIPELINE',value('dlt_pipeline_id'))).when(value('job_id').isNotNull(),key('JOB',value('job_id'))).when(value('warehouse_id').isNotNull(),key('WAREHOUSE',value('warehouse_id'))).otherwise(F.lit('UNATTRIBUTED')))
            .withColumn('cost_attribution_method',F.when(F.col('asset_id').rlike('^(JOB|PIPELINE):'),'DIRECT_WORKLOAD').when(F.col('asset_id').startswith('WAREHOUSE:'),'SHARED_WAREHOUSE').otherwise('UNATTRIBUTED')))


