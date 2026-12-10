"""Observed graph. Edges are conservative associations, not proof of current configuration."""
from pyspark import pipelines as dp
from pyspark.sql import functions as F, Window
from src.common import config


def nested(df, path):
    # Optional fields vary by release. JSON extraction avoids unresolved nested columns.
    root, rest = path.split('.', 1)
    return F.get_json_object(F.to_json(F.col(root)), '$.' + rest)


def node(kind, rid):
    return F.when(rid.isNotNull() & (F.length(rid)>0) & F.col('workspace_id').isNotNull(),
                  F.concat(F.lit(kind+':'), F.col('workspace_id'), F.lit(':'), rid))


@dp.materialized_view(name='silver_lineage_events_enriched')
def silver_lineage_events_enriched():
    l = spark.read.table('silver_asset_lineage').dropDuplicates(['account_id','record_id'])
    q = spark.read.table('bronze_query_history')
    w = Window.partitionBy('account_id','workspace_id','statement_id').orderBy(F.col('update_time').desc_nulls_last())
    q = q.withColumn('_rn',F.row_number().over(w)).filter('_rn=1').select('account_id','workspace_id','statement_id','query_source','execution_status')
    l = l.join(q,['account_id','workspace_id','statement_id'],'left')
    fields = [('JOB','job_info.job_id','job_info.job_id','JOB'),
              ('PIPELINE','dlt_pipeline_info.dlt_pipeline_id','pipeline_info.pipeline_id','PIPELINE'),
              ('DASHBOARD','dashboard_id','dashboard_id','DASHBOARD_V3'),
              ('DASHBOARD','legacy_dashboard_id','legacy_dashboard_id','DBSQL_DASHBOARD'),
              ('GENIE','genie_space_id','genie_space_id',None),('ALERT','alert_id','alert_id',None),
              ('NOTEBOOK','notebook_id','notebook_id','NOTEBOOK'),('SQL_QUERY','sql_query_id','sql_query_id','DBSQL_QUERY')]
    entities=[]
    for kind, em, qs, legacy in fields:
        values=[nested(l,'entity_metadata.'+em),nested(l,'query_source.'+qs)]
        if legacy: values.append(F.when(F.col('entity_type')==legacy,F.col('entity_id').cast('string')))
        # Keep both if metadata disagree (conservative protection).
        for rid in values:
            entities.append(F.struct(F.lit(kind).alias('kind'),node(kind,rid).alias('id')))
    l=l.withColumn('entities',F.array_distinct(F.filter(F.array(*entities),lambda e:e.id.isNotNull())))
    internal = config(spark)['internal_node_ids']
    if internal:
        l = l.filter(~F.exists('entities', lambda e: e.id.isin(*internal)))
    # A job executing a notebook is operational, not independent business use.
    l=l.withColumn('is_workload_event',F.exists('entities',lambda e:e.kind.isin('JOB','PIPELINE')))
    l=l.withColumn('is_read_only',F.col('source_node_id').isNotNull() & F.col('target_node_id').isNull())
    l=l.withColumn('is_successful_query',F.coalesce(F.col('execution_status')=='FINISHED',F.lit(False)))
    l=l.withColumn('is_business_read',F.col('is_read_only') & ~F.col('is_workload_event') & F.col('is_successful_query'))
    l=l.withColumn('is_uncertain_read',F.col('is_read_only') & ~F.col('is_business_read') & ~F.col('is_workload_event'))
    # The first ID is a representative explanation; all IDs are retained for graph construction.
    l=l.withColumn('consumer_id',F.coalesce(F.try_element_at('entities',F.lit(1)).id,
              node('UNKNOWN_CONSUMER',F.coalesce('statement_id','event_id','record_id'))))
    return l.withColumn('consumer_type',F.coalesce(F.try_element_at('entities',F.lit(1)).kind,F.lit('UNKNOWN')))


@dp.materialized_view(name='silver_dependency_edges')
def silver_dependency_edges():
    l=spark.read.table('silver_lineage_events_enriched')
    def edges(df,s,t,kind):
        return df.select('account_id','metastore_id','workspace_id','record_id','event_time',s.alias('source_node_id'),t.alias('target_node_id'),kind.alias('relationship_type')).filter('source_node_id IS NOT NULL AND target_node_id IS NOT NULL')
    direct=edges(l,F.col('source_node_id'),F.col('target_node_id'),F.lit('DATA_DEPENDENCY'))
    # Avoid treating subordinate notebooks/queries as independent producers when a workload is known.
    e=l.withColumn('entity',F.explode('entities'))
    e=e.filter(~F.col('is_workload_event') | F.col('entity.kind').isin('JOB','PIPELINE','DASHBOARD','GENIE','ALERT'))
    read=edges(e,F.col('source_node_id'),F.col('entity.id'),F.when(F.col('entity.kind').isin('DASHBOARD','GENIE','ALERT'),F.lit('CONSUMED_BY')).otherwise(F.concat(F.col('entity.kind'),F.lit('_READS'))))
    write=edges(e.filter(F.col('entity.kind').isin('JOB','PIPELINE','NOTEBOOK','SQL_QUERY')),F.col('entity.id'),F.col('target_node_id'),F.concat(F.col('entity.kind'),F.lit('_WRITES')))
    unknown=edges(l.filter('is_read_only AND size(entities)=0'),F.col('source_node_id'),F.col('consumer_id'),F.lit('UNKNOWN_READ'))
    return (direct.unionByName(read).unionByName(write).unionByName(unknown)
            .groupBy('account_id','metastore_id','workspace_id','source_node_id','target_node_id','relationship_type')
            .agg(F.min('event_time').alias('first_observed_at'),F.max('event_time').alias('last_observed_at'),F.countDistinct('record_id').alias('observation_count'))
            )


@dp.materialized_view(name='silver_dependency_nodes')
def silver_dependency_nodes():
    i=spark.read.table('silver_asset_inventory')
    e=spark.read.table('silver_dependency_edges')
    nodes=i.select(F.col('asset_id').alias('node_id')).unionByName(e.select(F.col('source_node_id').alias('node_id'))).unionByName(e.select(F.col('target_node_id').alias('node_id'))).filter('node_id IS NOT NULL').distinct()
    return nodes.join(i.select(F.col('asset_id').alias('node_id'),'asset_name','asset_type','asset_group','inventory_status','is_protected'),'node_id','left').withColumn('asset_type',F.coalesce('asset_type',F.split('node_id',':')[0])).withColumn('inventory_status',F.coalesce('inventory_status',F.lit('UNRESOLVED')))
