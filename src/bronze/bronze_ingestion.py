"""Bronze: snapshot only the system-table fields used by ZombieHunter."""
from pyspark import pipelines as dp
from pyspark.sql import functions as F
from src.common import table, namespace, get


def _source(system_name, mock_name):
    if get(spark, 'source_mode') == 'synthetic':
        return spark.read.table(table(spark, mock_name))
    return spark.read.table(system_name)


def _own_relation(catalog, schema):
    # Exclude the dedicated output schema only in live mode.
    if get(spark, 'source_mode') == 'synthetic':
        return F.lit(False)
    own_catalog, own_schema = namespace(spark).split('.')
    return F.coalesce((catalog == own_catalog) & (schema == own_schema), F.lit(False))


@dp.materialized_view(name='bronze_table_inventory')
def bronze_table_inventory():
    data = _source('system.information_schema.tables', 'mock_tables').select(
        'TABLE_CATALOG', 'TABLE_SCHEMA', 'TABLE_NAME', 'TABLE_TYPE',
        'TABLE_OWNER', 'CREATED', 'LAST_ALTERED',
    )
    data = data.filter((F.col("TABLE_CATALOG") != "system") & ~_own_relation(F.col("TABLE_CATALOG"), F.col("TABLE_SCHEMA")))
    return data

@dp.materialized_view(name='bronze_table_tags')
def bronze_table_tags():
    data = _source('system.information_schema.table_tags', 'mock_table_tags').select(
        'CATALOG_NAME', 'SCHEMA_NAME', 'TABLE_NAME', 'TAG_NAME',
        'TAG_VALUE',
    )
    data = data.filter((F.col("CATALOG_NAME") != "system") & ~_own_relation(F.col("CATALOG_NAME"), F.col("SCHEMA_NAME")))
    return data

@dp.materialized_view(name='bronze_billing_prices')
def bronze_billing_prices():
    data = _source('system.billing.list_prices', 'mock_list_prices').select(
        'account_id', 'sku_name', 'cloud', 'currency_code',
        'usage_unit', 'pricing', 'price_start_time', 'price_end_time',
    )
    return data

@dp.materialized_view(name='bronze_table_lineage')
def bronze_table_lineage():
    data = _source('system.access.table_lineage', 'mock_table_lineage').select(
        'account_id', 'metastore_id', 'workspace_id', 'entity_type',
        'entity_id', 'entity_metadata', 'source_table_full_name', 'source_table_catalog',
        'source_table_schema', 'source_path', 'target_table_full_name', 'target_table_catalog',
        'target_table_schema', 'target_path', 'event_time', 'statement_id',
        'record_id', 'event_id',
    )
    data = data.filter(~(_own_relation(F.col("source_table_catalog"), F.col("source_table_schema")) | _own_relation(F.col("target_table_catalog"), F.col("target_table_schema"))))
    return data

@dp.materialized_view(name='bronze_jobs')
def bronze_jobs():
    data = _source('system.lakeflow.jobs', 'mock_jobs').select(
        'account_id', 'workspace_id', 'job_id', 'name',
        'tags', 'create_time', 'change_time', 'delete_time',
        'paused', 'trigger_type',
    )
    return data

@dp.materialized_view(name='bronze_job_run_timeline')
def bronze_job_run_timeline():
    data = _source('system.lakeflow.job_run_timeline', 'mock_job_run_timeline').select(
        'account_id', 'workspace_id', 'job_id', 'run_id',
        'period_start_time', 'period_end_time', 'result_state',
    )
    return data

@dp.materialized_view(name='bronze_billing_usage')
def bronze_billing_usage():
    data = _source('system.billing.usage', 'mock_usage').select(
        'record_id', 'account_id', 'workspace_id', 'sku_name',
        'cloud', 'usage_start_time', 'usage_end_time', 'usage_unit',
        'usage_quantity', 'usage_metadata', 'record_type',
    )
    return data

@dp.materialized_view(name='bronze_query_history')
def bronze_query_history():
    data = _source('system.query.history', 'mock_history').select(
        'account_id', 'workspace_id', 'statement_id', 'execution_status',
        'query_source', 'start_time', 'update_time',
    )
    return data

@dp.materialized_view(name='bronze_pipelines')
def bronze_pipelines():
    data = _source('system.lakeflow.pipelines', 'mock_pipelines').select(
        'account_id', 'workspace_id', 'pipeline_id', 'name',
        'tags', 'create_time', 'change_time', 'delete_time',
    )
    return data

@dp.materialized_view(name='bronze_pipeline_update_timeline')
def bronze_pipeline_update_timeline():
    data = _source('system.lakeflow.pipeline_update_timeline', 'mock_pipeline_update_timeline').select(
        'account_id', 'workspace_id', 'pipeline_id', 'update_id',
        'period_start_time', 'period_end_time', 'result_state',
    )
    return data
