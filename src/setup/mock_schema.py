"""Synthetic schemas contain only fields read by Bronze."""
MOCK_SCHEMAS = {'mock_tables': '`TABLE_CATALOG` string, `TABLE_SCHEMA` string, `TABLE_NAME` string, `TABLE_TYPE` string, '
                '`TABLE_OWNER` string, `CREATED` timestamp, `LAST_ALTERED` timestamp',
 'mock_table_tags': '`CATALOG_NAME` string, `SCHEMA_NAME` string, `TABLE_NAME` string, `TAG_NAME` string, '
                    '`TAG_VALUE` string',
 'mock_list_prices': '`account_id` string, `sku_name` string, `cloud` string, `currency_code` string, '
                     '`usage_unit` string, `pricing` '
                     'struct<default:string,promotional:struct<default:string>,effective_list:struct<default:string>>, '
                     '`price_start_time` timestamp, `price_end_time` timestamp',
 'mock_table_lineage': '`account_id` string, `metastore_id` string, `workspace_id` string, `entity_type` '
                       'string, `entity_id` string, `entity_metadata` '
                       'struct<job_info:struct<job_id:string,job_run_id:string>,dlt_pipeline_info:struct<dlt_pipeline_id:string,dlt_update_id:string>,dashboard_id:string,legacy_dashboard_id:string,notebook_id:string,sql_query_id:string,genie_space_id:string,alert_id:string>, '
                       '`source_table_full_name` string, `source_table_catalog` string, '
                       '`source_table_schema` string, `source_path` string, `target_table_full_name` string, '
                       '`target_table_catalog` string, `target_table_schema` string, `target_path` string, '
                       '`event_time` timestamp, `statement_id` string, `record_id` string, `event_id` string',
 'mock_jobs': '`account_id` string, `workspace_id` string, `job_id` string, `name` string, `tags` '
              'map<string,string>, `create_time` timestamp, `change_time` timestamp, `delete_time` '
              'timestamp, `paused` boolean, `trigger_type` string',
 'mock_job_run_timeline': '`account_id` string, `workspace_id` string, `job_id` string, `run_id` string, '
                          '`period_start_time` timestamp, `period_end_time` timestamp, `result_state` string',
 'mock_usage': '`record_id` string, `account_id` string, `workspace_id` string, `sku_name` string, `cloud` '
               'string, `usage_start_time` timestamp, `usage_end_time` timestamp, `usage_unit` string, '
               '`usage_quantity` decimal(24,9), `usage_metadata` '
               'struct<job_id:string,job_run_id:string,dlt_pipeline_id:string,warehouse_id:string,cluster_id:string>, '
               '`record_type` string',
 'mock_history': '`account_id` string, `workspace_id` string, `statement_id` string, `execution_status` '
                 'string, `query_source` '
                 'struct<job_info:struct<job_id:string,job_run_id:string>,pipeline_info:struct<pipeline_id:string>,dashboard_id:string,legacy_dashboard_id:string,notebook_id:string,sql_query_id:string,genie_space_id:string,alert_id:string>, '
                 '`start_time` timestamp, `update_time` timestamp',
 'mock_pipelines': '`account_id` string, `workspace_id` string, `pipeline_id` string, `name` string, `tags` '
                   'map<string,string>, `create_time` timestamp, `change_time` timestamp, `delete_time` '
                   'timestamp',
 'mock_pipeline_update_timeline': '`account_id` string, `workspace_id` string, `pipeline_id` string, '
                                  '`update_id` string, `period_start_time` timestamp, `period_end_time` '
                                  'timestamp, `result_state` string'}
