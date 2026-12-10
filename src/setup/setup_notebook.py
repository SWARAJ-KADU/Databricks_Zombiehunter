# Databricks notebook source
"""Create schemas and generate synthetic system-table inputs. Live mode only initializes controls."""
import sys
from datetime import datetime, timezone, timedelta
from decimal import Decimal
dbutils.widgets.text("project_root", "")
sys.path.insert(0, dbutils.widgets.get("project_root"))
from src.common import namespace, table, config, POLICY_KEYS
from src.setup.mock_schema import MOCK_SCHEMAS

settings = {}
for key in ("catalog", "schema", "source_mode", "internal_node_ids", *POLICY_KEYS):
    dbutils.widgets.text(key, "")
    settings[key] = dbutils.widgets.get(key)
cfg = config(settings)
spark.conf.set('spark.sql.session.timeZone','UTC')
spark.sql(f'CREATE SCHEMA IF NOT EXISTS {namespace(settings)}')
# A dedicated schema must not mix synthetic certification with live sources.
mode_table = table(settings, 'zh_source_mode')
if spark.catalog.tableExists(mode_table):
    modes = [row.source_mode for row in spark.read.table(mode_table).limit(2).collect()]
    if modes != [cfg['source_mode']]:
        raise ValueError('Use a fresh schema when changing source_mode.')
else:
    spark.createDataFrame([(cfg['source_mode'],)], 'source_mode string').write.format('delta').saveAsTable(mode_table)
now=datetime.now(timezone.utc).replace(tzinfo=None)

def save(name, rows, schema, overwrite=True):
    target=table(settings, name)
    if not overwrite and spark.catalog.tableExists(target): return
    spark.createDataFrame(rows,schema).write.format('delta').mode('overwrite').option('overwriteSchema','true').saveAsTable(target)

coverage_schema='source_name string, coverage_start timestamp, coverage_end timestamp, verified_at timestamp, is_complete boolean, verification_note string'
storage_schema='asset_id string, size_in_bytes long, price_per_gib_month decimal(18,9), storage_currency string, snapshot_timestamp timestamp, reclaimable_fraction decimal(8,6), exclusive_storage boolean, storage_location string'
if cfg['source_mode']=='live':
    save('evidence_coverage',[],coverage_schema,False)
    save('storage_metrics',[],storage_schema,False)
else:
    # Fictional catalog/object names, not real UC assets. No external system tables are read.
    a='demo-account'; w='1001'; meta='demo-metastore'
    cat, sch = namespace(settings).split('.')  # Fictional relation names use the supplied namespace.
    def t(days=0,hours=0):return now-timedelta(days=days,hours=hours)
    def full(n):return f'{cat}.{sch}.{n}'
    def entity(job=None,pipeline=None,dashboard=None):
        return dict(job_info=dict(job_id=job,job_run_id=None) if job else None,dlt_pipeline_info=dict(dlt_pipeline_id=pipeline,dlt_update_id=None) if pipeline else None,dashboard_id=dashboard)
    types={'shared_raw':'MANAGED','active_output':'VIEW','dead_stage':'MANAGED','dead_mv':'MATERIALIZED_VIEW','dead_stream':'STREAMING_TABLE','dormant_out':'MANAGED','isolated_view':'VIEW','protected_table':'MANAGED','new_table':'MANAGED','uncertain_table':'MANAGED','cycle_a':'MANAGED','cycle_b':'MANAGED','shared_job_active':'MANAGED','shared_job_unused':'MANAGED','unpriced_output':'MANAGED'}
    rows={name:[] for name in MOCK_SCHEMAS}
    for n,typ in types.items():
        rows['mock_tables'].append(dict(TABLE_CATALOG=cat,TABLE_SCHEMA=sch,TABLE_NAME=n,TABLE_TYPE=typ,TABLE_OWNER='demo-owner',COMMENT='Synthetic asset',CREATED=t(5 if n=='new_table' else 200),LAST_ALTERED=t(5 if n=='new_table' else 150),DATA_SOURCE_FORMAT='DELTA' if typ!='VIEW' else None,STORAGE_PATH=f's3://fictional/{n}' if typ!='VIEW' else None))
    rows['mock_table_tags']=[dict(CATALOG_NAME=cat,SCHEMA_NAME=sch,TABLE_NAME='protected_table',TAG_NAME='zombiehunter_protect',TAG_VALUE='true')]
    for jid,name in [('501','active_job'),('502','running_unused_job'),('503','dormant_job'),('504','deleted_job'),('505','shared_output_job'),('506','unpriced_job')]:
        rows['mock_jobs'].append(dict(account_id=a,workspace_id=w,job_id=jid,name=name,creator_user_name='demo-creator',run_as_user_name='demo-runner',tags={},trigger_type='PERIODIC',paused=False,create_time=t(200),change_time=t(150)))
        if jid=='504': rows['mock_jobs'].append(dict(account_id=a,workspace_id=w,job_id=jid,name=name,tags={},create_time=t(200),change_time=t(10),delete_time=t(10)))
    rows['mock_pipelines']=[dict(account_id=a,workspace_id=w,pipeline_id='p001',name='unused_refresh_pipeline',pipeline_type='WORKSPACE',created_by='demo-creator',run_as='demo-runner',tags={},settings=dict(continuous=False,serverless=True),configuration={},create_time=t(200),change_time=t(150))]
    def lineage(src,dst,days,job=None,pipeline=None,dashboard=None,statement=None):
        i=str(len(rows['mock_table_lineage'])+1); et=t(days)
        def typ(n):return ('TABLE' if types[n]=='MANAGED' else types[n]) if n else None
        r=dict(account_id=a,workspace_id=w,metastore_id=meta,entity_metadata=entity(job,pipeline,dashboard),event_time=et,event_date=et.date(),record_id='r'+i,event_id='e'+i,statement_id=statement,direct_access=True)
        for side,n in [('source',src),('target',dst)]:
            r.update({f'{side}_table_full_name':full(n) if n else None,f'{side}_table_catalog':cat if n else None,f'{side}_table_schema':sch if n else None,f'{side}_table_name':n,f'{side}_type':typ(n)})
        rows['mock_table_lineage'].append(r)
    lineage('shared_raw','active_output',1,job='501')
    lineage('active_output',None,1,dashboard='701',statement='q1')
    lineage('shared_raw','dead_stage',1,job='502')
    lineage('dead_stage','dead_mv',1,pipeline='p001')
    lineage('dead_stage','dead_stream',1,pipeline='p001')
    lineage('shared_raw','dormant_out',120,job='503')
    lineage('uncertain_table',None,1)
    lineage('shared_raw','shared_job_active',1,job='505')
    lineage('shared_raw','shared_job_unused',1,job='505')
    lineage('shared_job_active',None,1,dashboard='702',statement='q2')
    lineage('shared_raw','unpriced_output',1,job='506')
    lineage('cycle_a','cycle_b',100); lineage('cycle_b','cycle_a',100)
    rows['mock_history']=[dict(account_id=a,workspace_id=w,statement_id='q1',execution_status='FINISHED',statement_type='SELECT',query_source=dict(dashboard_id='701'),start_time=t(1),end_time=t(1),update_time=t(1),read_rows=100)]
    rows['mock_history'].append(dict(account_id=a,workspace_id=w,statement_id='q2',execution_status='FINISHED',statement_type='SELECT',query_source=dict(dashboard_id='702'),start_time=t(1),end_time=t(1),update_time=t(1),read_rows=10))
    for jid,day in [('501',1),('502',1),('503',120),('505',1),('506',1)]:
        rows['mock_job_run_timeline'].append(dict(account_id=a,workspace_id=w,job_id=jid,run_id='run'+jid,period_start_time=t(day,hours=1),period_end_time=t(day),result_state='SUCCESS',compute_ids=['c1']))
    rows['mock_pipeline_update_timeline']=[dict(account_id=a,workspace_id=w,pipeline_id='p001',update_id='u1',period_start_time=t(1,hours=1),period_end_time=t(1),result_state='COMPLETED')]
    rows['mock_list_prices']=[dict(account_id=a,sku_name='DEMO_DBU',cloud='DEMO',currency_code='USD',usage_unit='DBU',pricing=dict(default='0.40',effective_list=dict(default='0.40')),price_start_time=t(200),price_end_time=t(15)),dict(account_id=a,sku_name='DEMO_DBU',cloud='DEMO',currency_code='USD',usage_unit='DBU',pricing=dict(default='0.50',effective_list=dict(default='0.50')),price_start_time=t(15))]
    for rid,day,qty,job,pipeline,record_type in [('b1',20,100,'502',None,'ORIGINAL'),('b2',20,-100,'502',None,'RETRACTION'),('b3',20,80,'502',None,'RESTATEMENT'),('b4',5,40,'502',None,'ORIGINAL'),('b5',5,60,'502','p001','ORIGINAL'),('b6',5,100,'501',None,'ORIGINAL')]:
        rows['mock_usage'].append(dict(record_id=rid,account_id=a,workspace_id=w,sku_name='DEMO_DBU',cloud='DEMO',usage_start_time=t(day,hours=1),usage_end_time=t(day),usage_date=t(day).date(),usage_unit='DBU',usage_quantity=Decimal(qty),usage_metadata=dict(job_id=job,dlt_pipeline_id=pipeline),record_type=record_type,ingestion_date=t(day).date(),usage_type='COMPUTE'))
    rows['mock_usage'].append(dict(record_id='missing-price',account_id=a,workspace_id=w,sku_name='UNPRICED_DEMO',cloud='DEMO',usage_start_time=t(5,hours=1),usage_end_time=t(5),usage_date=t(5).date(),usage_unit='DBU',usage_quantity=Decimal(10),usage_metadata=dict(job_id='506'),record_type='ORIGINAL',ingestion_date=t(5).date(),usage_type='COMPUTE'))
    rows['mock_usage'].append(dict(record_id='shared-job-cost',account_id=a,workspace_id=w,sku_name='DEMO_DBU',cloud='DEMO',usage_start_time=t(5,hours=1),usage_end_time=t(5),usage_date=t(5).date(),usage_unit='DBU',usage_quantity=Decimal(20),usage_metadata=dict(job_id='505'),record_type='ORIGINAL',ingestion_date=t(5).date(),usage_type='COMPUTE'))
    for name,schema in MOCK_SCHEMAS.items():save(name,rows[name],schema)
    save('evidence_coverage',[dict(source_name=n,coverage_start=t(200),coverage_end=now,verified_at=now,is_complete=True,verification_note='Synthetic fixture only') for n in ('lineage','query_history','inventory','consumer_visibility','job_runs','pipeline_updates','billing')],coverage_schema)
    save('storage_metrics',[dict(asset_id='MATERIALIZED_VIEW:'+full('dead_mv'),size_in_bytes=100*1073741824,price_per_gib_month=Decimal('0.025'),storage_currency='USD',snapshot_timestamp=now,reclaimable_fraction=Decimal('1'),exclusive_storage=True,storage_location='fictional://dead_mv')],storage_schema)
# Persistent review controls are not materialized views.
from src.actions.init_controls import initialize
initialize(spark, settings)
