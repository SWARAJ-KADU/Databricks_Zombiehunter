# Databricks notebook source
"""Actual object and basic output assertions; does not certify historical inactivity."""
import re
from databricks.sdk import WorkspaceClient
keys=('catalog','demo_schema','active_job_id','unused_job_id','dormant_job_id','shared_job_id','pause_job_id','demo_pipeline_id','active_dashboard_id','unused_dashboard_id','demo_marker')
for k in keys: dbutils.widgets.text(k,'')
p={k:dbutils.widgets.get(k) for k in keys}
if not all(re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*',p[k]) for k in ('catalog','demo_schema')):
    raise ValueError('Invalid namespace')
ns=f"{p['catalog']}.{p['demo_schema']}"
# Only read the marker, not the business outputs, to avoid creating false consumer evidence.
assert [r.marker for r in spark.read.table(ns+'.zh_demo_marker').limit(2).collect()]==[p['demo_marker']]
types={r.table_name:r.table_type for r in spark.sql(f'SELECT table_name,table_type FROM {p["catalog"]}.information_schema.tables WHERE table_schema = :sch',args={'sch':p['demo_schema']}).collect()}
for name in ('shared_orders','active_output','unused_output','dormant_output','shared_job_active','shared_job_unused','pause_demo_output','protected_table'):
    assert types[name] in ('MANAGED','BASE TABLE'), (name,types[name])
for name in ('active_view','unused_view','isolated_view'):
    assert types[name]=='VIEW',name
for name in ('demo_active_mv','demo_unused_mv'):
    assert types[name]=='MATERIALIZED_VIEW',name
assert types['demo_unused_stream']=='STREAMING_TABLE'
w=WorkspaceClient()
for key in ('active_job_id','unused_job_id','dormant_job_id','shared_job_id','pause_job_id'):
    assert w.jobs.get(job_id=int(p[key])).settings.tags['zombiehunter.demo']==p['demo_marker']
assert w.pipelines.get(pipeline_id=p['demo_pipeline_id']).pipeline_id==p['demo_pipeline_id']
for key in ('active_dashboard_id','unused_dashboard_id'):
    assert w.lakeview.get(dashboard_id=p[key]).dashboard_id==p[key]
print('PASS: actual UC relation types, job configuration, pipeline and dashboard objects exist. Historical activity not asserted.')
