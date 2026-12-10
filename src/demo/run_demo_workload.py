# Databricks notebook source
import re
for key in ('catalog','demo_schema','branch','demo_marker'):
    dbutils.widgets.text(key,'')
cat,sch,branch=[dbutils.widgets.get(k) for k in ('catalog','demo_schema','branch')]
if not all(re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*',v) for v in (cat,sch)):
    raise ValueError('Invalid demo namespace')
if not dbutils.widgets.get('demo_marker') or [r.marker for r in spark.read.table(f'{cat}.{sch}.zh_demo_marker').limit(2).collect()] != [dbutils.widgets.get('demo_marker')]:
    raise RuntimeError('Demo schema marker does not match deployment')
outputs={'active':['active_output'],'unused':['unused_output'],'dormant':['dormant_output'],'pause_demo':['pause_demo_output'],'shared':['shared_job_active','shared_job_unused']}
for output in outputs[branch]:
    spark.sql(f'INSERT OVERWRITE {cat}.{sch}.{output} SELECT * FROM {cat}.{sch}.shared_orders')
