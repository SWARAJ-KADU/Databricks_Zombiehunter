# Databricks notebook source
"""Demonstrate approved/rejected synthetic recommendations without modifying any real asset."""
import sys
for key in ('project_root','catalog','schema','source_mode'):
    dbutils.widgets.text(key,'')
sys.path.insert(0,dbutils.widgets.get('project_root'))
from src.common import table
p={k:dbutils.widgets.get(k) for k in ('catalog','schema','source_mode')}
if p['source_mode']!='synthetic':
    raise RuntimeError('This task is only for fictional recommendations')
r=table(p,'review_requests'); h=table(p,'action_history')
# Idempotent event IDs; the audit write precedes state update so a retry can reconcile.
spark.sql(f'''MERGE INTO {h} t USING (
 SELECT sha2(concat(request_id, ':simulation'),256) AS action_id,request_id,asset_id,
 'SIMULATE_RECOMMENDATION' AS operation,'SIMULATED' AS status,reviewer AS actor,
 current_timestamp() AS recorded_at,CAST(NULL AS STRING) AS previous_configuration,
 CAST(NULL AS STRING) AS new_configuration,'No real resource was modified' AS detail
 FROM {r} WHERE source_mode='synthetic' AND is_current AND decision='APPROVED' AND action_status='NOT_EXECUTED'
) s ON t.action_id=s.action_id WHEN NOT MATCHED THEN INSERT *''')
spark.sql(f'''MERGE INTO {r} t USING (SELECT DISTINCT request_id FROM {h}
 WHERE operation='SIMULATE_RECOMMENDATION' AND status='SIMULATED') s ON t.request_id=s.request_id
 WHEN MATCHED AND t.source_mode='synthetic' AND t.decision='APPROVED' AND t.is_current AND t.action_status='NOT_EXECUTED'
 THEN UPDATE SET t.action_status='SIMULATED' ''')
