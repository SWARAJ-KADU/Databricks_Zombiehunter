# Databricks notebook source
import sys
for key in ('project_root','catalog','schema'):
    dbutils.widgets.text(key, '')
sys.path.insert(0,dbutils.widgets.get('project_root'))
from src.common import table
settings = {k:dbutils.widgets.get(k) for k in ('catalog','schema')}
# Read-only aggregate, no owner names or notes exposed to Genie.
spark.sql(f'''CREATE OR REPLACE VIEW {table(settings,'review_status_view')} AS
SELECT asset_id, recommended_action, source_mode, decision, notification_status, action_status,
       evaluated_at, last_seen_at FROM {table(settings,'review_requests')} WHERE is_current''')
