# Databricks notebook source
"""Resolve owners and create one durable review per materially distinct recommendation."""
import sys
from datetime import datetime, timezone
from decimal import Decimal
from pyspark.sql import functions as F
from databricks.sdk import WorkspaceClient

for key in ('project_root','catalog','schema','source_mode','max_graph_nodes'):
    dbutils.widgets.text(key, '')
settings = {k: dbutils.widgets.get(k) for k in ('catalog','schema','source_mode','max_graph_nodes')}
sys.path.insert(0, dbutils.widgets.get('project_root'))
from src.common import table
from src.actions.review_policy import owner_from_acl, request_id

w = WorkspaceClient()
workspace = str(w.get_workspace_id()) if settings['source_mode'] == 'live' else None
actor = spark.sql('SELECT current_user() AS user').first().user
now = datetime.now(timezone.utc).replace(tzinfo=None)
spark.conf.set('spark.sql.session.timeZone','UTC')
recs = spark.read.table(table(settings, 'optimization_recommendations_gold'))
limit = int(settings['max_graph_nodes'])
rows = recs.limit(limit + 1).collect()
if len(rows) > limit:
    raise RuntimeError('Too many recommendations for bounded owner resolution')
output = []
for row in rows:
    r = row.asDict(recursive=True)
    owner = r['owner']
    if settings['source_mode'] == 'synthetic':
        # Assign fictional assets to the installing user, never a fictional email address.
        owner = actor
    elif r['asset_type'] in ('JOB','PIPELINE'):
        owner = None
        parts = r['asset_id'].split(':', 2)
        if len(parts) == 3 and parts[1] == workspace:
            try:
                response = (w.jobs.get_permissions(job_id=parts[2]) if parts[0] == 'JOB'
                            else w.pipelines.get_permissions(pipeline_id=parts[2]))
                owner = owner_from_acl(response.as_dict().get('access_control_list'))
            except Exception as exc:
                # Missing privileges are not evidence of ownership.
                print(f"Owner unresolved for {r['asset_id']}: {type(exc).__name__}")
    elif ':' in r['asset_id']:
        # Re-read current UC ownership, rather than relying on an older inventory snapshot.
        try:
            owner = w.tables.get(full_name=r['asset_id'].split(':',1)[1]).owner
        except Exception as exc:
            owner = None
            print(f"UC owner unresolved for {r['asset_id']}: {type(exc).__name__}")
    amount = r['estimated_monthly_savings']
    output.append((request_id(r, owner), r['recommendation_id'], r['asset_id'], r['asset_name'], owner,
                   r['recommended_action'], r['detection_reason'], r['source_mode'],
                   Decimal(str(amount)) if amount is not None else None, r['cost_currency'],
                   r['evaluated_at'], now, True, 'PENDING' if owner else 'OWNER_UNRESOLVED',
                   'INBOX' if owner else 'OWNER_UNRESOLVED', 'NOT_EXECUTED'))

schema = '''request_id string, recommendation_id string, asset_id string, asset_name string,
owner string, recommended_action string, detection_reason string, source_mode string,
estimated_monthly_savings decimal(28,8), cost_currency string, evaluated_at timestamp,
last_seen_at timestamp, is_current boolean, decision string, notification_status string, action_status string'''
spark.createDataFrame(output, schema).createOrReplaceTempView('incoming_reviews')
# A single merge preserves existing decisions and notification state, and closes disappeared candidates.
spark.sql(f'''MERGE INTO {table(settings, 'review_requests')} t USING incoming_reviews s
ON t.request_id=s.request_id
WHEN MATCHED THEN UPDATE SET t.last_seen_at=s.last_seen_at, t.evaluated_at=s.evaluated_at,
 t.is_current=true, t.estimated_monthly_savings=s.estimated_monthly_savings, t.cost_currency=s.cost_currency
WHEN NOT MATCHED THEN INSERT (request_id,recommendation_id,asset_id,asset_name,owner,recommended_action,
 detection_reason,source_mode,estimated_monthly_savings,cost_currency,evaluated_at,last_seen_at,is_current,
 decision,notification_status,action_status)
 VALUES (s.request_id,s.recommendation_id,s.asset_id,s.asset_name,s.owner,s.recommended_action,
 s.detection_reason,s.source_mode,s.estimated_monthly_savings,s.cost_currency,s.evaluated_at,s.last_seen_at,true,
 s.decision,s.notification_status,s.action_status)
WHEN NOT MATCHED BY SOURCE AND t.source_mode IN ('synthetic','live') THEN UPDATE SET t.is_current=false''')
print(f'{len(output)} current recommendations synchronized into the owner inbox.')
