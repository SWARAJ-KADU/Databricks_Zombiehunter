# Databricks notebook source
"""Optional HTTPS notification gateway. Default mode is the persistent in-app inbox."""
import sys
import json
from urllib.parse import urlsplit
from urllib.request import Request, urlopen
from pyspark.sql import functions as F

for key in ('project_root','catalog','schema','notification_mode','notification_secret_scope','notification_secret_key','max_graph_nodes','evidence_lag_hours'):
    dbutils.widgets.text(key, '')
settings = {k: dbutils.widgets.get(k) for k in ('catalog','schema','notification_mode','notification_secret_scope','notification_secret_key','max_graph_nodes','evidence_lag_hours')}
sys.path.insert(0, dbutils.widgets.get('project_root'))
from src.common import table

mode = settings['notification_mode']
if mode not in ('inbox','webhook'):
    raise ValueError('notification_mode must be inbox or webhook')
if mode == 'inbox':
    print('Owner inbox is ready; external notification delivery is disabled.')
else:
    if not settings['notification_secret_scope'] or not settings['notification_secret_key']:
        raise ValueError('Configure notification gateway secret scope and key')
    url = dbutils.secrets.get(settings['notification_secret_scope'], settings['notification_secret_key'])
    if urlsplit(url).scheme != 'https' or not urlsplit(url).hostname:
        raise ValueError('HTTPS notification gateway required')
    target = table(settings, 'review_requests')
    # Never send fictional data or unresolved owners to external services.
    lag=int(settings['evidence_lag_hours'])
    if lag<=0: raise ValueError('Invalid evidence age')
    pending = spark.read.table(target).filter(F.expr(f'evaluated_at >= current_timestamp() - INTERVAL {lag} HOURS')).filter("source_mode='live' AND is_current AND decision='PENDING' AND notification_status='INBOX'")
    limit = int(settings['max_graph_nodes'])
    rows = pending.limit(limit + 1).collect()
    if len(rows) > limit:
        raise RuntimeError('Notification limit exceeded')
    for row in rows:
        r = row.asDict()
        payload = {k: r[k] for k in ('request_id','owner','asset_id','asset_name','recommended_action','estimated_monthly_savings','cost_currency')}
        # Mark in-flight before sending. Ambiguous network errors require manual reconciliation;
        # gateway must deduplicate by request_id / Idempotency-Key.
        args = {'id': r['request_id']}
        spark.sql(f"UPDATE {target} SET notification_status='SENDING', notification_attempt_at=current_timestamp() WHERE request_id=:id AND is_current AND decision='PENDING' AND notification_status='INBOX'", args=args)
        claimed=spark.sql(f"SELECT notification_status, is_current, decision FROM {target} WHERE request_id=:id",args=args).collect()
        if len(claimed)!=1 or claimed[0].notification_status!='SENDING' or not claimed[0].is_current or claimed[0].decision!='PENDING':
            continue
        status, error = 'GATEWAY_ACCEPTED', None
        try:
            request = Request(url, data=json.dumps(payload, default=str).encode(), method='POST', headers={'Content-Type':'application/json','Idempotency-Key':r['request_id']})
            with urlopen(request, timeout=10) as response:
                if not 200 <= response.status < 300:
                    raise RuntimeError('Gateway did not accept request')
        except Exception as exc:
            status, error = 'DELIVERY_UNCERTAIN', type(exc).__name__
        spark.sql(f'UPDATE {target} SET notification_status=:status, notification_error=:error WHERE request_id=:id AND notification_status=\'SENDING\'', args={**args,'status':status,'error':error})
