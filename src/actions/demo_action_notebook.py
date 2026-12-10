# Databricks notebook source
"""Explicit pause/rollback demonstration on the one disposable bundle-owned job only.
Never maps fictional zombie IDs to real jobs or executes general recommendations.
"""
import sys
import json
import hashlib
from datetime import datetime, timezone, timedelta
from uuid import uuid4
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.jobs import JobSettings, CronSchedule

keys=('project_root','catalog','schema','demo_schema','demo_job_id','demo_marker','operation','evidence_lag_hours','confirm_demo_isolation')
for key in keys: dbutils.widgets.text(key,'')
p={key:dbutils.widgets.get(key) for key in keys}
sys.path.insert(0,p['project_root'])
from src.common import table, identifier
from src.actions.review_policy import is_demo_job, owner_from_acl

if p['confirm_demo_isolation'].lower()!='true':
    raise RuntimeError('Confirm the disposable fixture has no real consumers before requesting or executing this action')
if p['schema']==p['demo_schema']: raise ValueError('Demo schema must be separate')
for k in ('catalog','schema','demo_schema'): identifier(p[k])
if p['operation'] not in ('request_pause','pause','request_rollback','rollback'):
    raise ValueError('Choose request_pause, pause, request_rollback or rollback')
spark.conf.set('spark.sql.session.timeZone','UTC')
now=datetime.now(timezone.utc).replace(tzinfo=None)
marker_table=f"{p['catalog']}.{p['demo_schema']}.zh_demo_marker"
if [r.marker for r in spark.read.table(marker_table).limit(2).collect()] != [p['demo_marker']]:
    raise RuntimeError('Demo schema marker does not match deployment')
w=WorkspaceClient(); jid=int(p['demo_job_id'])
asset=f'JOB:{w.get_workspace_id()}:{jid}'
actor=spark.sql('SELECT current_user() AS identity').first().identity
reqs=table(p,'review_requests'); history=table(p,'action_history')


def verify_job():
    job=w.jobs.get(job_id=jid)
    s=job.settings.as_dict()
    if not is_demo_job(s,p['demo_marker']): raise RuntimeError('Refusing non-demo job or unsupported trigger')
    tasks=s.get('tasks') or []
    # This job has one known disposable notebook task. Refuse if task configuration changed.
    if len(tasks)!=1 or tasks[0].get('notebook_task',{}).get('base_parameters',{}).get('branch')!='pause_demo':
        raise RuntimeError('Demo task configuration changed')
    task=tasks[0]['notebook_task']; parameters=task.get('base_parameters',{})
    expected_path=p['project_root'].rstrip('/')+'/src/demo/run_demo_workload'
    if parameters.get('catalog')!=p['catalog'] or parameters.get('demo_schema')!=p['demo_schema'] or parameters.get('demo_marker')!=p['demo_marker'] or task.get('notebook_path') not in (expected_path,expected_path+'.py'):
        raise RuntimeError('Demo task does not point to the configured disposable schema/notebook')
    owner=owner_from_acl(w.jobs.get_permissions(job_id=str(jid)).as_dict().get('access_control_list'))
    if not owner or owner.lower()!=actor.lower(): raise RuntimeError('Run the demo action as its verified job owner')
    if next(iter(w.jobs.list_runs(job_id=jid,active_only=True)),None) is not None:
        raise RuntimeError('Demo job has an active run; no changes made')
    return s,owner


def append_event(request,operation,status,before,after,detail):
    spark.createDataFrame([(str(uuid4()),request,asset,operation,status,actor,now,
                           json.dumps(before,sort_keys=True) if before else None,
                           json.dumps(after,sort_keys=True) if after else None,detail)],
      'action_id string, request_id string, asset_id string, operation string, status string, actor string, recorded_at timestamp, previous_configuration string, new_configuration string, detail string').write.mode('append').saveAsTable(history)


def load_rows(sql,args): return spark.sql(sql,args=args).collect()


def change_status(request,status):
    spark.sql(f'UPDATE {reqs} SET action_status=:status WHERE request_id=:id',args={'status':status,'id':request})


s,owner=verify_job(); current=s['schedule']; op=p['operation']; operation='ROLLBACK' if 'rollback' in op else 'PAUSE'
base=hashlib.sha256(f"{asset}|{p['demo_marker']}|{operation}".encode()).hexdigest()
request='demo-'+base
if op.startswith('request_'):
    if operation=='PAUSE':
        if current.get('pause_status')!='UNPAUSED':
            raise RuntimeError('Explicitly unpause the disposable demo schedule in Jobs UI first, then request pause')
        proposed={**current,'pause_status':'PAUSED'}
    else:
        previous=load_rows(f"SELECT * FROM {history} WHERE asset_id=:asset AND operation='PAUSE' AND status='SUCCEEDED' ORDER BY recorded_at DESC LIMIT 2",{'asset':asset})
        if len(previous)!=1 or current!=json.loads(previous[0].new_configuration):
            raise RuntimeError('No unique successful pause, or schedule changed since pause')
        proposed=json.loads(previous[0].previous_configuration)
    existing=load_rows(f'SELECT request_id FROM {reqs} WHERE request_id=:id',{'id':request})
    if existing: raise RuntimeError('One pause/rollback demonstration per deployed demo job; request already exists')
    # Store the exact before/after schedule before exposing a request.
    append_event(request,operation,'REQUESTED',current,proposed,'Explicit disposable-fixture test, not a live zombie finding')
    spark.sql(f'''INSERT INTO {reqs} (request_id,recommendation_id,asset_id,asset_name,owner,recommended_action,
       detection_reason,source_mode,evaluated_at,last_seen_at,is_current,decision,notification_status,action_status)
       VALUES (:id,:id,:asset,:name,:owner,:operation,:reason,'demo_action',current_timestamp(),current_timestamp(),true,'PENDING','INBOX','NOT_EXECUTED')''',
       args={'id':request,'asset':asset,'name':s['name'],'owner':owner,'operation':'DEMO_'+operation,
             'reason':'Explicit test of a disposable job; verify demo isolation before approving. Not a historical zombie finding.'})
    print('Review request created. Approve it in the owner app before executing.')
else:
    rows=load_rows(f'SELECT * FROM {reqs} WHERE request_id=:id',{'id':request})
    events=load_rows(f'SELECT * FROM {history} WHERE request_id=:id',{'id':request})
    if len(rows)!=1 or len(events)!=1 or events[0].status!='REQUESTED':
        raise RuntimeError('Missing/ambiguous request or operation already attempted')
    r=rows[0]; event=events[0]
    if (r.source_mode!='demo_action' or r.asset_id!=asset or r.owner.lower()!=owner.lower() or not r.reviewer or r.reviewer.lower()!=owner.lower() or
        not r.is_current or r.decision!='APPROVED' or r.action_status!='NOT_EXECUTED' or
        r.reviewed_evaluated_at!=r.evaluated_at or not r.decision_at or r.decision_at<now-timedelta(hours=int(p['evidence_lag_hours'])) or
        r.evaluated_at<now-timedelta(hours=int(p['evidence_lag_hours']))):
        raise RuntimeError('Fresh explicit owner approval required')
    previous=json.loads(event.previous_configuration); proposed=json.loads(event.new_configuration)
    if current!=previous: raise RuntimeError('Job schedule changed since request; no update')
    # Verify again immediately before the update. This is a disposable demo, not a production dependency guarantee.
    if verify_job()[0]['schedule']!=previous: raise RuntimeError('Schedule changed during verification')
    change_status(request,'EXECUTING')
    append_event(request,operation,'STARTED',previous,proposed,'Owner approved; settings and active runs rechecked')
    try:
        w.jobs.update(job_id=jid,new_settings=JobSettings(schedule=CronSchedule.from_dict(proposed)))
        if w.jobs.get(job_id=jid).settings.as_dict().get('schedule')!=proposed:
            raise RuntimeError('Post-update verification failed')
    except Exception as exc:
        append_event(request,operation,'VERIFY_REQUIRED',previous,proposed,type(exc).__name__)
        change_status(request,'VERIFY_REQUIRED')
        raise
    append_event(request,operation,'SUCCEEDED',previous,proposed,'Schedule update verified')
    change_status(request,'SUCCEEDED')
    print(f'{operation} verified for the disposable demo job only.')
