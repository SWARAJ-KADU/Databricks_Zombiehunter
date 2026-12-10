# Databricks notebook source
"""Runtime assertions over actual Gold outputs, with default synthetic thresholds and pricing."""
import sys
from decimal import Decimal
for key in ('project_root','catalog','schema','source_mode'):
    dbutils.widgets.text(key,'')
sys.path.insert(0,dbutils.widgets.get('project_root'))
from src.common import table
p={k:dbutils.widgets.get(k) for k in ('catalog','schema','source_mode')}
if p['source_mode']!='synthetic':
    raise ValueError('Scenario assertions require synthetic mode and default policy variables')

def read(name): return spark.read.table(table(p,name))

health={r.asset_name:r.asDict() for r in read('asset_health_gold').collect() if r.asset_name}
expected={
 'shared_raw':'PROTECTED','active_job':'PROTECTED','active_output':'ACTIVE',
 'running_unused_job':'ZOMBIE_CANDIDATE','unused_refresh_pipeline':'ZOMBIE_CANDIDATE',
 'dead_stage':'ZOMBIE_CANDIDATE','dead_mv':'ZOMBIE_CANDIDATE','dead_stream':'ZOMBIE_CANDIDATE',
 'dormant_job':'ZOMBIE_CANDIDATE','new_table':'REVIEW_REQUIRED','protected_table':'PROTECTED',
 'uncertain_table':'REVIEW_REQUIRED','isolated_view':'ZOMBIE_CANDIDATE','shared_output_job':'PROTECTED',
 'shared_job_active':'ACTIVE','shared_job_unused':'ZOMBIE_CANDIDATE','unpriced_job':'ZOMBIE_CANDIDATE'}
for name,status in expected.items():
    assert health[name]['health_status']==status, f'{name}: {health[name]["health_status"]} expected {status}'
assert 'deleted_job' not in health
assert health['cycle_a']['has_cycle'] and health['cycle_b']['has_cycle']
assert health['running_unused_job']['zombie_category']=='RUNNING_UNUSED_JOB'
assert health['dormant_job']['zombie_category']=='DORMANT_JOB'
assert health['dead_mv']['zombie_category']=='UNUSED_MATERIALIZED_VIEW'
chain=health['running_unused_job']['chain_id']
assert chain and all(health[n]['chain_id']==chain for n in ('dead_stage','unused_refresh_pipeline','dead_mv','dead_stream'))
assert health['running_unused_job']['chain_asset_count']==5
cost={r.asset_id:r.asDict() for r in read('asset_cost_impact_gold').collect()}
for name,amount in [('running_unused_job','52'),('unused_refresh_pipeline','30'),('dead_mv','2.5')]:
    assert cost[health[name]['asset_id']]['estimated_monthly_savings']==Decimal(amount),name
assert cost[health['shared_output_job']['asset_id']]['estimated_monthly_savings'] is None
assert cost[health['unpriced_job']['asset_id']]['estimated_monthly_savings'] is None
chains={r.chain_id:r.asDict() for r in read('dead_dependency_chains_gold').collect()}
assert Decimal(str(chains[chain]['estimated_monthly_savings']))==Decimal('84.50')
requests=read('review_requests').filter("source_mode='synthetic' AND is_current")
assert not requests.filter('owner IS NULL').limit(1).count()
assert not requests.groupBy('request_id').count().filter('count > 1').limit(1).count()
assert requests.count()==read('optimization_recommendations_gold').count()
print('PASS: synthetic detection, chain membership, pricing, and owner inbox assertions')
