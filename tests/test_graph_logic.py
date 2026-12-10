import unittest
from datetime import datetime,timedelta
from src.graph.graph_logic import reverse_bfs,components,analyze,coverage_ok

NOW=datetime(2026,12,9,12)
CFG=dict(job_inactivity_days=90,pipeline_inactivity_days=90,table_inactivity_days=60,new_asset_grace_days=30,evidence_lag_hours=48)
COVERAGE=[dict(source_name=n,coverage_start=NOW-timedelta(days=200),coverage_end=NOW,verified_at=NOW,is_complete=True) for n in ('lineage','query_history','inventory','consumer_visibility','job_runs','pipeline_updates')]

def asset(a,kind='MANAGED',group='UC_RELATION',**kwargs):
    return dict(asset_id=a,asset_type=kind,asset_group=group,created_at=NOW-timedelta(days=200),**kwargs)

def run(assets,edges,seeds=(),uncertain=(),coverage=COVERAGE,nodes=()):
    return {r['asset_id']:r for r in analyze(assets,nodes,edges,seeds,uncertain,coverage,NOW,CFG)}

class GraphTests(unittest.TestCase):
    def test_reverse_bfs_cycle_and_long_chain(self):
        edges=[(str(i),str(i+1)) for i in range(100)]+[('50','49')]
        r=reverse_bfs(edges,{'100'});self.assertEqual(r['0'],(100,'100'));self.assertEqual(len(r),101)
    def test_shared_source_active_and_dead_branch(self):
        a=[asset('raw'),asset('active'),asset('dead'),asset('mv','MATERIALIZED_VIEW'),asset('job','JOB','WORKLOAD',last_run_at=NOW-timedelta(days=1))]
        r=run(a,[('raw','active'),('raw','job'),('job','dead'),('dead','mv')],['active'])
        self.assertEqual(r['raw']['health_status'],'PROTECTED');self.assertEqual(r['job']['zombie_category'],'RUNNING_UNUSED_JOB');self.assertEqual(r['mv']['chain_asset_count'],3);self.assertEqual(r['job']['chain_id'],r['mv']['chain_id']);self.assertLess(r['mv']['proposed_action_order'],r['job']['proposed_action_order'])
    def test_shared_job_protected(self):
        r=run([asset('job','JOB','WORKLOAD'),asset('live'),asset('dead')],[('job','live'),('job','dead')],['live'])
        self.assertEqual(r['job']['health_status'],'PROTECTED');self.assertEqual(r['dead']['health_status'],'ZOMBIE_CANDIDATE')
    def test_cycles_multiple_roots_and_singleton(self):
        c=components([('a','c'),('b','c'),('x','y'),('y','x')],{'a','b','c','x','y','z'})
        self.assertEqual(c['c']['root_asset_ids'],['a','b']);self.assertEqual(c['c']['dependency_depth'],1);self.assertTrue(c['x']['has_cycle']);self.assertIsNone(c['y']['proposed_action_order']);self.assertEqual(c['z']['chain_asset_count'],1)
    def test_self_loop(self):self.assertTrue(components([('a','a')],{'a'})['a']['has_cycle'])
    def test_missing_coverage_positive_evidence(self):
        r=run([asset('a'),asset('b'),asset('c')],[('a','b')],['b'],coverage=[])
        self.assertEqual(r['a']['health_status'],'PROTECTED');self.assertEqual(r['b']['health_status'],'ACTIVE');self.assertEqual(r['c']['health_status'],'UNKNOWN')
    def test_uncertain_boundary_and_grace(self):
        a=asset('new');a['created_at']=NOW-timedelta(days=2)
        r=run([asset('a'),asset('b'),a],[('a','unknown'),('b','new')],nodes=['unknown'])
        self.assertEqual(r['a']['health_status'],'REVIEW_REQUIRED');self.assertEqual(r['b']['health_status'],'REVIEW_REQUIRED')
    def test_protected_tag_upstream(self):
        r=run([asset('a'),asset('b',is_protected=True)],[('a','b')]);self.assertEqual(r['a']['health_status'],'PROTECTED')
    def test_dormant_and_no_output(self):
        r=run([asset('job','JOB','WORKLOAD',last_run_at=NOW-timedelta(days=100)),asset('out'),asset('unknown_job','JOB','WORKLOAD')],[('job','out')]);self.assertEqual(r['job']['zombie_category'],'DORMANT_JOB');self.assertEqual(r['unknown_job']['health_status'],'REVIEW_REQUIRED')
    def test_coverage_stale_or_duplicate(self):
        self.assertFalse(coverage_ok(COVERAGE+[COVERAGE[0]],{'lineage'},NOW,60,48));self.assertFalse(coverage_ok(COVERAGE,{'lineage'},NOW+timedelta(days=3),60,48))
    def test_recent_refresh_not_business_use(self):
        r=run([asset('mv','MATERIALIZED_VIEW',last_write_at=NOW-timedelta(hours=1))],[]);self.assertEqual(r['mv']['zombie_category'],'UNUSED_MATERIALIZED_VIEW')
    def test_unfinished_and_unknown_age(self):
        a=asset('age');a['created_at']=None
        r=run([a,asset('job','JOB','WORKLOAD',has_unfinished_run=True),asset('out')],[('job','out')]);self.assertEqual(r['age']['health_status'],'REVIEW_REQUIRED');self.assertEqual(r['job']['health_status'],'REVIEW_REQUIRED')

if __name__=='__main__':unittest.main()
