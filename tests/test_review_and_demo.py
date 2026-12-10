"""Pure review policy and static integration tests; no external sends or API mutations."""
import json
import re
import unittest
from pathlib import Path
import yaml
from src.actions.review_policy import owner_from_acl, request_id, is_demo_job
ROOT=Path(__file__).resolve().parents[1]


class ReviewPolicyTests(unittest.TestCase):
    def test_resolve_only_unique_direct_owner(self):
        acl=[{'user_name':'u','all_permissions':[{'permission_level':'IS_OWNER','inherited':False}]},
             {'user_name':'v','all_permissions':[{'permission_level':'CAN_MANAGE'}]}]
        self.assertEqual(owner_from_acl(acl),'u')
        self.assertIsNone(owner_from_acl(acl+[{'group_name':'g','all_permissions':[{'permission_level':'IS_OWNER'}]}]))
        self.assertIsNone(owner_from_acl([{'user_name':'v','all_permissions':[{'permission_level':'IS_OWNER','inherited':True}]}]))
        self.assertIsNone(owner_from_acl(None))

    def test_stable_review_id_across_refresh(self):
        row=dict(recommendation_id='x',asset_id='JOB:1:2',recommended_action='REVIEW_PAUSE_JOB',
                 zombie_category='RUNNING_UNUSED_JOB',chain_id='c',detection_reason='reason',source_mode='live')
        self.assertEqual(request_id(row,'u'),request_id(dict(row,evaluated_at='later'),'u'))
        self.assertNotEqual(request_id(row,'u'),request_id(row,'v'))
        self.assertNotEqual(request_id(row,'u'),request_id(dict(row,chain_id='other'),'u'))
        self.assertNotEqual(request_id(row,'u'),request_id(dict(row,source_mode='synthetic'),'u'))

    def test_only_tagged_scheduled_demo_job(self):
        job={'tags':{'zombiehunter.demo':'marker'},'schedule':{'pause_status':'UNPAUSED'}}
        self.assertTrue(is_demo_job(job,'marker'))
        self.assertFalse(is_demo_job(job,'other'))
        self.assertFalse(is_demo_job(job,''))
        self.assertFalse(is_demo_job(dict(job,trigger={'x':1}),'marker'))
        self.assertFalse(is_demo_job(dict(job,schedule=None),'marker'))


class IntegrationWiring(unittest.TestCase):
    def setUp(self):
        self.resources={}
        for file in (ROOT/'resources').glob('*.yml'):
            for kind,items in yaml.safe_load(file.read_text())['resources'].items():
                self.resources.setdefault(kind,{}).update(items)

    def test_app_and_notebook_syntax(self):
        for path in list((ROOT/'src').rglob('*.py'))+list((ROOT/'app').rglob('*.py')):
            compile(path.read_text(),str(path),'exec')

    def test_all_resource_references_resolve(self):
        for file in (ROOT/'resources').glob('*.yml'):
            for kind,key in re.findall(r'\$\{resources\.([^.]+)\.([^.]+)\.id\}',file.read_text()):
                self.assertIn(key,self.resources[kind],f'{file}: {kind}.{key}')
        for job in self.resources['jobs'].values():
            task_keys={t['task_key'] for t in job['tasks']}
            for task in job['tasks']:
                for dep in task.get('depends_on',[]): self.assertIn(dep['task_key'],task_keys)
                if 'notebook_task' in task:self.assertTrue((ROOT/'resources'/task['notebook_task']['notebook_path']).is_file())

    def test_dashboard_contracts(self):
        for dashboard in self.resources['dashboards'].values():
            self.assertEqual(dashboard['dataset_catalog'],'${var.catalog}')
            self.assertIn(dashboard['dataset_schema'],('${var.schema}','${var.demo_schema}'))
            self.assertEqual(dashboard['warehouse_id'],'${var.warehouse_id}')
            body=json.loads((ROOT/'resources'/dashboard['file_path']).read_text())
            datasets={x['name'] for x in body['datasets']}
            for page in body['pages']:
                for layout in page['layout']:
                    widget=layout['widget'];q=widget['queries'][0]['query']
                    self.assertIn(q['datasetName'],datasets)
                    self.assertEqual(widget['spec']['version'],2)
                    self.assertEqual({x['name'] for x in q['fields']},{x['fieldName'] for x in widget['spec']['encodings']['columns']})

    def test_app_is_user_authorized_and_limited(self):
        app=self.resources['apps']['review_app']
        self.assertEqual(app['user_api_scopes'],['sql'])
        self.assertTrue((ROOT/'resources'/app['source_code_path']/'app.py').exists())
        self.assertEqual({r['name'] for r in app['resources']},{'warehouse','reviews','audit'})
        code=(ROOT/'app/app.py').read_text()
        self.assertIn('x-forwarded-access-token',code)
        self.assertIn('lower(owner)=lower(:owner)',code)
        self.assertIn("AND decision='PENDING'",code)
        self.assertIn('reviewed_evaluated_at=evaluated_at',code)
        self.assertNotIn('w.jobs.update',code)

    def test_remediation_allowlist_and_simulated_only(self):
        action=self.resources['jobs']['demo_action']['tasks'][0]['notebook_task']['base_parameters']
        self.assertEqual(action['demo_job_id'],'${resources.jobs.demo_pause.id}')
        demo=self.resources['jobs']['demo_pause']
        self.assertEqual(demo['schedule']['pause_status'],'PAUSED')
        self.assertEqual(demo['tasks'][0]['notebook_task']['base_parameters']['branch'],'pause_demo')
        self.assertNotIn('schedule',self.resources['jobs']['demo_unused'])
        self.assertIn("source_mode='synthetic'",(ROOT/'src/actions/simulate_approved.py').read_text())
        self.assertIn("source_mode='live'",(ROOT/'src/actions/notify_notebook.py').read_text())
        self.assertIn('Idempotency-Key',(ROOT/'src/actions/notify_notebook.py').read_text())
        self.assertIn('active_only=True',(ROOT/'src/actions/demo_action_notebook.py').read_text())
        self.assertIn("decision!='APPROVED'",(ROOT/'src/actions/demo_action_notebook.py').read_text())

    def test_real_demo_pipeline_separate_schema(self):
        p=self.resources['pipelines']['demo_pipeline']
        self.assertEqual(p['schema'],'${var.demo_schema}')
        self.assertFalse(p['continuous']); self.assertTrue(p['serverless'])
        for lib in p['libraries']:
            self.assertTrue((ROOT/'resources'/lib['file']['path']).exists())
        keys=[x['task_key'] for x in self.resources['jobs']['demo_prepare']['tasks']]
        self.assertEqual(keys,['create_assets','active','unused','shared','pause_demo','demo_pipeline'])


if __name__=='__main__':unittest.main()
