"""Local deployment wiring tests. They do not call a Databricks workspace."""
import json
import re
import unittest
from pathlib import Path
import yaml
from src.common import config, namespace

ROOT = Path(__file__).resolve().parents[1]


class BundleTests(unittest.TestCase):
    def setUp(self):
        self.bundle = yaml.safe_load((ROOT / 'databricks.yml').read_text())
        self.pipelines = yaml.safe_load((ROOT / 'resources/pipeline.yml').read_text())['resources']['pipelines']
        self.job = yaml.safe_load((ROOT / 'resources/job.yml').read_text())['resources']['jobs']['refresh']

    def test_required_variables_have_no_default(self):
        for key in ('catalog', 'schema', 'warehouse_id'):
            self.assertNotIn('default', self.bundle['variables'][key])

    def test_dynamic_policy_config(self):
        settings = {k: v.get('default', 'test') for k, v in self.bundle['variables'].items()}
        self.assertEqual(namespace(settings), 'test.test')
        self.assertEqual(config(settings)['table_inactivity_days'], 60)
        for pipe in self.pipelines.values():
            self.assertEqual(pipe['catalog'], '${var.catalog}')
            self.assertEqual(pipe['schema'], '${var.schema}')
            self.assertFalse(pipe['continuous'])
            self.assertTrue(pipe['serverless'])
            for k in set(config(settings)) | {'catalog','schema'}:
                self.assertEqual(pipe['configuration']['zombiehunter.' + k], '${var.' + k + '}')

    def test_resource_paths(self):
        for pipe in self.pipelines.values():
            self.assertEqual((ROOT / 'resources' / pipe['root_path']).resolve(), ROOT)
            for library in pipe['libraries']:
                self.assertTrue(list((ROOT / 'resources').glob(library['glob']['include'])))
        for task in self.job['tasks']:
            if 'notebook_task' in task:
                self.assertTrue((ROOT / 'resources' / task['notebook_task']['notebook_path']).is_file())

    def test_sequential_job(self):
        tasks = self.job['tasks']
        self.assertEqual([t['task_key'] for t in tasks], ['setup','bronze_silver','graph_analysis','gold','review_requests','publish_reviews','notify'])
        for i in range(1, len(tasks)):
            self.assertEqual(tasks[i]['depends_on'], [{'task_key': tasks[i-1]['task_key']}])
        self.assertEqual(self.job['max_concurrent_runs'], 1)
        self.assertEqual(tasks[0]['notebook_task']['base_parameters'], tasks[2]['notebook_task']['base_parameters'])
        self.assertEqual(tasks[1]['pipeline_task']['pipeline_id'], '${resources.pipelines.bronze_silver.id}')
        self.assertEqual(tasks[3]['pipeline_task']['pipeline_id'], '${resources.pipelines.gold.id}')

    def test_genie_gold_sources(self):
        genie = yaml.safe_load((ROOT / 'resources/genie.yml').read_text())['resources']['genie_spaces']['zombiehunter']
        self.assertEqual(genie['warehouse_id'], '${var.warehouse_id}')
        obj = json.loads((ROOT / 'resources' / genie['file_path']).read_text())
        gold = '\n'.join(p.read_text() for p in (ROOT / 'src/gold').glob('*.py'))
        for t in obj['data_sources']['tables']:
            self.assertEqual(len(t['identifier'].split('.')), 3)
            if t['identifier'].endswith('.review_status_view'):
                self.assertIn('review_status_view', (ROOT/'src/actions/publish_review_view.py').read_text())
                continue
            self.assertRegex(gold, r'@dp\.materialized_view\(name=[\'\"]' + t['identifier'].rsplit('.',1)[1] + r'[\'\"]\)')

    def test_yaml_variable_references(self):
        for path in (ROOT / 'resources').glob('*.yml'):
            self.assertTrue(set(re.findall(r'\$\{var\.([^}]+)\}', path.read_text())) <= set(self.bundle['variables']))


if __name__ == '__main__':
    unittest.main()
