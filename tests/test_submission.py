"""Regression checks for the deployment failures and portability fixes."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest
import yaml

ROOT=Path(__file__).resolve().parents[1]

class SubmissionTests(unittest.TestCase):
    def test_unique_resource_keys(self):
        keys=[]
        for path in (ROOT/'resources').glob('*.yml'):
            for items in yaml.safe_load(path.read_text())['resources'].values():
                keys.extend(items)
        self.assertEqual(len(keys),len(set(keys)))

    def test_recursive_pipeline_globs(self):
        pipes=yaml.safe_load((ROOT/'resources/pipeline.yml').read_text())['resources']['pipelines']
        for pipe in pipes.values():
            for lib in pipe['libraries']:
                self.assertTrue(lib['glob']['include'].endswith('/**'))

    def test_portable_dev_target(self):
        config=yaml.safe_load((ROOT/'databricks.yml').read_text())
        self.assertEqual(config['targets']['dev']['workspace']['sync_mode'],'overwrite')
        for key in ('catalog','schema','demo_schema','warehouse_id'):
            self.assertNotIn('default',config['variables'][key])

    def test_protection_tag_compatibility(self):
        create=(ROOT/'src/demo/create_demo_assets.py').read_text()
        self.assertEqual(create.count("SET TAGS ('zombiehunter_protect'='true')"),2)
        self.assertNotIn("SET TAGS ('zombiehunter.protect'",create)
        for name in ('silver_transformations.py','silver_workload_inventory.py'):
            code=(ROOT/'src/silver'/name).read_text()
            self.assertIn('"zombiehunter_protect", "zombiehunter.protect"',code)
        self.assertIn("TAG_NAME='zombiehunter_protect'",(ROOT/'src/setup/setup_notebook.py').read_text())

    def test_genie_sort_and_rerender(self):
        rel=Path('src/genie/zombiehunter.geniespace.json')
        original=(ROOT/rel).read_bytes()
        identifiers=[t['identifier'] for t in json.loads(original)['data_sources']['tables']]
        self.assertEqual(identifiers,sorted(identifiers))
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            for path in (rel,Path('scripts/render_genie.py')):
                (root/path).parent.mkdir(parents=True,exist_ok=True)
                shutil.copy2(ROOT/path,root/path)
            for catalog,schema in [('portable_cat','portable_schema'),('other_cat','other_schema')]:
                env=dict(os.environ,BUNDLE_VAR_catalog=catalog,BUNDLE_VAR_schema=schema)
                subprocess.run([sys.executable,str(root/'scripts/render_genie.py')],env=env,check=True,capture_output=True,text=True)
                rendered=json.loads((root/rel).read_text())
                expected=sorted(f'{catalog}.{schema}.{i.rsplit(".",1)[-1]}' for i in identifiers)
                self.assertEqual([t['identifier'] for t in rendered['data_sources']['tables']],expected)
        self.assertEqual((ROOT/rel).read_bytes(),original)

if __name__=='__main__': unittest.main()
