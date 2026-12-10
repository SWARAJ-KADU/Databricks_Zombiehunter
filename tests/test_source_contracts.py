"""Static contracts, not Spark execution tests."""
import ast,re,unittest
from pathlib import Path
from src.setup.mock_schema import MOCK_SCHEMAS
ROOT=Path(__file__).resolve().parents[1]
class SourceContracts(unittest.TestCase):
    def test_compile(self):
        for p in (ROOT/'src').rglob('*.py'):compile(p.read_text(),str(p),'exec')
    def test_unique_top_level_dataset_names(self):
        names=[]
        for p in (ROOT/'src').rglob('*.py'):
            m=ast.parse(p.read_text())
            for n in m.body:
                if isinstance(n,ast.FunctionDef):
                    for d in n.decorator_list:
                        if isinstance(d,ast.Call) and isinstance(d.func,ast.Attribute) and d.func.attr in ('table','materialized_view'):
                            names.extend(k.value.value for k in d.keywords if k.arg=='name')
        self.assertEqual(len(names),len(set(names)));self.assertIn('bronze_pipelines',names);self.assertIn('dead_dependency_chain_members_gold',names)
    def test_mock_source_columns(self):
        p=ROOT/'src/bronze/bronze_ingestion.py'
        for n in ast.parse(p.read_text()).body:
            if not isinstance(n,ast.FunctionDef):continue
            mocks=[x.args[1].value for x in ast.walk(n) if isinstance(x,ast.Call) and isinstance(x.func,ast.Name) and x.func.id=='_source']
            if not mocks:continue
            for x in ast.walk(n):
                if isinstance(x,ast.Call) and isinstance(x.func,ast.Attribute) and x.func.attr=='select':
                    self.assertEqual([a.value for a in x.args if isinstance(a,ast.Constant)],re.findall(r'`([^`]+)`',MOCK_SCHEMAS[mocks[0]]))
    def test_no_hardcoded_original_namespace(self):
        for p in (ROOT/'src').rglob('*.py'):self.assertNotIn('hackathon.silver',p.read_text());self.assertNotIn('hackathon.gold',p.read_text())
if __name__=='__main__':unittest.main()
