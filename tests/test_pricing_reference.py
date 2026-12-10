"""Expected pricing arithmetic for the fixture; Spark execution is covered by VALIDATION.sql."""
from decimal import Decimal as D
import unittest
class PricingReference(unittest.TestCase):
    def test_signed_history_and_price_change(self):
        self.assertEqual(sum(D(q)*D(p) for q,p in [(100,'0.40'),(-100,'0.40'),(80,'0.40'),(40,'0.50')]),D('52.00'))
    def test_pipeline_attribution_once(self):
        job=D('52');pipeline=D(60)*D('0.50');storage=D(100)*D('0.025')
        self.assertEqual(job+pipeline+storage,D('84.50'))
    def test_active_workload_not_savings(self):
        historical=D(100)*D('0.50');self.assertEqual(historical,D('50.00'))
        # Expected Gold result: active workload has null potential savings, not $50.
if __name__=='__main__':unittest.main()
