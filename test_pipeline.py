import tempfile
import unittest
from pathlib import Path
from pipeline_logic import process_csv
from run_local import run

ROOT=Path(__file__).resolve().parent
DAY='2026-01-15'
GOOD=ROOT/'sample_orders.csv'
BAD=ROOT/'sample_bad_orders.csv'


class PipelineTests(unittest.TestCase):
    def test_clean_batch(self):
        clean,rejected,audit=process_csv(GOOD.read_text(),DAY)
        self.assertEqual((len(clean),len(rejected)),(8,0))
        self.assertEqual(audit['quality_gate'],'PASS')
        self.assertEqual(audit['revenue_cents'],26799)

    def test_dirty_batch(self):
        clean,rejected,audit=process_csv(BAD.read_text(),DAY)
        self.assertEqual((len(clean),len(rejected)),(1,4))
        self.assertEqual(audit['quality_gate'],'FAIL')
        self.assertEqual(sum('duplicate_order_id' in r['errors'] for r in rejected),2)

    def test_wrong_day(self):
        self.assertEqual(process_csv(GOOD.read_text(),'2026-01-16')[2]['clean_records'],0)

    def test_cancelled_and_returned(self):
        clean=process_csv(GOOD.read_text(),DAY)[0]
        self.assertTrue(all(r['revenue_cents']==0 for r in clean if r['status']!='COMPLETED'))

    def test_empty_batch(self):
        self.assertEqual(process_csv(GOOD.read_text().splitlines()[0]+'\n',DAY)[2]['quality_gate'],'FAIL')

    def test_malformed_header(self):
        with self.assertRaises(ValueError):
            process_csv('wrong,header\nA,B\n',DAY)

    def test_invalid_price(self):
        self.assertIn('invalid_unit_price',process_csv(
            GOOD.read_text().replace('10.25','NaN'),DAY)[1][0]['errors'])

    def test_local_gate_and_rerun(self):
        with tempfile.TemporaryDirectory() as tmp:
            self.assertEqual(run(GOOD,tmp,DAY)['quality_gate'],'PASS')
            self.assertTrue((Path(tmp)/'sales.jsonl').exists())
            self.assertEqual(run(BAD,tmp,DAY)['quality_gate'],'FAIL')
            self.assertFalse((Path(tmp)/'sales.jsonl').exists())
            self.assertTrue((Path(tmp)/'audit.json').exists())

if __name__=='__main__':
    unittest.main()
