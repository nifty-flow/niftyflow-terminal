import tempfile, unittest
from pathlib import Path
from tools.research.phase9_inventory import build_inventory
from tools.research.phase9_validate import response_at, summarize
class Tests(unittest.TestCase):
    def test_empty_inventory(self):
        with tempfile.TemporaryDirectory() as p:self.assertEqual(build_inventory(Path(p),metadata_enabled=False),[])
    def test_inventory_missing_stream(self):
        with tempfile.TemporaryDirectory() as p:
            d=Path(p)/'futures_full'/'2026'/'10'/'12';d.mkdir(parents=True)
            (d/'futures_1.parquet').write_bytes(b'dummy')
            self.assertEqual(build_inventory(Path(p),metadata_enabled=False)[0]['inventory_status'],'MISSING_REQUIRED_STREAM')
    def test_forward_response_no_lookahead(self):
        tape=[(1000,100),(61000,102),(66500,103)]
        self.assertEqual(response_at(tape,1000,100,1)['points'],2)
        self.assertIsNone(response_at(tape,1000,100,5))
    def test_forward_response_gap_censored(self):
        self.assertIsNone(response_at([(1000,100),(82000,104)],1000,100,1))
    def test_missing_response_summary(self):
        self.assertEqual(summarize([],1)['count'],0)
if __name__=='__main__':unittest.main(verbosity=2)
