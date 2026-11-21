import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from backend.analyst_level_trail import AnalystLevelTrail, sample_from_context
from backend.replay_timeline import ReplayTimelineBuilderV1, ReplayCache, CACHE_VERSION, _json_pack

T=1791863400000
D='2026-10-13'

def sample(ts, day=D, vpoc=22503):
    return {'available':True,'status':'AVAILABLE','session_date':day,'session_coverage':'OPEN_ANCHORED',
            'vwap':22500,'vah':22510,'val':22490,'vpoc':vpoc,
            'ib_available':False, 'ib_high':22600,'ib_low':22400}

class Tests(unittest.TestCase):
    def test_observed_sample_and_minimum_spacing(self):
        trail=AnalystLevelTrail(interval_ms=15000)
        self.assertTrue(trail.observe(sample(T),T))
        self.assertFalse(trail.observe(sample(T+1000),T+1000))
        self.assertFalse(trail.observe(sample(T),T))
        self.assertTrue(trail.observe(sample(T+16000,vpoc=22505),T+16000))
        rows=trail.snapshot()['points']
        self.assertEqual([r['ts'] for r in rows],[T,T+16000])
        self.assertEqual(rows[0]['ib_high'],None,'IB not available must never appear')
        self.assertEqual(rows[1]['vpoc'],22505)

    def test_rollover_removes_previous_session(self):
        trail=AnalystLevelTrail()
        trail.observe(sample(T),T)
        self.assertTrue(trail.observe(sample(T+86400000,'2026-10-14'),T+86400000))
        self.assertEqual(len(trail.snapshot()['points']),1)
        self.assertEqual(trail.snapshot()['session_date'],'2026-10-14')

    def test_recovery_is_coarse_close_checkpoints_only(self):
        trail=AnalystLevelTrail()
        bars=[{'closed':True,'end_ts_ms':T+300000,'start_ts_ms':T,
               'developing_vwap':22501,'developing_vah':22510,'developing_val':22490,'developing_vpoc':22503},
              {'closed':False,'end_ts_ms':T+600000,'developing_vwap':99999}]
        self.assertEqual(trail.seed_completed_bars(bars,D),1)
        p=trail.snapshot()['points'][0]
        self.assertEqual(p['ts'],T+300000)
        self.assertEqual(p['source'],'RECOVERED_5M_CLOSE')
        self.assertEqual(p['session_coverage'],'HISTORICAL_CHECKPOINT_ONLY')

    def test_no_fabricated_or_invalid_level(self):
        self.assertIsNone(sample_from_context({'available':False},T))
        self.assertIsNone(sample_from_context({'available':True,'status':'AVAILABLE','session_date':D,'vwap':None},T))
        ib = {'available':True,'status':'AVAILABLE','session_date':D,
              'ib_high':22600,'ib_low':22400,'ib_available':True}
        self.assertIsNone(sample_from_context({**ib,'ib_available':False},T))
        self.assertIsNone(sample_from_context({**ib,'ib_low':None},T))
        point = sample_from_context(ib,T)
        self.assertEqual((point['ib_high'],point['ib_low']),(22600,22400))
        self.assertIsNone(point['vah'])

    def test_ib_only_observation_survives_restart(self):
        with TemporaryDirectory() as tmp:
            trail=AnalystLevelTrail(storage_dir=Path(tmp))
            ib={**sample(T),'vwap':None,'vah':None,'val':None,'vpoc':None,
                'ib_available':True,'ib_high':22600,'ib_low':22400}
            self.assertTrue(trail.observe(ib,T))
            recovered=AnalystLevelTrail(storage_dir=Path(tmp))
            self.assertEqual(recovered.load_day(D),1)
            self.assertEqual((recovered.snapshot()['points'][0]['ib_high'],
                              recovered.snapshot()['points'][0]['ib_low']),(22600,22400))

    def test_restart_restores_observed_intraday_values(self):
        with TemporaryDirectory() as tmp:
            trail=AnalystLevelTrail(storage_dir=Path(tmp))
            trail.observe(sample(T),T)
            trail.observe(sample(T+16000,vpoc=22506),T+16000)
            recovered=AnalystLevelTrail(storage_dir=Path(tmp))
            self.assertEqual(recovered.load_day(D),2)
            self.assertEqual(recovered.snapshot()['points'][0]['source'],'OBSERVED')
            self.assertEqual(recovered.snapshot()['points'][1]['vpoc'],22506)
            self.assertEqual(recovered.load_day('2026-10-14'),0)

    def test_replay_cache_contains_timestamped_level_table(self):
        with TemporaryDirectory() as tmp:
            path=Path(tmp)/'replay.sqlite'
            builder=ReplayTimelineBuilderV1(path)
            conn=builder._init_db()
            p=sample_from_context(sample(T),T)
            conn.execute('INSERT INTO amt_level_trail(ts,payload) VALUES(?,?)',(T,_json_pack(p)))
            conn.commit();conn.close()
            c=ReplayCache.open(path)
            try:
                self.assertEqual(c.amt_level_trail()[0]['ts'],T)
                self.assertEqual(c.amt_level_trail()[0]['vah'],22510)
            finally:
                c.close()
        self.assertIn('Analyst-Trail-V1', CACHE_VERSION)
        self.assertIn('AMTAbsorptionStrategyV1', CACHE_VERSION)

if __name__=='__main__':unittest.main(verbosity=2)
