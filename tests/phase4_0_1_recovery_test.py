import unittest
from datetime import datetime, timedelta, timezone
from backend.amt_context_engine import AMTContextEngineV1, AMTContextConfig
IST=timezone(timedelta(hours=5,minutes=30))

def ts(hour, minute, sec=0):
    return int(datetime(2026,10,12,hour,minute,sec,tzinfo=IST).timestamp()*1000)

def packet(hour,minute,price,vol=65):
    return {'ts':ts(hour,minute),'ltp':price,'volume_delta':vol}

class RecoveryTests(unittest.TestCase):
    def test_partial_recovery_disables_ib_and_auction(self):
        e=AMTContextEngineV1(AMTContextConfig(), state_path=None)
        e.replace_current_from_backfill([packet(13,45,22400),packet(13,51,22401)], expected_date='2026-10-12')
        c=e.context(ts(13,51))
        self.assertEqual(c['session_coverage'],'PARTIAL')
        self.assertFalse(c['ib_complete'])
        self.assertTrue(c['ib_window_elapsed'])
        self.assertIsNone(c['ib_high'])
        self.assertEqual(c['auction_state'],'DEVELOPING')
    def test_open_anchored_recovery_ib_available(self):
        e=AMTContextEngineV1(AMTContextConfig(), state_path=None)
        packets=[packet(9,15,100)] + [packet(9,m,100+m) for m in range(16,60)] + [packet(10,m,160+m) for m in range(0,20)]
        e.replace_current_from_backfill(packets,expected_date='2026-10-12')
        c=e.context(ts(10,19))
        self.assertEqual(c['session_coverage'],'OPEN_ANCHORED')
        self.assertTrue(c['ib_complete'])
        self.assertIsNotNone(c['ib_high'])
    def test_prior_partial_levels_are_suppressed(self):
        e=AMTContextEngineV1(AMTContextConfig(),state_path=None)
        e.seed_previous_session({'session_date':'2026-10-09','coverage_status':'PARTIAL','vah':100,'val':90,'vpoc':95,'session_high':110,'session_low':80})
        e.on_trade(packet(9,15,98))
        c=e.context(ts(9,15))
        self.assertEqual(c['opening_location'],'UNKNOWN')
        self.assertIsNone(c['previous_vah'])
        self.assertIsNone(c['previous_val'])
        self.assertIsNone(c['previous_vpoc'])
        self.assertFalse(c['previous_session_usable'])
    def test_replay_restore_replaces_checkpoint_not_appends(self):
        e=AMTContextEngineV1(AMTContextConfig(),state_path=None)
        e.on_trade(packet(9,15,100))
        packets=[packet(9,15,100),packet(9,16,101)]
        e.replace_current_from_backfill(packets,expected_date='2026-10-12')
        first=e.context(ts(9,16))['profile_volume']
        e.replace_current_from_backfill(packets,expected_date='2026-10-12')
        self.assertEqual(e.context(ts(9,16))['profile_volume'],first)
        e.on_trade(packet(9,17,102))
        self.assertEqual(e.context(ts(9,17))['profile_volume'],first+65)

if __name__=='__main__': unittest.main(verbosity=2)
