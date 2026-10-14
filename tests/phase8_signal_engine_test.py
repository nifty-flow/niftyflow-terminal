from __future__ import annotations
import copy
import unittest
import tempfile
from datetime import datetime
from zoneinfo import ZoneInfo

from backend.signal_engine import SignalEngineV1, SignalConfig
from backend.feature_engine import UnifiedFeatureEngineV1
from backend.paper_signal_journal import PaperSignalJournal

IST=ZoneInfo('Asia/Kolkata')
T=int(datetime(2026,10,12,11,30,2,tzinfo=IST).timestamp()*1000)

def fixture(ts=T, *, bias='BUY_BIAS', new=True):
    trig=ts-2000
    pattern='TWO_1M_CLOSES_ABOVE_DEVELOPING_VAH' if bias=='BUY_BIAS' else 'TWO_1M_CLOSES_BELOW_DEVELOPING_VAL'
    invalidation=99.0 if bias=='BUY_BIAS' else 101.0
    return {'timestamp_ms':ts, 'futures':100.0, 'spread_status':'NORMAL',
        'data_quality':{'source_status':{'book':'FRESH','flow':'FRESH','liquidity':'FRESH'},'spread_status':'NORMAL','book_crossed':False},
        'amt_5m':{'available':True,'status':'AVAILABLE','session_coverage':'OPEN_ANCHORED'},
        'execution_1m':{'available':True,'status':'AVAILABLE'},
        'major_liquidity':{'available':True,'status':'AVAILABLE','data_quality':{'source_complete':True}},
        'setup_v1':{'status':'SETUP_CANDIDATE','schema_version':'NIFTYFlow-Setup-V1',
            'timestamp_ms':ts,'session_date':'2026-10-12','trigger_confirmed_at_ms':trig,
            'new_candidate':new,'candidate_id':f'2026-10-12:{pattern}:{trig}',
            'directional_bias':bias,'setup_family':'VALUE_ACCEPTANCE',
            'quality':{'eligible':True,'flags':[]},'blocking_reasons':[],
            'checks':{'CAUSAL_CLOSED_BAR':True,'QUOTE_QUALITY':True,'CLASSIFIED_FLOW_CONFIRMATION':True},
            'setup':{'pattern':pattern,'directional_bias':bias,'confirmed_at_ms':trig,'trigger_level':100.0,
                'completed_bar':{'closed':True,'end_ts_ms':trig},
                'risk_context':{'reference_price':100.0,'invalidation_level':invalidation},
                'major_region':{'region_id':34},'event':{'classification':'CONTINUATION_CANDIDATE'}}}}

class Tests(unittest.TestCase):
    def test_no_setup_defaults_no_trade(self):
        m=fixture();m['setup_v1']={'status':'NO_SETUP'}
        r=SignalEngineV1().on_market_state(m)
        self.assertEqual(r['status'],'NO_TRADE');self.assertIsNone(r['order'])

    def test_watch_never_emits(self):
        m=fixture();m['setup_v1']['status']='WATCH'
        self.assertEqual(SignalEngineV1().on_market_state(m)['status'],'NO_TRADE')

    def test_one_paper_signal_has_no_broker_action_or_fill(self):
        e=SignalEngineV1();r=e.on_market_state(fixture());self.assertEqual(r['status'],'PAPER_SIGNAL')
        self.assertFalse(r['execution_enabled']);self.assertIsNone(r['order']);self.assertIsNone(r['broker_order'])
        p=r['paper_signal'];self.assertEqual(p['hypothetical_side'],'BUY')
        self.assertIsNone(p['estimated_fill_price']);self.assertIsNone(p['quantity']);self.assertIsNone(p['target_price'])
        self.assertEqual(len(e.recent_paper_observations()),1)

    def test_sell_bias_risk_geometry(self):
        r=SignalEngineV1().on_market_state(fixture(bias='SELL_BIAS'))
        self.assertEqual(r['paper_signal']['hypothetical_side'],'SELL')

    def test_no_duplicate_on_repeated_candidate_or_repeated_frame(self):
        e=SignalEngineV1();m=fixture()
        self.assertEqual(e.on_market_state(m)['status'],'PAPER_SIGNAL')
        self.assertEqual(e.on_market_state(m)['status'],'NO_TRADE')
        m=fixture(T+100);m['setup_v1']=fixture()['setup_v1'];m['setup_v1']['new_candidate']=True
        self.assertIn('DUPLICATE_CANDIDATE', e.on_market_state(m)['blocking_reasons'])
        self.assertEqual(e.health()['stats']['paper_signals_emitted'],1)

    def test_not_new_and_future_candidate_rejected(self):
        m=fixture(new=False);self.assertEqual(SignalEngineV1().on_market_state(m)['status'],'NO_TRADE')
        m=fixture();m['setup_v1']['timestamp_ms']=T+10
        self.assertIn('SETUP_FRESH',SignalEngineV1().on_market_state(m)['blocking_reasons'])

    def test_wrong_id_rejected(self):
        m=fixture();m['setup_v1']['candidate_id']='random'
        self.assertIn('CANDIDATE_ID_MATCH',SignalEngineV1().on_market_state(m)['blocking_reasons'])

    def test_old_trigger_rejected(self):
        m=fixture();m['setup_v1']['trigger_confirmed_at_ms']=T-50000
        self.assertIn('TRIGGER_CAUSAL_AND_FRESH',SignalEngineV1().on_market_state(m)['blocking_reasons'])

    def test_quote_warning_or_incomplete_sources_refuse_signal(self):
        for modify in ['spread_status','source','major']:
            m=fixture()
            if modify=='spread_status':m['spread_status']='VERY_WIDE'
            if modify=='source':m['data_quality']['source_status']['book']='STALE'
            if modify=='major':m['major_liquidity']['data_quality']['source_complete']=False
            self.assertEqual(SignalEngineV1().on_market_state(m)['status'],'NO_TRADE')

    def test_bad_invalidation_or_drift_rejected(self):
        m=fixture();m['setup_v1']['setup']['risk_context']['invalidation_level']=101
        self.assertIn('INVALIDATION_GEOMETRY',SignalEngineV1().on_market_state(m)['blocking_reasons'])
        m=fixture();m['setup_v1']['setup']['risk_context']['reference_price']=80
        self.assertIn('REFERENCE_STABILITY',SignalEngineV1().on_market_state(m)['blocking_reasons'])

    def test_upstream_setup_checks_must_all_pass(self):
        m=fixture();m['setup_v1']['checks']['EVENT_FAMILY_AND_SIDE']=False
        self.assertIn('ELIGIBLE_SETUP',SignalEngineV1().on_market_state(m)['blocking_reasons'])

    def test_cooldown_and_daily_limit(self):
        e=SignalEngineV1(SignalConfig(cooldown_ms=300000,max_paper_signals_per_day=1))
        self.assertEqual(e.on_market_state(fixture())['status'],'PAPER_SIGNAL')
        m=fixture(T+60000);self.assertIn('COOLDOWN',e.on_market_state(m)['blocking_reasons'])
        m=fixture(T+360000);self.assertIn('DAILY_PAPER_LIMIT',e.on_market_state(m)['blocking_reasons'])

    def test_outside_hours_and_session_reset(self):
        t=int(datetime(2026,10,12,15,25,tzinfo=IST).timestamp()*1000)
        m=fixture(t);self.assertIn('SESSION_WINDOW',SignalEngineV1().on_market_state(m)['blocking_reasons'])
        e=SignalEngineV1();e.on_market_state(fixture())
        t=int(datetime(2026,10,13,11,30,2,tzinfo=IST).timestamp()*1000)
        m=fixture(t);m['setup_v1']['candidate_id']=m['setup_v1']['candidate_id'].replace('2026-10-12','2026-10-13');m['setup_v1']['session_date']='2026-10-13'
        self.assertEqual(e.on_market_state(m)['status'],'PAPER_SIGNAL')
        self.assertEqual(e.health()['paper_signals_today'],1)

    def test_no_lookahead_in_marketstate_extension(self):
        f=UnifiedFeatureEngineV1(); s=SignalEngineV1().on_market_state(fixture())
        f.update_context(signal_v1=s)
        self.assertEqual(f.snapshot(T-10,record=False)['signal_v1'],{})
        self.assertEqual(f.snapshot(T,record=False)['signal_v1']['status'],'PAPER_SIGNAL')
        self.assertEqual(f.snapshot(T+3000,record=False)['signal_v1']['status'],'NO_TRADE')

    def test_live_journal_survives_restart_and_blocks_duplicate(self):
        with tempfile.TemporaryDirectory() as td:
            journal = PaperSignalJournal(td)
            engine = SignalEngineV1()
            emitted = engine.on_market_state(fixture())
            paper = emitted['paper_signal']
            self.assertTrue(journal.append('2026-10-12',paper))
            self.assertFalse(journal.append('2026-10-12',paper))
            self.assertEqual(len(journal.load_day('2026-10-12')),1)
            restarted = SignalEngineV1()
            self.assertEqual(restarted.restore_paper_observations('2026-10-12',journal.load_day('2026-10-12')),1)
            m=fixture(T+5000)
            # Same historical candidate must not become a new signal after restart.
            m['setup_v1']=copy.deepcopy(fixture()['setup_v1'])
            m['setup_v1']['timestamp_ms']=T+5000
            self.assertIn('DUPLICATE_CANDIDATE',restarted.on_market_state(m)['blocking_reasons'])
            self.assertEqual(restarted.health()['paper_signals_today'],1)
            self.assertEqual(len(restarted.recent_paper_observations()),1)

    def test_invalid_journal_does_not_create_an_order(self):
        with tempfile.TemporaryDirectory() as td:
            journal=PaperSignalJournal(td)
            with self.assertRaises(ValueError):
                journal.append('2026-10-12',{'signal_id':'x','paper_only':False})
            self.assertEqual(journal.load_day('2026-10-12'),[])

    def test_missing_execution_metadata_rejected(self):
        m=fixture();m['setup_v1']['setup']['completed_bar']={}
        self.assertIn('COMPLETED_TRIGGER_BAR',SignalEngineV1().on_market_state(m)['blocking_reasons'])

if __name__=='__main__':unittest.main(verbosity=2)
