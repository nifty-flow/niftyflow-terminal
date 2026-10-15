from __future__ import annotations

import unittest
from datetime import datetime
from zoneinfo import ZoneInfo

from backend.setup_engine import SetupEngineV1
from backend.major_liquidity_engine import MajorLiquidityZoneEngineV1
from backend.feature_engine import UnifiedFeatureEngineV1

IST=ZoneInfo('Asia/Kolkata')
T=int(datetime(2026,10,12,10,33,4,tzinfo=IST).timestamp()*1000)


def fixture(ts=T, pattern='REENTRY_ABOVE_DEVELOPING_VAL', quality_ok=True):
    end=(ts//60000)*60000
    buy=pattern.endswith('DEVELOPING_VAL') and pattern.startswith('REENTRY') or pattern.endswith('DEVELOPING_VAH') and pattern.startswith('TWO_')
    direction='BUY_BIAS' if buy else 'SELL_BIAS'
    side='BID' if buy else 'ASK'
    eclass='ABSORPTION_CANDIDATE' if pattern.startswith('REENTRY') else 'CONTINUATION_CANDIDATE'
    edirection=('SELL' if buy else 'BUY') if eclass == 'ABSORPTION_CANDIDATE' else ('BUY' if buy else 'SELL')
    boundary=100.0 if pattern.endswith('DEVELOPING_VAL') else 102.0
    px=101.0
    region={'region_id':5,'side':side,'lower_price':99.4 if buy else 101.8, 'upper_price':99.6 if buy else 102.0, 'major_candidate':True,'weighted_zone_score':81}
    b={'start_ts_ms':end-60000,'end_ts_ms':end,'open':100.3,'high':102.4,'low':99.4,'close':101.0,'largest_gap_ms':1000,'closed':True}
    return {
        'timestamp_ms':ts,'futures':px,'data_quality':{'source_status':{'book':'FRESH','flow':'FRESH','liquidity':'FRESH'},'spread_status':'NORMAL','book_crossed':False},
        'amt_5m':{'available':True,'status':'AVAILABLE','timestamp_ms':ts,'session_coverage':'OPEN_ANCHORED','vah':102,'val':100,'auction_state':'DEVELOPING','data_quality':{'flags':[]}},
        'execution_1m':{'available':True,'status':'AVAILABLE','timestamp_ms':ts,'last_completed_bar':b,'flow_window':{'ready':True,'imbalance': .6 if buy else -.6,'directional_observations':9},
           'data_quality':{'flags':[],'suitable_for_setup_research':True},'rejection': {'type':pattern,'confirmed_at_ms':end,'level':boundary} if pattern.startswith('REENTRY') else None,
           'acceptance':{'type':pattern,'confirmed_at_ms':end,'level':boundary} if pattern.startswith('TWO_') else None},
        'major_liquidity':{'available':True,'status':'AVAILABLE','timestamp_ms':ts,'setup_candidates_complete':True,'setup_candidate_regions':[region],
                           'regions':[], 'data_quality':{'source_complete':True,'output_truncated':True,'flags':['DISPLAY_REGIONS_TRUNCATED']}},
        'latest_event':{'classification':eclass,'direction':edirection,'available_at_ms':ts-2000, 'price':101, 'causal_window_complete':True},
    }


class Tests(unittest.TestCase):
    def test_no_setup_when_no_completed_pattern(self):
        m=fixture();m['execution_1m']['rejection']=None
        d=SetupEngineV1().on_market_state(m)
        self.assertEqual(d['status'],'NO_SETUP');self.assertIsNone(d['trade_signal'])

    def test_complete_rejection_is_a_candidate_only(self):
        out=SetupEngineV1().on_market_state(fixture())
        self.assertEqual(out['status'],'SETUP_CANDIDATE');self.assertTrue(out['new_candidate'])
        self.assertEqual(out['directional_bias'],'BUY_BIAS')
        self.assertIsNone(out['order']);self.assertIsNone(out['trade_signal']);self.assertIsNone(out['setup']['risk_context']['objective'])

    def test_acceptance_short_candidate(self):
        out=SetupEngineV1().on_market_state(fixture(pattern='TWO_1M_CLOSES_BELOW_DEVELOPING_VAL'))
        self.assertEqual(out['status'],'SETUP_CANDIDATE')
        self.assertEqual(out['directional_bias'],'SELL_BIAS')

    def test_flow_sparse_watch(self):
        m=fixture();m['execution_1m']['flow_window']['ready']=False
        self.assertEqual(SetupEngineV1().on_market_state(m)['status'],'WATCH')

    def test_wide_quote_is_watch(self):
        m=fixture();m['data_quality']['spread_status']='VERY_WIDE'
        out=SetupEngineV1().on_market_state(m)
        self.assertIn('QUOTE_QUALITY',out['blocking_reasons']);self.assertEqual(out['status'],'WATCH')

    def test_partial_amt_is_watch(self):
        m=fixture();m['amt_5m']['session_coverage']='PARTIAL'
        self.assertIn('AMT_OPEN_ANCHORED',SetupEngineV1().on_market_state(m)['blocking_reasons'])

    def test_gap_watch(self):
        m=fixture();m['execution_1m']['last_completed_bar']['largest_gap_ms']=30000
        self.assertIn('COMPLETED_BAR_CONTINUOUS',SetupEngineV1().on_market_state(m)['blocking_reasons'])

    def test_future_or_old_confirmation_never_qualifies(self):
        for delta in (-30000, 30000):
            m=fixture();m['execution_1m']['last_completed_bar']['end_ts_ms']=T+delta
            m['execution_1m']['rejection']['confirmed_at_ms']=T+delta
            self.assertIn('CAUSAL_CLOSED_BAR',SetupEngineV1().on_market_state(m)['blocking_reasons'])

    def test_event_must_match_direction_and_causal_availability(self):
        m=fixture();m['latest_event']['direction']='BUY'
        self.assertIn('EVENT_FAMILY_AND_SIDE',SetupEngineV1().on_market_state(m)['blocking_reasons'])
        m=fixture();m['latest_event']['available_at_ms']=T+500
        self.assertIn('EVENT_FAMILY_AND_SIDE',SetupEngineV1().on_market_state(m)['blocking_reasons'])

    def test_event_far_from_trigger_is_only_watch(self):
        m=fixture();m['latest_event']['price']=130
        self.assertIn('EVENT_AT_TRIGGER_LOCATION',SetupEngineV1().on_market_state(m)['blocking_reasons'])

    def test_missing_event_location_is_not_confirmed(self):
        m=fixture();m['latest_event'].pop('price')
        self.assertIn('EVENT_AT_TRIGGER_LOCATION',SetupEngineV1().on_market_state(m)['blocking_reasons'])

    def test_major_candidate_from_separate_untruncated_source(self):
        m=fixture()
        self.assertEqual(SetupEngineV1().on_market_state(m)['status'],'SETUP_CANDIDATE')
        m['major_liquidity']['setup_candidates_complete']=False
        self.assertIn('MAJOR_REGION_LIST_COMPLETE',SetupEngineV1().on_market_state(m)['blocking_reasons'])

    def test_single_region_nonmajor_watch(self):
        m=fixture();m['major_liquidity']['setup_candidate_regions'][0]['major_candidate']=False
        self.assertIn('MAJOR_REGION_PROXIMITY',SetupEngineV1().on_market_state(m)['blocking_reasons'])

    def test_no_duplicated_emission_when_multiple_packets_same_1m_bar(self):
        eng=SetupEngineV1()
        first=eng.on_market_state(fixture())
        second=eng.on_market_state(fixture(T+100))
        self.assertTrue(first['new_candidate']);self.assertFalse(second['new_candidate'])
        self.assertEqual(eng.health()['stats']['candidates_emitted'],1)

    def test_out_of_order_never_rewinds(self):
        eng=SetupEngineV1();eng.on_market_state(fixture());o=eng.on_market_state(fixture(T-1))
        self.assertEqual(o['timestamp_ms'],T)
        self.assertEqual(eng.health()['stats']['out_of_order_ignored'],1)

    def test_old_context_cannot_appear_in_historical_frame(self):
        eng=SetupEngineV1();eng.on_market_state(fixture());self.assertEqual(eng.context(T-1)['status'],'NO_SESSION_DATA')
        self.assertEqual(eng.context(T+6000)['status'],'STALE')

    def test_feature_context_future_causality(self):
        fe=UnifiedFeatureEngineV1();s=SetupEngineV1().on_market_state(fixture())
        fe.update_context(setup_v1=s)
        self.assertFalse(fe.snapshot(T-1000,record=False)['setup_v1'])
        self.assertEqual(fe.snapshot(T,record=False)['setup_v1']['status'],'SETUP_CANDIDATE')

    def test_phase6_presentation_cap_keeps_setup_candidates(self):
        e=MajorLiquidityZoneEngineV1()
        rows=[{'side':'BID','zone_id':i,'price':100.0+i*.05,'current_qty':1000,'score':85,'state':'STRONG','persistence_ms':4000} for i in (0,2)]
        rows += [{'side':'ASK','zone_id':i+100,'price':101+i,'current_qty':500,'score':50,'state':'DEVELOPING'} for i in range(55)]
        r=e.update(rows,timestamp_ms=T,reference_price=100,source_complete=True)
        self.assertTrue(r['data_quality']['output_truncated']);self.assertEqual(r['major_candidate_count'],1)
        self.assertTrue(r['setup_candidates_complete']);self.assertEqual(len(r['setup_candidate_regions']),1)

if __name__=='__main__':
    unittest.main(verbosity=2)
