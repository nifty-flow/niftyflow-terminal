"""Synthetic causal boundaries for the independent offline absorption observer."""
from copy import deepcopy
from decimal import Decimal
from types import SimpleNamespace
import unittest

from tools.research.absorption_reclaim import Observer, DAY, NS, MS, stamp, research_geometry, results, supporting

T = stamp(DAY,'09:20:00')


def state(ns,sign=1,*,bar=None,major=True):
    ms = ns//MS
    start = (ns//(60*NS))*60000
    amt = dict(available=True,status='AVAILABLE',timestamp_ms=ms,session_coverage='OPEN_ANCHORED',
               val=100,vpoc=110,vah=120)
    return dict(futures=99 if sign == 1 else 121,best_bid=102.9 if sign == 1 else 117,
        best_ask=103 if sign == 1 else 117.1,
        source_timestamps_ms=dict(book=ms,flow=ms),
        data_quality=dict(source_status=dict(book='FRESH',flow='FRESH'),spread_status='NORMAL',book_crossed=False),
        amt_5m=amt,execution_1m=dict(current_bar=dict(start_ts_ms=start),last_completed_bar=bar,
            flow_window=dict(ready=True,imbalance=-sign*.8)),
        major_liquidity=(dict(available=True,status='AVAILABLE',timestamp_ms=ms,
            data_quality=dict(source_complete=True),setup_candidates_complete=True,setup_candidate_regions=[]) if major else {}),
        setup_v1=dict(status='WATCH',checks=dict(CLASSIFIED_FLOW_CONFIRMATION=False),blocking_reasons=['CLASSIFIED_FLOW_CONFIRMATION']),
        signal_v1=dict(status='NO_TRADE',blocking_reasons=['SETUP_WATCH']))


def event(ns,sign=1,eid='1'):
    return dict(engine_event_id=eid,classification='ABSORPTION_CANDIDATE',direction='SELL' if sign == 1 else 'BUY',
        causal_window_complete=True,event_price=100 if sign == 1 else 120,finalized_timestamp_ms=ns//MS,
        anchor_timestamp_ms=(ns-NS)//MS)


def bar(start,sign=1,success=True):
    return dict(start_ts_ms=start//MS,end_ts_ms=(start+60*NS)//MS,closed=True,largest_gap_ms=1000,
                low=98 if sign == 1 else 116,high=104 if sign == 1 else 122,
                close=(103 if success else 99) if sign == 1 else (117 if success else 121))


def quote(sign=1,price=None,sid='test'):
    return dict(ltp=(99 if sign == 1 else 121) if price is None else price,security_id=sid,exchange_segment=2)


def feed(obs,ns,sign=1,*,events=(),completed=None,price=None,major=True):
    s = state(ns,sign,bar=completed,major=major)
    obs.observe((ns,1,0),'futures',s,events=events,quote=quote(sign,price))
    return s


def run(sign=1,success=True,major=True):
    o = Observer(assumed_tick='.1',assumption_reference='SYNTHETIC ONLY')
    a = T+55*NS
    feed(o,a,sign,events=[event(a,sign)],major=major)
    for sec in range(56,61):
        feed(o,T+sec*NS,sign,completed=bar(T,sign,success) if sec == 60 else None,major=major)
    o.finish()
    return o


class AbsorptionReclaimTests(unittest.TestCase):
    def test_long_short_independent_of_v1_and_opposing_flow(self):
        for sign in (1,-1):
            with self.subTest(sign=sign):
                o = run(sign)
                e = o.episodes[0]
                self.assertEqual(e['status'],'CONFIRMED')
                self.assertEqual(e['v1']['setup_v1']['status'],'WATCH')
                self.assertEqual(e['support_at_confirmation']['flow_relation'],'CONTRADICTING')
                self.assertLess(e['available_order'][0],e['confirmation_bar_end_ns'])
                self.assertLessEqual(e['confirmation_bar_end_ns'],e['confirmation_order'][0])
                self.assertEqual(e['geometry']['status'],'ASSUMPTION_QUALIFIED')
                self.assertFalse(e['geometry']['is_paperplan'])

    def test_failed_first_close_is_terminal(self):
        for sign in (1,-1):
            o = run(sign,False)
            self.assertEqual(o.episodes[0]['reasons'],['FIRST_CLOSE_FAILED_RECLAIM'])
            for sec in range(61,121):
                feed(o,T+sec*NS,sign,completed=bar(T+60*NS,sign) if sec == 120 else None)
            self.assertEqual(o.episodes[0]['status'],'REJECTED')
            self.assertNotIn('confirmation_order',o.episodes[0])

    def test_frozen_boundary_and_detached_context(self):
        o = Observer()
        a = T+55*NS
        s = feed(o,a,events=[event(a)])
        s['amt_5m']['val'] = 500
        for sec in range(56,61):
            s = state(T+sec*NS,bar=bar(T) if sec == 60 else None)
            s['amt_5m'].update(val=105,vpoc=110,vah=120)
            o.observe((T+sec*NS,1,0),'futures',s,quote=quote())
        self.assertEqual(o.episodes[0]['boundary'],100)
        self.assertEqual(o.episodes[0]['amt_at_availability']['val'],100)
        self.assertEqual(o.episodes[0]['status'],'CONFIRMED')
        s['setup_v1']['status'] = 'CHANGED'
        self.assertEqual(o.episodes[0]['v1']['setup_v1']['status'],'WATCH')

    def test_cluster_members_do_not_extend_expiry(self):
        o = Observer()
        a = T+55*NS
        feed(o,a,events=[event(a)])
        feed(o,a+NS,events=[event(a+NS,eid='2')])
        self.assertEqual(len(o.episodes),1)
        self.assertEqual(o.episodes[0]['member_event_ids'],['1','2'])
        self.assertEqual(o.episodes[0]['expiry_ns'],a+120*NS)
        self.assertEqual(o.events[1]['disposition'],'CLUSTER_MEMBER')

    def test_opposite_sides_cluster_separately(self):
        o = Observer()
        a = T+55*NS
        feed(o,a,events=[event(a),event(a,-1,'2')])
        self.assertEqual(len(o.active),2)

    def test_expiry_inclusive_actual_availability(self):
        for lateness,status in ((0,'CONFIRMED'),(1,'EXPIRED')):
            o = Observer()
            a = T
            feed(o,a,events=[event(a)],price=101)
            for sec in range(1,120):
                # No excursion until just before the second close.
                feed(o,T+sec*NS,completed=bar(T) if sec == 60 else None,price=99 if sec == 119 else 101)
            feed(o,T+120*NS+lateness,completed=bar(T+60*NS))
            self.assertEqual(o.episodes[0]['status'],status)

    def test_boundary_opening_quote_cannot_confirm_ended_bar(self):
        o = Observer()
        a = T+55*NS
        feed(o,a,events=[event(a)],price=101)
        for sec in range(56,60):
            feed(o,T+sec*NS,price=101)
        feed(o,T+60*NS,completed=bar(T),price=99)
        self.assertEqual(o.episodes[0]['status'],'PENDING')
        self.assertEqual(o.episodes[0]['excursion_order'][0],T+60*NS)

    def test_event_at_bar_end_cannot_use_just_closed_bar(self):
        o = Observer()
        a = T+60*NS
        feed(o,a,events=[event(a)],completed=bar(T))
        self.assertEqual(o.episodes[0]['status'],'PENDING')
        self.assertNotIn('first_close',o.episodes[0])

    def test_gap_instrument_and_missing_safety_cancel(self):
        for mode in ('gap','identity','missing'):
            o = Observer()
            a = T+55*NS
            feed(o,a,events=[event(a)])
            ns = a+(3*NS if mode == 'gap' else NS)
            s = state(ns)
            if mode == 'missing':
                s['source_timestamps_ms'].pop('book')
            o.observe((ns,1,0),'futures',s,quote=quote(sid='other' if mode == 'identity' else 'test'))
            self.assertEqual(o.episodes[0]['status'],'CANCELLED')

    def test_missing_major_is_unknown_not_absent_or_opportunity_gate(self):
        o = run(major=False)
        e = o.episodes[0]
        self.assertEqual(e['status'],'CONFIRMED')
        self.assertEqual(e['support_at_confirmation']['major_proximity'],'UNKNOWN')
        self.assertEqual(e['geometry']['status'],'INCOMPLETE')
        self.assertIn('OBJECTIVE_POOL_INCOMPLETE',e['geometry']['reasons'])
        self.assertEqual(len(e['geometry']['targets']),2)

    def test_missing_tick_never_verified(self):
        o = run()
        e = o.episodes[0]
        g = research_geometry(e,state(e['confirmation_order'][0]))
        self.assertEqual(g['status'],'UNROUNDED_REFERENCES_ONLY')
        self.assertTrue(all(not t['rounded'] for t in g['targets']))
        self.assertEqual(g['tick_basis'],'UNKNOWN')
        with self.assertRaises(ValueError):
            Observer(assumed_tick='.1')

    def test_long_short_stop_target_rounding(self):
        for sign,entry,stop,targets in ((1,'103.0','97.9',['109.9','119.9']),(-1,'117.0','122.1',['110.1','100.1'])):
            g = run(sign).episodes[0]['geometry']
            self.assertEqual(Decimal(g['entry_reference']),Decimal(entry))
            self.assertEqual(Decimal(g['structural_sl']),Decimal(stop))
            self.assertEqual([Decimal(t['price']) for t in g['targets']],[Decimal(t) for t in targets])

    def test_objective_dedup_and_too_few_targets(self):
        e = run().episodes[0]
        s = state(e['confirmation_order'][0])
        s['amt_5m'].update(vpoc=110,vah=110,ib_available=True,ib_low=110,ib_high=110)
        g = research_geometry(e,s,'.1')
        self.assertEqual(len(g['targets']),1)
        self.assertIn('INSUFFICIENT_STRUCTURAL_OBJECTIVES',g['reasons'])

    def test_no_outcome_lookahead_or_quality_feedback(self):
        o = run()
        before = deepcopy(o.episodes)
        # Future quotes change outcomes, never frozen decisions or geometry.
        c = o.episodes[0]['confirmation_order'][0]
        for sec in range(1,131):
            feed(o,c+sec*NS,price=200 if sec > 30 else 105)
        clear = results(o,dict(common_union=[]))
        bad = results(o,dict(common_union=[[T,T+1000*NS]]))
        self.assertEqual(o.episodes,before)
        self.assertEqual(clear['funnel']['confirmed'],bad['funnel']['confirmed'])
        self.assertEqual(clear['outcomes'][0]['mfe_points'],2)
        self.assertEqual(clear['outcomes'][1]['mfe_points'],97)
        self.assertIsNone(bad['outcomes'][0]['mfe_points'])
        self.assertFalse(clear['episodes'][0]['qualified_opportunity'])

    def test_order_backwards_duplicate_and_future_bar(self):
        o = Observer()
        a = T+55*NS
        feed(o,a,events=[event(a)])
        with self.assertRaises(ValueError):
            feed(o,a)
        with self.assertRaises(ValueError):
            feed(o,a-1)
        s = state(a+NS,bar=bar(T))
        o.observe((a+NS,1,0),'futures',s,quote=quote())
        self.assertEqual(o.episodes[0]['status'],'CANCELLED')

    def test_every_event_rejection_and_admission_boundary(self):
        o = Observer()
        a = T-NS
        feed(o,a,events=[event(a)])
        a = stamp(DAY,'10:00:00')
        feed(o,a,events=[event(a,eid='2')])
        o.finish()
        r = results(o)
        self.assertEqual(r['funnel']['absorption_events'],2)
        self.assertTrue(all('OUTSIDE_ADMISSION_WINDOW' in e['reasons'] for e in r['events']))

    def test_missing_completed_bar_is_not_bridged(self):
        o = Observer()
        a = T+55*NS
        feed(o,a,events=[event(a)])
        for sec in range(56,120):
            feed(o,T+sec*NS)
        feed(o,T+120*NS,completed=bar(T+60*NS))
        self.assertIn('BAR_MISSING_NONCAUSAL_OR_DISCONTINUOUS',o.episodes[0]['reasons'])

    def test_adapter_does_not_mutate_or_evaluate_production(self):
        o = Observer()
        a = T+55*NS
        s = state(a)
        before = deepcopy(s)
        class Feature:
            def snapshot(self,*args,**kwargs):
                return s
        replay = SimpleNamespace(_event_records=[event(a)],feature_engine=Feature(),latest_paper_observation=None)
        record = SimpleNamespace(timestamp_ms=a//MS,kind='futures',payload=quote(),sort_key=lambda:(a,1,0))
        o.on_record(record,replay)
        self.assertEqual(s,before)
        self.assertEqual(o.event_offset,1)
        self.assertEqual(len(o.events),1)


    def test_real_replay_adapter_preserves_production_results(self):
        from backend.replay_engine import ReplayEngineV1, ReplayRecord
        ms = T//MS
        records = [ReplayRecord(ms+i*1000,1,i,'futures',dict(timestamp_ms=ms+i*1000,
            ltp=100+i,volume=100+i*10,security_id='TEST',exchange_segment=2,
            best_bid_price=99+i,best_ask_price=100+i),source_timestamp_ns=T+i*NS) for i in range(4)]
        baseline, watched, observer = ReplayEngineV1(), ReplayEngineV1(), Observer()
        baseline.run(records,write_zone_updates=False)
        watched.run(records,write_zone_updates=False,on_record=observer.on_record)
        self.assertEqual(watched.setup_engine.health(),baseline.setup_engine.health())
        self.assertEqual(watched.signal_engine.health(),baseline.signal_engine.health())
        self.assertEqual(watched.feature_engine.snapshot(ms+3000,record=False),baseline.feature_engine.snapshot(ms+3000,record=False))

    def test_rearm_cannot_hide_known_evidence_gap(self):
        o = Observer()
        a = T+55*NS
        feed(o,a,events=[event(a)])
        feed(o,a+3*NS)
        feed(o,a+4*NS,events=[event(a+4*NS,eid='2')])
        self.assertIn('OBSERVED_GAP_IN_EVIDENCE_LOOKBACK',o.events[1]['reasons'])
        self.assertEqual(len(o.episodes),1)

    def test_verified_geometry_only_from_genuine_same_time_plan(self):
        e = run().episodes[0]
        s = state(e['confirmation_order'][0])
        # Fictional original-observation fixture, never a fabricated runtime signal.
        observation = dict(type='paper_observation',paper_plan=dict(status='PROVISIONAL_PLAN',
            timestamp_ms=e['confirmation_order'][0]//MS,signal_id='PAPER:fixture',
            plan=dict(contract=dict(exchange_tick_size='.1',security_id='test',exchange_segment=2))),
            signal_context=dict(status='PAPER_SIGNAL',paper_signal=dict(hypothetical_side='BUY',signal_id='PAPER:fixture')))
        g = research_geometry(e,s,paper_observation=observation)
        self.assertEqual(g['status'],'CONTRACT_QUALIFIED_RESEARCH_GEOMETRY')
        self.assertFalse(g['is_paperplan'])
        observation['paper_plan']['timestamp_ms'] += 1
        self.assertEqual(research_geometry(e,s,paper_observation=observation)['tick_basis'],'UNKNOWN')

    def test_objective_too_close_cannot_qualify_farther_targets(self):
        e = run().episodes[0]
        s = state(e['confirmation_order'][0])
        s['amt_5m'].update(val=103.05,vpoc=110,vah=120)
        g = research_geometry(e,s,'.1')
        self.assertEqual(g['status'],'INCOMPLETE')
        self.assertIn('OBJECTIVE_TOO_CLOSE_AFTER_ROUNDING',g['reasons'])

    def test_results_reproduce_and_all_episodes_retain_v1(self):
        o = run(success=False)
        self.assertEqual(results(o),results(o))
        self.assertEqual(o.episodes[0]['v1_at_termination']['signal_v1']['status'],'NO_TRADE')
        self.assertEqual(o.episodes[0]['v1_at_availability']['setup_v1']['status'],'WATCH')


    def test_malformed_major_is_unknown_not_clean_absence(self):
        s = state(T)
        s['major_liquidity']['setup_candidate_regions'] = [dict(side='BID',lower_price=None)]
        self.assertEqual(supporting(s,1,100,T//MS)['major_proximity'],'UNKNOWN')

    def test_post_confirmation_touches_are_observations_not_fills(self):
        o = run()
        c = o.episodes[0]['confirmation_order'][0]
        for sec in range(1,131):
            feed(o,c+sec*NS,price=97 if sec == 10 else 121)
        row = results(o,dict(common_union=[]))['outcomes'][0]
        self.assertEqual(row['first_observed_stop_touch_order'][0],c+10*NS)
        self.assertTrue(all(t['first_observed_order'][0] == c+NS for t in row['target_touches']))
        self.assertFalse(row['is_pnl'])

    def test_genuine_contract_identity_mismatch_cannot_qualify_geometry(self):
        e = run().episodes[0]
        s = state(e['confirmation_order'][0])
        observation = dict(type='paper_observation',paper_plan=dict(status='PROVISIONAL_PLAN',
            timestamp_ms=e['confirmation_order'][0]//MS,signal_id='PAPER:fixture',
            plan=dict(contract=dict(exchange_tick_size='.1',security_id='OTHER',exchange_segment=2))),
            signal_context=dict(status='PAPER_SIGNAL',paper_signal=dict(hypothetical_side='BUY',signal_id='PAPER:fixture')))
        self.assertEqual(research_geometry(e,s,paper_observation=observation)['tick_basis'],'UNKNOWN')


if __name__ == '__main__':
    unittest.main()
