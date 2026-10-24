"""Frozen research hypotheses: ordering, censorship, symmetry and independence."""
from copy import deepcopy
from types import SimpleNamespace
import unittest

from tools.research.absorption_reversal import (
    NS, MS, Mask, Quality, clusters, project_quotes, reversal, patterns, geometry,
    confirmations, controls, match_controls, outcomes, qualify, stamp, stratum,
)

DAY = '2026-09-29'
T = stamp(DAY, '09:20:00')


def quality(exclusions=None):
    exclusions = exclusions or {}
    return Quality(dict(source_metrics={'futures': {}}, exclusions=exclusions,
                        common_union=[p for v in exclusions.values() for p in v]))


def event(at, eid='a', sign=1, anchor=None):
    return dict(id=eid, order=(at, 0, 1), event=dict(
        classification='ABSORPTION_CANDIDATE', direction='SELL' if sign == 1 else 'BUY',
        finalized_timestamp_ms=at//MS, anchor_timestamp_ms=(at-2*NS)//MS if anchor is None else anchor,
        causal_window_complete=True, absorption_score=14, flow_volume=65, flow_ratio=.5,
        held_books=10, replenishment_cycles=1))


def quote(at, price=103, bid=102.9, ask=103, seq=1):
    return dict(key=(at, 1, seq), ltp=price, bid=bid, ask=ask,
                amt=dict(available=True, status='AVAILABLE', timestamp_ms=at//MS,
                         val=100, vpoc=110, vah=120))


def bar(start, o, h, l, c, available=None, index=1, gap=1000):
    return dict(start=start, end=start+60*NS, open=o, high=h, low=l, close=c,
                gap_ms=gap, available=(available or start+60*NS, 1, index), quote_index=index)


def pattern(sign=1, start=T+240*NS, index=1):
    a = bar(start-60*NS, 104, 105, 100, 101)
    b = bar(start, 101, 107, 99, 106, index=index)
    if sign == -1:
        for x in (a, b):
            x.update(open=200-x['open'], high=200-x['low'], low=200-x['high'], close=200-x['close'])
    return dict(sign=sign, prior=a, bar=b, order=b['available'], quote_index=index)


def case(at, eid='a', begin=None, source=True, sign=1):
    p = pattern(sign, at-60*NS, index=0)
    return dict(id=eid, order=(at, 1, 0), quote_index=0, sign=sign, independent=True,
                complete=True, evidence_start_ns=at-60*NS if begin is None else begin,
                price_qualified=True, source_qualified=source, pattern=p)


class AbsorptionReversalTests(unittest.TestCase):
    def test_anchored_cluster_half_open_and_no_extension(self):
        grouped, outside = clusters([event(T), event(T+60*NS, 'b'), event(T+120*NS, 'c')], DAY)
        self.assertEqual([g['member_ids'] for g in grouped], [['a', 'b'], ['c']])
        self.assertEqual(grouped[0]['end_ns'], T+120*NS)
        self.assertEqual(grouped[0]['stratum'], 'SUSTAINED_GE_60S')
        self.assertFalse(outside)

    def test_opposite_sides_separate_and_duplicate_anchor_not_sustained(self):
        grouped, _ = clusters([event(T), event(T+90*NS, 'b', anchor=(T-2*NS)//MS), event(T+NS, 'c', -1)], DAY)
        self.assertEqual(len(grouped), 2)
        self.assertEqual(grouped[0]['distinct_anchors'], 1)
        self.assertEqual(grouped[0]['stratum'], 'SINGLE')

    def test_duplicate_ids_and_unavailable_events_rejected(self):
        with self.assertRaises(ValueError):
            clusters([event(T), event(T+NS)], DAY)
        e = event(T)
        e['event']['finalized_timestamp_ms'] += 1
        with self.assertRaises(ValueError):
            clusters([e], DAY)

    def test_admission_boundary_accounting(self):
        grouped, outside = clusters([event(T-1), event(T, 'b'), event(stamp(DAY, '15:15:00'), 'c')], DAY)
        self.assertEqual(outside, ['a', 'c'])
        self.assertEqual(grouped[0]['member_ids'], ['b'])

    def test_reversal_symmetric_and_strict_sweep(self):
        for sign in (1, -1):
            p = pattern(sign)
            self.assertEqual(reversal(p['prior'], p['bar']), sign)
            p['bar']['low' if sign == 1 else 'high'] = p['prior']['low' if sign == 1 else 'high']
            self.assertEqual(reversal(p['prior'], p['bar']), 0)

    def test_doji_gap_missing_bar_and_future_close_cannot_confirm(self):
        for defect in ('doji', 'gap', 'missing', 'future', 'late'):
            p = pattern()
            if defect == 'doji':
                p['prior']['close'] = p['prior']['open']
            elif defect == 'gap':
                p['prior']['gap_ms'] = 15001
            elif defect == 'missing':
                p['prior']['end'] -= 1
            elif defect == 'future':
                p['bar']['available'] = (p['bar']['end']-1, 1, 1)
            else:
                p['bar']['available'] = (p['bar']['end']+15*NS+1, 1, 1)
            self.assertEqual(reversal(p['prior'], p['bar']), 0, defect)

    def test_confirmation_requires_frozen_cluster_and_first_valid_candle(self):
        grouped, _ = clusters([event(T)], DAY)
        early = pattern(start=T+60*NS, index=0)
        valid = pattern()
        quotes = [quote(T+120*NS), quote(valid['order'][0], seq=2)]
        found, _ = confirmations(grouped, [early, valid], quotes, 1, quality())
        self.assertEqual(found[0]['order'], valid['order'])
        self.assertEqual(found[0]['geometry']['status'], 'UNROUNDED_RESEARCH_REFERENCES')
        self.assertFalse(found[0]['geometry']['trade_eligible'])

    def test_cluster_close_missing_and_deadline_actual_availability(self):
        grouped, _ = clusters([event(T)], DAY)
        found, attempts = confirmations(grouped, [], [quote(T+123*NS)], 1, quality())
        self.assertFalse(found)
        self.assertEqual(attempts[0]['status'], 'CLUSTER_CLOSE_QUOTE_MISSING')
        late = pattern(start=T+700*NS)
        found, _ = confirmations(grouped, [late], [quote(T+120*NS), quote(late['order'][0])], 1, quality())
        self.assertFalse(found)

    def test_shared_confirmation_deduplicates_and_quality_cannot_retry(self):
        grouped, _ = clusters([event(T), event(T+120*NS, 'b')], DAY)
        p = pattern(start=T+300*NS, index=2)
        quotes = [quote(T+120*NS), quote(T+240*NS), quote(p['order'][0])]
        q = quality({'DEPTH_INTEGRITY': [(T, T+NS)]})
        found, attempts = confirmations(grouped, [p], quotes, 1, q)
        self.assertEqual(len(found), 1)
        self.assertEqual(found[0]['cluster_ids'], ['a', 'b'])
        self.assertEqual(len(attempts), 2)
        self.assertFalse(found[0]['source_qualified'])
        self.assertTrue(found[0]['price_qualified'])

    def test_mask_half_open_and_closed_evidence(self):
        mask = Mask([(10, 20), (20, 30)])
        self.assertTrue(mask.hit(0, 10))
        self.assertFalse(mask.hit(30, 30))
        self.assertTrue(mask.hit(29, 30))

    def test_future_quality_changes_annotation_not_confirmation(self):
        grouped, _ = clusters([event(T)], DAY)
        p = pattern()
        quotes = [quote(T+120*NS), quote(p['order'][0])]
        clear, _ = confirmations(grouped, [p], quotes, 1, quality())
        excluded, _ = confirmations(grouped, [p], quotes, 1, quality({'DEPTH_INTEGRITY': [(T, T+1000*NS)]}))
        for field in ('order', 'cluster_ids', 'geometry', 'independent'):
            self.assertEqual(clear[0][field], excluded[0][field])

    def test_independent_cohort_reserves_full_endpoint_window(self):
        grouped, _ = clusters([event(T), event(T+480*NS, 'b'), event(T+1200*NS, 'c')], DAY)
        ps = [pattern(start=T+x*NS, index=i+1) for i, x in enumerate((240, 720, 1440))]
        qs = sorted([quote(g['end_ns']) for g in grouped]+[quote(p['order'][0]) for p in ps], key=lambda q:q['key'])
        for p in ps:
            p['quote_index'] = next(i for i, q in enumerate(qs) if q['key'][0] == p['order'][0])
        eps, _ = confirmations(grouped, ps, qs, 1, quality())
        self.assertEqual([e['independent'] for e in eps], [True, False, True])

    def test_geometry_uses_current_quote_and_only_causal_targets(self):
        p = pattern()
        q = quote(p['order'][0], bid=106.8, ask=107)
        g = geometry(p, q)
        self.assertEqual(g['entry_reference'], 107)
        self.assertAlmostEqual(g['structural_sl'], 98.9)
        self.assertEqual([t['price'] for t in g['targets']], [110, 120])
        q['amt']['timestamp_ms'] += 1
        self.assertFalse(geometry(p, q)['targets'])
        q['bid'] = q['ask']
        self.assertEqual(geometry(p, q)['reason'], 'EXECUTION_BBO_INVALID')

    def test_late_endpoint_not_used_for_mfe_and_outcomes_do_not_mutate(self):
        e = case(T)
        quotes = [quote(T, 100), quote(T+30*NS-1, 102), quote(T+31*NS, 200)]
        before = deepcopy(e)
        r = outcomes(e, quotes, quality(), DAY)[0]
        self.assertEqual(r['signed_points'], 100)
        self.assertEqual(r['mfe'], 2)
        self.assertEqual(e, before)
        self.assertFalse(r['is_pnl'])

    def test_outcome_price_and_full_source_tiers_separate(self):
        e = case(T)
        quotes = [quote(T, 100), quote(T+30*NS, 101)]
        r = outcomes(e, quotes, quality({'DEPTH_INTEGRITY': [(T+NS, T+2*NS)]}), DAY)[0]
        self.assertTrue(r['price_qualified'])
        self.assertFalse(r['full_source_qualified'])
        r = outcomes(e, quotes, quality({'INVALID_QUOTE_futures': [(T+NS, T+2*NS)]}), DAY)[0]
        self.assertFalse(r['price_qualified'])
        self.assertIsNone(r['signed_points'])

    def test_session_tail_and_late_endpoint_censored(self):
        t = stamp(DAY, '15:29:45')
        r = outcomes(case(t), [quote(t), quote(t+30*NS)], quality(), DAY)[0]
        self.assertFalse(r['price_qualified'])
        r = outcomes(case(T), [quote(T), quote(T+41*NS)], quality(), DAY)[0]
        self.assertFalse(r['price_qualified'])

    def test_control_absence_is_past_only_and_both_sides(self):
        p = pattern(start=T+900*NS, index=0)
        quotes = [quote(p['order'][0])]
        self.assertEqual(len(controls([p], [event(p['order'][0]+1)], quotes, DAY, 1, quality())), 1)
        self.assertFalse(controls([p], [event(p['order'][0], sign=-1)], quotes, DAY, 1, quality()))

    def test_control_selection_no_fallback_reuse_or_shared_paths(self):
        # Same half-hour and range, but disjoint long evidence/response spans.
        t = stamp(DAY, '10:00:00')
        a = case(t, begin=t-NS)
        b = case(t+1400*NS, 'b', begin=t+648*NS)
        self.assertEqual(stratum(a), stratum(b))
        matched = match_controls([a], [b])
        self.assertEqual(matched[0]['control'], 'b')
        b['evidence_start_ns'] = t+610*NS
        self.assertIsNone(match_controls([a], [b])[0]['control'])
        b['evidence_start_ns'] += NS
        b['source_qualified'] = False
        self.assertIsNone(match_controls([a], [b])[0]['control'])

    def test_real_engine_projection_closes_bars_only_at_actual_publication(self):
        from backend.replay_engine import ReplayRecord
        start = stamp(DAY, '09:15:00')
        records = [ReplayRecord((start+i*NS)//MS, 1, i, 'futures',
                               dict(ltp=100+i%10, volume=100+i, security_id='TEST', exchange_segment=2,
                                    best_bid_price=99, best_ask_price=101), source_timestamp_ns=start+i*NS)
                   for i in range(0, 302, 2)]
        quotes, bars, identity = project_quotes(records, DAY)
        self.assertEqual(identity, ('TEST', '2'))
        self.assertEqual(len(bars[5]), 1)
        self.assertEqual(bars[5][0]['available'][0], start+300*NS)
        self.assertEqual(len(bars[1]), 5)
        self.assertEqual(quotes[149]['amt']['timestamp_ms'], (start+298*NS)//MS)
        self.assertTrue(all(b['available'][0] >= b['end'] for arm in bars.values() for b in arm))


if __name__ == '__main__':
    unittest.main()
