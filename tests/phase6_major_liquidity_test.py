"""Phase 6 unit / causal integration tests; no broker SDK needed."""
import unittest
from dataclasses import replace
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
from backend.major_liquidity_engine import MajorLiquidityConfig, MajorLiquidityZoneEngineV1
from backend.feature_engine import UnifiedFeatureEngineV1
from backend.liquidity_zone_engine import LiquidityZoneEngineV1, LiquidityZone, LiquidityZoneEngineConfig
from backend.replay_engine import ReplayEngineV1

TZ = ZoneInfo('Asia/Kolkata')
BASE = int(datetime(2026,10,12,10,10,tzinfo=TZ).timestamp() * 1000)


def z(i, side='BID', p=22400.0, score=80, state='STRONG', qty=1000):
    return dict(zone_id=i, side=side, price=p, state=state, score=score,
                current_qty=qty, persistence_ms=30_000,
                replenishment_cycles=3, interactions=1)


class Tests(unittest.TestCase):
    def test_groups_adjacent_same_side_but_not_opposing_side(self):
        e=MajorLiquidityZoneEngineV1()
        x=e.update([z(1,p=22400.0),z(2,p=22400.25),z(3,side='ASK',p=22400.10)],timestamp_ms=BASE,reference_price=22400.2)
        self.assertEqual(x['region_count'],2)
        self.assertEqual(x['major_candidate_count'],1)
        bid=next(r for r in x['regions'] if r['side']=='BID')
        self.assertEqual(bid['member_zone_ids'], [1,2])
        self.assertAlmostEqual(bid['displayed_qty'],2000)
        self.assertEqual(bid['classification'], 'MAJOR_CANDIDATE')
        self.assertNotIn('signal',x)

    def test_single_level_is_not_major(self):
        x=MajorLiquidityZoneEngineV1().update([z(1)],timestamp_ms=BASE)
        self.assertEqual(x['major_candidate_count'],0)
        self.assertEqual(x['regions'][0]['classification'],'OBSERVED_CLUSTER')

    def test_no_chaining_into_giant_region(self):
        e=MajorLiquidityZoneEngineV1(MajorLiquidityConfig(merge_gap_ticks=10,max_span_ticks=20))
        x=e.update([z(i,p=22400.0+0.5*i) for i in range(8)],timestamp_ms=BASE)
        self.assertTrue(all(r['width_ticks']<=20 for r in x['regions']))
        self.assertGreater(x['region_count'],1)

    def test_no_duplication_and_source_incomplete_gates_major(self):
        e=MajorLiquidityZoneEngineV1()
        x=e.update([z(1),z(1,qty=1250),z(2,p=22400.25)],timestamp_ms=BASE,source_complete=False)
        self.assertEqual(x['eligible_zone_count'],2)
        self.assertEqual(x['major_candidate_count'],0)
        self.assertFalse(x['available'])
        self.assertIn('INCOMPLETE_LIQUIDITY_SOURCE',x['data_quality']['flags'])

    def test_token_sized_neighbor_cannot_upgrade_one_level(self):
        x=MajorLiquidityZoneEngineV1().update([z(1,qty=10000),z(2,p=22400.1,qty=1)],timestamp_ms=BASE)
        self.assertEqual(x['major_candidate_count'],0)
        self.assertEqual(x['regions'][0]['meaningful_member_count'],1)

    def test_two_zone_ids_same_price_are_not_two_levels(self):
        x=MajorLiquidityZoneEngineV1().update([z(1),z(2,p=22400.0)],timestamp_ms=BASE)
        self.assertEqual(x['major_candidate_count'],0)
        self.assertEqual(x['regions'][0]['distinct_price_levels'],1)

    def test_stable_region_id_needs_constituent_lifecycle_overlap(self):
        e=MajorLiquidityZoneEngineV1()
        x=e.update([z(1),z(2,p=22400.2)],timestamp_ms=BASE)
        rid=x['regions'][0]['region_id']
        x=e.update([z(1),z(2,p=22400.2),z(3,p=22400.3)],timestamp_ms=BASE+1000)
        self.assertEqual(x['regions'][0]['region_id'],rid)
        x=e.update([],timestamp_ms=BASE+2000)
        self.assertEqual(x['region_count'],0)
        x=e.update([z(4),z(5,p=22400.2)],timestamp_ms=BASE+3000)
        self.assertNotEqual(x['regions'][0]['region_id'],rid)

    def test_split_assigns_previous_id_to_at_most_one_child(self):
        e=MajorLiquidityZoneEngineV1()
        first=e.update([z(1,p=100),z(2,p=100.2),z(3,p=100.4)],timestamp_ms=BASE)
        old=first['regions'][0]['region_id']
        # moving zone lifecycles to widely separated prices is synthetic,
        # but exercises deterministic one-to-one match behavior.
        x=e.update([z(1,p=100),z(2,p=105),z(3,p=110)],timestamp_ms=BASE+1000)
        self.assertEqual([r['region_id'] for r in x['regions']].count(old),1)
        self.assertEqual(len({r['region_id'] for r in x['regions']}),3)

    def test_out_of_order_and_future_and_stale(self):
        e=MajorLiquidityZoneEngineV1()
        x=e.update([z(1),z(2,p=22400.25)],timestamp_ms=BASE)
        e.update([],timestamp_ms=BASE-1)
        self.assertEqual(e.health()['stats']['out_of_order_ignored'],1)
        self.assertEqual(e.snapshot(BASE-1)['status'],'FUTURE_SOURCE_HIDDEN')
        self.assertEqual(e.snapshot(BASE+2600)['status'],'STALE')
        self.assertFalse(e.snapshot(BASE+2600)['available'])
        self.assertEqual(e.snapshot(BASE)['major_candidate_count'],1)

    def test_session_resets_old_regions(self):
        e=MajorLiquidityZoneEngineV1()
        e.update([z(1),z(2,p=22400.2)],timestamp_ms=BASE)
        next_day=int((datetime.fromtimestamp(BASE/1000,TZ)+timedelta(days=1)).timestamp()*1000)
        x=e.update([],timestamp_ms=next_day)
        self.assertEqual(x['region_count'],0)
        self.assertEqual(x['major_candidate_count'],0)

    def test_feature_marketstate_hides_future_major_context(self):
        engine=UnifiedFeatureEngineV1()
        aggregator=MajorLiquidityZoneEngineV1()
        ctx=aggregator.update([z(1),z(2,p=22400.2)],timestamp_ms=BASE)
        engine.update_context(major_liquidity=ctx)
        first=engine.snapshot(BASE-1, record=False)
        self.assertEqual(first['major_liquidity'],{})
        now=engine.snapshot(BASE, record=False)
        self.assertTrue(now['availability']['major_liquidity'])
        self.assertEqual(now['major_liquidity']['major_candidate_count'],1)
        late=engine.snapshot(BASE+3000, record=False)
        self.assertFalse(late['availability']['major_liquidity'])
        self.assertEqual(late['major_liquidity']['status'],'STALE')

    def test_replay_feature_context_uses_same_lifecycle_source(self):
        replay=ReplayEngineV1()
        for i,p in enumerate((22400.,22400.2)):
            zone=LiquidityZone(zone_id=i+1,side='BID',price=p,first_seen_ts_ms=BASE-30000,
                               last_seen_ts_ms=BASE,last_update_ts_ms=BASE,state='STRONG',score=80,
                               current_qty=500,peak_qty=500,observed_books=200)
            replay.zone_engine.zones[('BID',i)] = zone
        replay.zone_engine.last_book_ts_ms=BASE
        replay._update_major_liquidity(BASE,22400.1)
        result=replay.feature_engine.snapshot(BASE,record=False)
        self.assertEqual(result['major_liquidity']['major_candidate_count'],1)
        self.assertEqual(result['major_liquidity']['regions'][0]['member_zone_ids'],[1,2])
        self.assertEqual(result['source_timestamps_ms']['major_liquidity'],BASE)

    def test_uncapped_lifecycle_reader_includes_lower_scored_levels(self):
        e=LiquidityZoneEngineV1(LiquidityZoneEngineConfig(max_zones=2))
        for i in range(25):
            row=LiquidityZone(zone_id=i+1,side='BID',price=100+i*0.05,first_seen_ts_ms=BASE,
                              last_seen_ts_ms=BASE,last_update_ts_ms=BASE,state='DEVELOPING',score=65,
                              current_qty=100,peak_qty=100,observed_books=2)
            e.zones[('BID', i)] = row
        rows=e.active_zone_rows()
        self.assertEqual(len(rows),25)
        self.assertTrue(all(r['state']=='DEVELOPING' for r in rows))


if __name__=='__main__':
    unittest.main(verbosity=2)
