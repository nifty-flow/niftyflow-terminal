"""Phase 10.4.1: exact score/zone/event parity and profiler safety tests.

No Dhan credentials, data files or live broker requests are used.
"""
import json
import random
import tempfile
import unittest
from collections import Counter
from pathlib import Path
from unittest.mock import patch

from backend.liquidity_zone_engine import LiquidityZoneEngineV1
from backend.replay_engine import ReplayEngineV1, ReplayRecord, ReplayConfig
from backend.replay_timeline import ReplayTimelineBuilderV1, ReplayCache, CACHE_VERSION
from backend.replay_jobs import _clock_ms

BASE_TS = _clock_ms('2026-10-13','09:15')


def sample_book(ts, tick=0, levels=80):
    price=22500 + (tick % 9)*.05
    return {'timestamp_ms':ts,
            'best_bid':price,'best_ask':price+5,
            'bids':{round(price-i*.05,2):float(70 + ((i*11+tick*7)%29)*65) for i in range(levels)},
            'asks':{round(price+5+i*.05,2):float(80 + ((i*7+tick*13)%31)*55) for i in range(levels)}}


def sample_records(count=10):
    return [ReplayRecord(BASE_TS + i*250, 0, i, 'depth', sample_book(BASE_TS+i*250, tick=i)) for i in range(count)]


class Tests(unittest.TestCase):
    def test_percentile_matches_legacy_with_ties(self):
        rng=random.Random(42)
        for count in (1,2,3,20,100,200):
            for _ in range(20):
                # Duplicates, sparse and dominating levels are deliberate.
                values=[float(rng.choice([1, 2, 2, 5, 8, 40, 40, 1000])) for _ in range(count)]
                ordered=sorted(values)
                for v in set(values) | {0.,3.,100.,2500.}:
                    self.assertEqual(LiquidityZoneEngineV1._percentile(v,values),
                        LiquidityZoneEngineV1._percentile_from_ordered(v,ordered),
                        (count,ordered,v))

    def test_zone_lifecycle_snapshot_parity_with_original_percentile(self):
        # Reference path uses the original per-level sort and tie semantics.
        original=LiquidityZoneEngineV1._percentile_from_ordered
        fast=LiquidityZoneEngineV1()
        legacy=LiquidityZoneEngineV1()
        try:
            # Build reference first so the class-level change does not leak into
            # the optimized engine. All input books are exactly identical.
            with patch.object(LiquidityZoneEngineV1,'_percentile_from_ordered',
                 new=staticmethod(lambda v,ordered: LiquidityZoneEngineV1._percentile(v,ordered))):
                old=[legacy.on_book(sample_book(BASE_TS+i*350,i)) for i in range(15)]
            new=[fast.on_book(sample_book(BASE_TS+i*350,i)) for i in range(15)]
            self.assertEqual(old,new)
            self.assertEqual(dict(legacy.stats),dict(fast.stats))
        finally:
            self.assertIs(LiquidityZoneEngineV1._percentile_from_ordered,original)

    def test_replay_event_zone_parity_without_redundant_observation(self):
        records=sample_records(12)
        optimized=ReplayEngineV1(retain_zone_update_records=False)
        old=ReplayEngineV1(retain_zone_update_records=False)
        base=ReplayEngineV1._process_depth
        # The only removed work: a second zone archive scan after event on_book.
        def old_depth(self,book,ts,*,evaluation_start_ms=None):
            base(self,book,ts,evaluation_start_ms=evaluation_start_ms)
            self._observe_zones(ts,'depth_post_event', record_updates=True)
        with patch.object(ReplayEngineV1,'_process_depth',new=old_depth):
            old_summary=old.run(records)
        new_summary=optimized.run(records)
        for section in ('event_engine','liquidity_zone_engine','major_liquidity_engine',
                        'events','zones','stats'):
            self.assertEqual(old_summary[section],new_summary[section],section)
        self.assertEqual(old.zone_archive,optimized.zone_archive)
        self.assertEqual(old._event_records,optimized._event_records)

    def test_profile_enabled_produces_per_stage_totals(self):
        eng=ReplayEngineV1(retain_zone_update_records=False,profile_stages=True)
        summary=eng.run(sample_records(5))
        stages=summary['stage_timings']
        for name in ('source.decode_and_merge','record.depth_total','depth.zone_on_book',
                     'depth.zone_observe','depth.event_on_book','depth.major_liquidity'):
            self.assertIn(name,stages)
            self.assertGreater(stages[name]['calls'],0)
            self.assertGreaterEqual(stages[name]['seconds'],0)
        self.assertEqual(stages['record.depth_total']['calls'],5)
        plain=ReplayEngineV1(profile_stages=False).run(sample_records(1))
        self.assertEqual(plain['stage_timings'],{})

    def test_actual_timeline_contains_profile_with_no_future_events(self):
        with tempfile.TemporaryDirectory() as d:
            cache_path=Path(d)/'sample.sqlite'
            cfg=ReplayConfig('2026-10-13',Path(d)/'missing_depth',Path(d)/'missing_futures',
                output_dir=Path(d),warmup_minutes=0)
            records=sample_records(8)
            manifest={'date':'2026-10-13','depth_files':[],'futures_files':[],'spot_files':[],
                      'start_time':'09:15','end_time':'15:40','warmup_minutes':0}
            with (patch('backend.replay_timeline.merge_records', return_value=(iter(records),manifest)),
                  patch('backend.replay_timeline._seed_previous_session_amt', return_value={'status':'UNAVAILABLE'})):
                meta=ReplayTimelineBuilderV1(cache_path,250).build(cfg)
            self.assertEqual(meta['frame_count'],8)
            self.assertIn('depth.zone_on_book',meta['build_profile']['stage_timings'])
            self.assertEqual(meta['build_profile']['stage_timings']['record.depth_total']['calls'],8)
            cache=ReplayCache.open(cache_path)
            try:
                self.assertEqual(cache.meta()['cache_version'], CACHE_VERSION)
                self.assertEqual(cache.frame_count(),8)
                self.assertEqual(cache.all_events(),[])
            finally: cache.close()

    def test_prepared_cache_version_includes_receive_order_contract(self):
        # Precise reconstruction/order changes historical analytical outputs.
        self.assertTrue(CACHE_VERSION.startswith('NIFTYFlow-Replay-UI-V1.13-'))
        self.assertIn('SegmentFlowV1', CACHE_VERSION)
        self.assertIn('ReplayApproxProfileV1', CACHE_VERSION)
        for contract in ('Analyst-Trail-V1', 'ReceiveOrderV2', 'EventAvailabilityV1',
                         'PaperObservationsV1', 'AtomicPairSupportV1', 'VolumeLineageV1',
                         'PreviousSessionLineageV1', 'AMTAbsorptionStrategyV1'):
            with self.subTest(contract=contract):
                self.assertIn(contract, CACHE_VERSION)


if __name__=='__main__': unittest.main(verbosity=2)
