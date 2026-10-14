"""Phase 10.4.2 hot-path parity tests (synthetic, deterministic; never orders)."""
from __future__ import annotations

import json
import random
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from backend.liquidity_zone_engine import LiquidityZoneEngineV1, LiquidityZoneEngineConfig
from backend.replay_engine import ReplayEngineV1, ReplayRecord, ReplayConfig
from backend.replay_timeline import ReplayTimelineBuilderV1, ReplayCache
from tests.phase10_4_1_test import BASE_TS, sample_book


def books(count=75, levels=200):
    # Realistic ranked levels, repeated ties, changing book-side membership,
    # deliberate terminal reappearance, and large price moves.
    for i in range(count):
        b = sample_book(BASE_TS + i * 490, i, levels=levels)
        # Drop every 12th displayed level on some packets.
        if i % 7 == 0:
            b['bids'] = {p:q for j,(p,q) in enumerate(b['bids'].items()) if j % 12 != 0}
        if i % 11 == 0:
            b['asks'] = {p:q for j,(p,q) in enumerate(b['asks'].items()) if j % 17 != 0}
        if i % 23 == 0:
            b['best_bid'] += 1.25
            b['best_ask'] += 1.25
        yield b


def reference_snapshot(engine, limit):
    snap=engine._snapshot()
    zones=sorted([z.as_public_dict(engine.reference_price,engine.config.tick_size)
                  for z in engine.zones.values()],
                 key=lambda z:(-float(z['score']),z['price']))
    snap['zones']=zones[:max(1,min(int(limit),100))]
    snap['all_zone_count']=len(engine.zones)
    snap['lifecycle_audit']=engine.lifecycle_audit()
    return snap


def replay_records(count=70):
    out=[]
    for i,b in enumerate(books(count=count, levels=150)):
        ts=int(b['timestamp_ms'])
        out.append(ReplayRecord(ts,0,i*3,'depth',b))
        if i%3==0:
            out.append(ReplayRecord(ts+30,1,i*3+1,'futures',{
                'timestamp_ms':ts+30,'ltp':b['best_bid'], 'ltq':5,
                'volume':1000+i*5,'ltt':ts+30,
                'best_bid_price':b['best_bid'],'best_ask_price':b['best_ask'],
            }))
        if i%5==0:
            out.append(ReplayRecord(ts+90,2,i*3+2,'spot',{'ltp':22500+i*.05,'timestamp_ms':ts+90}))
        # Price/flow paths run through the same causal replay orchestrator.
    return out


class Phase1042Tests(unittest.TestCase):
    def test_ranked_snapshot_is_exact_legacy_public_sort(self):
        e=LiquidityZoneEngineV1()
        for i,b in enumerate(books(55)):
            e.on_book(b)
            if i%7==0:
                e.on_price({'timestamp_ms':b['timestamp_ms']+1,'ltp':b['best_bid']+2.5})
            if i%9==0:
                e.on_flow({'timestamp_ms':b['timestamp_ms']+2,'direction':'SELL',
                           'price':b['best_bid'],'volume':50})
            self.assertEqual(e.zones_snapshot(limit=100),reference_snapshot(e,100),i)
            self.assertEqual(e.zones_snapshot(limit=12),reference_snapshot(e,12),i)
        self.assertGreater(e.stats['zones_created'], 30)
        self.assertGreater(e.stats['level_missing_observations'],0)

    def test_equal_rounded_score_uses_price_tie_break(self):
        e=LiquidityZoneEngineV1()
        e.on_book(next(books(1)))
        for zone in list(e.zones.values())[:10]:
            zone.score=71.031 if int(zone.zone_id)%2 else 71.049
        self.assertEqual(e.zones_snapshot(100),reference_snapshot(e,100))

    def test_fast_archive_matches_eager_replay_counters_events_and_zones(self):
        records=replay_records(72)
        eager=ReplayEngineV1(retain_zone_update_records=True,fast_zone_archive=False)
        fast=ReplayEngineV1(retain_zone_update_records=True,fast_zone_archive=True)
        a=eager.run(iter(records))
        b=fast.run(iter(records))
        for field in ('stats','event_engine','liquidity_zone_engine','major_liquidity_engine','events','zones'):
            self.assertEqual(a[field],b[field],field)
        self.assertEqual(eager.zone_update_records,fast.zone_update_records)
        self.assertEqual(eager.zone_archive,fast.zone_archive)
        self.assertEqual(eager._event_records,fast._event_records)
        self.assertGreater(len(fast.zone_archive),0)
        self.assertEqual(len(fast._zone_archive_refs),0)

    def test_full_book_lifecycle_matches_phase1041_golden_counts(self):
        # Golden accounting values generated from the shipped Phase 10.4.1
        # engine, using exactly these deterministic packets, price and flow.
        for legacy,expected in ((False,{
            "zones_created":787,"zones_removed":393,"zones_crossed":0,
            "level_missing_observations":2382,"terminal_zone_reappearances":388,
            "zones_became_strong":11344,"zones_became_weakening":13457,
            "zone_state_transitions":26682,"lifecycle_events_recorded":26682,
        }),(True,{
            "zones_created":416,"zones_removed":2881,"zones_crossed":0,
            "level_missing_observations":4475,"terminal_zone_reappearances":0,
            "zones_became_strong":13680,"zones_became_weakening":16031,
            "zone_state_transitions":31957,"lifecycle_events_recorded":31957,
        })):
            engine=LiquidityZoneEngineV1(legacy_v0_8_lifecycle=legacy)
            count=210 if not legacy else 240
            for i,book in enumerate(books(count)):
                engine.on_book(book)
                if i%9==0:
                    engine.on_price({"timestamp_ms":book["timestamp_ms"]+1,
                                     "ltp":book["best_bid"]+(2.75 if not legacy else 2.5)})
                if i%(17 if not legacy else 13)==0:
                    engine.on_flow({"timestamp_ms":book["timestamp_ms"]+2,
                                    "direction":"SELL","price":book["best_bid"],
                                    "volume":75 if not legacy else 50})
            actual=engine.lifecycle_audit()
            for key,value in expected.items():
                self.assertEqual(actual[key],value,(legacy,key))

    def test_legacy_index_direct_insertion_recovered(self):
        a=LiquidityZoneEngineV1()
        b=LiquidityZoneEngineV1()
        original=next(books(1))
        a.on_book(original); b.on_book(original)
        # Test under direct-injection compatibility like Phase 6.
        key=next(iter(a.zones))
        a.zones.pop(key); b.zones.pop(key)
        for i,book in enumerate(list(books(12))):
            self.assertEqual(a.on_book(book),b.on_book(book),i)
        self.assertEqual(a.lifecycle_audit(),b.lifecycle_audit())

    def test_replay_timeline_snapshot_reuse_exact_frame_payload(self):
        from backend import replay_timeline as tl
        records=replay_records(14)
        manifest={'date':'2026-10-13','depth_files':[],'futures_files':[], 'spot_files':[],
                  'start_time':'09:15','end_time':'09:30','warmup_minutes':0}
        with tempfile.TemporaryDirectory() as directory:
            cfg=ReplayConfig('2026-10-13',Path(directory)/'no_depth',Path(directory)/'no_fut',
                             output_dir=Path(directory),warmup_minutes=0)
            outputs=[]
            original=ReplayEngineV1._process_depth
            for no_reuse in (True,False):
                target=Path(directory)/('eager.sqlite' if no_reuse else 'fast.sqlite')
                def baseline_depth(engine, *args, **kwargs):
                    result=original(engine,*args,**kwargs)
                    engine.latest_zone_snapshot=None
                    return result
                with (patch.object(tl,'merge_records',return_value=(iter(records),manifest)),
                      patch.object(tl,'_seed_previous_session_amt',return_value={'status':'UNAVAILABLE'})):
                    if no_reuse:
                        with patch.object(ReplayEngineV1,'_process_depth',baseline_depth):
                            tl.ReplayTimelineBuilderV1(target,250).build(cfg)
                    else:
                        tl.ReplayTimelineBuilderV1(target,250).build(cfg)
                cache=ReplayCache.open(target)
                try:
                    # Use public frame methods to avoid dependence on physical SQLite compression.
                    rows=[cache.get_frame(seq) for seq in range(1,cache.frame_count()+1)]
                    outputs.append(rows)
                finally: cache.close()
            self.assertGreater(len(outputs[0]),0)
            self.assertEqual(outputs[0],outputs[1])


if __name__ == '__main__':
    unittest.main(verbosity=2)
