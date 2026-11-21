from __future__ import annotations

import json
import tempfile
from datetime import time as dt_time
from pathlib import Path

import backend.replay_timeline as rt
from backend.replay_engine import ReplayConfig, ReplayRecord


def make_book(ts: int, bid_qty: float = 100.0, ask_qty: float = 200.0):
    return {
        'timestamp_ms': ts,
        'best_bid': 100.0,
        'best_ask': 100.5,
        'bids': {100.0: bid_qty, 99.5: 50.0, 99.0: 40.0},
        'asks': {100.5: ask_qty, 101.0: 60.0, 101.5: 40.0},
        'bid_orders': {100.0: 3, 99.5: 1, 99.0: 1},
        'ask_orders': {100.5: 4, 101.0: 1, 101.5: 1},
    }


def futures(ts: int, ltp: float, volume: int):
    return {
        'timestamp_ms': ts, 'ltp': ltp, 'ltq': 10, 'volume': volume, 'ltt': ts,
        'best_bid_price': 100.0, 'best_ask_price': 100.5,
    }


def test_build_and_read():
    records=[]; seq=0
    for ts,qty in [(1791171900000,100),(1791171900500,100),(1791171901000,95),(1791171901500,105),(1791171902000,100),(1791171902500,100),(1791171903000,100)]:
        seq+=1; records.append(ReplayRecord(ts,0,seq,'depth',make_book(ts,qty)))
    for ts,vol in [(1791171900000,1000),(1791171900600,1010),(1791171901200,1015),(1791171901800,1020),(1791171902000,1025),(1791171902500,1030),(1791171903000,1035)]:
        seq+=1; records.append(ReplayRecord(ts,1,seq,'futures',futures(ts,100.0,vol)))
    records.sort(key=lambda r:r.sort_key())

    def fake_merge(config, stats):
        return iter(records), {'date': config.date, 'start_time': '09:15', 'end_time':'09:20', 'warmup_minutes':0, 'depth_files':[], 'futures_files':[], 'spot_files':[]}

    old=rt.merge_records; rt.merge_records=fake_merge
    try:
        with tempfile.TemporaryDirectory() as td:
            cfg=ReplayConfig(date='2026-10-05', depth_dir=Path(td), futures_dir=Path(td), start_time=dt_time(9,15), end_time=dt_time(9,20), warmup_minutes=0)
            path=Path(td)/'cache.sqlite'
            meta=rt.ReplayTimelineBuilderV1(path, frame_interval_ms=100).build(cfg)
            assert path.exists()
            cache=rt.ReplayCache.open(path)
            assert cache.frame_count() >= 1
            assert cache.all_events()
            frame=cache.get_frame(1)
            assert frame['book']['dom']
            assert frame['book']['levels']
            assert 'zones' in frame
            assert 'market_state' in frame
            assert frame['market_state']['schema_version'] == 'NIFTYFlow-MarketState-V1.5'
            assert frame['market_state']['timestamp_ms'] == frame['ts']
            assert 'amt_5m' in frame['market_state']
            assert 'major_liquidity' in frame['market_state']
            assert 'setup_v1' in frame['market_state']
            assert 'setup_v1' in frame['market_state']['context_status']
            assert 'signal_v1' in frame['market_state']
            assert 'signal_v1' in frame['market_state']['context_status']
            assert frame['market_state']['signal_v1'].get('status','NO_TRADE') in ('NO_TRADE','PAPER_SIGNAL')
            assert 'major_liquidity' in frame['market_state']
            assert 'setup_v1' in frame['market_state']
            last_frame = cache.get_frame(cache.frame_count())
            assert last_frame['market_state']['context_status']['amt_5m'] == 'AVAILABLE'
            assert last_frame['market_state']['amt_5m']['current_bar']['closed'] is False
            cache.close()
            assert meta['frame_count'] >= 1
            print('PASS replay frames include causal AMT, major liquidity, setup and Phase 8 paper-signal context')
    finally:
        rt.merge_records=old


def test_research_cache_separates_approximate_and_verified_levels():
    base=1791171900000
    records=[]
    for i,ts in enumerate((base,base+3000,base+3200,base+4200,base+4500),1):
        records.append(ReplayRecord(ts,0,i,'depth',make_book(ts)))
    for i,(offset,volume) in enumerate(((0,1000),(3000,1050),(3200,1060),(4200,1070)),10):
        packet=futures(base+offset,100.5,volume)
        packet.update(security_id='99',exchange_segment=2)
        records.append(ReplayRecord(base+offset,1,i,'futures',packet))
    records.sort(key=lambda r:r.sort_key())
    def fake_merge(config,stats):
        return iter(records),{'date':config.date,'start_time':'09:15','end_time':'09:20',
                              'warmup_minutes':0,'depth_files':[],'futures_files':[],'spot_files':[]}
    old=rt.merge_records;rt.merge_records=fake_merge
    try:
        with tempfile.TemporaryDirectory() as td:
            cfg=ReplayConfig(date='2026-10-05',depth_dir=Path(td),futures_dir=Path(td),
                             start_time=dt_time(9,15),end_time=dt_time(9,20),warmup_minutes=0)
            path=Path(td)/'research.sqlite'
            rt.ReplayTimelineBuilderV1(path,frame_interval_ms=100,replay_mode='approximate').build(cfg)
            cache=rt.ReplayCache.open(path)
            try:
                assert cache.meta()['replay_mode']=='approximate'
                before=cache.get_frame(cache.nearest_seq_at_or_before_ts(base+1000))['market_state']
                after=cache.get_frame(cache.frame_count())['market_state']
                assert before['amt_5m'].get('vah') is None
                assert after['amt_5m_verified']['vah'] is None
                assert after['amt_5m']['profile_quality']=='REPLAY_APPROXIMATE_PARTIAL'
                assert after['amt_5m']['vpoc'] is not None
                assert after['amt_absorption_research_v1']['evaluation_mode']=='REPLAY_RESEARCH_ONLY'
                assert after['amt_absorption_v1']['regime']=='UNKNOWN'
            finally:
                cache.close()
    finally:
        rt.merge_records=old

if __name__=='__main__':
    test_build_and_read()
    print('Interactive Replay UI integration tests: PASS')
