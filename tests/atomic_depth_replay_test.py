"""Synthetic archive/cache and source-order tests; no retained market inputs."""
from collections import Counter
from dataclasses import replace
from datetime import time
import heapq
import json
import sqlite3

import pandas as pd
import pytest

from backend.engine import OrderBookEngine
from backend.replay_engine import (ReplayConfig, ReplayEngineV1, ReplayRecord,
    depth_reconstruction_identity, iter_depth_books, pair_depth_side_packets,
    LEGACY_DEPTH_RECONSTRUCTION)
from backend.replay_timeline import ReplayTimelineBuilderV1
from tests.atomic_depth_pair_test import packet, rows
from tests.replay_depth_reader_test import _write_timestamp_tie_fixture


def test_strict_file_split_preserves_all_rows_order_and_receive_precision(tmp_path):
    source = pd.read_parquet(_write_timestamp_tie_fixture(tmp_path))
    a, b = tmp_path/'a.parquet', tmp_path/'b.parquet'
    source.iloc[:100].to_parquet(a, index=False)
    source.iloc[100:].to_parquet(b, index=False)
    before = [p.read_bytes() for p in (a, b)]
    records = list(iter_depth_books([a, b], Counter(), mode='atomic', continuity_generation='synthetic'))
    assert [(r.payload['best_bid'], r.payload['best_ask']) for r in records] == [(100, 101), (100.25, 101.25)]
    assert [r.source_timestamp_ns for r in records] == [
        pd.Timestamp('2026-10-06T09:15:09.100000+05:30').value,
        pd.Timestamp('2026-10-06T09:15:09.248419+05:30').value]
    assert all(len(r.payload['bids']) == len(r.payload['asks']) == 200 for r in records)
    assert [p.read_bytes() for p in (a, b)] == before
    with pytest.raises(ValueError, match='SOURCE_CONTINUITY_UNKNOWN'):
        list(iter_depth_books([a, b], Counter(), mode='atomic'))


@pytest.mark.parametrize('bad', ['duplicate_price', 'negative', 'nan', 'identity', 'missing_identity', 'unknown_side', 'empty_sides'])
def test_strict_archive_rejects_intrinsic_anomalies_instead_of_repairing_them(tmp_path, bad):
    path = _write_timestamp_tie_fixture(tmp_path)
    df = pd.read_parquet(path)
    if bad == 'duplicate_price': df.loc[1, 'price'] = df.loc[0, 'price']
    elif bad == 'negative': df.loc[0, 'quantity'] = -1
    elif bad == 'nan': df.loc[0, 'quantity'] = float('nan')
    elif bad == 'identity': df.loc[200:399, 'security_id'] = 1000
    elif bad == 'missing_identity': df = df.drop(columns=['security_id'])
    elif bad == 'empty_sides': df.loc[200:599, ['price', 'quantity', 'orders']] = 0
    else: df.loc[200:399, 'side'] = 'UNKNOWN'
    df.to_parquet(path, index=False)
    with pytest.raises(ValueError):
        list(iter_depth_books([path], Counter(), mode='atomic', continuity_generation='synthetic'))


def test_futures_between_sides_see_previous_book_in_live_and_strict_replay():
    base = 1_700_000_000_000_000_000
    sides = [packet('BID', 100, base), packet('ASK', 101, base+100),
             packet('BID', 102, base+200), packet('ASK', 103, base+300)]
    live = OrderBookEngine(99)
    live_books = []
    for i, p in enumerate(sides):
        live.apply_side(p['side'], rows(next(iter(p['levels']))), p['timestamp_ms'])
        if i in (1, 2, 3):
            live_books.append(live.causal_book(p['timestamp_ms']))
    futures = [ReplayRecord(base//1_000_000, 1, i, 'futures',
                           {'LTP': 100.5, 'volume': 100+i, 'LTQ': 1}, base+n)
               for i, n in enumerate((150, 250, 350), 1)]
    records = heapq.merge(pair_depth_side_packets(sides, mode='atomic'), futures, key=lambda r: r.sort_key())
    observed = []
    engine = ReplayEngineV1()
    engine.run(records, on_record=lambda r, e: observed.append(e.latest_book) if r.kind == 'futures' else None)
    assert [(b['best_bid'], b['best_ask']) for b in observed] == [(100, 101), (100, 101), (102, 103)]
    assert [(b['best_bid'], b['best_ask']) for b in live_books] == [(b['best_bid'], b['best_ask']) for b in observed]


@pytest.mark.parametrize('bad', ['missing_ask', 'backward', 'session', 'malformed', 'missing_identity'])
def test_strict_pair_boundaries_fail_closed(bad):
    base = pd.Timestamp('2026-10-06T23:59:59.999+05:30').value
    b, a = packet('BID', 100, base), packet('ASK', 101, base+1)
    if bad == 'backward': a['source_timestamp_ns'] = base-1
    elif bad == 'session': a['source_timestamp_ns'] = base+1_000_000
    elif bad == 'malformed': a['levels'] = {101: float('nan')}
    elif bad == 'missing_identity': b.pop('security_id'); a.pop('security_id')
    with pytest.raises(ValueError):
        list(pair_depth_side_packets([b] if bad == 'missing_ask' else [b, a], mode='atomic'))


def test_atomic_cache_identity_cannot_replace_or_be_discovered_as_legacy(tmp_path):
    from backend.replay_jobs import ReplayPreparationManager, CACHE_SUFFIX
    from tests.phase10_4_replay_test import fake_cache
    manager = ReplayPreparationManager(tmp_path/'data')
    path = manager.cache_root/('replay_synthetic'+CACHE_SUFFIX)
    fake_cache(path)
    config = ReplayConfig('2026-10-13', tmp_path/'depth', tmp_path/'futures', None,
                          tmp_path/'output', time(9, 15), time(9, 30))
    strict = replace(config, depth_pairing='atomic', depth_continuity_generation='synthetic-known-interval')
    assert depth_reconstruction_identity(config) == LEGACY_DEPTH_RECONSTRUCTION
    assert depth_reconstruction_identity(strict) != depth_reconstruction_identity(config)
    assert depth_reconstruction_identity(strict) != depth_reconstruction_identity(replace(strict, depth_continuity_generation='another'))
    before = path.read_bytes()
    try:
        with pytest.raises(ValueError, match='Incompatible cache preserved'):
            ReplayTimelineBuilderV1(path).build(strict)
        assert path.read_bytes() == before
        with pytest.raises(ValueError, match='SOURCE_CONTINUITY_UNKNOWN'):
            ReplayTimelineBuilderV1(tmp_path/'unknown.sqlite').build(replace(strict, depth_continuity_generation=None))
        assert not (tmp_path/'unknown.sqlite').exists()
        with sqlite3.connect(path) as conn:
            conn.execute('UPDATE meta SET value=? WHERE key=?',
                         (json.dumps(depth_reconstruction_identity(strict)), 'depth_reconstruction'))
        assert manager._cache_meta(path) is None
    finally:
        manager._executor.shutdown(wait=True)


def test_completed_crossed_book_is_not_repaired_or_requalified():
    from backend.feature_engine import UnifiedFeatureEngineV1
    records = list(pair_depth_side_packets([packet('BID', 102, 1_700_000_000_000_000_000),
        packet('ASK', 101, 1_700_000_000_001_000_000)], mode='atomic'))
    features = UnifiedFeatureEngineV1()
    features.on_book(records[0].payload)
    state = features.snapshot(records[0].timestamp_ms, record=False)
    assert state['data_quality']['book_crossed']
    assert 'CROSSED_BOOK' in state['data_quality']['quality_flags']


@pytest.mark.parametrize('boundary', ['generation', 'instrument', 'session'])
def test_strict_interval_cannot_bridge_boundary_even_between_complete_pairs(boundary):
    base = pd.Timestamp('2026-10-06T09:15:00+05:30').value
    stream = [packet('BID', 100, base), packet('ASK', 101, base+100),
              packet('BID', 102, base+200), packet('ASK', 103, base+300)]
    for p in stream[2:]:
        if boundary == 'generation': p['generation'] = 'new'
        elif boundary == 'instrument': p['security_id'] = 100
        else:
            p['source_timestamp_ns'] += 86400*1_000_000_000
            p['timestamp_ms'] = p['source_timestamp_ns']//1_000_000
    iterator = pair_depth_side_packets(stream, mode='atomic')
    assert next(iterator).payload['best_bid'] == 100
    with pytest.raises(ValueError, match='continuity interval'):
        next(iterator)
