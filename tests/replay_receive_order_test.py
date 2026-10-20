"""Opt-in replay ordering; public clocks and legacy engine behavior stay ms."""
from collections import Counter
import heapq
import pandas as pd
import pytest
from backend.replay_engine import (ReplayEngineV1, iter_depth_books, iter_futures_packets,
    iter_spot_packets, parse_timestamp_ns, parse_timestamp_ms, pair_depth_side_packets,
    _vectorized_depth_timestamp_ms)
from backend.execution_context_engine import ExecutionContextEngineV1
from backend.liquidity_zone_engine import LiquidityZoneEngineV1
from backend.event_engine import NIFTYFlowEventEngineV1
from tests.phase2_liquidity_zone_test import book
from tests.phase1_event_engine_test import CFG, make_book, make_flow
from tests.replay_depth_reader_test import _write_timestamp_tie_fixture, packet

TS = 1791258309000

def order(offset, priority=0, sequence=1):
    return (TS * 1_000_000 + offset, priority, sequence)

def test_execution_replay_distinct_equal_ms_duplicate_and_stale():
    engine = ExecutionContextEngineV1()
    engine.on_market_state({'timestamp_ms': TS, 'futures': 100}, replay_order=order(100))
    current = engine.on_market_state({'timestamp_ms': TS, 'futures': 101}, replay_order=order(200))
    assert current['current_bar']['observations'] == 2
    assert current['current_bar']['close'] == 101
    for offset in (200, 150):
        current = engine.on_market_state({'timestamp_ms': TS, 'futures': 999}, replay_order=order(offset))
    assert current['current_bar']['observations'] == 2
    assert engine.health()['stats']['out_of_order_ignored'] == 2

def test_zone_replay_missing_level_lifecycle_equal_ms_and_duplicates():
    engine = LiquidityZoneEngineV1()
    engine.on_book(book(TS), replay_order=order(100))
    replacement = book(TS, bid_price=22499.0)
    engine.on_book(replacement, replay_order=order(200))
    assert engine.stats['level_missing_observations'] == 1
    zone = next(z for z in engine.zones.values() if z.price == 22500 and z.side == 'BID')
    assert zone.missing_books == 1
    engine.on_book(replacement, replay_order=order(200))
    engine.on_book(replacement, replay_order=order(150))
    assert zone.missing_books == 1
    engine.on_book(replacement, replay_order=order(300))
    assert zone.missing_books == 2 and zone.state == 'REMOVED'

def test_event_replay_post_anchor_equal_ms_duplicate_and_expiry_boundary():
    engine = NIFTYFlowEventEngineV1(CFG)
    engine.on_book(make_book(TS), replay_order=order(100))
    engine.on_flow(make_flow(TS), replay_order=order(200, 1))
    engine.on_book(make_book(TS, ask_qty=600), replay_order=order(300))
    pending = engine.pending[0]
    assert pending.books_observed == 1 and pending.reduction_quantity == 400
    assert pending.first_reduction_ms == 0
    engine.on_book(make_book(TS, ask_qty=1), replay_order=order(300))
    engine.on_flow(make_flow(TS), replay_order=order(200, 1))
    assert len(engine.pending) == 1 and pending.books_observed == 1
    emitted = engine.on_book(make_book(TS + 2000, ask_qty=500),
                             replay_order=(order(0)[0] + 2_000_000_000, 0, 3))
    assert len(emitted) == 1
    assert emitted[0]['displayed_reduction_quantity'] == 500
    assert emitted[0]['causal_window_complete'] is True

def test_event_replay_rejects_future_book_within_same_ms():
    engine = NIFTYFlowEventEngineV1(CFG)
    engine.on_book(make_book(TS), replay_order=order(800))
    assert engine.on_flow(make_flow(TS), replay_order=order(700, 1)) == []
    assert not engine.pending and engine.stats['future_book_rejected'] == 1

def test_pre_anchor_and_exact_anchor_books_do_not_become_response_evidence():
    engine = NIFTYFlowEventEngineV1(CFG)
    engine.on_book(make_book(TS), replay_order=order(100))
    engine.on_flow(make_flow(TS), replay_order=order(300, 1))
    engine.on_book(make_book(TS, ask_qty=900), replay_order=order(200))
    engine.on_book(make_book(TS, ask_qty=800), replay_order=order(300, 1))
    assert engine.pending[0].books_observed == 0
    engine.on_book(make_book(TS, ask_qty=600), replay_order=order(400))
    assert engine.pending[0].books_observed == 1

def test_distinct_same_time_same_side_packets_keep_recorded_snapshot_order(tmp_path):
    frame = pd.read_parquet(_write_timestamp_tie_fixture(tmp_path))
    frame.loc[400:, 'received_at'] = frame.loc[200, 'received_at']
    frame.loc[600:, 'side'] = 'Bid'
    path = tmp_path / 'distinct.parquet'
    frame.to_parquet(path)
    books = list(iter_depth_books([path], Counter()))
    assert len(books) == 3
    assert len({r.payload['snapshot_id'] for r in books}) == 3
    assert [r.sequence for r in books] == [1, 2, 3]
    assert books[1].payload['best_bid'] != books[2].payload['best_bid']

def test_legacy_gates_unchanged_even_with_payload_metadata():
    engine = ExecutionContextEngineV1()
    for price in (100, 101):
        current = engine.on_market_state({'timestamp_ms': TS, 'futures': price,
                                         '_replay_order': order(price)})
    assert current['current_bar']['observations'] == 1
    zone = LiquidityZoneEngineV1()
    zone.on_book(book(TS)); zone.on_book(book(TS, bid_price=22499))
    assert zone.stats['level_missing_observations'] == 0
    event = NIFTYFlowEventEngineV1(CFG)
    event.on_flow(make_flow(TS), make_book(TS - 1))
    event.on_book(make_book(TS, ask_qty=600))
    assert event.pending[0].books_observed == 0

def test_precise_parse_and_truncation():
    stamp = pd.Timestamp('2026-10-06T09:15:09.100999123+05:30')
    for value in (stamp, str(stamp.value), stamp.value):
        assert parse_timestamp_ns(value) == stamp.value
    assert parse_timestamp_ms(stamp) == stamp.value // 1_000_000
    for values in ([stamp], [str(stamp)], [stamp.value], [None, stamp.value]):
        series = pd.Series(values, dtype='Int64') if isinstance(values[-1], int) else pd.Series(values)
        assert int(_vectorized_depth_timestamp_ms(series, pd).iloc[-1]) == stamp.value // 1_000_000
    for unrecorded_date in ('09:15:09', 'now', 'today', 'October 6'):
        assert parse_timestamp_ns(unrecorded_date) is None

def test_precise_tolerance_and_reversal():
    bid = dict(packet(TS, 'BID', 100), source_timestamp_ns=TS * 1_000_000)
    for age, expected in ((1_500_000_000, 1), (1_500_001_000, 0)):
        ask = dict(packet(TS + 1500, 'ASK', 101), source_timestamp_ns=TS * 1_000_000 + age)
        assert len(list(pair_depth_side_packets([bid, ask, dict(ask)]))) == expected
    with pytest.raises(ValueError, match='reversed'):
        list(pair_depth_side_packets([bid, dict(bid, source_timestamp_ns=TS * 1_000_000 - 1)]))

def test_cross_stream_merge_file_boundaries_and_causal_latest_book(tmp_path):
    frame = pd.read_parquet(_write_timestamp_tie_fixture(tmp_path))
    frame.loc[400:599, 'received_at'] = pd.Timestamp('2026-10-06T09:15:09.248100+05:30')
    frame.loc[600:, 'received_at'] = pd.Timestamp('2026-10-06T09:15:09.248800+05:30')
    first, second = tmp_path/'first.parquet', tmp_path/'second.parquet'
    frame.iloc[:500].to_parquet(first); frame.iloc[500:].to_parquet(second)
    f, spot = tmp_path/'futures.parquet', tmp_path/'spot.parquet'
    rows = [{'received_at': pd.Timestamp('2026-10-06T09:15:09.248050+05:30'), 'ltp': 100.5, 'volume': 1},
            {'received_at': pd.Timestamp('2026-10-06T09:15:09.248500+05:30'), 'ltp': 100.75, 'volume': 2}]
    pd.DataFrame(rows + [dict(rows[-1])]).to_parquet(f)
    pd.DataFrame([{'received_at': pd.Timestamp('2026-10-06T09:15:09.248600+05:30'), 'ltp': 100}]).to_parquet(spot)
    def records():
        return list(heapq.merge(iter_depth_books([first, second], Counter()),
            iter_futures_packets([f], Counter()), iter_spot_packets([spot], Counter()),
            key=lambda record: record.sort_key()))
    merged = records()
    assert merged == records()
    assert [r.kind for r in merged] == ['depth', 'futures', 'depth', 'futures', 'futures', 'spot', 'depth']
    snapshots = []
    engine = ReplayEngineV1()
    engine.run(merged, on_record=lambda record, current: snapshots.append(
        (record.kind, current.latest_book['best_bid'], current.latest_book['best_ask'])))
    assert snapshots[1] == ('futures', 100, 101)
    assert snapshots[3] == ('futures', 100.25, 101)
    assert snapshots[-1] == ('depth', 100.25, 101.25)
    assert engine.execution_context_engine.health()['stats']['price_observations'] == 3

def test_quote_reversal_reported_instead_of_sorted(tmp_path):
    path = tmp_path/'quotes.parquet'
    pd.DataFrame([{'received_at': pd.Timestamp(TS * 1_000_000 + offset, tz='UTC'), 'ltp': 100}
                  for offset in (800, 700)]).to_parquet(path)
    with pytest.raises(ValueError, match='reversed'):
        list(iter_spot_packets([path], Counter()))

@pytest.mark.parametrize('reader,kind', [
    (iter_futures_packets, 'futures'), (iter_spot_packets, 'spot'),
])
@pytest.mark.parametrize('prices', [(100, 101, 100), (100, 100, 100)])
@pytest.mark.parametrize('split', [None, 1, 2])
@pytest.mark.parametrize('received_at', [
    TS, pd.Timestamp('2026-10-06T09:15:09.000123+05:30'),
])
def test_same_timestamp_quotes_preserve_every_source_row(tmp_path, reader, kind, prices, split, received_at):
    rows = pd.DataFrame([{'received_at': received_at, 'ltp': price} for price in prices])
    first, second = tmp_path/'first.parquet', tmp_path/'second.parquet'
    if split is None:
        rows.to_parquet(first, index=False)
        files = [first]
    else:
        rows.iloc[:split].to_parquet(first, index=False)
        rows.iloc[split:].to_parquet(second, index=False)
        files = [first, second]
    stats = Counter()
    records = list(reader(files, stats))
    assert [record.payload['ltp'] for record in records] == list(prices)
    assert [record.sequence for record in records] == [1, 2, 3]
    assert all(record.timestamp_ms == TS for record in records)
    assert all(record.source_timestamp_ns == parse_timestamp_ns(received_at) for record in records)
    assert records == list(reader(files, Counter()))
    assert stats[f'{kind}_packets'] == 3
    assert stats.get(f'{kind}_duplicate_rows', 0) == 0

@pytest.mark.parametrize('old_version', [
    'NIFTYFlow-Replay-UI-V1.10-Analyst-Trail-V1-Phase10.4',
    'NIFTYFlow-Replay-UI-V1.10-Analyst-Trail-V1-Phase10.4-ReceiveOrderV2',
])
def test_old_cache_is_preserved_and_not_rebuilt_on_discovery(tmp_path, old_version):
    import json
    import sqlite3
    from unittest.mock import patch
    from backend.replay_jobs import ReplayPreparationManager, CACHE_SUFFIX, _stable_id
    from tests.phase10_4_replay_test import fake_cache
    manager = ReplayPreparationManager(tmp_path)
    try:
        path = manager.cache_root / ('replay_old' + CACHE_SUFFIX)
        fake_cache(path)
        with sqlite3.connect(path) as conn:
            conn.execute('UPDATE meta SET value=? WHERE key=?', (json.dumps(old_version), 'cache_version'))
        before = path.read_bytes()
        with patch('backend.replay_jobs.ReplayTimelineBuilderV1.build', side_effect=AssertionError('No rebuild')):
            assert manager.find_ready('2026-10-13', '09:15', '09:30', 5) is None
        assert path.read_bytes() == before
        new_id = _stable_id('2026-10-13', '09:15', '09:30', 5)
        with patch('backend.replay_jobs.CACHE_VERSION', old_version):
            assert _stable_id('2026-10-13', '09:15', '09:30', 5) != new_id
    finally:
        manager._executor.shutdown(wait=True)
