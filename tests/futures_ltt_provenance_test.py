"""Synthetic original bytes through the real SDK/collector/storage/read paths."""
import asyncio
from collections import Counter
from copy import deepcopy
from datetime import datetime, timedelta, timezone
import struct
import threading
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

from dhanhq import MarketFeed
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from collectors.unified_market import (EquityQuotes, futures_ltt_raw_epoch, market_route,
                                      source_timestamp, split_packets)
from tests.unified_golden_test import AT, contracts
from tests.unified_reliability_test import definitions
from tests.unified_sdk_test import quote_packet


def full_packet(epoch, sid=99, segment=2):
    depth = struct.pack('<IIHHff', 10, 20, 1, 2, 100, 100.5) * 5
    return struct.pack('<BHBIfHIfIIIIIIffff100s', 8, 162, segment, sid,
                       100.25, 2, epoch, 100, 1000, 100, 200, 10, 15, 5,
                       99, 98, 101, 97, depth)


def collect(packets, *, unified=True, missing_wire=False):
    """Execute full collector loop with only socket/auth/time/queue boundaries mocked."""
    ns = contracts()
    stop = threading.Event()
    active = threading.Event(); active.set()
    futures, spot, equity = [], [], []
    ns.update(asyncio=asyncio, MarketFeed=MarketFeed, UNIFIED_ACTIVE=unified,
              UNIFIED_EQUITIES=unified, split_packets=split_packets,
              FEED_RECEIVE_TIMEOUT_SECONDS=1, market_route=market_route,
              source_timestamp=source_timestamp, futures_ltt_raw_epoch=futures_ltt_raw_epoch,
              STOP_EVENT=stop, SESSION_STOP_EVENT=threading.Event(), SESSION_ACTIVE=active,
              MARKETS={'NIFTY': dict(futures_security_id=99, index_security_id=13)},
              EQUITY_QUOTES=EquityQuotes({'13': 'RELIANCE'}),
              EQUITY_WRITER=SimpleNamespace(put=lambda row: equity.append(deepcopy(row))),
              time=SimpleNamespace(monotonic=lambda: 0), logger=Mock(),
              ensure_access_token_valid=Mock(), TOKEN_LOCK=threading.Lock(),
              DHAN_ACCESS_TOKEN='synthetic-unused', CLIENT_ID='synthetic-unused', TOKEN_GENERATION=1,
              DhanContext=Mock(), _register_feed=Mock(), _unregister_feed=Mock(),
              _token_rotated=lambda _: False, is_trading_session=lambda _: True,
              force_close_feed=Mock(), note_feed_success=Mock(),
              STATE_LOCK=threading.Lock(), STATE={}, MARKET_STATE={'NIFTY': {}},
              futures_queue=futures, spot_queue=spot,
              safe_queue_put=lambda queue, row, label: queue.append(deepcopy(row)),
              publish_local=Mock(), safe_error=str,
              probe_token_after_feed_error=Mock(side_effect=AssertionError('Unexpected collector exception')))
    definitions({'ResilientMarketFeed', 'combined_market_collector'}, ns)
    feed = object.__new__(ns['ResilientMarketFeed'])
    feed.version = 'v2'
    feed.loop = asyncio.new_event_loop()
    feed.ws = SimpleNamespace(recv=AsyncMock(side_effect=[b''.join(packets)] if unified else packets))
    feed.run_forever = Mock()
    if missing_wire:
        get_data = feed.get_data

        def without_wire():
            decoded = get_data()
            decoded.pop('_wire_packet', None)
            return decoded

        feed.get_data = without_wire
    ns['ResilientMarketFeed'] = Mock(return_value=feed)
    clocks = iter(AT + timedelta(microseconds=i) for i in range(len(packets)))
    received_count = 0

    def now():
        nonlocal received_count
        received_count += 1
        if received_count == len(packets):
            stop.set()
        return next(clocks)

    ns['now_ist'] = now
    try:
        ns['combined_market_collector']()
        assert received_count == len(packets)
        assert len(futures) + len(spot) + len(equity) == len(packets)
        return ns, futures, spot, equity
    finally:
        feed.loop.close()


@pytest.mark.parametrize('epoch', [0, 1, 1792000001, 2147483648, 4294967295])
def test_exact_binary_sdk_collector_parquet_provenance(epoch, tmp_path):
    packet = full_packet(epoch)
    ns, rows, spot, equity = collect([packet])
    row, = rows
    expected = epoch or None
    assert row['ltt_raw_epoch'] == expected
    assert row['ltt'] == datetime.fromtimestamp(epoch, timezone.utc).strftime('%H:%M:%S')
    assert row['received_at'] == AT
    assert row['raw_payload']['LTT'] == row['ltt']
    assert '_wire_packet' not in row['raw_payload'] and 'ltt_raw_epoch' not in row['raw_payload']
    published = ns['publish_local'].call_args.args
    assert published == ('futures', row['raw_payload'], AT, '99', 2, epoch * 1000 if epoch else None)
    baseline = ns['normalize_market_response'](row['raw_payload'], AT)
    assert {k: v for k, v in row.items() if k != 'ltt_raw_epoch'} == baseline
    assert not spot and not equity
    assert ns['write_rows_to_chunk'](rows, tmp_path/'futures_full', 'futures') == 1
    path, = (tmp_path/'futures_full').rglob('*.parquet')
    old_path = tmp_path/'old.parquet'
    ns['write_parquet_atomic']([baseline], old_path)
    with pq.ParquetFile(path) as part, pq.ParquetFile(old_path) as old:
        field = part.schema_arrow.field('ltt_raw_epoch')
        assert field.type == pa.int64() and field.nullable
        assert list(part.schema_arrow)[:-1] == list(old.schema_arrow)
        stored, = part.read().to_pylist()
        prior, = old.read().to_pylist()
        assert stored.pop('ltt_raw_epoch') == expected
        assert stored == prior


def test_stacked_packets_keep_futures_provenance_out_of_other_streams():
    packets = [full_packet(123456789), struct.pack('<BHBIfI', 2, 16, 0, 13, 99.25, 123456789),
               quote_packet(epoch=123456789), full_packet(0)]
    ns, futures, spot, equity = collect(packets)
    assert [r['ltt_raw_epoch'] for r in futures] == [123456789, None]
    assert all('ltt_raw_epoch' not in r for r in spot + equity)
    assert all('ltt_raw_epoch' not in call.args[1] for call in ns['publish_local'].call_args_list)
    # Legacy SDK-only mode has no independent integer; do not infer from display.
    _, legacy, _, _ = collect([full_packet(123456789)], unified=False)
    assert legacy[0]['ltt_raw_epoch'] is None
    assert legacy[0]['ltt'] == futures[0]['ltt']


def test_unified_decoded_only_response_does_not_invent_epoch():
    ns, rows, _, _ = collect([full_packet(123456789)], missing_wire=True)
    assert rows[0]['ltt_raw_epoch'] is None
    assert rows[0]['ltt'] == '21:33:09'
    assert rows[0]['received_at'] == AT
    assert ns['publish_local'].call_args.args[-1] is None


@pytest.mark.parametrize('packet', [None, b'', 'not bytes', b'\x08' * 18,
    full_packet(10)[:-1], full_packet(10) + b'x', full_packet(10, sid=100),
    full_packet(10, sid=0), full_packet(10, segment=1), quote_packet(epoch=10),
    b'\x04' + full_packet(10)[1:], full_packet(10)[:1] + b'\0\0' + full_packet(10)[3:]])
def test_missing_malformed_and_wrong_identity_are_unavailable(packet):
    assert futures_ltt_raw_epoch(packet, 99) is None


def test_uint32_bytearray_and_missing_identity():
    assert futures_ltt_raw_epoch(bytearray(full_packet(4294967295)), '99') == 4294967295
    assert futures_ltt_raw_epoch(full_packet(10), None) is None


def write_mixed_parts(root, *, enriched, new_first=False, duplicate=False, distinct=False):
    """Same logical observations; provenance can be missing, null or numeric."""
    ns = contracts()
    base = ns['normalize_market_response'](dict(type='Full Data', exchange_segment=2,
        security_id=99, LTP='100.25', LTQ=2, LTT='04:32:00', volume=1000, OI=10), AT)
    rows = [deepcopy(base) for _ in range(4)]
    for i, row in enumerate(rows):
        row['received_at'] += timedelta(seconds=i)
        row['volume'] += i * 10
    if duplicate:
        rows[1] = deepcopy(rows[0])
        if distinct:
            rows[1]['ltp'] += 1
    if enriched:
        index = 0 if new_first else 1
        rows[index]['ltt_raw_epoch'] = 4294967295
        rows[2]['ltt_raw_epoch'] = None
        rows[3]['ltt_raw_epoch'] = 1
    paths = []
    for i, group in enumerate([rows[:1], rows[1:2], rows[2:]]):
        path = root/f'futures_20261015_1000_part{i}.parquet'
        ns['write_parquet_atomic'](group, path)
        paths.append(path)
    return paths


@pytest.mark.parametrize('new_first', [False, True])
def test_mixed_old_new_replay_research_and_metadata_paths(tmp_path, new_first):
    from backend.replay_engine import (ReplayConfig, ReplayEngineV1, dataframe_records,
        iter_futures_packets, merge_records)
    from collectors.session_operations import parquet_evidence
    from tools.research.phase9_inventory import build_inventory
    from tools.research.absorption_reversal import project_quotes
    results = []
    for enriched in (False, True):
        root = tmp_path/str(enriched)
        directory = root/'futures_full/2026/10/15'
        files = write_mixed_parts(directory, enriched=enriched, new_first=new_first)
        original = {p: p.read_bytes() for p in files}
        rows = [r for f in files for r in dataframe_records(f)]
        if enriched:
            assert rows[0 if new_first else 1]['ltt_raw_epoch'] == 4294967295
            assert 'ltt_raw_epoch' not in rows[1 if new_first else 0]
            assert rows[2]['ltt_raw_epoch'] is None and rows[3]['ltt_raw_epoch'] == 1
        records = list(iter_futures_packets(files, Counter()))
        config = ReplayConfig(date='2026-10-15', depth_dir=root/'depth_200/2026/10/15',
                              futures_dir=directory, include_spot=False, warmup_minutes=0)
        ns = contracts()
        depth = []
        for side, price in [('Bid', 100), ('Ask', 100.5)]:
            depth.extend(ns['normalize_depth_response'](dict(type=side, security_id=99,
                depth=[dict(price=price, quantity=10, orders=1)]), AT, 'NIFTY'))
        ns['write_parquet_atomic'](depth, config.depth_dir/'depth200_20261015_1000_part0.parquet')
        merged, _ = merge_records(config, Counter())
        merged = list(merged)
        assert [(r.sort_key(), r.payload) for r in merged if r.kind == 'futures'] == [(r.sort_key(), r.payload) for r in records]
        projected = project_quotes(iter(records), config.date)
        # Exercise the shared replay path used by Phase9/exhaustion/reclaim tools.
        replay = ReplayEngineV1()
        summary = replay.run(iter(merged), output_dir=root/'synthetic-output', write_zone_updates=False)
        evidence = parquet_evidence({'futures': root/'futures_full'}, config.date)
        assert evidence['futures']['rows'] == 4 and evidence['futures']['unreadable'] == 0
        inventory, = build_inventory(root)
        assert inventory['futures_full_rows'] == 4 and inventory['metadata_error_count'] == 0
        assert {p: p.read_bytes() for p in files} == original
        # Payload retains optional provenance, but receive ordering/projections
        # and engine outputs must be identical with or without that metadata.
        results.append(([(r.sort_key(), {k: v for k, v in r.payload.items() if k != 'ltt_raw_epoch'}) for r in records],
                        projected, summary['stats'],
                        replay.feature_engine.snapshot(int((AT+timedelta(seconds=3)).timestamp()*1000), record=False)))
    assert results[0] == results[1]


@pytest.mark.parametrize('new_first', [False, True])
@pytest.mark.parametrize('distinct', [False, True])
def test_current_amt_duplicate_identity_ignores_optional_provenance(tmp_path, new_first, distinct):
    from backend.amt_session_recovery import restore_current_session
    from backend.amt_context_engine import AMTContextEngineV1
    outcomes = []
    for enriched in (False, True):
        directory = tmp_path/str(enriched)
        write_mixed_parts(directory, enriched=enriched, new_first=new_first, duplicate=True, distinct=distinct)
        engine = AMTContextEngineV1(state_path=None)
        result = restore_current_session(engine, directory, '2026-10-15', cutoff_ms=int((AT+timedelta(minutes=1)).timestamp()*1000))
        assert result['status'] == 'RESTORED'
        assert result['packets'] == (4 if distinct else 3)
        outcomes.append((result, engine.context(int((AT+timedelta(seconds=3)).timestamp()*1000))))
    assert outcomes[0] == outcomes[1]


@pytest.mark.parametrize('new_first', [False, True])
def test_previous_session_amt_seed_reads_mixed_parts(tmp_path, new_first):
    from backend.replay_engine import ReplayConfig, ReplayEngineV1
    from backend.replay_timeline import _seed_previous_session_amt
    results = []
    for enriched in (False, True):
        root = tmp_path/str(enriched)
        write_mixed_parts(root/'futures_full/2026/10/15', enriched=enriched, new_first=new_first)
        replay = ReplayEngineV1()
        result = _seed_previous_session_amt(ReplayConfig(date='2026-10-16',
            depth_dir=root/'depth_200/2026/10/16', futures_dir=root/'futures_full/2026/10/16'), replay)
        assert result['status'] == 'SEEDED_PARTIAL' and result['packets'] == 4
        results.append((result, replay.amt_context_engine.context(int((AT+timedelta(days=1)).timestamp()*1000))))
    assert results[0] == results[1]


@pytest.mark.parametrize('new_first', [False, True])
def test_external_directory_inference_limitation(tmp_path, new_first):
    write_mixed_parts(tmp_path, enriched=True, new_first=new_first)
    frame = pd.read_parquet(tmp_path)
    assert len(frame) == 4
    if new_first:
        assert list(frame['ltt_raw_epoch'].dropna()) == [4294967295, 1]
        assert frame['ltt_raw_epoch'].isna().sum() == 2
    else:
        # Arrow may infer the directory schema from the old first part and omit
        # the new field. Actual repository consumers read files independently.
        assert 'ltt_raw_epoch' not in frame.columns
