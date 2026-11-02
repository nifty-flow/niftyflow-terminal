"""Issue #34 review regressions; synthetic wire, IPC and temporary Parquet only."""
from copy import deepcopy
from datetime import timedelta
from itertools import count
import struct

import pandas as pd
import pyarrow.parquet as pq
import pytest

from backend.engine import OrderBookEngine
from backend.replay_engine import iter_depth_books
from collectors.local_ipc import Subscriber
from tests.atomic_depth_generation_test import B1, A1, wire, session
from tests.depth_callback_test import callback_harness
from tests.unified_golden_test import AT, contracts
from tests.unified_ipc_test import event


def analytical_consumer():
    current = [OrderBookEngine(99)]
    completed, resets = [], []
    def deliver(e):
        if e['stream'] == 'depth':
            result = current[0].apply_side(e['payload']['side'], e['payload']['rows'], e['received_ts_ms'])
            if result:
                completed.append(current[0].normalized_book())
    def reset(reason):
        current[0] = OrderBookEngine(99)
        resets.append(reason)
    subscriber = Subscriber('unused', deliver, reset, lambda _: None)
    subscriber.consume(dict(schema_version=1, event_type='hello', epoch='test', sequence=0))
    sequence = count(1)
    def consume(stream, payload, received_at, security_id=None, segment=None):
        ts = int(received_at.timestamp()*1000)
        e = event(next(sequence), stream=stream, ts=ts)
        e.update(payload=deepcopy(payload), security_id=str(security_id), exchange_segment=segment)
        subscriber.consume(e, ts)
        if stream == 'control':
            # Model the existing monitor restoring health, never a cached book.
            healthy = event(next(sequence), ts=ts)
            healthy.update(stream='control', payload=dict(state='RECEIVING'))
            subscriber.consume(healthy, ts)
            for kind in ('futures', 'spot'):
                subscriber.consume(event(next(sequence), stream=kind, ts=ts), ts)
    return consume, completed, resets


@pytest.mark.parametrize('side', [41, 51], ids=['bid', 'ask'])
@pytest.mark.parametrize('mismatch', ['security_id', 'segment'])
@pytest.mark.parametrize('phase', ['startup', 'ready', 'reconnect', 'rotation'])
def test_source_identity_rejected_before_analytical_ipc_but_primary_preserved(tmp_path, side, mismatch, phase):
    bad = wire(side, 9000, **{mismatch: 100 if mismatch == 'security_id' else 1})
    bad_pair = [bad, wire(51, 2002)] if side == 41 else [wire(41, 1002), bad]
    good_pair = [wire(41, 1003), wire(51, 2003)]
    if phase == 'startup': messages = [bad_pair+good_pair]
    elif phase == 'ready': messages = [[B1, A1]+bad_pair+good_pair]
    elif phase == 'reconnect': messages = [[B1, A1, B1, ConnectionError('synthetic')], bad_pair+good_pair]
    else: messages = [[B1+A1], bad_pair+good_pair]
    consume, completed, resets = analytical_consumer()
    actual, ipc, decoded = session(messages, rotate=phase == 'rotation', publish_observer=consume)
    # This must reject the source observation, not merely relabel it for IPC.
    assert not any(call[0] == 'depth' and call[1]['rows'][0]['quantity'] == 9000 for call in ipc)
    faults = [call for call in ipc if call[0] == 'control' and call[1].get('reason') == 'depth_identity_mismatch']
    assert len(faults) == 1
    fault = faults[0][1]
    assert fault['observed_security_id'] == (100 if mismatch == 'security_id' else 99)
    assert fault['observed_exchange_segment'] == (1 if mismatch == 'segment' else 2)
    assert fault['expected_security_id'] == '99' and fault['expected_exchange_segment'] == 2
    quantities = [(b['bids'][100], b['asks'][101]) for b in completed]
    expected = ([(1001, 2001)] if phase in ('ready', 'reconnect') else [])+[(1003, 2003)]
    assert quantities == expected
    assert 'upstream' in resets
    # Independent frozen normalizer/writer contracts retain source IDs, rows,
    # receipt times, local side IDs and the original primary schema.
    ns = contracts()
    original = [ns['normalize_depth_response'](p, AT+timedelta(microseconds=i), 'NIFTY')
                for i, p in enumerate(decoded, 1)]
    assert actual == original
    for label, parts in [('actual', actual), ('original', original)]:
        ns['write_rows_to_chunk']([r for part in parts for r in part], tmp_path/label, 'depth200')
    tables = [pq.read_table(next((tmp_path/label).rglob('*.parquet'))) for label in ('actual', 'original')]
    assert tables[0].schema == tables[1].schema and tables[0].to_pylist() == tables[1].to_pylist()


@pytest.mark.parametrize('side', ['bid', 'ask'])
@pytest.mark.parametrize('field,value', [('quantity', 10), ('orders', 10), ('orders', .5)])
@pytest.mark.parametrize('consumer', ['engine', 'ipc'])
def test_zero_price_nonzero_row_rejected_live_and_strict_before_analysis(tmp_path, side, field, value, consumer):
    from collections import Counter
    from tests.replay_depth_reader_test import _write_timestamp_tie_fixture
    padding = dict(price=0, quantity=0, orders=0)
    padding[field] = value
    source = _write_timestamp_tie_fixture(tmp_path)
    frame = pd.read_parquet(source).iloc[:400].copy()
    offset = 199 if side == 'bid' else 399
    if isinstance(value, float):
        frame[field] = frame[field].astype(float)
    frame.loc[offset, ['price', 'quantity', 'orders']] = [padding[k] for k in ('price', 'quantity', 'orders')]
    frame.to_parquet(source, index=False)
    before = source.read_bytes()
    with pytest.raises(ValueError, match='zero-price'):
        list(iter_depth_books([source], Counter(), mode='atomic', continuity_generation='synthetic'))
    assert source.read_bytes() == before
    ns = callback_harness()
    if consumer == 'engine':
        ts = int(AT.timestamp()*1000)
        def send(which, rows): ns['on_depth'](which, rows, ts)
    else:
        # Ready IPC must reject before even invoking the analytical callback.
        s = Subscriber('unused', lambda e: ns['on_depth'](e['payload']['side'], e['payload']['rows'], e['received_ts_ms'])
                       if e['stream'] == 'depth' else None, lambda _: None, lambda _: None)
        from tests.unified_ipc_test import handshake, warm
        import time
        ts = int(time.time()*1000)
        handshake(s, ts); warm(s, ts)
        seq = count(5)
        def send(which, rows):
            e = event(next(seq), side=which, ts=ts)
            e['payload']['rows'] = rows
            s.consume(e, ts)
    previous_features = deepcopy(ns['feature_engine']._book_features)
    previous_zones = deepcopy(ns['liquidity_zone_engine'].zones)
    previous_events = len(ns['ui_events'])
    if side == 'ask': send('bid', [dict(price=100, quantity=10, orders=1)])
    with pytest.raises(ValueError, match='zero-price'):
        send(side, [dict(price=100 if side == 'bid' else 100.05, quantity=10, orders=1), padding])
    assert ns['feature_engine']._book_features == previous_features
    assert ns['liquidity_zone_engine'].zones == previous_zones
    assert len(ns['ui_events']) == previous_events


@pytest.mark.parametrize('side', [41, 51], ids=['bid', 'ask'])
@pytest.mark.parametrize('price,quantity,orders', [(0, 10, 0), (0, 0, 10), (0, 0, 0), (100, 0, 10)])
def test_collector_preserves_zero_row_source_values_and_primary_schema(tmp_path, side, price, quantity, orders):
    modified = bytearray(wire(side, 7000))
    struct.pack_into('<dII', modified, 12+199*16, price, quantity, orders)
    messages = [bytes(modified), A1] if side == 41 else [B1, bytes(modified)]
    actual, _, decoded = session([messages])
    ns = contracts()
    expected = [ns['normalize_depth_response'](p, AT+timedelta(microseconds=i), 'NIFTY')
                for i, p in enumerate(decoded, 1)]
    assert actual == expected
    assert actual[0 if side == 41 else 1][-1]['quantity'] == quantity
    assert actual[0 if side == 41 else 1][-1]['orders'] == orders
    for label, parts in [('actual', actual), ('expected', expected)]:
        ns['write_rows_to_chunk']([r for part in parts for r in part], tmp_path/label, 'depth200')
    tables = [pq.read_table(next((tmp_path/label).rglob('*.parquet'))) for label in ('actual', 'expected')]
    assert tables[0].schema == tables[1].schema and tables[0].to_pylist() == tables[1].to_pylist()


def test_deferred_identity_keeps_structural_depth_validation():
    from collectors.unified_market import validate_depth_frame
    wrong = wire(41, 1001, segment=1)
    with pytest.raises(ValueError): validate_depth_frame(wrong)
    validate_depth_frame(wrong, check_identity=False)
    with pytest.raises(ValueError): validate_depth_frame(wrong[:-1], check_identity=False)


def test_legitimate_zero_padding_preserves_primary_and_live_replay_pair(tmp_path):
    from collections import Counter
    from tests.replay_depth_reader_test import _write_timestamp_tie_fixture
    source = _write_timestamp_tie_fixture(tmp_path)
    frame = pd.read_parquet(source).iloc[:400].copy()
    frame.loc[[199, 399], ['price', 'quantity', 'orders']] = 0
    frame.to_parquet(source, index=False)
    before = source.read_bytes()
    strict = list(iter_depth_books([source], Counter(), mode='atomic', continuity_generation='synthetic'))
    consume, completed, _ = analytical_consumer()
    consume('control', dict(state='RECEIVING'), frame['received_at'].iloc[0].to_pydatetime())
    book = OrderBookEngine(99)
    for which, rows in frame.groupby('side', sort=False):
        levels = rows[['price', 'quantity', 'orders']].to_dict('records')
        at = rows['received_at'].iloc[0].to_pydatetime()
        book.apply_side(which, levels, int(at.timestamp()*1000))
        consume('depth', dict(side=which.lower(), rows=levels), at, 99, 2)
    assert len(completed) == len(strict) == 1
    for key in ('bids', 'asks', 'best_bid', 'best_ask', 'timestamp_ms'):
        assert completed[0][key] == book.normalized_book()[key] == strict[0].payload[key]
    assert source.read_bytes() == before
