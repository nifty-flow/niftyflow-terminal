"""Actual decoder/collector contracts with synthetic sockets, clocks and storage.

Only selected definitions are compiled; importing the collector would load live
configuration. No credentials, network, archives or production services are used.
"""
import asyncio
import contextlib
from copy import deepcopy
from datetime import timedelta
import io
from itertools import count
import struct
import threading
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pandas as pd
import pyarrow.parquet as pq
import pytest
from dhanhq import FullDepth

from collectors.unified_market import validate_depth_frame
from tests.unified_golden_test import AT, contracts
from tests.unified_reliability_test import definitions


def wire(code, marker, *, security_id=99, segment=2):
    sign = -1 if code == 41 else 1
    best = 100 if code == 41 else 101
    body = b''.join(struct.pack('<dII', best+sign*i*.01, marker, i+1) for i in range(200))
    return struct.pack('<hBBiI', len(body)+12, code, segment, security_id, 200)+body


B1, A1, B2, A2 = wire(41, 1001), wire(51, 2001), wire(41, 1002), wire(51, 2002)


def session(messages, *, rotate=False, baseline_source=None, publish_observer=None,
            receipt=None, queued_observer=None):
    ns = contracts()
    definitions({'SilentFullDepth'}, dict_ns := dict(FullDepth=FullDepth, UNIFIED_ACTIVE=True,
        validate_depth_frame=validate_depth_frame, asyncio=asyncio,
        FEED_RECEIVE_TIMEOUT_SECONDS=.2, DEPTH_PROVENANCE=None))
    ns.update(dict_ns)
    feed_type = ns['SilentFullDepth']
    stop, active = threading.Event(), threading.Event()
    active.set()
    feeds, outputs, published, decoded = [], [], [], []
    expected_reads = sum(not isinstance(m, Exception) for s in messages for m in s)
    # Stacked messages contain several packets but exactly one recv.
    expected_packets = sum(len(m)//len(B1) for s in messages for m in s if isinstance(m, bytes)) - int(rotate)
    def factory(*args):
        if len(feeds) >= len(messages):
            stop.set()
            raise AssertionError('Unexpected collector reconnect')
        feed = object.__new__(feed_type)
        feed.depth_level = 200
        feed.loop = asyncio.new_event_loop()
        incoming = iter(messages[len(feeds)])
        async def recv():
            item = next(incoming, ConnectionError('synthetic disconnect'))
            if isinstance(item, Exception):
                raise item
            return item
        feed.ws = SimpleNamespace(recv=AsyncMock(side_effect=recv))
        feed.run_forever = Mock()
        original = feed.get_data
        def get():
            update = original()
            decoded.append(deepcopy(update))
            if len(decoded) == expected_packets:
                stop.set()
            return update
        feed.get_data = get
        feeds.append(feed)
        return feed
    checks = count()
    def publish(*args):
        published.append(deepcopy(args))
        if publish_observer is not None:
            publish_observer(*args)
    def enqueue(q, rows, label):
        value = receipt.wrap(rows,label) if receipt is not None else rows
        if receipt is not None: receipt.admitted(value)
        outputs.append(deepcopy(rows))
        if queued_observer is not None: queued_observer(value)
    ns.update(SilentFullDepth=factory, UNIFIED_ACTIVE=True, DEPTH_PROVENANCE=None,SOURCE_RECEIPT=receipt,
        STOP_EVENT=stop, SESSION_STOP_EVENT=threading.Event(), SESSION_ACTIVE=active,
        FUTURES_EXCHANGE_SEGMENT=2, time=SimpleNamespace(monotonic=lambda:0),
        logger=Mock(), contextlib=contextlib, io=io, ensure_access_token_valid=Mock(),
        TOKEN_LOCK=threading.Lock(), DHAN_ACCESS_TOKEN='SYNTHETIC-UNUSED', TOKEN_GENERATION=1,
        CLIENT_ID='SYNTHETIC-UNUSED', DhanContext=Mock(), _register_feed=Mock(),
        _unregister_feed=Mock(), force_close_feed=Mock(),
        _token_rotated=lambda _: rotate and next(checks) == 1,
        now_ist=lambda: AT+timedelta(microseconds=len(decoded)),
        is_trading_session=lambda _: True, inspect_depth_packet=lambda _: (True, True),
        evaluate_depth_integrity=lambda *args: False, note_feed_success=Mock(),
        safe_queue_put=enqueue, depth_queue=object(),
        publish_local=publish,
        STATE_LOCK=threading.Lock(), STATE={'depth_snapshots':0},
        MARKET_STATE={'NIFTY':{'depth_snapshots':0}}, safe_error=str,
        probe_token_after_feed_error=Mock(return_value=False), send_throttled_error=Mock(),
        wait_feed_reconnect=lambda *args: None)
    if baseline_source is None:
        definitions({'depth_collector','source_receipt_call'}, ns)
    else:
        # Same production loop with only the newly added barrier removed, to
        # compare exact primary rows/schema without depending on git at runtime.
        import ast
        tree = ast.parse(baseline_source)
        node = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == 'depth_collector')
        exec(compile(ast.Module(body=[node], type_ignores=[]), '<baseline collector>', 'exec'), ns)
    try:
        ns['depth_collector']('NIFTY')
        assert len(outputs) == len(decoded) == expected_packets
        assert sum(f.ws.recv.await_count for f in feeds) >= expected_reads
        return outputs, published, decoded
    finally:
        for f in feeds:
            f.loop.close()


@pytest.mark.parametrize('messages', [[B1, A1, B2, A2], [B1+A1, B2+A2], [B1+A1+B2+A2]])
def test_stacked_and_separate_packets_preserve_primary_rows_and_schema(messages, tmp_path):
    from pathlib import Path
    source = Path('collectors/dhan_depth_collector.py').read_text(encoding='utf-8')
    start = source.index('            # An ordered existing-contract barrier')
    end = source.index('            _register_feed(feed_key, depth_feed)', start)
    baseline = source[:start]+source[end:]
    actual, ipc, decoded = session([messages])
    expected, _, _ = session([messages], baseline_source=baseline)
    assert actual == expected
    assert [(x['type'], x['depth'][0]['quantity']) for x in decoded] == [
        ('Bid', 1001), ('Ask', 2001), ('Bid', 1002), ('Ask', 2002)]
    assert [x[0] for x in ipc] == ['control', 'depth', 'depth', 'depth', 'depth']
    assert ipc[0][1] == dict(state='RECONNECTING', feed='depth_nifty', reason='depth_generation_start')
    assert [x[2] for x in ipc[1:]] == [part[0]['received_at'] for part in actual]
    for label, parts in [('actual', actual), ('expected', expected)]:
        path = tmp_path/f'{label}.parquet'
        pd.DataFrame([r for part in parts for r in part]).to_parquet(path, index=False)
    a, b = (pq.read_table(tmp_path/f'{label}.parquet') for label in ('actual', 'expected'))
    assert a.schema == b.schema and a.to_pylist() == b.to_pylist()


@pytest.mark.parametrize('rotate', [False, True])
def test_every_depth_generation_has_barrier_before_first_side_including_fast_rotation(rotate):
    # Rotation abandons SDK suffix A1; error reconnect abandons the socket.
    first = [B1+A1] if rotate else [B1, ConnectionError('synthetic disconnect')]
    _, ipc, _ = session([first, [A1, B2, A2]], rotate=rotate)
    assert [x[0] for x in ipc] == ['control', 'depth', 'control', 'depth', 'depth', 'depth']
    assert [x[1]['state'] for x in ipc if x[0] == 'control'] == ['RECONNECTING']*2
    assert [x[1]['side'] for x in ipc if x[0] == 'depth'] == ['bid', 'ask', 'bid', 'ask']
