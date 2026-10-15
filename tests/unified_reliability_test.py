"""Simulate collector faults by compiling selected definitions only.

Never import collector modules: their configuration can load credentials and
create data directories. All HTTP, WebSocket, token and Telegram calls are mocks.
"""
import ast
import asyncio
from datetime import datetime, timezone
import logging
from pathlib import Path
import threading
from types import SimpleNamespace
from unittest.mock import Mock, AsyncMock

import pytest
from dhanhq import MarketFeed
from collectors.unified_market import RetryPolicy, safe_error, split_packets
from tests.unified_sdk_test import quote_packet

ROOT = Path(__file__).resolve().parents[1]


def definitions(names, namespace):
    tree = ast.parse((ROOT/'collectors/dhan_depth_collector.py').read_text(encoding='utf-8'))
    nodes = [n for n in tree.body if isinstance(n, (ast.ClassDef, ast.FunctionDef)) and n.name in names]
    assert len(nodes) == len(names)
    exec(compile(ast.Module(body=nodes, type_ignores=[]), '<collector definitions>', 'exec'), namespace)
    return namespace


def test_retry_429_sustained_success_and_jitter():
    now = [0]
    policy = RetryPolicy(clock=lambda:now[0], jitter=lambda:.5)
    assert policy.failure('market', '429') == pytest.approx(66)
    policy.success('market'); now[0] = 2; policy.success('market')
    assert policy.failure('market', '429') == pytest.approx(132)
    policy.success('market'); now[0] = 40; policy.success('market')
    assert policy.failure('market', 'transport') == pytest.approx(16.5)
    for _ in range(100): delay = policy.failure('market','429')
    assert delay == pytest.approx(330)  # cap before bounded jitter
    assert 'secret' not in safe_error('handshake wss://host?token=secret&clientId=account failed')


def test_actual_sdk_receive_hook_preserves_stacked_frames_and_timeout():
    ns = definitions({'ResilientMarketFeed'}, dict(MarketFeed=MarketFeed, UNIFIED_ACTIVE=True,
                     asyncio=asyncio, FEED_RECEIVE_TIMEOUT_SECONDS=.01, split_packets=split_packets,
                     datetime=datetime, timezone=timezone))
    cls = ns['ResilientMarketFeed']
    feed = object.__new__(cls)
    feed.loop = asyncio.new_event_loop()
    packet = quote_packet()
    feed.ws = SimpleNamespace(recv=AsyncMock(return_value=packet*2))
    try:
        first = feed.get_data(); second = feed.get_data()
        assert first['type'] == second['type'] == 'Quote Data'
        assert first['_wire_packet'] == packet
        assert feed.ws.recv.await_count == 1
        feed.ws.recv = AsyncMock(return_value=packet[:-1])
        with pytest.raises(ValueError): feed.get_data()
        async def stalled(): await asyncio.sleep(10)
        feed.ws.recv = stalled
        with pytest.raises(TimeoutError): feed.get_data()
        assert feed.utc_time(0) == '00:00:00'
    finally:
        feed.loop.close()


def test_token_preflight_and_recovery_never_rotates_for_transport_or_429():
    ns = dict(logger=logging.getLogger('test'), STOP_EVENT=SimpleNamespace(wait=Mock()),
              validate_access_token=Mock(return_value=(True, 'valid')),
              rotate_access_token_for_recovery=Mock(return_value=True), safe_error=safe_error)
    definitions({'probe_token_after_feed_error', 'ensure_access_token_valid'}, ns)
    assert not ns['probe_token_after_feed_error'](RuntimeError('429'))
    assert ns['validate_access_token'].call_count == 0
    assert not ns['probe_token_after_feed_error'](RuntimeError('no close frame'))
    ns['rotate_access_token_for_recovery'].assert_not_called()
    ns['validate_access_token'].return_value = (False, '401 synthetic unauthorized')
    assert ns['probe_token_after_feed_error'](RuntimeError('401'))
    assert ns['rotate_access_token_for_recovery'].call_count == 1
    ns['validate_access_token'].side_effect = RuntimeError('synthetic Profile outage')
    with pytest.raises(RuntimeError): ns['ensure_access_token_valid']('mock startup')
    assert ns['rotate_access_token_for_recovery'].call_count == 1


def test_upstream_status_invalidates_before_resume():
    from tests.unified_ipc_test import subscriber, handshake, warm, event
    import time
    s, emitted, resets, statuses = subscriber()
    ts = int(time.time()*1000)
    handshake(s); warm(s,ts)
    control = event(5, ts=ts)
    control.update(stream='control', payload={'state':'RATE_LIMITED'})
    s.consume(control,ts)
    assert not s.ready and resets[-1] == 'upstream' and statuses[-1]['state'] == 'RATE_LIMITED'
    before = len(emitted)
    s.consume(event(6, 'futures', ts=ts),ts)
    assert len(emitted) == before


def test_existing_normalizer_writer_contracts_are_unchanged():
    import hashlib
    expected = {
        'write_parquet_atomic':'416768ed035d173747b5bbcc0c544be1cf3364bb3aebd9d3e1655f84351cb6e3',
        'write_rows_to_chunk':'30779eecd4fdae48459c68395691c5c8f2121b731214da74f6f6ffcd518f4dee',
        'normalize_depth_response':'3dfac17052d97deb0b1fee529b9949acbe0f837b14843b49b35d9b3fb09b7654',
        'normalize_market_response':'ddfcd4d9e6b1310a64a9079f822ab86666bfcc8d54ed0b01c4d0ffed1dc2cd38',
        'normalize_option_chain':'028a58567749056998814e76f1ec4aa4ac4c71ea4e5a86951a4d7c943af8ebd9'}
    tree = ast.parse((ROOT/'collectors/dhan_depth_collector.py').read_text(encoding='utf-8'))
    actual = {n.name:hashlib.sha256(ast.dump(n, include_attributes=False).encode()).hexdigest()
              for n in tree.body if isinstance(n,ast.FunctionDef) and n.name in expected}
    assert actual == expected
    from collectors.unified_market import verify_sdk_artifact
    verify_sdk_artifact(MarketFeed)


def test_depth_sdk_pair_boundaries_and_truncation():
    import struct
    from dhanhq import FullDepth
    from collectors.unified_market import validate_depth_frame, source_timestamp
    row = struct.pack('<dII',100,10,1)
    bid = struct.pack('<hBBiI',28,41,2,99,1)+row
    ask = struct.pack('<hBBiI',28,51,2,99,1)+row
    ns = definitions({'SilentFullDepth'}, dict(FullDepth=FullDepth, UNIFIED_ACTIVE=True,
                     validate_depth_frame=validate_depth_frame, asyncio=asyncio,
                     FEED_RECEIVE_TIMEOUT_SECONDS=.01))
    feed = object.__new__(ns['SilentFullDepth']); feed.depth_level=200
    feed.loop = asyncio.new_event_loop()
    feed.ws = SimpleNamespace(recv=AsyncMock(return_value=bid+ask))
    try:
        assert feed.get_data()['type'] == 'Bid'
        assert feed.get_data()['type'] == 'Ask'
        assert feed.ws.recv.await_count == 1
        feed.ws.recv = AsyncMock(return_value=bid+ask[:-1])
        with pytest.raises(ValueError): feed.get_data()
        assert source_timestamp(quote_packet(epoch=12345)) == 12345000
    finally: feed.loop.close()
