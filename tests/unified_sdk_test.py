"""Production-matched SDK contracts; every socket is synthetic."""
import asyncio
import hashlib
import importlib.metadata
import inspect
import json
from pathlib import Path
import struct
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
import dhanhq
from dhanhq import MarketFeed, FullDepth, DhanContext

ROOT = Path(__file__).resolve().parents[1]


def test_production_artifact_and_signatures():
    manifest = json.loads((ROOT / 'docs/sdk/dhan_sdk_manifest.json').read_text())
    assert importlib.metadata.version('dhanhq') == manifest['dhanhq_version']
    for name, expected in manifest['sdk_files'].items():
        data = (Path(dhanhq.__file__).parent / name).read_bytes()
        assert len(data) == expected['bytes']
        assert hashlib.sha256(data).hexdigest() == expected['sha256']
    for cls in (MarketFeed, FullDepth, DhanContext):
        assert str(inspect.signature(cls)) == manifest[cls.__name__]['signature']
        for name, signature in manifest[cls.__name__]['methods'].items():
            assert str(inspect.signature(getattr(cls, name))) == signature
    for name, value in manifest['marketfeed_modes'].items():
        assert getattr(MarketFeed, name, 'not defined') == value


def feed(instruments=()):
    # Bypass SDK construction entirely: no credentials, event loop or connection.
    return SimpleNamespace(version='v2', instruments=list(instruments),
                           ws=SimpleNamespace(send=AsyncMock()),
                           validate_and_process_tuples=lambda items, batch_size=100:
                               MarketFeed.validate_and_process_tuples(SimpleNamespace(version='v2'), items, batch_size),
                           get_exchange_segment=lambda code: MarketFeed.get_exchange_segment(None, code))


def test_mixed_modes_use_same_mock_socket():
    f = feed([(2, '13', 21), (0, '13', 15)] + [(1, str(i), 17) for i in range(50)])
    asyncio.run(MarketFeed.subscribe_instruments(f))
    messages = [json.loads(call.args[0]) for call in f.ws.send.call_args_list]
    assert {(m['RequestCode'], m['InstrumentCount']) for m in messages} == {(15, 1), (21, 1), (17, 50)}
    assert {m['RequestCode']: {i['ExchangeSegment'] for i in m['InstrumentList']} for m in messages} == {
        15: {'IDX_I'}, 17: {'NSE_EQ'}, 21: {'NSE_FNO'}}
    f = feed([(1, str(i), 17) for i in range(201)])
    asyncio.run(MarketFeed.subscribe_instruments(f))
    assert [json.loads(c.args[0])['InstrumentCount'] for c in f.ws.send.call_args_list] == [100, 100, 1]


def test_sdk_dispatch_and_short_packets():
    f = SimpleNamespace(utc_time=lambda epoch: str(epoch))
    for name in ('ticker', 'quote', 'full', 'prev_close', 'market_depth', 'oi', 'status'):
        setattr(f, 'process_' + name, lambda data, name=name: name)
    for code, name in ((2, 'ticker'), (4, 'quote'), (8, 'full'), (6, 'prev_close')):
        assert MarketFeed.process_data(f, bytes([code])) == name
    assert MarketFeed.process_data(f, b'\x63') is None
    with pytest.raises(struct.error):
        MarketFeed.process_quote(f, b'\x04')
    with pytest.raises(ValueError):
        MarketFeed.validate_and_process_tuples(SimpleNamespace(version='v2'), [(2, '1'), (1, '2', 17)])


def quote_packet(sid=13, segment=1, epoch=1792035900):
    return struct.pack('<BHBIfHIfIIIffff', 4, 50, segment, sid, 100.125, 4, epoch,
                       100.375, 1000, 200, 300, 99.25, 98.5, 101.75, 97.0)


def test_quote_sdk_rounds_and_loses_raw_epoch():
    packet = quote_packet()
    decoded = MarketFeed.process_quote(SimpleNamespace(utc_time=lambda epoch: 'formatted-time'), packet)
    assert decoded['exchange_segment'] == 1 and decoded['security_id'] == 13
    assert decoded['LTP'] == '100.12' and decoded['LTT'] == 'formatted-time'
    # Unified equity storage must retain binary precision and epoch instead of
    # round-tripping through these SDK display strings.
    assert struct.unpack_from('<f', packet, 8)[0] == 100.125


def test_full_ticker_quote_previous_close_packet_routing():
    from collectors.unified_market import market_route, split_packets
    epoch = 1792035900
    bbo = struct.pack('<IIHHff', 10, 20, 1, 2, 100, 100.5)
    full = struct.pack('<BHBIfHIfIIIIIIffff100s', 8, 162, 2, 99, 100.25, 2, epoch,
                       100, 1000, 100, 200, 10, 15, 5, 99, 98, 101, 97, bbo*5)
    ticker = struct.pack('<BHBIfI', 2, 16, 0, 13, 99.25, epoch)
    previous = struct.pack('<BHBIfI', 6, 16, 1, 13, 98.25, 0)
    f = SimpleNamespace(utc_time=lambda value:str(value))
    for method in ('process_ticker','process_quote','process_full','process_prev_close'):
        setattr(f, method, lambda data, method=method:getattr(MarketFeed,method)(f,data))
    packets = split_packets(full+ticker+quote_packet()+previous)
    decoded = [MarketFeed.process_data(f,p) for p in packets]
    assert [market_route(row,99,13,{'13':'RELIANCE'}) for row in decoded] == [
        'futures','spot','equity_quote','equity_quote']
    assert decoded[0]['depth'][0]['bid_price'] == '100.00'
    assert decoded[-1]['prev_close'] == '98.25'
