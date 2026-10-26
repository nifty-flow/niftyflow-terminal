import ast
from datetime import datetime, timedelta, timezone
from pathlib import Path
import struct
import threading
import time
from types import SimpleNamespace

import pandas as pd
import pytest

from collectors.unified_market import (EquityQuotes, EquityWriter, IST, SYMBOLS,
                                      market_route, resolve_equities, split_packets)
from tests.unified_sdk_test import quote_packet

ROOT = Path(__file__).resolve().parents[1]
NOW = datetime(2026, 10, 15, 10, tzinfo=IST)


def test_mapping_complete_unique_and_segment_filtered():
    master = pd.DataFrame([dict(SECURITY_ID=i+1, EXCH_ID='NSE', SEGMENT='E',
                               TRADING_SYMBOL=s, SERIES='EQ') for i, s in enumerate(SYMBOLS)])
    assert set(resolve_equities(master).values()) == set(SYMBOLS)
    with pytest.raises(ValueError):
        resolve_equities(master.iloc[:-1])
    collision = master.copy()
    collision.loc[1, 'SECURITY_ID'] = 1
    with pytest.raises(ValueError):
        resolve_equities(collision)
    ambiguous = pd.concat([master, master.iloc[:1].assign(SECURITY_ID=999)])
    with pytest.raises(ValueError):
        resolve_equities(ambiguous)


def test_routing_identity_collision_and_packet_types():
    for segment, packet_type, expected in ((2, 'Full Data', 'futures'), (0, 'Ticker Data', 'spot'),
                                          (1, 'Quote Data', 'equity_quote'), (1, 'Previous Close', 'equity_quote'),
                                          (1, 'Full Data', None), (2, 'OI Data', None), (4, 'Quote Data', None)):
        assert market_route(dict(exchange_segment=segment, security_id=13, type=packet_type), 13, 13, {'13': 'X'}) == expected


def test_binary_framing_and_malformed():
    packet = quote_packet()
    assert split_packets(packet * 2) == [packet, packet]
    for bad in (b'', packet[:-1], packet + b'x', b'x'*7, packet[:1] + b'\0\0' + packet[3:]):
        with pytest.raises(ValueError):
            split_packets(bad)


def reference_row(packet, at):
    """Execute only the existing parser method, never module config/auth/network."""
    tree = ast.parse((ROOT/'collectors/dhan_nifty_constituents_collector.py').read_text(encoding='utf-8'))
    cls = next(n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == 'Collector')
    method = next(n for n in cls.body if isinstance(n, ast.FunctionDef) and n.name == 'on_message')
    class Clock:
        @staticmethod
        def now(tz): return at
        fromtimestamp = staticmethod(datetime.fromtimestamp)
    import logging
    ns = dict(struct=struct, datetime=Clock, IST=IST, time=time, FLUSH_ROWS=500,
              FLUSH_SECONDS=5, log=logging.getLogger('test'))
    exec(compile(ast.Module(body=[method], type_ignores=[]), '<reference parser>', 'exec'), ns)
    target = SimpleNamespace(security_to_symbol={'13':'RELIANCE'}, prev_close={}, packet_count=0,
                             lock=threading.Lock(), buffer=[], last_flush=time.monotonic())
    ns['on_message'](target, None, packet)
    return target.buffer[0] if target.buffer else None


def test_equity_reference_schema_precision_and_session_reset(tmp_path):
    q = EquityQuotes({'13':'RELIANCE'})
    actual = q.parse(quote_packet(), NOW)
    expected = reference_row(quote_packet(), NOW)
    assert actual == expected
    assert pd.DataFrame([actual]).dtypes.to_dict() == pd.DataFrame([expected]).dtypes.to_dict()
    previous = struct.pack('<BHBIfI', 6, 16, 1, 13, 98.125, 0)
    assert q.parse(previous, NOW) is None
    assert q.parse(quote_packet(), NOW)['previous_close'] == 98.125
    assert q.parse(quote_packet(), NOW + timedelta(days=1))['previous_close'] is None
    writer = EquityWriter(tmp_path, maxsize=1)
    writer.put(actual)
    writer.put(actual)
    assert writer.drops == 1
    stop = threading.Event(); stop.set()
    writer.run(stop)
    files = list((tmp_path/'date=2026-10-15').glob('part-*.parquet'))
    assert len(files) == 1 and writer.errors == 0
    import pyarrow.parquet as pq
    baseline = tmp_path/'baseline.parquet'
    pd.DataFrame([expected]).to_parquet(baseline, index=False, engine='pyarrow', compression='snappy')
    assert pq.ParquetFile(files[0]).schema_arrow == pq.ParquetFile(baseline).schema_arrow
    assert pq.ParquetFile(files[0]).read().to_pylist() == pq.ParquetFile(baseline).read().to_pylist()
