"""Current contracts, not certification of Dhan's unresolved wire semantics."""
from datetime import datetime, timedelta, timezone
import ast
import hashlib
import threading
from types import SimpleNamespace
import warnings

import pandas as pd
import pyarrow.parquet as pq
import pytest

from collectors.unified_market import EquityQuotes, EquityWriter, IST
from tests.unified_market_test import ROOT, reference_row
from tests.unified_sdk_test import quote_packet
from tools.research.constituent_ltt_audit import audit_file


@pytest.mark.parametrize('clock', ['00:00:00', '09:14:59', '09:15:00', '15:30:00', '15:30:01', '23:59:59'])
@pytest.mark.parametrize('parser', ['unified', 'legacy'])
def test_conventional_epoch_roundtrip_and_boundaries(clock, parser):
    source = datetime.fromisoformat('2026-10-15T' + clock).replace(tzinfo=IST)
    received = source + timedelta(seconds=2, microseconds=123456)
    packet = quote_packet(epoch=int(source.timestamp()))
    row = EquityQuotes({'13': 'RELIANCE'}).parse(packet, received) if parser == 'unified' else reference_row(packet, received)
    assert row['ltt'] == source.isoformat()
    assert row['received_at'] == received.isoformat()
    assert row['received_at_epoch_ms'] == int(received.timestamp()*1000)
    assert row['session_date'] == received.date().isoformat()


@pytest.mark.parametrize('parser', ['unified', 'legacy'])
@pytest.mark.parametrize('missing', [False, True])
def test_zero_and_absent_timestamp_do_not_acquire_receive_time(parser, missing):
    received = datetime(2026, 10, 15, 10, tzinfo=IST)
    packet = quote_packet(epoch=0)
    if missing:
        packet = packet[:14]  # Missing binary LTT is a truncated packet, not zero.
    row = EquityQuotes({'13': 'RELIANCE'}).parse(packet, received) if parser == 'unified' else reference_row(packet, received)
    if missing:
        assert row is None
    else:
        assert row['ltt'] is None
        assert row['received_at_epoch_ms'] == int(received.timestamp()*1000)


@pytest.mark.parametrize('delay', [timedelta(days=3), timedelta(seconds=-1)])
@pytest.mark.parametrize('parser', ['unified', 'legacy'])
def test_source_time_is_not_rebased_clamped_or_shifted_to_receive_time(delay, parser):
    source = datetime(2026, 10, 15, 15, 30, tzinfo=IST)
    received = source + delay
    packet = quote_packet(epoch=int(source.timestamp()))
    row = EquityQuotes({'13': 'RELIANCE'}).parse(packet, received) if parser == 'unified' else reference_row(packet, received)
    assert datetime.fromisoformat(row['ltt']) == source
    assert row['received_at'] == received.isoformat()
    assert row['session_date'] == received.date().isoformat()


def test_one_integer_does_not_identify_its_encoding():
    # Synthetic local-clock-as-epoch hypothesis, not an original captured packet.
    wall = datetime(2026, 10, 15, 10, 0, 0)
    integer = int(wall.replace(tzinfo=timezone.utc).timestamp())
    conventional = datetime.fromtimestamp(integer, IST)
    wall_hypothesis = datetime.fromtimestamp(integer, timezone.utc).replace(tzinfo=IST)
    assert conventional.isoformat() == '2026-10-15T15:30:00+05:30'
    assert wall_hypothesis.isoformat() == '2026-10-15T10:00:00+05:30'
    assert (conventional - wall_hypothesis).total_seconds() == 19800
    # A 15:30 trade received after market close could be conventional or stale;
    # choosing the interpretation nearest receive time cannot prove the encoding.


def test_pinned_sdk_and_futures_wrapper_render_utc_without_proving_wall_encoding():
    from dhanhq import MarketFeed
    source = datetime(2026, 10, 15, 10, tzinfo=IST)
    epoch = int(source.timestamp())
    with warnings.catch_warnings():
        warnings.simplefilter('ignore', DeprecationWarning)
        sdk_clock = MarketFeed.utc_time(None, epoch)
    tree = ast.parse((ROOT/'collectors/dhan_depth_collector.py').read_text(encoding='utf-8'))
    cls = next(n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == 'ResilientMarketFeed')
    method = next(n for n in cls.body if isinstance(n, ast.FunctionDef) and n.name == 'utc_time')
    ns = dict(datetime=datetime, timezone=timezone)
    exec(compile(ast.Module(body=[method], type_ignores=[]), '<UTC display reference>', 'exec'), ns)
    assert ns['utc_time'](None, epoch) == sdk_clock == '04:30:00'
    decoded = MarketFeed.process_quote(SimpleNamespace(utc_time=lambda value: ns['utc_time'](None, value)), quote_packet(epoch=epoch))
    assert decoded['LTT'] == sdk_clock
    assert EquityQuotes({'13': 'RELIANCE'}).parse(quote_packet(epoch=epoch), source)['ltt'] == source.isoformat()


def test_mixed_legacy_unified_parts_keep_schema_values_and_source_bytes(tmp_path):
    at = datetime(2026, 10, 15, 10, tzinfo=IST)
    old = reference_row(quote_packet(epoch=int(at.timestamp())), at)
    new = EquityQuotes({'13': 'RELIANCE'}).parse(quote_packet(epoch=0), at)
    directory = tmp_path/'date=2026-10-15'
    directory.mkdir()
    path = directory/'part-0.parquet'
    pd.DataFrame([old]).to_parquet(path, index=False)
    before = hashlib.sha256(path.read_bytes()).hexdigest()
    writer = EquityWriter(tmp_path)
    writer.put(new)
    stop = threading.Event(); stop.set()
    writer.run(stop)
    assert writer.errors == 0
    files = sorted(directory.glob('*.parquet'))
    assert len(files) == 2
    for file in files:
        with pq.ParquetFile(file) as part:
            assert part.schema_arrow.names == list(old)
            assert 'raw_ltt_epoch' not in part.schema_arrow.names
    # Existing generic per-file reader, and an external directory read with the
    # old populated string part first. No production consumer correction needed.
    from backend.replay_engine import dataframe_records
    assert list(dataframe_records(path))[0] == old
    rows = pd.read_parquet(directory).to_dict(orient='records')
    assert len(rows) == 2
    assert rows[0]['ltt'] == old['ltt'] and rows[1]['ltt'] is None
    assert all(r['received_at_epoch_ms'] == int(at.timestamp()*1000) for r in rows)
    assert hashlib.sha256(path.read_bytes()).hexdigest() == before


def test_read_only_audit_is_bounded_and_reports_hypothesis_without_correction(tmp_path):
    at = datetime(2026, 10, 15, 10, tzinfo=IST)
    row = reference_row(quote_packet(epoch=int(at.timestamp()) + 19800), at)
    path = tmp_path/'synthetic.parquet'
    pd.DataFrame([row, row]).to_parquet(path, index=False)
    before = path.read_bytes()
    result = audit_file(path, max_rows=1)
    assert result['total_rows'] == 2 and result['counts']['sampled_rows'] == 1
    assert result['counts']['recorded_future_ltt'] == 1
    assert result['counts']['candidate_future_ltt'] == 0
    assert result['recorded_ltt_minus_receive_seconds']['median'] == 19800
    assert result['hypothetical_minus_19800_ltt_minus_receive_seconds']['median'] == 0
    assert result['counts']['receive_epoch_mismatches'] == 0
    assert result['source_unchanged'] and path.read_bytes() == before
    with pytest.raises(ValueError):
        audit_file(path, max_rows=0)
