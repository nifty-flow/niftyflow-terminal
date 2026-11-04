"""Synthetic public master bytes only; no live collector import or network."""
import hashlib
import io
import json
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pandas as pd
import pytest

import collectors.instrument_provenance as provenance
from collectors.instrument_provenance import SOURCE, preserve_provenance, review_provenance
from collectors.unified_market import safe_error
from tests.source_receipt_test import daily_startup, quote, queue_input, write
from tests.unified_golden_test import AT, contracts
from tests.unified_reliability_test import definitions
from collectors.source_receipt import review_receipt


def master(**changes):
    row = dict(EXCH_ID='NSE', SEGMENT='D', SECURITY_ID='99', INSTRUMENT='FUTIDX',
        UNDERLYING_SYMBOL='NIFTY', SYMBOL_NAME='NIFTY-OCT2026-FUT',
        SM_EXPIRY_DATE='2026-10-27 14:30:00', TICK_SIZE='10.0000')
    row.update(changes)
    return (','.join(row)+'\r\n'+','.join(row.values())+'\r\n').encode()


def preserve(root, raw=None, at=AT):
    return preserve_provenance(root, master() if raw is None else raw,
        at.isoformat(), SOURCE, at.date().isoformat(), '99')


def test_retained_bytes_authenticate_contract_tick_and_exact_hashes(tmp_path):
    raw = master()
    ref = preserve(tmp_path, raw)
    result = review_provenance(tmp_path, ref, AT.date().isoformat(), '99')
    assert result['status'] == 'VERIFIED'
    document = json.loads((tmp_path/ref['metadata_path']).read_bytes())
    assert (tmp_path/ref['master_path']).read_bytes() == raw
    assert document['master_sha256'] == hashlib.sha256(raw).hexdigest()
    assert ref['metadata_sha256'] == hashlib.sha256((tmp_path/ref['metadata_path']).read_bytes()).hexdigest()
    assert document['retrieved_at'] == AT.isoformat() and document['source_url'] == SOURCE
    assert document['selected']['row_ordinal'] == 1
    assert document['selected']['raw_row']['TICK_SIZE'] == '10.0000'
    c = result['contract']
    assert (c['security_id'], c['exchange_segment'], c['instrument'], c['underlying']) == ('99', 2, 'FUTIDX', 'NIFTY')
    assert c['expiry'] == '2026-10-27 14:30:00'
    assert c['raw_tick_units'] == 'PAISA' and c['normalized_tick_size_inr'] == '0.1000'
    from backend.liquidity_zone_engine import LiquidityZoneEngineConfig
    from tools.research.displayed_liquidity_rejection import DisplayedLiquidityLedger
    assert LiquidityZoneEngineConfig().tick_size == .05
    assert DisplayedLiquidityLedger.__init__.__kwdefaults__['tick_size'] == .05
    # This explicit comparison is diagnostic; no default is changed to fit data.
    assert float(c['normalized_tick_size_inr']) != LiquidityZoneEngineConfig().tick_size


@pytest.mark.parametrize('changes', [dict(SECURITY_ID='100'), dict(SEGMENT='E'), dict(EXCH_ID='BSE'),
    dict(INSTRUMENT='FUTSTK'), dict(UNDERLYING_SYMBOL='BANKNIFTY'), dict(SYMBOL_NAME=''),
    dict(SM_EXPIRY_DATE='2026-09-29'), dict(SM_EXPIRY_DATE=''), dict(TICK_SIZE=''),
    dict(TICK_SIZE='0'), dict(TICK_SIZE='-5'), dict(TICK_SIZE='NaN'), dict(TICK_SIZE='Infinity')])
def test_missing_invalid_or_mismatched_contract_never_ready(tmp_path, changes):
    with pytest.raises(Exception): preserve(tmp_path, master(**changes))
    assert not list(tmp_path.rglob('*.json'))


def test_missing_required_column_and_ambiguous_contract(tmp_path):
    raw = master().replace(b',TICK_SIZE', b'').replace(b',10.0000', b'')
    with pytest.raises(ValueError, match='FIELDS_MISSING'): preserve(tmp_path, raw)
    raw = master()+master(TICK_SIZE='5.0000').split(b'\r\n')[1]+b'\r\n'
    with pytest.raises(ValueError, match='AMBIGUOUS'): preserve(tmp_path, raw)


@pytest.mark.parametrize('change', ['units', 'normalized_tick', 'identity', 'truncated_master', 'truncated_metadata', 'missing_master'])
def test_independent_review_rejects_inconsistent_and_incomplete_evidence(tmp_path, change):
    ref = preserve(tmp_path)
    metadata_path = tmp_path/ref['metadata_path']
    document = json.loads(metadata_path.read_bytes())
    if change == 'units': document['selected']['contract']['raw_tick_units'] = 'INR'
    elif change == 'normalized_tick': document['selected']['contract']['normalized_tick_size_inr'] = '10.0000'
    elif change == 'identity': document['selected']['contract']['security_id'] = '100'
    elif change == 'truncated_master': (tmp_path/ref['master_path']).write_bytes(b'partial')
    elif change == 'truncated_metadata': metadata_path.write_bytes(b'{')
    else: (tmp_path/ref['master_path']).unlink()
    if change in ('units', 'normalized_tick', 'identity'):
        # Even a coherent rehash cannot turn incorrect interpretation into proof.
        encoded = provenance._json(document)
        path = metadata_path.with_name(hashlib.sha256(encoded).hexdigest()+'.json')
        path.write_bytes(encoded)
        ref.update(metadata_path=path.relative_to(tmp_path).as_posix(), metadata_sha256=path.stem)
    assert review_provenance(tmp_path, ref, AT.date().isoformat(), '99')['status'] == 'UNKNOWN'


def test_wrong_session_stale_download_and_absent_legacy_proof(tmp_path):
    ref = preserve(tmp_path)
    assert review_provenance(tmp_path, ref, (AT+timedelta(days=1)).date().isoformat(), '99')['status'] == 'UNKNOWN'
    assert review_provenance(tmp_path, ref, AT.date().isoformat(), '100')['status'] == 'UNKNOWN'
    assert review_provenance(tmp_path, None, AT.date().isoformat(), '99')['status'] == 'UNKNOWN'
    with pytest.raises(ValueError, match='RETRIEVAL_SESSION'):
        preserve_provenance(tmp_path, master(), (AT-timedelta(days=1)).isoformat(), SOURCE, AT.date().isoformat(), '99')
    with pytest.raises(ValueError, match='SOURCE'):
        preserve_provenance(tmp_path, master(), AT.isoformat(), 'https://example.invalid', AT.date().isoformat(), '99')


def test_reference_hash_must_match_exact_metadata_bytes_not_only_parsed_json(tmp_path):
    ref = preserve(tmp_path)
    path = tmp_path/ref['metadata_path']
    data = path.read_bytes()+b'\n'
    changed = path.with_name(hashlib.sha256(data).hexdigest()+'.json')
    changed.write_bytes(data)
    ref['metadata_path'] = changed.relative_to(tmp_path).as_posix()
    assert review_provenance(tmp_path, ref, AT.date().isoformat(), '99')['status'] == 'UNKNOWN'


def test_restart_idempotency_and_new_retrieval_never_overwrites_evidence(tmp_path):
    first = preserve(tmp_path)
    before = {p:p.read_bytes() for p in tmp_path.rglob('*') if p.is_file()}
    assert preserve(tmp_path) == first
    second = preserve(tmp_path, at=AT+timedelta(seconds=1))
    assert second['master_path'] == first['master_path'] and second['metadata_path'] != first['metadata_path']
    assert all(p.read_bytes() == data for p,data in before.items())
    assert review_provenance(tmp_path, first, AT.date().isoformat(), '99')['status'] == 'VERIFIED'


def test_existing_corruption_is_never_overwritten_on_restart(tmp_path):
    ref = preserve(tmp_path)
    path = tmp_path/ref['master_path']
    path.write_bytes(b'corrupt-existing-file')
    with pytest.raises(ValueError, match='COLLISION'): preserve(tmp_path)
    assert path.read_bytes() == b'corrupt-existing-file'


def test_bounded_artifacts_and_naive_retrieval_fail_closed(tmp_path, monkeypatch):
    monkeypatch.setattr(provenance, 'MAX_MASTER_BYTES', 10)
    with pytest.raises(ValueError, match='MASTER_SIZE'): preserve(tmp_path)
    monkeypatch.setattr(provenance, 'MAX_MASTER_BYTES', 10000)
    monkeypatch.setattr(provenance, 'MAX_METADATA_BYTES', 10)
    with pytest.raises(ValueError, match='MASTER_METADATA_SIZE'): preserve(tmp_path)
    with pytest.raises(ValueError, match='RETRIEVAL_SESSION'):
        preserve(tmp_path, at=AT.replace(tzinfo=None))
    assert not list(tmp_path.rglob('*.json'))


@pytest.mark.parametrize('failure', ['write', 'fsync', 'publish_metadata'])
def test_incomplete_atomic_write_cannot_publish_ready_evidence(tmp_path, monkeypatch, failure):
    if failure == 'write':
        monkeypatch.setattr(provenance.tempfile, 'NamedTemporaryFile', Mock(side_effect=OSError('synthetic')))
    elif failure == 'fsync': monkeypatch.setattr(provenance.os, 'fsync', Mock(side_effect=OSError('synthetic')))
    else:
        link = provenance.os.link
        def fail_metadata(src, dst):
            if Path(dst).suffix == '.json': raise OSError('synthetic')
            link(src, dst)
        monkeypatch.setattr(provenance.os, 'link', fail_metadata)
    with pytest.raises(OSError): preserve(tmp_path)
    assert not list(tmp_path.rglob('*.json'))
    assert not list(tmp_path.rglob('.pending-*'))


def collector_resolution(tmp_path):
    ns = daily_startup(tmp_path)
    response = SimpleNamespace(content=master(), url=SOURCE, raise_for_status=Mock())
    ns.update(requests=SimpleNamespace(get=Mock(return_value=response)), pd=pd, BytesIO=io.BytesIO,
        INSTRUMENT_MASTER_URL=SOURCE, INSTRUMENT_MASTER_TIMEOUT_SECONDS=10, safe_error=safe_error,
        UNIFIED_EQUITIES=False, preserve_provenance=preserve_provenance, INSTRUMENT_PROVENANCE=None)
    definitions({'load_instrument_master','_first_existing_column','resolve_nearest_futures_security_id',
        'resolve_market_instruments','prepare_instrument_provenance'}, ns)
    return ns


def test_production_download_resolution_operations_and_receipt_binding(tmp_path):
    ns = collector_resolution(tmp_path)
    ns['resolve_market_instruments']()
    ns['requests'].get.assert_called_once_with(SOURCE, timeout=10)
    date = AT.date().isoformat()
    reference = ns['OPERATIONS'].day(date)['instrument_provenance']
    assert reference == ns['INSTRUMENT_PROVENANCE'] and reference['status'] == 'VERIFIED'
    ns['start_source_receipt']()
    r = ns['SOURCE_RECEIPT']
    assert r.records[0]['instrument_provenance'] == reference
    collector_dir = Path(provenance.__file__).parent
    assert r.records[0]['implementation_sha256'] == hashlib.sha256(b''.join(
        (collector_dir/name).read_bytes() for name in ('source_receipt.py', 'session_operations.py',
        'instrument_provenance.py'))).hexdigest()
    assert ns['OPERATIONS'].day(date)['source_receipt']['plan']['instrument_provenance'] == reference
    r.boundary(('futures',), 'generation_start', AT, generation=True)
    item = queue_input(r, 'futures', quote())
    write(contracts(), r, 'futures', [item])
    r.checkpoint(producers_stopped=True, at=AT.replace(hour=10, minute=30))
    result = review_receipt(r.path, r.root)
    assert result['status'] == 'MAPPED' and result['source_qualified'] is False
    assert result['futures_instrument_provenance']['status'] == 'VERIFIED'
    # Same receipt with a missing companion stays row-mapped, never identity-qualified.
    (r.root/reference['master_path']).unlink()
    result = review_receipt(r.path, r.root)
    assert result['status'] == 'MAPPED' and result['futures_instrument_provenance']['status'] == 'UNKNOWN'


def test_next_day_and_changed_identity_cannot_reuse_previous_proof(tmp_path):
    ns = collector_resolution(tmp_path)
    ns['resolve_market_instruments']()
    first = ns['INSTRUMENT_PROVENANCE']
    ns['now_ist'] = lambda: AT+timedelta(days=1)
    ns['start_source_receipt']()
    assert ns['SOURCE_RECEIPT'].records[0]['instrument_provenance']['status'] == 'UNKNOWN'
    assert review_provenance(ns['MARKET_DIRS']['NIFTY']['root'], first,
        AT.date().isoformat(), '99')['status'] == 'VERIFIED'


@pytest.mark.parametrize('failure', ['disk', 'missing_response', 'wrong_contract', 'operations'])
def test_provenance_failure_preserves_actual_resolution_and_receipt_accounting(tmp_path, failure):
    ns = collector_resolution(tmp_path)
    frame = ns['load_instrument_master']()
    if failure == 'disk': ns['preserve_provenance'] = Mock(side_effect=OSError('synthetic'))
    elif failure == 'missing_response': frame.attrs.clear()
    elif failure == 'wrong_contract': ns['MARKETS']['NIFTY']['futures_security_id'] = '100'
    else: ns['OPERATIONS'].save = Mock(side_effect=OSError('synthetic'))
    ns['prepare_instrument_provenance'](frame)  # Must not escape into primary startup.
    assert ns['INSTRUMENT_PROVENANCE']['status'] == 'UNKNOWN'
    if failure == 'operations': ns['OPERATIONS'].save = Mock()  # Receipt's independent durability tested elsewhere.
    ns['start_source_receipt']()
    r = ns['SOURCE_RECEIPT']
    assert r is not None and r.failed is None
    assert r.records[0]['instrument_provenance']['status'] == 'UNKNOWN'
    value = quote(sid=ns['MARKETS']['NIFTY']['futures_security_id'])
    r.boundary(('futures',), 'generation_start', AT, generation=True)
    write(contracts(), r, 'futures', [queue_input(r, 'futures', value)])
    r.checkpoint(producers_stopped=True, at=AT.replace(hour=10, minute=30))
    result = review_receipt(r.path, r.root)
    assert result['status'] == 'MAPPED' and result['counts']['futures']['persisted_rows'] == 1
    assert result['futures_instrument_provenance']['status'] == 'UNKNOWN'


def test_legacy_receipt_keeps_mapping_but_has_no_identity_proof(tmp_path):
    from tests.source_receipt_test import receipt, seal
    r = receipt(tmp_path)
    r.records[0].pop('instrument_provenance')  # Previously written V1 header.
    result = seal(r)
    assert result['status'] == 'MAPPED' and result['futures_instrument_provenance']['status'] == 'UNKNOWN'
