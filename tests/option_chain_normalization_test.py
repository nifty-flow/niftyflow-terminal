"""Offline Dhan v2 fixtures; compile definitions without collector startup/config."""
from copy import deepcopy
import json

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from tests.unified_golden_test import AT, ROOT, contracts

EXPIRY = '2026-10-27'
FIELDS = {
    'bid_price': 'top_bid_price', 'bid_qty': 'top_bid_quantity',
    'ask_price': 'top_ask_price', 'ask_qty': 'top_ask_quantity',
}


@pytest.fixture
def payload():
    # Synthetic values, Dhan's documented response structure; no market archive.
    return json.loads((ROOT/'tests/fixtures/dhan_option_chain_flat.json').read_text())


def normalize(payload):
    return contracts()['normalize_option_chain'](payload, EXPIRY, AT, 'NIFTY')


def test_documented_ce_pe_flat_quotes_and_unchanged_payload(payload):
    original = deepcopy(payload)
    row, = normalize(payload)
    strike = payload['data']['oc']['24500.000000']
    for side in ('ce', 'pe'):
        for output, field in FIELDS.items():
            assert row[f'{side}_{output}'] == strike[side][field]
            assert type(row[f'{side}_{output}']) is (int if output.endswith('qty') else float)
    assert row['market'] == 'NIFTY' and row['expiry'] == EXPIRY
    assert row['received_at'] == AT and row['strike'] == 24500.0
    assert row['underlying_ltp'] == 24512.35
    assert row['ce_delta'] == .54 and row['pe_delta'] == -.46
    assert row['raw_payload'] == strike
    assert payload == original
    golden = json.loads((ROOT/'tests/fixtures/unified_collector_golden.json').read_text())
    assert list(row) == [name for name, _ in golden['options_chain']['schema']]


@pytest.mark.parametrize('side', ['ce', 'pe'])
@pytest.mark.parametrize('output,field', FIELDS.items())
@pytest.mark.parametrize('value', ['absent', None, '', 'invalid', 0])
def test_independent_missing_null_invalid_and_zero_fields(payload, side, output, field, value):
    strike = payload['data']['oc']['24500.000000']
    if value == 'absent':
        del strike[side][field]
    else:
        strike[side][field] = value
    # Old undocumented nested values must not manufacture missing flat values.
    strike[side]['top'] = dict(buy_price=999, bid_price=999, buy_quantity=999,
                               bid_quantity=999, sell_price=999, ask_price=999,
                               sell_quantity=999, ask_quantity=999)
    row, = normalize(payload)
    for leg in ('ce', 'pe'):
        for column, key in FIELDS.items():
            expected = (0 if value == 0 else None) if (leg, column) == (side, output) else strike[leg][key]
            assert row[f'{leg}_{column}'] == expected
    assert row['raw_payload'] == strike


@pytest.mark.parametrize('side', ['ce', 'pe'])
@pytest.mark.parametrize('value', ['absent', None, {}])
def test_absent_null_and_empty_legs(payload, side, value):
    strike = payload['data']['oc']['24500.000000']
    if value == 'absent':
        del strike[side]
    else:
        strike[side] = value
    row, = normalize(payload)
    assert all(row[f'{side}_{column}'] is None for column in FIELDS)
    other = 'pe' if side == 'ce' else 'ce'
    assert all(row[f'{other}_{column}'] == strike[other][key] for column, key in FIELDS.items())
    assert row['raw_payload'] == strike


def test_numeric_strings_use_existing_converters(payload):
    strike = payload['data']['oc']['24500.000000']
    expected, = normalize(payload)
    for side in ('ce', 'pe'):
        for field in FIELDS.values():
            strike[side][field] = str(strike[side][field])
    actual, = normalize(payload)
    for side in ('ce', 'pe'):
        for output in FIELDS:
            assert actual[f'{side}_{output}'] == expected[f'{side}_{output}']
    assert actual['raw_payload'] == strike


def test_parquet_quotes_nulls_schema_and_retained_raw_payload(payload, tmp_path):
    ns = contracts()
    populated, = normalize(payload)
    missing = deepcopy(payload)
    for side in ('ce', 'pe'):
        for field in FIELDS.values():
            missing['data']['oc']['24500.000000'][side].pop(field)
    empty, = normalize(missing)
    rows = [populated, empty]
    assert ns['write_rows_to_chunk'](rows, tmp_path/'parts', 'options') == 2
    part, = (tmp_path/'parts').rglob('*.parquet')
    golden = json.loads((ROOT/'tests/fixtures/unified_collector_golden.json').read_text())
    with pq.ParquetFile(part) as pf:
        assert pf.schema_arrow.names == [name for name, _ in golden['options_chain']['schema']]
        for side in ('ce', 'pe'):
            for output in FIELDS:
                # Existing pandas inference promotes nullable integer quantities
                # to doubles in mixed populated/missing chunks; no writer change.
                field = pf.schema_arrow.field(f'{side}_{output}')
                assert field.type == pa.float64() and field.nullable
        assert pa.types.is_struct(pf.schema_arrow.field('raw_payload').type)
        stored = pf.read().to_pylist()
    for side in ('ce', 'pe'):
        for output in FIELDS:
            assert stored[0][f'{side}_{output}'] == populated[f'{side}_{output}']
            assert stored[1][f'{side}_{output}'] is None
    assert stored[0]['raw_payload'] == populated['raw_payload']
    # Arrow unifies struct keys across rows; absent raw keys become null.
    for side in ('ce', 'pe'):
        assert all(stored[1]['raw_payload'][side][field] is None for field in FIELDS.values())


def test_old_null_derived_columns_retain_flat_fields_in_raw_parquet(payload, tmp_path):
    ns = contracts()
    legacy, = normalize(payload)
    for side in ('ce', 'pe'):
        for output in FIELDS:
            legacy[f'{side}_{output}'] = None
    path = tmp_path/'synthetic-legacy.parquet'
    ns['write_parquet_atomic']([legacy], path)
    with pq.ParquetFile(path) as pf:
        stored, = pf.read().to_pylist()
    assert stored['raw_payload'] == payload['data']['oc']['24500.000000']
    for side in ('ce', 'pe'):
        for output, field in FIELDS.items():
            assert stored[f'{side}_{output}'] is None
            assert stored['raw_payload'][side][field] == payload['data']['oc']['24500.000000'][side][field]
