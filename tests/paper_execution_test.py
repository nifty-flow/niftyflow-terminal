"""Synthetic Issue #9 fills only; no archive, replay, or broker access."""
from copy import deepcopy
from datetime import datetime
from decimal import Decimal
import json
from zoneinfo import ZoneInfo

import pytest

from backend.paper_plan_integration import PaperPlanIntegration, evaluate_signal
from backend.paper_signal_journal import PaperSignalJournal
from backend.signal_engine import SignalEngineV1
from tests.paper_plan_integration_test import bundle_file, identity
from tests.paper_plan_test import case, policy
from tools.research.paper_execution import _ordinary_deadline_quote_allowed, simulate_day


def stamp(hour, minute, second=0, millis=0):
    return int(datetime(2026, 10, 12, hour, minute, second, millis * 1000,
                        tzinfo=ZoneInfo('Asia/Kolkata')).timestamp() * 1000)


def sample(tmp_path, side='BUY'):
    _, _, market = case(side)
    observations = []
    evaluate_signal(SignalEngineV1(), market, identity(),
                    PaperPlanIntegration(bundle_file(tmp_path)),
                    on_observation=observations.append)
    observation = observations[0]
    contract = deepcopy(observation['paper_plan']['plan']['contract'])
    selected = dict(status='VERIFIED', selection='NEAREST_UNEXPIRED', contract=contract)
    return observation, selected


def quote(ts, ordinal, bid='22680.10', ask='22680.20', *, selected=None, quality='PASS', generation=1):
    contract = selected['contract']
    return dict(timestamp_ms=ts, source_ordinal=ordinal, best_bid=bid,
                best_ask=ask, security_id=contract['security_id'],
                exchange_segment=contract['exchange_segment'],
                source_generation=generation, quality_status=quality)


def path(start, end, selected, *, bid='22680.10', ask='22680.20'):
    rows = [quote(start, 1, bid, ask, selected=selected)]
    n = 2
    for ts in range(start + 2000, end, 2000):
        rows.append(quote(ts, n, bid, ask, selected=selected)); n += 1
    return rows


@pytest.mark.parametrize('bid,ask,expected,fill,gross', [
    ('22730.10', '22730.20', 'TARGET', '22729.80', '3217.50'),
    ('22669.90', '22670.00', 'STOP', '22669.70', '-689.00'),
])
def test_long_target_and_stop(tmp_path, bid, ask, expected, fill, gross):
    observation, selected = sample(tmp_path)
    t = observation['timestamp_ms']
    rows = path(t + 100, t + 60_000, selected)
    rows.append(quote(t + 60_000, len(rows) + 1, bid, ask, selected=selected))
    result = simulate_day([observation], rows, selected_contract=selected,
                          reviewed_cost_policy=policy(t))[0]
    assert result['status'] == expected
    assert Decimal(result['entry_fill']) == Decimal('22680.30')
    assert Decimal(result['exit_fill']) == Decimal(fill)
    assert Decimal(result['gross_inr']) == Decimal(gross)
    assert Decimal(result['structural_risk_ticks']) == 103
    assert Decimal(result['gross_initial_risk_ticks']) == 105
    assert result['net_inr'] is not None and result['net_r'] is not None


def test_gap_censors_without_realized_pnl(tmp_path):
    observation, selected = sample(tmp_path)
    t = observation['timestamp_ms']
    rows = [quote(t + 100, 1, selected=selected),
            quote(t + 10_100, 2, '22731.00', '22731.10', selected=selected)]
    result = simulate_day([observation], rows, selected_contract=selected)[0]
    assert result['status'] == 'UNKNOWN_EXIT' and result['reason'] == 'QUOTE_GAP'
    assert result['boundary_ms'] == t + 2600
    assert result['entry_fill'] == '22680.30' and result['exit_fill'] is None
    assert result['gross_inr'] is None and result['gross_r'] is None and result['net_r'] is None


def test_hard_cutoff_synthetic_variant(tmp_path):
    observation, selected = sample(tmp_path)
    late = stamp(15, 14, 59)
    observation['timestamp_ms'] = late
    observation['signal_context']['timestamp_ms'] = late
    observation['signal_context']['paper_signal']['observed_at_ms'] = late
    observation['paper_plan']['timestamp_ms'] = late
    rows = path(late + 100, stamp(15, 24, 58), selected)
    rows.append(quote(stamp(15, 24, 58), len(rows) + 1, '22690.00', '22690.10', selected=selected))
    rows.append(quote(stamp(15, 25), len(rows) + 1, '22730.10', '22730.20', selected=selected))
    result = simulate_day([observation], rows, selected_contract=selected,
                          reviewed_cost_policy=policy(late))[0]
    assert result['status'] == 'TIME_EXIT'
    assert Decimal(result['exit_fill']) == Decimal('22689.80')
    assert Decimal(result['gross_inr']) == Decimal('617.50')
    assert Decimal(result['net_inr']) == Decimal('-264.88')
    assert result['exit_quote']['timestamp_ms'] == stamp(15, 24, 58)


def test_barrier_wins_exact_ordinary_deadline(tmp_path):
    observation, selected = sample(tmp_path)
    t = observation['timestamp_ms']
    entry_ts = t + 100
    deadline = entry_ts + 15 * 60_000
    rows = path(entry_ts, deadline, selected)
    rows.append(quote(deadline, len(rows) + 1, '22730.10', '22730.20', selected=selected))
    result = simulate_day([observation], rows, selected_contract=selected)[0]
    assert result['status'] == 'TARGET' and result['boundary_ms'] == deadline


def test_ordinary_deadline_endpoint_is_inclusive(tmp_path):
    observation, selected = sample(tmp_path)
    t = observation['timestamp_ms']
    entry_ts = t + 100
    deadline = entry_ts + 15 * 60_000
    rows = path(entry_ts, deadline, selected)
    rows.append(quote(deadline - 1000, len(rows) + 1, selected=selected))
    rows.append(quote(deadline + 1000, len(rows) + 1, selected=selected))
    result = simulate_day([observation], rows, selected_contract=selected)[0]
    assert result['status'] == 'TIME_EXIT' and result['boundary_ms'] == deadline + 1000


def test_ordinary_deadline_cannot_use_preclose_boundary_quote(tmp_path):
    observation, selected = sample(tmp_path)
    signal_ts = stamp(15, 9, 56, 400)
    observation['timestamp_ms'] = signal_ts
    observation['signal_context']['timestamp_ms'] = signal_ts
    observation['signal_context']['paper_signal']['observed_at_ms'] = signal_ts
    observation['paper_plan']['timestamp_ms'] = signal_ts
    entry_ts = signal_ts + 100
    deadline = stamp(15, 24, 56, 500)
    preclose = stamp(15, 24, 57, 500)
    rows = path(entry_ts, deadline, selected)
    rows.append(quote(stamp(15, 24, 55), len(rows) + 1, selected=selected))
    rows.append(quote(preclose, len(rows) + 1, '22690.00', '22690.10', selected=selected))
    result = simulate_day([observation], rows, selected_contract=selected)[0]
    assert result['status'] == 'UNKNOWN_EXIT'
    assert result['reason'] == 'DEADLINE_QUOTE_MISSING'
    assert result['boundary_ms'] == deadline
    assert result['exit_fill'] is None
    assert result['gross_inr'] is None and result['gross_r'] is None
    assert result['net_inr'] is None and result['net_r'] is None


def test_ordinary_deadline_window_endpoint_is_inclusive_before_preclose():
    deadline = stamp(12, 0)
    endpoint = deadline + 2500
    preclose = stamp(15, 24, 57, 500)
    assert _ordinary_deadline_quote_allowed(endpoint, deadline, preclose)
    assert not _ordinary_deadline_quote_allowed(endpoint + 1, deadline, preclose)
    assert not _ordinary_deadline_quote_allowed(preclose, stamp(15, 24, 56, 500), preclose)
    # A full trade still needs continuous intervening quotes. With a strict
    # 2.5s gap mask, a first post-deadline quote at +2.5s cannot by itself
    # establish an unbroken response path from a pre-deadline quote.


def test_quote_at_hard_cutoff_cannot_exit(tmp_path):
    observation, selected = sample(tmp_path)
    late = stamp(15, 14, 59)
    observation['timestamp_ms'] = late
    observation['signal_context']['timestamp_ms'] = late
    observation['signal_context']['paper_signal']['observed_at_ms'] = late
    observation['paper_plan']['timestamp_ms'] = late
    rows = path(late + 100, stamp(15, 24, 57, 500), selected)
    rows.append(quote(stamp(15, 24, 57, 400), len(rows) + 1, selected=selected))
    rows.append(quote(stamp(15, 25), len(rows) + 1, '22730.10', '22730.20', selected=selected))
    result = simulate_day([observation], rows, selected_contract=selected)[0]
    assert result['status'] == 'UNKNOWN_EXIT'
    assert result['reason'] == 'QUOTE_GAP'
    assert result['exit_fill'] is None and result['gross_inr'] is None


def test_short_symmetry_and_missing_cost(tmp_path):
    observation, selected = sample(tmp_path, 'SELL')
    t = observation['timestamp_ms']
    rows = path(t + 100, t + 60_000, selected, bid='22700.00', ask='22700.10')
    rows.append(quote(t + 60_000, len(rows) + 1, '22649.80', '22649.90', selected=selected))
    result = simulate_day([observation], rows, selected_contract=selected)[0]
    assert result['status'] == 'TARGET'
    assert Decimal(result['entry_fill']) == Decimal('22699.90')
    assert Decimal(result['exit_fill']) == Decimal('22650.20')
    assert Decimal(result['gross_inr']) == Decimal('3230.50')
    assert result['net_inr'] is None and result['net_r'] is None


def test_short_stop_and_invalid_cost_stays_gross_only(tmp_path):
    observation, selected = sample(tmp_path, 'SELL')
    t = observation['timestamp_ms']
    rows = path(t + 100, t + 20_000, selected, bid='22700.00', ask='22700.10')
    rows.append(quote(t + 20_000, len(rows) + 1, '22710.00', '22710.10', selected=selected))
    invalid = dict(policy(t), status='UNREVIEWED')
    result = simulate_day([observation], rows, selected_contract=selected,
                          reviewed_cost_policy=invalid)[0]
    assert result['status'] == 'STOP'
    assert Decimal(result['exit_fill']) == Decimal('22710.30')
    assert result['gross_inr'] is not None and result['net_inr'] is None


def test_missing_tail_censors_at_gap_boundary(tmp_path):
    observation, selected = sample(tmp_path)
    t = observation['timestamp_ms']
    result = simulate_day([observation], [quote(t + 100, 1, selected=selected)],
                          selected_contract=selected)[0]
    assert result['status'] == 'UNKNOWN_EXIT' and result['reason'] == 'QUOTE_GAP'
    assert result['boundary_ms'] == t + 2600


@pytest.mark.parametrize('change,expected', [
    ({'source_generation': 2}, 'SOURCE_OR_QUOTE_INVALID'),
    ({'quality_status': 'UNKNOWN'}, 'SOURCE_OR_QUOTE_INVALID'),
    ({'security_id': '999002'}, 'SOURCE_OR_QUOTE_INVALID'),
    ({'best_ask': '22680.10'}, 'SOURCE_OR_QUOTE_INVALID'),
])
def test_interrupted_lineage_censors_before_later_target(tmp_path, change, expected):
    observation, selected = sample(tmp_path)
    t = observation['timestamp_ms']
    first = quote(t + 100, 1, selected=selected)
    broken = quote(t + 1000, 2, selected=selected)
    broken.update(change)
    later = quote(t + 2000, 3, '22730.10', '22730.20', selected=selected)
    result = simulate_day([observation], [first, broken, later],
                          selected_contract=selected)[0]
    assert result['status'] == 'UNKNOWN_EXIT' and result['reason'] == expected
    assert result['boundary_ms'] == t + 1000
    assert result['gross_inr'] is None and result['exit_quote'] is None


def test_missing_plan_and_nearest_contract_requirement(tmp_path):
    observation, selected = sample(tmp_path)
    no_plan = deepcopy(observation)
    no_plan['paper_plan']['status'] = 'NO_PLAN'
    no_plan['paper_plan']['plan'] = None
    assert simulate_day([no_plan], [], selected_contract=selected)[0]['reason'] == 'PROVISIONAL_PLAN_REQUIRED'
    selected['selection'] = 'OTHER_CONTRACT'
    assert simulate_day([observation], [], selected_contract=selected)[0]['reason'] == 'SESSION_CONTRACT_UNVERIFIED'


def test_same_millisecond_needs_later_ordinal(tmp_path):
    observation, selected = sample(tmp_path)
    t = observation['timestamp_ms']
    observation['source_ordinal'] = 4
    rows = [quote(t, 3, selected=selected), quote(t, 5, selected=selected)]
    result = simulate_day([observation], rows, selected_contract=selected)[0]
    assert result['entry_quote']['source_ordinal'] == 5
    observation.pop('source_ordinal')
    assert simulate_day([observation], rows, selected_contract=selected)[0]['status'] == 'NO_ENTRY'


def test_position_busy_and_journal_reload(tmp_path):
    observation, selected = sample(tmp_path)
    journal = PaperSignalJournal(tmp_path / 'journal')
    assert journal.append_observation('2026-10-12', observation)
    loaded = journal.load_observations('2026-10-12')[0]
    second = deepcopy(loaded)
    second['signal_id'] = 'PAPER:second'
    second['timestamp_ms'] += 1000
    second['signal_context']['signal_id'] = second['signal_id']
    rows = [quote(loaded['timestamp_ms'] + 100, 1, selected=selected)]
    a = simulate_day([loaded], rows, selected_contract=selected)
    b = simulate_day(journal.load_observations('2026-10-12'), rows, selected_contract=selected)
    assert a == b
    assert json.loads(json.dumps(a, allow_nan=False)) == a
    results = simulate_day([loaded, second], rows, selected_contract=selected)
    assert results[1]['status'] == 'SKIPPED_POSITION_BUSY'


def test_invalid_contract_and_order_fail_closed(tmp_path):
    observation, selected = sample(tmp_path)
    t = observation['timestamp_ms']
    bad = deepcopy(selected)
    bad['contract']['security_id'] = 'other'
    assert simulate_day([observation], [], selected_contract=bad)[0]['reason'] == 'SESSION_CONTRACT_MISMATCH'
    rows = [quote(t + 200, 2, selected=selected), quote(t + 100, 1, selected=selected)]
    with pytest.raises(ValueError, match='QUOTE_ORIGINAL_ORDER_INVALID'):
        simulate_day([observation], rows, selected_contract=selected)
