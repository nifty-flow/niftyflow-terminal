"""Detached, quote-ordered Issue #9 paper execution. No feed or broker access."""
from __future__ import annotations

from copy import deepcopy
from datetime import date, datetime, time
from decimal import Context, Decimal, InvalidOperation, localcontext
from typing import Mapping
from zoneinfo import ZoneInfo

from backend.paper_plan import _net

IST = ZoneInfo('Asia/Kolkata')
ENTRY_WINDOW_MS = 2_500
QUOTE_GAP_MS = 2_500
HOLD_MS = 15 * 60_000


def _decimal(value):
    if isinstance(value, bool) or not isinstance(value, (str, int, Decimal)):
        raise ValueError('INVALID_PRICE')
    try:
        number = Decimal(str(value))
    except InvalidOperation:
        raise ValueError('INVALID_PRICE') from None
    if not number.is_finite() or number <= 0:
        raise ValueError('INVALID_PRICE')
    return number


def _s(value):
    return format(value, 'f')


def _clock(day, hour, minute, second=0, millisecond=0):
    return int(datetime.combine(date.fromisoformat(day), time(hour, minute, second,
        millisecond * 1000), IST).timestamp() * 1000)


def _ordinary_deadline_quote_allowed(quote_ms, deadline_ms, preclose_ms):
    return deadline_ms <= quote_ms <= deadline_ms + QUOTE_GAP_MS and quote_ms < preclose_ms


def _quote_ref(quote):
    return {key: quote[key] for key in ('timestamp_ms', 'source_ordinal',
        'security_id', 'exchange_segment', 'source_generation', 'best_bid',
        'best_ask', 'quality_status')}


def _charges(policy, entry, exit_price, side, tick, units, ts, day):
    if policy is None:
        return None
    # _net is PaperPlan's reviewed-tariff validator and charge calculator.
    # Both prices already include Issue #9 slippage; do not charge it twice.
    adjusted = dict(policy, entry_slippage_ticks=0, exit_slippage_ticks=0)
    try:
        model = _net(adjusted, entry, exit_price, [exit_price], side, tick,
                     [units], ts, date.fromisoformat(day))
        return sum(Decimal(value) for value in
                   model['tranches'][0]['stop_path_charges'].values())
    except (ValueError, TypeError, KeyError, InvalidOperation, OverflowError):
        return None


def _contract(plan, selected, day):
    contract = plan['contract']
    reviewed = selected['contract']
    if selected.get('status') != 'VERIFIED' or selected.get('selection') != 'NEAREST_UNEXPIRED':
        raise ValueError('SESSION_CONTRACT_UNVERIFIED')
    keys = ('security_id', 'exchange_segment', 'underlying', 'instrument_type',
            'expiry', 'exchange_tick_size', 'lot_size', 'provenance')
    if any(contract.get(key) != reviewed.get(key) for key in keys):
        raise ValueError('SESSION_CONTRACT_MISMATCH')
    if not date.fromisoformat(day) < date.fromisoformat(contract['expiry']):
        raise ValueError('EXPIRY_DAY_OR_EXPIRED')
    tick = _decimal(str(contract['exchange_tick_size']))
    units = contract['lot_size']
    if type(units) is not int or units <= 0:
        raise ValueError('INVALID_LOT_SIZE')
    return contract, tick, units


def _validate_quote(quote, contract, generation):
    if (quote.get('quality_status') != 'PASS' or
        str(quote.get('security_id')) != str(contract['security_id']) or
        quote.get('exchange_segment') != contract['exchange_segment'] or
        (generation is not None and quote.get('source_generation') != generation) or
        quote.get('source_generation') is None):
        return False
    try:
        return _decimal(quote['best_bid']) < _decimal(quote['best_ask'])
    except (KeyError, ValueError):
        return False


def _result(observation, status, reason=None):
    return dict(schema_version='NIFTYFlow-OfflinePaperExecution-V1',
        signal_id=observation['signal_id'], signal_time_ms=observation['timestamp_ms'],
        status=status, reason=reason,
        paper_only=True, frozen_plan=deepcopy(observation['paper_plan']),
        execution_policy=dict(entry_window_ms=ENTRY_WINDOW_MS,
            quote_gap_ms=QUOTE_GAP_MS, hold_ms=HOLD_MS,
            entry_slippage_ticks=1, exit_slippage_ticks=2,
            preclose_time_ist='15:24:57.500', hard_cutoff_ist='15:25:00.000'),
        entry_quote=None, exit_quote=None, last_verified_quote=None,
        entry_fill=None, exit_fill=None, contract_identity=None,
        selected_contract=None, cost_policy=None,
        lot_size=None, structural_risk_points=None, structural_risk_ticks=None,
        gross_initial_risk_points=None, gross_initial_risk_ticks=None,
        net_initial_risk_inr=None, gross_points=None, gross_inr=None,
        gross_r=None, charges_inr=None, net_inr=None, net_r=None,
        boundary_ms=None)


def simulate_day(observations, quotes, *, selected_contract, reviewed_cost_policy=None):
    """Consume original-order quotes and journal-loaded observations; never sort.

    `quality_status=PASS` is a caller-supplied mask result, not certification
    supplied by this simulator. Inputs must be independently qualified before
    any real-data interpretation.
    """
    with localcontext(Context(prec=50)):
        if not isinstance(quotes, (list, tuple)):
            raise ValueError('ORDERED_QUOTES_REQUIRED')
        for row in quotes:
            if (type(row.get('timestamp_ms')) is not int or
                type(row.get('source_ordinal')) is not int):
                raise ValueError('QUOTE_ORDER_REFERENCE_REQUIRED')
        # Reject ambiguous source order before consuming a later favorable quote.
        keys = [(row['timestamp_ms'], row['source_ordinal']) for row in quotes]
        if any(b <= a for a, b in zip(keys, keys[1:])):
            raise ValueError('QUOTE_ORIGINAL_ORDER_INVALID')
        results = []
        busy_until = -1
        blocked_for_day = False
        seen = set()
        previous_signal = -1
        for observation in observations:
            sid = observation.get('signal_id')
            ts = observation.get('timestamp_ms')
            if (not isinstance(sid, str) or not sid or sid in seen or
                type(ts) is not int or ts <= previous_signal):
                raise ValueError('OBSERVATION_ORDER_OR_ID_INVALID')
            seen.add(sid)
            previous_signal = ts
            row = _result(observation, 'NO_ENTRY')
            row['selected_contract'] = deepcopy(selected_contract)
            row['cost_policy'] = deepcopy(reviewed_cost_policy)
            results.append(row)
            if blocked_for_day or ts < busy_until:
                row.update(status='SKIPPED_POSITION_BUSY', reason='PRIOR_POSITION_UNRESOLVED' if blocked_for_day else 'PRIOR_POSITION_ACTIVE')
                continue
            signal = observation.get('signal_context') or {}
            envelope = observation.get('paper_plan') or {}
            if (observation.get('type') != 'paper_observation' or
                signal.get('signal_id') != sid or signal.get('status') != 'PAPER_SIGNAL' or
                envelope.get('signal_id') != sid or envelope.get('status') != 'PROVISIONAL_PLAN' or
                not isinstance(envelope.get('plan'), Mapping)):
                row['reason'] = 'PROVISIONAL_PLAN_REQUIRED'
                continue
            plan = envelope['plan']
            day = signal['session_date']
            try:
                contract, tick, units = _contract(plan, selected_contract, day)
                side = 1 if plan['side'] == 'BUY' else -1 if plan['side'] == 'SELL' else 0
                if not side:
                    raise ValueError('INVALID_SIDE')
                stop = _decimal(plan['stop']['price'])
                tp1 = _decimal(plan['targets'][0]['price'])
                _decimal(plan['targets'][1]['price'])  # preserve both objectives
                if plan['targets'][0]['label'] != 'TP1' or plan['targets'][1]['label'] != 'TP2':
                    raise ValueError('TARGET_IDENTITY_INVALID')
            except (KeyError, IndexError, TypeError, ValueError) as exc:
                row['reason'] = str(exc) if isinstance(exc, ValueError) else 'PLAN_INVALID'
                continue
            row['contract_identity'] = {k: contract[k] for k in
                ('security_id', 'exchange_segment', 'expiry', 'exchange_tick_size')}
            row['lot_size'] = units
            preclose = _clock(day, 15, 24, 57, 500)
            cutoff = _clock(day, 15, 25)
            if ts >= preclose:
                row['reason'] = 'ENTRY_AFTER_PRECLOSE'
                continue
            busy_until = ts + ENTRY_WINDOW_MS
            signal_ordinal = observation.get('source_ordinal')
            entry = None
            for quote in quotes:
                qt = quote['timestamp_ms']
                if qt < ts or (qt == ts and (type(signal_ordinal) is not int or quote['source_ordinal'] <= signal_ordinal)):
                    continue
                if qt > min(ts + ENTRY_WINDOW_MS, preclose - 1):
                    break
                if not _validate_quote(quote, contract, None):
                    row['reason'] = 'ENTRY_EVIDENCE_INVALID'
                    row['boundary_ms'] = qt
                    break
                price = _decimal(quote['best_ask'] if side == 1 else quote['best_bid']) + side * tick
                if side * (price - stop) <= 0 or side * (tp1 - price) <= 0:
                    row['reason'] = 'ENTRY_GEOMETRY_INVALID'
                    row['boundary_ms'] = qt
                    break
                entry = (quote, price)
                break
            if entry is None:
                row['reason'] = row['reason'] or 'ENTRY_QUOTE_MISSING'
                if row['boundary_ms'] is not None:
                    busy_until = row['boundary_ms']
                continue
            quote, entry_price = entry
            row.update(status='UNKNOWN_EXIT', reason='RESPONSE_INCOMPLETE',
                entry_quote=_quote_ref(quote), last_verified_quote=_quote_ref(quote),
                entry_fill=_s(entry_price))
            structural = side * (entry_price - stop)
            baseline_stop = stop - side * 2 * tick
            gross_risk = side * (entry_price - baseline_stop)
            row.update(structural_risk_points=_s(structural),
                structural_risk_ticks=_s(structural / tick),
                gross_initial_risk_points=_s(gross_risk),
                gross_initial_risk_ticks=_s(gross_risk / tick))
            baseline_charges = _charges(reviewed_cost_policy, entry_price,
                baseline_stop, side, tick, units, ts, day)
            net_risk = gross_risk * units + baseline_charges if baseline_charges is not None else None
            if net_risk is not None and net_risk > 0:
                row['net_initial_risk_inr'] = _s(net_risk)
            generation = quote['source_generation']
            last_ts = quote['timestamp_ms']
            hold_deadline = last_ts + HOLD_MS
            preclose_first = hold_deadline >= preclose
            deadline = preclose if preclose_first else hold_deadline
            deadline_end = cutoff if preclose_first else min(deadline + QUOTE_GAP_MS, preclose)
            blocked_for_day = True  # only a resolved exit can release occupancy
            for current in quotes:
                qt = current['timestamp_ms']
                if (qt, current['source_ordinal']) <= (quote['timestamp_ms'], quote['source_ordinal']):
                    continue
                if qt - last_ts > QUOTE_GAP_MS:
                    row.update(reason='QUOTE_GAP', boundary_ms=last_ts + QUOTE_GAP_MS)
                    break
                if qt >= cutoff:
                    row.update(reason='HARD_CUTOFF_QUOTE_MISSING', boundary_ms=cutoff)
                    break
                if not _validate_quote(current, contract, generation):
                    row.update(reason='SOURCE_OR_QUOTE_INVALID', boundary_ms=qt)
                    break
                if (not preclose_first and qt >= deadline and
                    not _ordinary_deadline_quote_allowed(qt, deadline, preclose)):
                    row.update(reason='DEADLINE_QUOTE_MISSING', boundary_ms=deadline)
                    break
                row['last_verified_quote'] = _quote_ref(current)
                last_ts = qt
                executable = _decimal(current['best_bid'] if side == 1 else current['best_ask'])
                stop_hit = side * (executable - stop) <= 0
                target_hit = side * (executable - tp1) >= 0
                if stop_hit:
                    status = 'STOP'
                    exit_price = (min(stop, executable) if side == 1 else max(stop, executable)) - side * 2 * tick
                elif target_hit:
                    status = 'TARGET'
                    exit_price = (min(tp1, executable) if side == 1 else max(tp1, executable)) - side * 2 * tick
                elif qt >= deadline:
                    status = 'TIME_EXIT'
                    exit_price = executable - side * 2 * tick
                else:
                    continue
                gross_points = side * (exit_price - entry_price)
                gross_inr = gross_points * units
                charges = _charges(reviewed_cost_policy, entry_price, exit_price,
                                   side, tick, units, ts, day)
                net = gross_inr - charges if charges is not None else None
                row.update(status=status, reason=None, exit_quote=_quote_ref(current),
                    exit_fill=_s(exit_price), boundary_ms=qt,
                    gross_points=_s(gross_points), gross_inr=_s(gross_inr),
                    gross_r=_s(gross_points / gross_risk),
                    charges_inr=_s(charges) if charges is not None else None,
                    net_inr=_s(net) if net is not None else None,
                    net_r=_s(net / net_risk) if net is not None and net_risk is not None and net_risk > 0 else None)
                busy_until = qt
                blocked_for_day = False
                break
            else:
                if last_ts + QUOTE_GAP_MS < deadline:
                    row.update(reason='QUOTE_GAP', boundary_ms=last_ts + QUOTE_GAP_MS)
                else:
                    row.update(reason='HARD_CUTOFF_QUOTE_MISSING' if preclose_first else
                               'DEADLINE_QUOTE_MISSING', boundary_ms=cutoff if preclose_first else deadline)
            # With no valid quote in the deadline window, keep the censored
            # position open for one-position accounting throughout the day.
        return results
