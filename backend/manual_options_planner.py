"""Detached, paper-only translation of an external futures setup to NIFTY options.

No broker calls, native PAPER_SIGNALs, historical fills, or strategy qualification.
All timestamps are receive/publication times in milliseconds since epoch.
"""
from __future__ import annotations

import hashlib
import json
import math
import os
from queue import Queue, Empty, Full
import threading
import time as system_time
import uuid
from datetime import datetime, time, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

IST = ZoneInfo('Asia/Kolkata')
ORIGIN = 'External manual setup — FYERS'
POLICY = 'MANUAL_OPTIONS_V1'


def _number(value, name):
    try:
        result = float(value)
    except (TypeError, ValueError):
        raise ValueError(f'{name} must be a finite positive number') from None
    if not math.isfinite(result) or result <= 0:
        raise ValueError(f'{name} must be a finite positive number')
    return result


def _instant(value, name):
    try:
        result = datetime.fromisoformat(str(value))
        if result.tzinfo is None:
            raise ValueError()
        return result.astimezone(IST)
    except ValueError:
        raise ValueError(f'{name} needs an explicit timezone') from None


def validate_setup(raw, now_ms):
    now = datetime.fromtimestamp(now_ms / 1000, IST)
    contract = raw.get('futures_contract') or {}
    if contract.get('underlying') != 'NIFTY' or str(contract.get('segment')) != '2':
        raise ValueError('Only exact NIFTY futures contract in segment 2 is supported')
    security_id = str(contract.get('security_id') or '')
    if not security_id.isdigit() or not security_id:
        raise ValueError('Exact futures security ID is required')
    try:
        expiry = datetime.fromisoformat(str(contract.get('expiry'))).date()
    except ValueError:
        raise ValueError('Exact futures expiry is required') from None
    if expiry < now.date():
        raise ValueError('Futures contract expired')
    external = raw.get('external_contract') or {}
    if (external.get('underlying') != 'NIFTY' or external.get('instrument') != 'FUTIDX' or
        not isinstance(external.get('symbol'), str) or not external['symbol'].strip() or
        external.get('expiry') != expiry.isoformat()):
        raise ValueError('FYERS futures symbol, NIFTY FUTIDX and identical expiry are required for explicit mapping')
    direction = raw.get('direction')
    if direction not in ('LONG', 'SHORT'):
        raise ValueError('Direction must be LONG or SHORT')
    entry, stop, tp1 = (_number(raw.get(k), k) for k in ('entry', 'sl', 'tp1'))
    tp2 = _number(raw['tp2'], 'tp2') if raw.get('tp2') not in (None, '') else None
    if direction == 'LONG' and not (stop < entry < tp1 and (tp2 is None or tp2 > tp1)):
        raise ValueError('LONG requires SL < entry < TP1 < optional TP2')
    if direction == 'SHORT' and not (tp1 < entry < stop and (tp2 is None or tp2 < tp1)):
        raise ValueError('SHORT requires optional TP2 < TP1 < entry < SL')
    setup_at = _instant(raw.get('setup_at'), 'setup_at')
    valid_until = _instant(raw.get('valid_until'), 'valid_until')
    if not time(9, 15) <= now.time() < time(15, 30):
        raise ValueError('Manual plans are supported only during the NIFTY session')
    if setup_at.date() != now.date() or valid_until.date() != now.date():
        raise ValueError('Only same-day IST setups are supported')
    if not time(9, 15) <= valid_until.time() <= time(15, 30) or valid_until <= now:
        raise ValueError('Valid-until must be ahead and inside supported session')
    if setup_at > now:
        raise ValueError('Setup timestamp cannot be in the future')
    hold = _number(raw.get('max_hold_minutes'), 'max_hold_minutes')
    if hold > 360:
        raise ValueError('Maximum holding time exceeds session')
    for key in ('max_rupee_risk', 'max_premium_allocation', 'max_lots'):
        _number(raw.get(key), key)
    lots = int(raw['max_lots'])
    if lots != float(raw['max_lots']) or lots > 100:
        raise ValueError('max_lots must be a whole number from 1 to 100')
    if raw.get('expiry_policy') not in ('NEAREST', 'EXPLICIT'):
        raise ValueError('Expiry policy must be NEAREST or EXPLICIT')
    if raw.get('expiry_policy') == 'EXPLICIT':
        try: datetime.fromisoformat(str(raw.get('option_expiry'))).date()
        except ValueError: raise ValueError('Explicit option expiry is required') from None
    return {**raw, 'futures_contract': {**contract, 'security_id': security_id},
            'external_contract':dict(external),
            'entry': entry, 'sl': stop, 'tp1': tp1, 'tp2': tp2,
            'max_hold_minutes': hold, 'max_lots': lots,
            'max_rupee_risk': float(raw['max_rupee_risk']),
            'max_premium_allocation': float(raw['max_premium_allocation']),
            'setup_at': setup_at.isoformat(), 'valid_until': valid_until.isoformat()}


def _cdf(x): return (1 + math.erf(x / math.sqrt(2))) / 2


def _bs(spot, strike, years, iv, call, rate):
    if years <= 0 or iv <= 0: return max(0.0, (spot - strike) if call else (strike - spot))
    scale = iv * math.sqrt(years)
    d1 = (math.log(spot / strike) + (rate + iv * iv / 2) * years) / scale
    d2 = d1 - scale
    return spot * _cdf(d1) - strike * math.exp(-rate * years) * _cdf(d2) if call else strike * math.exp(-rate * years) * _cdf(-d2) - spot * _cdf(-d1)


def _rounded_up(value, tick): return math.ceil((value - 1e-9) / tick) * tick
def _rounded_down(value, tick): return max(0, math.floor((value + 1e-9) / tick) * tick)


SCENARIO_MODEL_VERSION = 'QUOTE_ANCHORED_BS_CHANGE_V1'


def quote_anchored_scenario(option, spot, future, level, hold_minutes, policy, *, enforce_expiry=True):
    """Quote-anchored BS change, constant basis with explicit basis/IV stress.

    Bid-side liquidation is modeled, not observed. The stress extrema are
    illustrative scenarios, not a confidence interval or a guaranteed fill.
    """
    expiry = datetime.fromisoformat(option['expiry']).replace(hour=15, minute=30, tzinfo=IST)
    quote_time = datetime.fromtimestamp(option['quote_ts_ms'] / 1000, IST)
    if enforce_expiry and (quote_time >= expiry or hold_minutes < 0 or
                           quote_time + timedelta(minutes=hold_minutes) > expiry):
        raise ValueError('SCENARIO_PAST_OPTION_EXPIRY')
    years = max((expiry - quote_time).total_seconds() / (365 * 86400), 1e-8)
    later = max(years - hold_minutes / (365 * 24 * 60), 1e-8)
    iv = option['iv'] / 100 if option['iv'] > 1 else option['iv']
    if not math.isfinite(iv) or iv <= 0:
        raise ValueError('SCENARIO_IV_UNAVAILABLE')
    call = option['type'] == 'CE'
    base = _bs(spot, option['strike'], years, iv, call, policy['risk_free_rate'])
    def liquidation(basis_shift, iv_shift):
        scenario_spot = max(.01, spot + (level - future) + basis_shift)
        new_iv = max(.001, iv + iv_shift)
        estimate = option['bid'] + _bs(scenario_spot, option['strike'], later, new_iv,
                                        call, policy['risk_free_rate']) - base
        return round(_rounded_down(max(0, estimate - policy['exit_slippage_ticks'] * option['tick_size']),
                                   option['tick_size']), 4)
    unshocked = liquidation(0, 0)
    values = []
    for basis_shift in (-policy['basis_stress_points'], policy['basis_stress_points']):
        for iv_shift in (-policy['iv_stress_abs'], policy['iv_stress_abs']):
            values.append(liquidation(basis_shift, iv_shift))
    return {'base_premium': unshocked, 'stressed_low': min(values),
            'stressed_high': max(values), 'assumed_hold_minutes': round(hold_minutes, 4),
            'basis_assumption': 'CURRENT_SPOT_FUTURES_BASIS_CONSTANT_WITH_STRESS',
            'iv_assumption': 'OBSERVED_IV_WITH_ABSOLUTE_STRESS',
            'model_version': SCENARIO_MODEL_VERSION,
            'low': min(values), 'high': max(values)}


def _scenario(option, spot, future, level, hold_minutes, policy):
    # Preserve the manual planner's original low/high contract and outputs.
    priced = quote_anchored_scenario(option, spot, future, level, hold_minutes, policy,
                                     enforce_expiry=False)
    return {'low': priced['low'], 'high': priced['high']}


DEFAULT_POLICY = {'version': POLICY, 'max_option_quote_age_ms': 3000,
                  'max_underlying_age_ms': 2500, 'max_chain_model_age_ms': 30000,
                  'max_spread_pct': 0.05,
                  'min_abs_delta': .50, 'max_abs_delta': .70,
                  'target_abs_delta': .60,
                  'max_atm_steps': 3, 'min_bid_qty': 1, 'min_ask_qty': 1,
                  'entry_slippage_ticks': 1, 'exit_slippage_ticks': 2,
                  'iv_stress_abs': .03, 'basis_stress_points': 5.0,
                  'risk_free_rate': .06, 'cost_per_lot_roundtrip': None}


def planner_policy_file(path):
    """Bounded local paper hypotheses; no strategy or source mask mutation."""
    if not path: return {}
    raw = Path(path).read_bytes()
    if len(raw) > 4096: raise ValueError('Planner policy too large')
    data = json.loads(raw)
    allowed = set(DEFAULT_POLICY) - {'version', 'cost_per_lot_roundtrip'}
    if data.get('version') != POLICY or set(data) - allowed - {'version'}:
        raise ValueError('Unsupported planner policy')
    overrides = {k:data[k] for k in allowed if k in data}
    for key, value in overrides.items():
        if not isinstance(value, (int,float)) or not math.isfinite(value) or value < 0:
            raise ValueError('Invalid planner policy: '+key)
    if overrides.get('min_abs_delta', DEFAULT_POLICY['min_abs_delta']) > overrides.get('max_abs_delta', DEFAULT_POLICY['max_abs_delta']):
        raise ValueError('Invalid delta range')
    if not overrides.get('min_abs_delta', DEFAULT_POLICY['min_abs_delta']) <= overrides.get('target_abs_delta', DEFAULT_POLICY['target_abs_delta']) <= overrides.get('max_abs_delta', DEFAULT_POLICY['max_abs_delta']):
        raise ValueError('Target delta must be inside range')
    return {**overrides,'planner_policy_sha256':hashlib.sha256(raw).hexdigest()}


def reviewed_options_cost_policy(path):
    """Optional options-only tariff, pinned to exact reviewed JSON bytes."""
    if not path: return {}
    raw = Path(path).read_bytes()
    if len(raw) > 4096: raise ValueError('Options cost policy too large')
    data = json.loads(raw)
    if data.get('version') != 'OPTIONS_COST_V1' or data.get('status') != 'REVIEWED' or not data.get('review_ref'):
        raise ValueError('Options cost policy must be reviewed and versioned')
    amount = _number(data.get('roundtrip_per_lot_inr'), 'roundtrip_per_lot_inr')
    return {'cost_per_lot_roundtrip':amount,
            'options_cost_policy_ref':data['review_ref'],
            'options_cost_policy_sha256':hashlib.sha256(raw).hexdigest()}


def preview(raw, market, now_ms, policy=None):
    setup = validate_setup(raw, now_ms)
    policy = {**DEFAULT_POLICY, **(policy or {})}
    result = {'origin': ORIGIN, 'status': 'BLOCKED_DATA', 'submission_ts_ms': now_ms,
              'setup': setup, 'policy': policy, 'candidates': [], 'selected': None,
              'reasons': [], 'source': market.get('source', 'UNAVAILABLE')}
    contract = market.get('futures_contract') or {}
    if any(str(contract.get(k)) != str(setup['futures_contract'].get(k))
           for k in ('underlying', 'segment', 'security_id', 'expiry')):
        result['reasons'].append('EXACT_FUTURES_CONTRACT_NOT_AUTHENTICATED'); return result
    fut, spot = market.get('futures') or {}, market.get('spot') or {}
    if str(fut.get('security_id') or '') != setup['futures_contract']['security_id']:
        result['reasons'].append('FUTURES_PRICE_CONTRACT_IDENTITY_UNKNOWN_OR_MISMATCHED'); return result
    if (not fut.get('price') or not spot.get('price') or
        not isinstance(fut.get('ts_ms'), int) or not isinstance(spot.get('ts_ms'), int) or
        not 0 <= now_ms - fut['ts_ms'] <= policy['max_underlying_age_ms'] or
        not 0 <= now_ms - spot['ts_ms'] <= policy['max_underlying_age_ms']):
        result['reasons'].append('FUTURES_OR_SPOT_MISSING_OR_STALE'); return result
    future, underlying = _number(fut['price'], 'futures price'), _number(spot['price'], 'spot price')
    result['market_refs'] = {'futures': fut, 'spot': spot, 'chain_snapshot_id': market.get('chain_snapshot_id')}
    if (setup['direction'] == 'LONG' and future >= setup['entry'] or
        setup['direction'] == 'SHORT' and future <= setup['entry']):
        result['status'] = 'MISSED_ENTRY_REVIEW'; result['reasons'].append('ENTRY_ALREADY_PASSED_AT_SUBMISSION'); return result
    if (setup['direction'] == 'LONG' and future <= setup['sl'] or
        setup['direction'] == 'SHORT' and future >= setup['sl']):
        result['status'] = 'INVALIDATED'; result['reasons'].append('STOP_ALREADY_REACHED'); return result
    options = market.get('options') or []
    expiries = sorted({o.get('expiry') for o in options if o.get('expiry') and
                       datetime.fromtimestamp(now_ms/1000, IST).date().isoformat() <= o['expiry'] <= setup['futures_contract']['expiry']})
    expiry = setup.get('option_expiry') if setup['expiry_policy'] == 'EXPLICIT' else (expiries[0] if expiries else None)
    if expiry not in expiries:
        result['reasons'].append('OPTION_EXPIRY_UNAVAILABLE'); return result
    side = 'CE' if setup['direction'] == 'LONG' else 'PE'
    pool = [o for o in options if o.get('expiry') == expiry and o.get('type') == side]
    strikes = sorted({o.get('strike') for o in pool if isinstance(o.get('strike'), (int, float))})
    atm = min(strikes, key=lambda x: (abs(x-underlying), x)) if strikes else None
    step = min((b-a for a,b in zip(strikes,strikes[1:])), default=50)
    eligible = []
    for o in sorted(pool, key=lambda x: (float(x.get('strike') or 0), str(x.get('security_id')))):
        candidate = {k: o.get(k) for k in ('symbol','security_id','segment','underlying','expiry','strike','type','bid','ask','bid_qty','ask_qty','delta','iv','gamma','theta','vega','oi','volume','lot_size','tick_size','quote_ts_ms','quote_source','quote_time_kind','source_generation','source_ref','chain_ts_ms','metadata_ref')}
        candidate['quote_age_ms'] = now_ms-o['quote_ts_ms'] if isinstance(o.get('quote_ts_ms'),int) else None
        reasons = []
        try:
            if (not str(o.get('security_id') or '').isdigit() or not o.get('symbol') or not o.get('metadata_ref')
                or o.get('underlying') != 'NIFTY' or str(o.get('segment')) != '2'):
                reasons.append('CONTRACT_METADATA_UNVERIFIED')
            lot = _number(o.get('lot_size'), 'lot_size'); tick = _number(o.get('tick_size'), 'tick_size')
            if int(lot) != lot or int(lot) < 1: reasons.append('INVALID_LOT_SIZE')
            bid, ask = _number(o.get('bid'), 'bid'), _number(o.get('ask'), 'ask')
            if bid >= ask: reasons.append('CROSSED_OR_LOCKED_QUOTE')
            if abs(bid/tick-round(bid/tick)) > 1e-5 or abs(ask/tick-round(ask/tick)) > 1e-5: reasons.append('OFF_TICK_QUOTE')
            if (ask-bid)/ask > policy['max_spread_pct']: reasons.append('SPREAD_TOO_WIDE')
            if int(o.get('bid_qty') or 0) < policy['min_bid_qty'] or int(o.get('ask_qty') or 0) < policy['min_ask_qty']: reasons.append('INSUFFICIENT_TOP_QUANTITY')
            if not isinstance(o.get('quote_ts_ms'), int) or not 0 <= now_ms-o['quote_ts_ms'] <= policy['max_option_quote_age_ms']: reasons.append('QUOTE_STALE_OR_UNTIMED')
            if o.get('quote_source') not in ('DHAN_FULL_PACKET_RECEIVE', 'SYNTHETIC_DEMO'):
                reasons.append('OPTION_QUOTE_SOURCE_UNVERIFIED')
            if o.get('quote_source') == 'DHAN_FULL_PACKET_RECEIVE' and (
                    o.get('quote_time_kind') != 'COLLECTOR_PACKET_RECEIVE' or
                    not isinstance(o.get('source_generation'), int) or
                    not isinstance(o.get('source_ref'), dict) or
                    not o['source_ref'].get('epoch') or
                    not isinstance(o['source_ref'].get('sequence'), int)):
                reasons.append('OPTION_QUOTE_LINEAGE_UNVERIFIED')
            if not isinstance(o.get('chain_ts_ms'), int) or not 0 <= now_ms-o['chain_ts_ms'] <= policy['max_chain_model_age_ms']:
                reasons.append('CHAIN_MODEL_STALE_OR_UNTIMED')
            delta, iv = _number(abs(float(o.get('delta'))), 'delta'), _number(o.get('iv'), 'iv')
            if not policy['min_abs_delta'] <= delta <= policy['max_abs_delta']: reasons.append('DELTA_OUTSIDE_HYPOTHESIS_RANGE')
            if atm is None or abs(o['strike']-atm) > policy['max_atm_steps']*step: reasons.append('OUTSIDE_ATM_BAND')
            if side == 'CE' and o['strike'] > atm or side == 'PE' and o['strike'] < atm: reasons.append('NOT_ATM_OR_ITM')
        except (ValueError, TypeError, OverflowError):
            reasons.append('REQUIRED_QUOTE_GREEKS_OR_METADATA_MISSING')
        if not reasons:
            entry_premium = _rounded_up(ask + policy['entry_slippage_ticks']*tick, tick)
            scenarios = {name: _scenario(o, underlying, future, level, setup['max_hold_minutes'] if name == 'hold' else min(setup['max_hold_minutes'], 15), policy)
                         for name, level in [('sl',setup['sl']),('tp1',setup['tp1']),('hold',future)] + ([('tp2',setup['tp2'])] if setup['tp2'] else [])}
            cost = policy['cost_per_lot_roundtrip']
            # Full premium-at-risk is the sizing conservative bound. Stop-path loss is displayed separately.
            risk_per_lot = entry_premium*lot + (cost or 0)
            allocation_per_lot = entry_premium*lot
            lots = min(setup['max_lots'], int(setup['max_premium_allocation']//allocation_per_lot), int(setup['max_rupee_risk']//risk_per_lot))
            candidate.update(entry_premium=round(entry_premium,4), scenarios=scenarios,
                             premium_per_lot=round(allocation_per_lot,2),
                             stop_path_loss_per_lot_gross=round(max(0,(entry_premium-scenarios['sl']['low'])*lot),2),
                             full_premium_risk_per_lot=round(risk_per_lot,2),
                             tp1_reward_per_lot_gross=round((scenarios['tp1']['low']-entry_premium)*lot,2),
                             tp2_reward_per_lot_gross=round((scenarios['tp2']['low']-entry_premium)*lot,2) if 'tp2' in scenarios else None,
                             tp1_reward_per_lot_net=round((scenarios['tp1']['low']-entry_premium)*lot-cost,2) if cost is not None else None,
                             net_available=cost is not None, lots=lots,
                             premium_allocation_total=round(allocation_per_lot*lots,2),
                             risk_budget_total=round(risk_per_lot*lots,2),
                             gross_r_tp1=round(((scenarios['tp1']['low']-entry_premium)*lot)/((entry_premium-scenarios['sl']['low'])*lot),3) if entry_premium>scenarios['sl']['low'] else None,
                             net_r_tp1=round((((scenarios['tp1']['low']-entry_premium)*lot-cost)/((entry_premium-scenarios['sl']['low'])*lot+cost)),3) if cost is not None and (entry_premium-scenarios['sl']['low'])*lot+cost>0 else None)
            if lots < 1: reasons.append('RISK_BUDGET_EXCEEDED')
            else: eligible.append(candidate)
        candidate['reasons'] = reasons
        result['candidates'].append(candidate)
    if not eligible:
        if any('RISK_BUDGET_EXCEEDED' in c['reasons'] for c in result['candidates']):
            result['status'] = 'RISK_BUDGET_EXCEEDED'
        elif any(set(c['reasons']) & {'QUOTE_STALE_OR_UNTIMED','OPTION_QUOTE_SOURCE_UNVERIFIED',
                                    'OPTION_QUOTE_LINEAGE_UNVERIFIED',
                                    'CHAIN_MODEL_STALE_OR_UNTIMED',
                                    'REQUIRED_QUOTE_GREEKS_OR_METADATA_MISSING','CONTRACT_METADATA_UNVERIFIED'}
                 for c in result['candidates']):
            result['status'] = 'BLOCKED_DATA'
        else:
            result['status'] = 'NO_SUITABLE_CONTRACT'
        result['reasons'].append(result['status'])
        result['reasons'].extend(sorted({reason for candidate in result['candidates']
                                         for reason in candidate['reasons']}))
        return result
    eligible.sort(key=lambda c: (abs(abs(c['delta'])-policy['target_abs_delta']), (c['ask']-c['bid'])/c['ask'], abs(c['strike']-underlying), c['strike'], str(c['security_id'])))
    result['selected'] = eligible[0]
    result['status'] = 'PREVIEW_READY'
    result['alternatives'] = eligible[1:4]
    result['assumptions'] = ['External manual setup; no native signal or fill', 'Quote-anchored Black-Scholes change; constant spot/futures basis with stress', 'IV and basis stress are illustrative paper hypotheses', 'Full premium plus known costs used as conservative sizing risk', 'TP2 is a planning objective; one lot exits in full at TP1']
    return result


class SaveRefreshRequired(ValueError):
    """Show new terms or a newly blocked state; never silently arm either."""
    def __init__(self, refreshed_preview):
        reasons = ', '.join(refreshed_preview.get('reasons', []))
        super().__init__(f"Save rejected; review refreshed {refreshed_preview['status']} preview: {reasons}")
        self.refreshed_preview = refreshed_preview


def validate_save_time(preview_row, market, now_ms, policy=None):
    """Allow newer equivalent evidence; require consent for changed terms."""
    current = preview(preview_row['setup'], market, now_ms, policy)
    if current['status'] != 'PREVIEW_READY':
        raise SaveRefreshRequired(current)
    if preview_row.get('source') != current.get('source'):
        raise ValueError('Refresh preview before saving: market source changed')
    for stream in ('futures', 'spot'):
        before = (preview_row.get('market_refs') or {}).get(stream) or {}
        after = (current.get('market_refs') or {}).get(stream) or {}
        if after.get('ts_ms', -1) < before.get('ts_ms', -1):
            raise ValueError(f'Refresh preview before saving: {stream} observation order reversed')
        if before.get('source_generation') != after.get('source_generation'):
            raise ValueError(f'Refresh preview before saving: {stream} source generation changed')
    old = preview_row['selected']
    new = current['selected']
    if new.get('quote_ts_ms', -1) < old.get('quote_ts_ms', -1):
        raise ValueError('Refresh preview before saving: option quote observation order reversed')
    if old.get('source_generation') != new.get('source_generation'):
        raise ValueError('Refresh preview before saving: option source generation changed')
    if preview_row.get('policy') != current.get('policy'):
        raise ValueError('Refresh preview before saving: pricing or cost policy changed')
    economic = lambda candidate: {key:value for key,value in candidate.items()
                                   if key not in ('quote_ts_ms','quote_age_ms','chain_ts_ms','source_ref')}
    old_refs = preview_row.get('market_refs') or {}
    new_refs = current.get('market_refs') or {}
    if (economic(old) != economic(new) or
        any((old_refs.get(stream) or {}).get('price') != (new_refs.get(stream) or {}).get('price')
            for stream in ('futures','spot'))):
        raise SaveRefreshRequired(current)
    return {'checked_at_ms': now_ms, 'status': current['status'],
            'market_refs': current['market_refs'], 'selected': current['selected'],
            'source': current['source']}


class ManualPlanStore:
    """Separate immutable originals and append-only event files; never native signal journal."""
    def __init__(self, root):
        self.root = Path(root)
        self.lock = threading.RLock()

    def save(self, preview_row):
        if preview_row['status'] != 'PREVIEW_READY': raise ValueError('Only PREVIEW_READY can be armed')
        with self.lock:
            parent_id = preview_row['setup'].get('parent_plan_id')
            parent = self.get(parent_id) if parent_id else None
            if parent and parent['state'] in ('SAVED_PENDING','ENTRY_TRIGGER_OBSERVED'):
                raise ValueError('Cancel the existing active plan before creating a revision')
            plan_id = uuid.uuid4().hex
            path = self.root / plan_id
            self.root.mkdir(parents=True, exist_ok=True, mode=0o700)
            path.mkdir(mode=0o700, exist_ok=False)
            original = {**preview_row, 'plan_id': plan_id, 'revision': parent['original']['revision']+1 if parent else 1,
                        'revises':parent_id,
                        'status': 'SAVED_PENDING', 'record_type': 'EXTERNAL_MANUAL_OPTIONS_PLAN'}
            data = json.dumps(original, sort_keys=True, allow_nan=False).encode()
            with (path/'original.json').open('xb') as fp:
                fp.write(data); fp.flush(); os.fsync(fp.fileno())
            return original

    def event(self, plan_id, kind, evidence, event_key):
        if not isinstance(plan_id, str) or len(plan_id) != 32 or not all(c in '0123456789abcdef' for c in plan_id): raise ValueError('Invalid plan ID')
        with self.lock:
            path = self.root / plan_id
            if not (path/'original.json').is_file(): raise KeyError(plan_id)
            key = hashlib.sha256(event_key.encode()).hexdigest()[:24]
            record = {'kind': kind, 'evidence': evidence, 'event_key': event_key,
                      'created_at_ns':system_time.time_ns()}
            try:
                with (path/f'{key}.json').open('xb') as fp:
                    fp.write(json.dumps(record, sort_keys=True, allow_nan=False).encode()); fp.flush(); os.fsync(fp.fileno())
            except FileExistsError: return False
            return True

    def get(self, plan_id):
        if not isinstance(plan_id, str) or len(plan_id) != 32 or not all(c in '0123456789abcdef' for c in plan_id): raise ValueError('Invalid plan ID')
        path = self.root / plan_id
        original = json.loads((path/'original.json').read_text(encoding='utf-8'))
        events = [json.loads(p.read_text(encoding='utf-8')) for p in path.glob('*.json') if p.name != 'original.json']
        events.sort(key=lambda e: (e['evidence'].get('ts_ms', 0), e.get('created_at_ns',0), e['event_key']))
        return {'original': original, 'events': events,
                'state': events[-1]['kind'] if events else 'SAVED_PENDING'}

    def list(self):
        if not self.root.exists(): return []
        return [self.get(p.name) for p in sorted(self.root.iterdir()) if p.is_dir() and (p/'original.json').exists()]


class ManualPlanner:
    def __init__(self, root):
        self.store = ManualPlanStore(root)
        self.lock = threading.RLock()
        self.recovery_error = None
        try:
            self.active = {item['original']['plan_id']:item for item in self.store.list()
                           if item['state'] in ('SAVED_PENDING','ENTRY_TRIGGER_OBSERVED')}
        except (OSError, ValueError, KeyError, TypeError) as exc:
            self.active = {}
            self.recovery_error = type(exc).__name__
        self.monitor_queue = Queue(maxsize=2048)
        self.monitor_lost = False
        self.stop_event = threading.Event()
        self.monitor_thread = None

    def start(self):
        if self.monitor_thread is None:
            self.monitor_thread = threading.Thread(target=self._monitor_loop, daemon=True)
            self.monitor_thread.start()

    def stop(self):
        self.stop_event.set()
        if self.monitor_thread: self.monitor_thread.join(timeout=2)

    def enqueue_future(self, security_id, price, ts_ms, continuity=True, source_ref=None):
        try: self.monitor_queue.put_nowait((security_id, price, ts_ms, continuity, source_ref))
        except Full:
            # Never block acquisition. The next dequeued observation marks
            # uncertain continuity, so no barrier is inferred across loss.
            self.monitor_lost = True

    def _monitor_loop(self):
        while not self.stop_event.is_set():
            try: args = self.monitor_queue.get(timeout=.25)
            except Empty:
                try: self.expire_due(int(system_time.time()*1000))
                except Exception: self.recovery_error = 'MONITOR_WRITE_FAILED'
                continue
            try:
                if self.monitor_lost:
                    self.monitor_lost = False
                    args = (*args[:3], False, args[4])
                self.observe_future(*args)
            except Exception:
                self.recovery_error = 'MONITOR_WRITE_FAILED'  # Never interrupt primary acquisition.

    def expire_due(self, now_ms):
        if self.recovery_error: return
        with self.lock: items = list(self.active.values())
        for item in items:
            row = item['original']
            if row.get('demo'): continue
            if item['state'] == 'SAVED_PENDING' and now_ms >= int(_instant(row['setup']['valid_until'],'valid_until').timestamp()*1000):
                self.store.event(row['plan_id'],'EXPIRED',{'ts_ms':now_ms,'reason':'VALID_UNTIL_REACHED_WITHOUT_RECORDED_TRIGGER'},f'EXPIRE:{row["plan_id"]}')
                with self.lock: self.active.pop(row['plan_id'],None)
            elif item['state'] == 'ENTRY_TRIGGER_OBSERVED':
                entry_ms=next((e['evidence']['ts_ms'] for e in item['events'] if e['kind']=='ENTRY_TRIGGER_OBSERVED'),None)
                if entry_ms is not None and now_ms >= entry_ms+row['setup']['max_hold_minutes']*60000:
                    self.store.event(row['plan_id'],'UNKNOWN',{'ts_ms':now_ms,'reason':'TIME_EXIT_QUOTE_MISSING'},f'TIME_UNKNOWN:{row["plan_id"]}')
                    with self.lock: self.active.pop(row['plan_id'],None)

    def save(self, row):
        if self.recovery_error: raise ValueError('Manual-plan recovery is unresolved: '+self.recovery_error)
        original = self.store.save(row)
        with self.lock:
            self.active[original['plan_id']] = {'original':original,'events':[],'state':'SAVED_PENDING'}
        return original

    def cancel(self, plan_id, now_ms):
        item = self.store.get(plan_id)
        if item['state'] not in ('SAVED_PENDING','ENTRY_TRIGGER_OBSERVED'): return item
        self.store.event(plan_id, 'CANCELLED', {'ts_ms': now_ms}, f'CANCEL:{plan_id}')
        with self.lock: self.active.pop(plan_id, None)
        return self.store.get(plan_id)

    def observe_future(self, security_id, price, ts_ms, continuity=True, source_ref=None, demo_only=False):
        """LTP observes barriers; it never represents an option fill or P&L."""
        with self.lock: items = list(self.active.values())
        for item in items:
            row, state = item['original'], item['state']
            if bool(row.get('demo')) != demo_only: continue
            if state not in ('SAVED_PENDING','ENTRY_TRIGGER_OBSERVED'): continue
            if security_id is not None and str(security_id) != row['setup']['futures_contract']['security_id']: continue
            if ts_ms <= row.get('armed_ts_ms', row['submission_ts_ms']): continue
            last_ts = item.get('last_observation_ts_ms', row.get('armed_ts_ms', row['submission_ts_ms']))
            if not continuity or ts_ms < last_ts or ts_ms-last_ts > DEFAULT_POLICY['max_underlying_age_ms']:
                self.store.event(row['plan_id'], 'UNKNOWN', {'ts_ms':ts_ms,'reason':'FEED_GAP_OR_ORDER',
                    'previous_ts_ms':last_ts,'source_ref':source_ref}, f'GAP:{ts_ms}')
                with self.lock: self.active.pop(row['plan_id'], None)
                continue
            item['last_observation_ts_ms'] = ts_ms
            setup = row['setup']; long = setup['direction']=='LONG'
            if ts_ms >= int(_instant(setup['valid_until'],'valid_until').timestamp()*1000) and state=='SAVED_PENDING': kind='EXPIRED'
            elif state=='SAVED_PENDING':
                kind = 'INVALIDATED' if (price <= setup['sl'] if long else price >= setup['sl']) else ('ENTRY_TRIGGER_OBSERVED' if (price >= setup['entry'] if long else price <= setup['entry']) else None)
            else:
                entry_ms = next((e['evidence']['ts_ms'] for e in item['events'] if e['kind']=='ENTRY_TRIGGER_OBSERVED'), None)
                if entry_ms is not None and ts_ms > entry_ms + setup['max_hold_minutes']*60000: kind='TIME_BARRIER_OBSERVED'
                elif price <= setup['sl'] if long else price >= setup['sl']: kind='FUTURES_STOP_OBSERVED'
                elif price >= setup['tp1'] if long else price <= setup['tp1']: kind='FUTURES_TP1_OBSERVED'
                else: kind=None
            if kind:
                evidence={'ts_ms':ts_ms,'futures_price':price,'security_id':str(security_id),
                          'source_ref':source_ref,'note':'Observation only; no option purchase or realized P&L'}
                self.store.event(row['plan_id'],kind,evidence,f'{kind}:{ts_ms}')
                with self.lock:
                    if kind == 'ENTRY_TRIGGER_OBSERVED':
                        item['state'] = kind
                        item['events'].append({'kind':kind,'evidence':evidence})
                    else:
                        self.active.pop(row['plan_id'], None)


def synthetic_demo_market(now_ms):
    """Credential-free fictional fixture, never a source of live qualification."""
    expiry = (datetime.fromtimestamp(now_ms/1000, IST).date()+timedelta(days=7)).isoformat()
    base = {'underlying':'NIFTY','segment':2,'security_id':'61471','expiry':expiry}
    options = []
    for strike, delta, bid, ask, sid in ((24500,.63,148.0,148.5,'900001'),
                                         (24550,.55,119.0,119.5,'900003'),
                                         (24450,.72,182.0,182.5,'900005')):
        options.append(dict(symbol=f'NIFTY-DEMO-{expiry}-{strike}-CE',security_id=sid,segment=2,underlying='NIFTY',
            expiry=expiry,strike=strike,type='CE',lot_size=50,tick_size=.05,
            metadata_ref='SYNTHETIC_FIXTURE_ONLY',bid=bid,ask=ask,bid_qty=100,ask_qty=100,
            delta=delta,gamma=.001,theta=-10,vega=12,iv=14.0,oi=100000,volume=10000,
            quote_ts_ms=now_ms,quote_source='SYNTHETIC_DEMO',chain_ts_ms=now_ms))
    for strike, delta, bid, ask, sid in ((24500,-.57,138.0,138.5,'900002'),
                                         (24550,-.64,170.0,170.5,'900004')):
        options.append(dict(symbol=f'NIFTY-DEMO-{expiry}-{strike}-PE',security_id=sid,segment=2,underlying='NIFTY',
            expiry=expiry,strike=strike,type='PE',lot_size=50,tick_size=.05,
            metadata_ref='SYNTHETIC_FIXTURE_ONLY',bid=bid,ask=ask,bid_qty=100,ask_qty=100,
            delta=delta,gamma=.001,theta=-10,vega=12,iv=14.0,oi=100000,volume=10000,
            quote_ts_ms=now_ms,quote_source='SYNTHETIC_DEMO',chain_ts_ms=now_ms))
    return {'source':'SYNTHETIC_DEMO_NEVER_LIVE','futures_contract':base,
            'futures':{'price':24510.0,'ts_ms':now_ms,'security_id':'61471','source_ref':'DEMO:FUT:1'},
            'spot':{'price':24505.0,'ts_ms':now_ms,'source_ref':'DEMO:SPOT:1'},
            'options':options,'chain_snapshot_id':'DEMO:CHAIN:1'}
