"""Causal AMT/absorption V1 paper plans. Parameters are hypotheses for manual replay."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, time as clock_time
from zoneinfo import ZoneInfo
from math import isfinite, ceil
from typing import Any, Mapping
import json
import os
from pathlib import Path

from .manual_options_planner import (DEFAULT_POLICY, SCENARIO_MODEL_VERSION,
                                     quote_anchored_scenario)

IST = ZoneInfo('Asia/Kolkata')


def number(value):
    try:
        n = float(value)
        return n if isfinite(n) else None
    except (ValueError, TypeError, OverflowError):
        return None


@dataclass(frozen=True)
class StrategyConfig:
    tick_size: float = .05
    boundary_proximity_points: float = 8.0
    minimum_response_points: float = 2.0
    maximum_event_age_ms: int = 240_000
    maximum_confirmation_bars: int = 3
    stop_buffer_points: float = 1.0
    maximum_rupee_risk: float = 10_000.0
    maximum_capital: float = 50_000.0


def classify_regime(amt: Mapping[str, Any], *, allow_replay_approximate: bool = False,
                    allow_live_paper_research: bool = False) -> dict[str, Any]:
    """Only completed bars and as-of AMT references may establish a regime."""
    bars = amt.get('recent_completed_bars') or []
    vah, val, poc = (number(amt.get(k)) for k in ('vah', 'val', 'vpoc'))
    approximate = (amt.get('price_coverage_ok') is True and (
        allow_replay_approximate and amt.get('profile_evaluation_mode') == 'REPLAY_ONLY'
        and amt.get('profile_quality') == 'REPLAY_APPROXIMATE_PARTIAL' or
        allow_live_paper_research and amt.get('profile_evaluation_mode') == 'LIVE_PAPER_RESEARCH'
        and amt.get('profile_quality') == 'LIVE_PAPER_APPROXIMATE_PARTIAL'))
    if ((not approximate and (amt.get('session_coverage') != 'OPEN_ANCHORED' or
         amt.get('volume_status') == 'UNKNOWN')) or len(bars) < 3 or
        None in (vah, val, poc)):
        return {'regime': 'UNKNOWN', 'evidence': ['INSUFFICIENT_CAUSAL_AMT']}
    recent = bars[-3:]
    highs = [number(x.get('high')) for x in recent]
    lows = [number(x.get('low')) for x in recent]
    closes = [number(x.get('close')) for x in recent]
    if any(x is None for x in highs+lows+closes):
        return {'regime': 'UNKNOWN', 'evidence': ['INCOMPLETE_COMPLETED_BARS']}
    up = highs[0] < highs[1] < highs[2] and lows[0] < lows[1] < lows[2]
    down = highs[0] > highs[1] > highs[2] and lows[0] > lows[1] > lows[2]
    prev_poc = number(amt.get('previous_vpoc'))
    migration = amt.get('value_migration')
    ib_high, ib_low = number(amt.get('ib_high')), number(amt.get('ib_low'))
    above = closes[-1] > vah or ib_high is not None and closes[-1] > ib_high
    below = closes[-1] < val or ib_low is not None and closes[-1] < ib_low
    if up and above and (migration == 'UP' or prev_poc is None and poc >= number(recent[0].get('developing_vpoc') or poc)):
        regime = 'BULLISH_TREND'
    elif down and below and (migration == 'DOWN' or prev_poc is None and poc <= number(recent[0].get('developing_vpoc') or poc)):
        regime = 'BEARISH_TREND'
    elif val <= closes[-1] <= vah and not up and not down and max(closes)-min(closes) <= vah-val:
        regime = 'BALANCED'
    else:
        regime = 'TRANSITION'
    return {'regime': regime, 'evidence': [f'COMPLETED_BAR_STRUCTURE_{"UP" if up else "DOWN" if down else "MIXED"}',
                                            f'VALUE_MIGRATION_{migration}', f'LAST_CLOSE_{closes[-1]}',
                                            f'IB_{ib_low}_{ib_high}']}


def _premium_estimates(out: dict[str, Any], plan: Mapping[str, Any], market: Mapping[str, Any],
                       option: Mapping[str, Any], ts: int, policy: Mapping[str, Any]) -> None:
    """Attach immutable, as-of model hypotheses to an already quote-valid option."""
    future = market.get('futures') or {}
    iv = number(option.get('iv'))
    if iv is None or iv <= 0:
        out.update(premium_estimate_status='OPTION_PLAN_READY_ESTIMATES_UNAVAILABLE',
                   premium_estimate_reasons=['IV_MISSING_OR_INVALID'])
        return
    if (number(future.get('price')) is None or number(future.get('price')) <= 0 or
            not isinstance(future.get('ts_ms'), int) or
            not 0 <= ts-future['ts_ms'] <= policy['max_underlying_age_ms']):
        out.update(premium_estimate_status='OPTION_PLAN_READY_ESTIMATES_UNAVAILABLE',
                   premium_estimate_reasons=['FUTURES_PRICE_MISSING_OR_STALE_FOR_MODEL'])
        return
    spot = market.get('spot') or {}
    generation = option.get('source_generation')
    option_ref = option.get('source_ref') or {}
    if (not isinstance(generation, int) or not isinstance(future.get('source_generation'), int) or
            spot.get('source_generation') != future['source_generation'] or not spot.get('source_ref') or
            future.get('ipc_epoch') is not None and (
                spot.get('ipc_epoch') != future['ipc_epoch'] or
                option_ref.get('epoch') != future['ipc_epoch'])):
        out.update(premium_estimate_status='OPTION_PLAN_READY_ESTIMATES_UNAVAILABLE',
                   premium_estimate_reasons=['SCENARIO_SOURCE_LINEAGE_UNVERIFIED'])
        return
    expiry = datetime.fromisoformat(option['expiry']).date()
    now = datetime.fromtimestamp(ts / 1000, IST)
    deadline = datetime.combine(now.date(), clock_time(15, 15), IST)
    option_end = datetime.combine(expiry, clock_time(15, 30), IST)
    remaining = min((deadline-now).total_seconds(), (option_end-now).total_seconds()) / 60
    if remaining <= 0:
        out.update(premium_estimate_status='OPTION_PLAN_READY_ESTIMATES_UNAVAILABLE',
                   premium_estimate_reasons=['NO_VALID_HOLDING_HORIZON'])
        return
    model_option = dict(option, iv=iv)
    levels = {'sl':plan['stop_loss'], 'tp1':plan['target_1']}
    if plan.get('target_2') is not None:
        levels['tp2'] = plan['target_2']
    horizons = {'immediate':0, '5m':5, '15m':15, '30m':30,
                'primary':min(15, remaining)}
    scenarios = {}
    quote_age_minutes = (ts-option['quote_ts_ms']) / 60_000
    for name, hold in horizons.items():
        if hold > remaining and name != 'primary':
            scenarios[name] = {'status':'HORIZON_UNAVAILABLE', 'reason':'PAST_PAPER_DEADLINE_OR_EXPIRY'}
            continue
        try:
            priced = {level_name:quote_anchored_scenario(
                model_option, market['spot']['price'], future['price'], level, hold+quote_age_minutes,
                policy) for level_name, level in levels.items()}
        except (ValueError, TypeError, KeyError, OverflowError):
            out.update(premium_estimate_status='OPTION_PLAN_READY_ESTIMATES_UNAVAILABLE',
                       premium_estimate_reasons=['SCENARIO_INPUT_INVALID_OR_EXPIRED'])
            return
        for item in priced.values():
            item['assumed_hold_minutes'] = round(hold, 4)
        scenarios[name] = {'status':'AVAILABLE', 'hold_minutes':round(hold, 4),
                           'from_quote_age_minutes':round(quote_age_minutes, 4), 'levels':priced}
    primary = scenarios['primary']['levels']
    entry, quantity = out['planned_entry_premium'], out['quantity']
    stop_low = primary['sl']['stressed_low']
    stop_loss_per_unit = max(0, entry-stop_low)
    stop_loss = round(stop_loss_per_unit*quantity, 2)
    tp1_reward = round((primary['tp1']['stressed_low']-entry)*quantity, 2)
    tp2_reward = round((primary['tp2']['stressed_low']-entry)*quantity, 2) if 'tp2' in primary else None
    cost = number(policy.get('cost_per_lot_roundtrip'))
    warnings = []
    if tp1_reward < 0: warnings.append('MODELED_TP1_NOT_PROFITABLE')
    if stop_loss == 0: warnings.append('MODELED_STOP_PATH_LOSS_ZERO')
    out.update(premium_estimate_status='OPTION_PLAN_READY_WITH_ESTIMATES',
               premium_estimate_reasons=[], pricing_model_version=SCENARIO_MODEL_VERSION,
               pricing_calculated_at_ms=ts, premium_scenarios=scenarios,
               primary_horizon_minutes=round(horizons['primary'], 4),
               primary_horizon_clipped=horizons['primary'] < 15,
               tp2_status='AVAILABLE' if 'tp2' in primary else 'TP2_NOT_DEFINED',
               base_stop_loss_per_unit=round(entry-primary['sl']['base_premium'], 4),
               modeled_stop_loss_per_unit=round(stop_loss_per_unit, 4),
               modeled_stop_loss_pct_of_entry=round(stop_loss_per_unit/entry*100, 4),
               modeled_stop_path_gross_loss_rupees=stop_loss,
               modeled_tp1_base_reward_per_unit=round(primary['tp1']['base_premium']-entry, 4),
               modeled_tp1_conservative_reward_per_unit=round(primary['tp1']['stressed_low']-entry, 4),
               modeled_tp1_gross_reward_rupees=tp1_reward,
               modeled_tp2_conservative_reward_per_unit=round(primary['tp2']['stressed_low']-entry, 4) if 'tp2' in primary else None,
               modeled_tp2_gross_reward_rupees=tp2_reward,
               modeled_tp1_gross_rr=round(tp1_reward/stop_loss, 4) if stop_loss > 0 else None,
               modeled_tp2_gross_rr=round(tp2_reward/stop_loss, 4) if stop_loss > 0 and tp2_reward is not None else None,
               modeled_tp1_premium_gain_pct=round((primary['tp1']['base_premium']-entry)/entry*100, 4),
               modeled_tp2_premium_gain_pct=round((primary['tp2']['base_premium']-entry)/entry*100, 4) if 'tp2' in primary else None,
               full_premium_exposure_rupees=out['capital_required'],
               conservative_full_premium_risk_rupees=round(out['capital_required']+(cost or 0), 2),
               cost_policy_status='REVIEWED' if cost is not None else 'NET_R_UNAVAILABLE_COST_POLICY_MISSING',
               net_modeled_tp1_rr=round((tp1_reward-cost)/(stop_loss+cost), 4) if cost is not None and stop_loss+cost > 0 else None,
               pricing_inputs={'spot':market['spot'], 'futures':future,
                               'option_quote':{key:option.get(key) for key in
                                   ('bid','ask','quote_ts_ms','quote_source','quote_time_kind',
                                    'source_generation','source_ref','chain_ts_ms','metadata_ref',
                                    'security_id','expiry','strike','tick_size','iv','delta','gamma','theta','vega')},
                               'original_futures_levels':levels,
                               'current_basis_points':round(market['spot']['price']-future['price'], 4),
                               'iv_decimal':iv/100 if iv > 1 else iv,
                               'iv_stress_abs':policy['iv_stress_abs'],
                               'basis_stress_points':policy['basis_stress_points'],
                               'risk_free_rate':policy['risk_free_rate'],
                               'entry_slippage_ticks':policy['entry_slippage_ticks'],
                               'exit_slippage_ticks':policy['exit_slippage_ticks'],
                               'cost_policy_ref':policy.get('options_cost_policy_ref'),
                               'cost_policy_sha256':policy.get('options_cost_policy_sha256')},
               model_warnings=warnings)


def option_plan(plan: Mapping[str, Any], market: Mapping[str, Any] | None, ts: int,
                config: StrategyConfig = StrategyConfig(),
                pricing_policy: Mapping[str, Any] | None = None,
                futures_expiry: str | None = None) -> dict[str, Any]:
    """Quote-gated one-lot paper intent; no fill or premium P&L inference."""
    side = 'CE' if plan['direction'] == 'LONG' else 'PE'
    out = {'futures_plan_id': plan['plan_id'], 'status': 'NOT_EXECUTABLE',
           'premium_estimate_status':'OPTION_CONVERSION_BLOCKED', 'option_type': side,
           'paper_only': True, 'reasons': [], 'execution_status': 'NOT_ENTERED', 'realized_pnl': None,
           'risk_limit_kind': 'CONSERVATIVE_FULL_PREMIUM_EXPOSURE_LIMIT'}
    if not market or not market.get('options'):
        out['reasons'] = ['OPTION_CHAIN_UNAVAILABLE_AT_SIGNAL_TIME']; return out
    spot = number((market.get('spot') or {}).get('price'))
    spot_ts = (market.get('spot') or {}).get('ts_ms')
    if spot is None or spot <= 0 or not isinstance(spot_ts, int) or not 0 <= ts-spot_ts <= DEFAULT_POLICY['max_underlying_age_ms']:
        out['reasons'] = ['SPOT_MISSING_OR_STALE']; return out
    day = datetime.fromtimestamp(ts/1000, IST).date().isoformat()
    rows = []
    for r in market['options']:
        if r.get('type') != side or r.get('underlying') != 'NIFTY': continue
        try: expiry_date = datetime.fromisoformat(str(r.get('expiry'))).date()
        except ValueError: continue
        if r.get('expiry') != expiry_date.isoformat(): continue
        if expiry_date >= datetime.fromtimestamp(ts/1000, IST).date(): rows.append(r)
    if not rows:
        out['reasons'] = ['DATED_CALL_OR_PUT_UNAVAILABLE']; return out
    expiry = min(r['expiry'] for r in rows)
    if futures_expiry is not None and expiry > futures_expiry:
        out['reasons'] = ['OPTION_EXPIRY_AFTER_FUTURES_EXPIRY']; return out
    rows = [r for r in rows if r['expiry'] == expiry]
    valid = []
    rejected = set()
    for r in rows:
        reasons = []
        strike, lot, tick = (number(r.get(k)) for k in ('strike', 'lot_size', 'tick_size'))
        bid, ask = number(r.get('bid')), number(r.get('ask'))
        qts = r.get('quote_ts_ms')
        if not str(r.get('security_id') or '').isdigit() or not r.get('metadata_ref') or str(r.get('segment')) != '2' or not r.get('symbol'):
            reasons.append('CONTRACT_METADATA_UNVERIFIED')
        if strike is None or strike <= 0 or lot is None or lot < 1 or int(lot) != lot or tick is None or tick <= 0:
            reasons.append('LOT_STRIKE_OR_TICK_INVALID')
        if bid is None or ask is None or bid <= 0 or ask <= bid:
            reasons.append('BID_ASK_UNAVAILABLE_OR_INVALID')
        elif (ask-bid)/ask > DEFAULT_POLICY['max_spread_pct']:
            reasons.append('SPREAD_TOO_WIDE')
        if bid is not None and ask is not None and tick is not None and tick > 0 and (
                abs(bid/tick-round(bid/tick)) > 1e-5 or
                abs(ask/tick-round(ask/tick)) > 1e-5):
            reasons.append('OPTION_QUOTE_OFF_DATED_TICK')
        if not isinstance(qts, int) or not 0 <= ts-qts <= DEFAULT_POLICY['max_option_quote_age_ms']:
            reasons.append('QUOTE_STALE_OR_UNTIMED')
        source_ref = r.get('source_ref')
        if (r.get('quote_source') != 'DHAN_FULL_PACKET_RECEIVE' or
            r.get('quote_time_kind') != 'COLLECTOR_PACKET_RECEIVE' or
            not isinstance(r.get('source_generation'), int) or
            not isinstance(source_ref, dict) or not source_ref.get('epoch') or
            not isinstance(source_ref.get('sequence'), int)):
            reasons.append('QUOTE_LINEAGE_UNVERIFIED')
        cts = r.get('chain_ts_ms')
        if not isinstance(cts, int) or not 0 <= ts-cts <= DEFAULT_POLICY['max_chain_model_age_ms']:
            reasons.append('CHAIN_MODEL_STALE_OR_UNTIMED')
        if int(r.get('bid_qty') or 0) < 1 or int(r.get('ask_qty') or 0) < 1:
            reasons.append('TOP_QUANTITY_UNAVAILABLE')
        if strike is not None and (strike > spot if side == 'CE' else strike < spot):
            reasons.append('OUT_OF_MONEY')
        if reasons:
            rejected.update(reasons); continue
        premium = round(ceil((ask+DEFAULT_POLICY['entry_slippage_ticks']*tick)/tick-1e-9)*tick, 4)
        capital = round(premium*lot, 2)
        if capital > min(config.maximum_rupee_risk, config.maximum_capital):
            rejected.add('FULL_PREMIUM_RISK_EXCEEDS_BUDGET'); continue
        valid.append((abs(strike-spot), (ask-bid)/ask, r, premium, capital))
    if not valid:
        out['reasons'] = sorted(rejected) or ['NO_SUITABLE_CONTRACT']; return out
    _, _, r, premium, capital = min(valid, key=lambda x:(x[0],x[1],str(x[2]['security_id'])))
    out.update(status='PAPER_PLAN_READY', contract=r['symbol'], security_id=str(r['security_id']),
               expiry=r['expiry'], strike=r['strike'], lot_size=int(r['lot_size']), quantity=int(r['lot_size']),
               observed_bid=r['bid'], observed_ask=r['ask'], quote_ts_ms=r['quote_ts_ms'],
               quote_age_ms=ts-r['quote_ts_ms'], spread_pct=round((r['ask']-r['bid'])/r['ask'],4),
               option_tick_size=r['tick_size'], quote_source=r['quote_source'],
               quote_time_kind=r['quote_time_kind'], option_source_generation=r['source_generation'],
               option_source_ref=r['source_ref'], chain_model_ts_ms=r['chain_ts_ms'],
               option_metadata_ref=r['metadata_ref'],
               spot_observation=market.get('spot'), futures_observation=market.get('futures'),
               planned_entry_premium=premium, capital_required=capital, maximum_planned_rupee_risk=capital,
               tp2_status='TP2_NOT_DEFINED' if plan.get('target_2') is None else 'ESTIMATES_UNAVAILABLE',
               delta=r.get('delta'), gamma=r.get('gamma'), theta=r.get('theta'),
               vega=r.get('vega'), iv=r.get('iv'),
               exit_conditions={'futures_stop':plan['stop_loss'], 'futures_target_1':plan['target_1'],
                                'futures_target_2':plan.get('target_2'), 'deadline_ist':'15:15'},
               execution_assumptions={'entry_slippage_ticks':DEFAULT_POLICY['entry_slippage_ticks'],
                                      'exit_slippage_ticks':DEFAULT_POLICY['exit_slippage_ticks'],
                                      'quote_age_limit_ms':DEFAULT_POLICY['max_option_quote_age_ms'],
                                      'unknown_exit_if_quote_missing':True}, reasons=[])
    policy = {**DEFAULT_POLICY, **(pricing_policy or {}),
              'entry_slippage_ticks':DEFAULT_POLICY['entry_slippage_ticks']}
    out['execution_assumptions']['exit_slippage_ticks'] = policy['exit_slippage_ticks']
    reviewed_cost = number(policy.get('cost_per_lot_roundtrip'))
    out['cost_policy_status'] = ('REVIEWED' if reviewed_cost is not None else
                                 'NET_R_UNAVAILABLE_COST_POLICY_MISSING')
    out['conservative_full_premium_risk_rupees'] = round(capital+(reviewed_cost or 0), 2)
    _premium_estimates(out, plan, market, r, ts, policy)
    return out


class StrategyEngineV1:
    def __init__(self, config: StrategyConfig | None = None, *, research_only: bool = False,
                 research_mode: str = 'REPLAY_RESEARCH_ONLY'):
        self.config = config or StrategyConfig()
        self.research_only = bool(research_only)
        if research_mode not in ('REPLAY_RESEARCH_ONLY', 'LIVE_PAPER_RESEARCH') or (not research_only and research_mode != 'REPLAY_RESEARCH_ONLY'):
            raise ValueError('unsupported research mode')
        self.research_mode = research_mode
        self.day = None
        self.last_ts = 0
        self.pending = None
        self.plans = []
        self.seen_bars = set()
        self.completed_events = set()
        self.completed_bars = []
        self.acceptance_validation_bars = [] if research_mode == 'LIVE_PAPER_RESEARCH' else None
        self.accepted = {}
        self.stats = {'absorption_candidates': 0, 'confirmed_responses': 0,
                      'no_plan_reasons': {}, 'plans_by_setup': {}}

    def restore(self, day, plans):
        """Restore frozen original levels; never recompute from later context."""
        self.day = day
        self.plans = [dict(p) for p in plans if p.get('session_date') == day]
        self.completed_events = {p.get('absorption_evidence',{}).get('event_id') for p in self.plans}

    def _reject(self, result, reason):
        result['reason'] = reason
        counts = self.stats['no_plan_reasons']
        counts[reason] = counts.get(reason, 0) + 1
        return result

    def _remember_bar(self, bar, amt, ts):
        end = bar.get('end_ts_ms')
        if (not isinstance(end, int) or end > ts or not bar.get('closed') or
            end in self.seen_bars or number(bar.get('close')) is None):
            return False
        self.seen_bars.add(end)
        observed_bar=dict(bar)
        observed_bar['_profile_snapshot']={k:number(amt.get(k)) for k in
            ('val','vah','vpoc','previous_val','previous_vah','previous_vpoc')}
        self.completed_bars.append(observed_bar)
        self.completed_bars = self.completed_bars[-16:]
        if self.acceptance_validation_bars is not None:
            self.acceptance_validation_bars.append(observed_bar)
        if len(self.completed_bars) >= 2:
            a, b = self.completed_bars[-2:]
            for sign, names in ((1, ('vah', 'previous_vah', 'ib_high')),
                                (-1, ('val', 'previous_val', 'ib_low'))):
                for name in names:
                    if name.startswith('previous_') and amt.get('previous_session_usable') is not True:
                        continue
                    level = number(amt.get(name))
                    if level is not None and all(sign*(number(x['close'])-level) > 0 for x in (a,b)):
                        self.accepted[(sign,name)] = {'level':level, 'at':end}
        return True

    @staticmethod
    def _profile(amt, name):
        prior = name.startswith('previous_')
        if prior and amt.get('previous_session_usable') is not True:
            return None
        lo = number(amt.get('previous_val' if prior else 'val'))
        hi = number(amt.get('previous_vah' if prior else 'vah'))
        poc = number(amt.get('previous_vpoc' if prior else 'vpoc'))
        return {'val':lo,'vah':hi,'poc':poc,'source':'PREVIOUS' if prior else 'DEVELOPING'} if None not in (lo,hi,poc) else None

    def _candidates(self, amt, state, price, sign, regime, event_ts):
        """Choose only levels eligible for a particular directional setup."""
        c = self.config
        options = []
        # A previously accepted upper/lower boundary can be defended on retest.
        for name in (('vah','previous_vah','ib_high') if sign == 1 else
                     ('val','previous_val','ib_low')):
            accepted = self.accepted.get((sign,name))
            if accepted and accepted['at'] < event_ts and abs(price-accepted['level']) <= c.boundary_proximity_points:
                options.append((0, abs(price-accepted['level']), {'name':name,'level':accepted['level'],
                    'intent':'BREAKOUT_ACCEPTANCE_RETEST','accepted_at':accepted['at']}))
        zone = state.get('nearest_bid_zone' if sign==1 else 'nearest_ask_zone') or {}
        zp = number(zone.get('price'))
        zone_fresh=(state.get('data_quality') or {}).get('source_status',{}).get('liquidity')=='FRESH'
        if zone_fresh and zone.get('state') in ('STRONG','DEVELOPING') and zp is not None:
            anchors = [v for (s,_),v in self.accepted.items() if s==sign and v['at'] < event_ts]
            if anchors and any(sign*(zp-a['level']) >= -c.boundary_proximity_points for a in anchors) and abs(price-zp) <= c.boundary_proximity_points:
                options.append((0, abs(price-zp), {'name':'LIQUIDITY_ZONE','level':zp,
                    'intent':'BREAKOUT_ACCEPTANCE_RETEST','accepted_at':max(a['at'] for a in anchors),
                    'zone_id':zone.get('zone_id')}))
        # Failed auction requires a completed outside close, never a wick alone.
        for name in (('val','previous_val') if sign==1 else ('vah','previous_vah')):
            if name.startswith('previous_') and amt.get('previous_session_usable') is not True:
                continue
            source='PREVIOUS' if name.startswith('previous_') else 'DEVELOPING'
            prefix='previous_' if source=='PREVIOUS' else ''
            for breach in reversed(self.completed_bars[-3:]):
                if breach['end_ts_ms'] > event_ts: continue
                snapshot=breach['_profile_snapshot']
                level=snapshot.get(name)
                profile={'val':snapshot.get(prefix+'val'),'vah':snapshot.get(prefix+'vah'),
                         'poc':snapshot.get(prefix+'vpoc'),'source':source}
                if None in (level,*profile.values()) or abs(price-level)>c.boundary_proximity_points:
                    continue
                if sign*(number(breach['close'])-level)>=0: continue
                before=[b for b in self.completed_bars if b['end_ts_ms']<breach['end_ts_ms']]
                if (before and before[-1]['_profile_snapshot'].get(name)==level and
                    sign*(number(before[-1]['close'])-level)<0):
                    continue
                after=[b for b in self.completed_bars if breach['end_ts_ms']<b['end_ts_ms']<=event_ts]
                if any(sign*(number(b['close'])-level)<0 for b in after):
                    continue  # a second outside close is sustained acceptance
                options.append((1,abs(price-level),{'name':name,'level':level,
                    'intent':'FAILED_AUCTION','profile':profile,'breach_bar':dict(breach)}))
                break
            current_profile=self._profile(amt,name)
            level=number(amt.get(name))
            if (current_profile and level is not None and sign*(price-level)<0 and
                abs(price-level)<=c.boundary_proximity_points and
                not (len(self.completed_bars)>=2 and all(sign*(number(b['close'])-level)<0 for b in self.completed_bars[-2:])) and
                not any(x[2]['intent']=='FAILED_AUCTION' and x[2]['name']==name for x in options)):
                options.append((1,abs(price-level),{'name':name,'level':level,
                    'intent':'FAILED_AUCTION','profile':current_profile,'breach_bar':None}))
        if regime == 'BALANCED':
            for name in (('val','previous_val') if sign==1 else ('vah','previous_vah')):
                if name.startswith('previous_') and amt.get('previous_session_usable') is not True: continue
                level = number(amt.get(name))
                if level is not None and abs(price-level) <= c.boundary_proximity_points:
                    options.append((2,abs(price-level),{'name':name,'level':level,
                        'intent':'VALUE_EDGE_REJECTION','profile':self._profile(amt,name)}))
        if regime == ('BULLISH_TREND' if sign==1 else 'BEARISH_TREND'):
            for name, level in [('vpoc',number(amt.get('vpoc'))),
                                ('LIQUIDITY_ZONE',zp if zone_fresh else None)]:
                if level is not None and abs(price-level) <= c.boundary_proximity_points and sign*(price-level) >= -c.boundary_proximity_points:
                    options.append((3,abs(price-level),{'name':name,'level':level,
                        'intent':'TREND_PULLBACK_ABSORPTION'}))
        return min(options,key=lambda x:(x[0],x[1]))[2] if options else None

    def on_market_state(self, state: Mapping[str, Any], market=None, *, persist=None):
        ts = int(state['timestamp_ms'])
        day = datetime.fromtimestamp(ts/1000, IST).date().isoformat()
        if ts < self.last_ts:
            return {'timestamp_ms':ts, 'session_date':self.day, 'regime':'UNKNOWN',
                    'absorption_status':'INSUFFICIENT_EVIDENCE','plans':list(self.plans),
                    'reason':'OUT_OF_ORDER'}
        if day != self.day:
            self.day, self.pending, self.plans, self.seen_bars = day, None, [], set()
            self.completed_events.clear()
            self.completed_bars.clear()
            if self.acceptance_validation_bars is not None:
                self.acceptance_validation_bars.clear()
            self.accepted.clear()
        self.last_ts = ts
        amt, execution = state.get('amt_5m') or {}, state.get('execution_1m') or {}
        if isinstance(amt.get('timestamp_ms'),int) and amt['timestamp_ms'] > ts:
            amt = {}
        regime = classify_regime(amt, allow_replay_approximate=self.research_only and
                                 self.research_mode == 'REPLAY_RESEARCH_ONLY',
                                 allow_live_paper_research=self.research_mode == 'LIVE_PAPER_RESEARCH')
        result = {'timestamp_ms':ts, 'session_date':day, **regime, 'absorption_status':'INSUFFICIENT_EVIDENCE',
                  'plans':list(self.plans), 'reason':None}
        if self.research_only:
            result['evaluation_mode'] = self.research_mode
            result['profile_quality'] = amt.get('profile_quality', 'UNAVAILABLE')
        if regime['regime'] == 'UNKNOWN':
            result['reason']='AUCTION_UNKNOWN'; return result
        event = state.get('absorption') or {}
        price = number(state.get('futures'))
        if price is None:
            result['reason']='FUTURES_PRICE_MISSING'; return result
        bar = execution.get('last_completed_bar') or {}
        new_bar = self._remember_bar(bar, amt, ts)
        # Event Engine already tests classified aggression against limited progress.
        if (event.get('evidence_status') == 'CANDIDATE' and event.get('direction') in ('BUY','SELL')
            and event.get('event_id') is not None
            and event.get('event_id') not in self.completed_events
            and event.get('event_id') != (self.pending or {}).get('event_id')):
            event_ts = event.get('available_at_ms')
            if not isinstance(event_ts,int) or isinstance(event_ts,bool) or not 0 < event_ts <= ts or ts-event_ts > self.config.maximum_event_age_ms:
                result['reason']='INVALID_OR_STALE_ABSORPTION_TIMESTAMP'
            else:
                sign = 1 if event['direction'] == 'SELL' else -1
                self.completed_events.add(event['event_id'])
                self.stats['absorption_candidates'] += 1
                raw_event = state.get('latest_event') or {}
                if raw_event.get('event_id') != event['event_id']:
                    raw_event = {}
                anchor = number(raw_event.get('event_price'))
                test_price = anchor if anchor is not None else price
                level = self._candidates(amt,state,test_price,sign,regime['regime'],event_ts)
                if level is not None:
                    breach = level.get('breach_bar')
                    extreme = number(breach.get('low' if sign==1 else 'high')) if breach else None
                    observed = [v for v in (price,test_price,extreme,
                        number(raw_event.get('price_1s_ltp')),number(raw_event.get('price_2s_ltp'))) if v is not None]
                    self.pending = {'event_id':event['event_id'], 'event_ts':event_ts,
                        'sign':sign,'level':level,'event':dict(event),'test_price':test_price,
                        'extreme':min(observed) if sign==1 else max(observed),
                        'bar_count':0,'breach_bar_end':breach.get('end_ts_ms') if breach else None,
                        'return_bar_end':None,'return_close':None}
                else:
                    self._reject(result,'NO_ELIGIBLE_AUCTION_LEVEL')
        p = self.pending
        if not p:
            result['reason']=result['reason'] or 'NO_LOCATED_ABSORPTION_CANDIDATE'; return result
        result['absorption_status']='ABSORPTION_CANDIDATE'
        sign = p['sign']; level = p['level']['level']
        p['extreme'] = min(p['extreme'],price) if sign==1 else max(p['extreme'],price)
        if ts-p['event_ts'] > self.config.maximum_event_age_ms:
            self.completed_events.add(p['event_id']); self.pending=None; result['absorption_status']='ABSORPTION_FAILED'; return self._reject(result,'NO_TIMELY_PRICE_RESPONSE')
        if sign*(price-level) < -self.config.boundary_proximity_points:
            self.completed_events.add(p['event_id']); self.pending=None; result['absorption_status']='ABSORPTION_FAILED'; return self._reject(result,'DEFENDED_LEVEL_FAILED')
        end = bar.get('end_ts_ms')
        if not new_bar or not end or end <= p['event_ts']:
            return result
        close, high, low = (number(bar.get(k)) for k in ('close','high','low'))
        p['bar_count'] += 1
        if None in (close,high,low):
            self.completed_events.add(p['event_id']); self.pending=None
            return self._reject(result,'DEFENDED_SWING_EXTREME_UNAVAILABLE')
        p['extreme'] = min(p['extreme'],low) if sign==1 else max(p['extreme'],high)
        if p['bar_count'] > self.config.maximum_confirmation_bars:
            self.completed_events.add(p['event_id']); self.pending=None; result['absorption_status']='ABSORPTION_FAILED'
            return self._reject(result,'CONFIRMATION_BAR_LIMIT_EXCEEDED')
        if p['level']['intent'] == 'FAILED_AUCTION':
            profile = p['level']['profile']
            inside = profile['val'] <= close <= profile['vah']
            outside = sign*(close-level) < 0
            if p['breach_bar_end'] is None:
                if outside:
                    p['breach_bar_end'] = end
                return result
            if p['return_bar_end'] is None:
                if outside:
                    self.completed_events.add(p['event_id']); self.pending=None; result['absorption_status']='ABSORPTION_FAILED'
                    return self._reject(result,'SUSTAINED_OUTSIDE_ACCEPTANCE')
                if inside and end > p['breach_bar_end']:
                    p['return_bar_end'],p['return_close'] = end,close
                return result
            if end <= p['return_bar_end']:
                return result
            if not inside:
                self.completed_events.add(p['event_id']); self.pending=None; result['absorption_status']='ABSORPTION_FAILED'
                return self._reject(result,'RETURN_INSIDE_FAILED')
            response_ref = p['return_close']
        else:
            response_ref = p['test_price']
        if sign*(close-response_ref) < self.config.minimum_response_points:
            return result
        result['absorption_status']='ABSORPTION_CONFIRMED'
        self.stats['confirmed_responses'] += 1
        self.completed_events.add(p['event_id'])
        plan, reason = self._plan(amt, p, regime['regime'], bar, ts, day, state)
        if plan:
            if any(old['plan_id'] == plan['plan_id'] for old in self.plans):
                self.pending=None
                return result
            if self.research_only:
                plan.update(status='RESEARCH_ONLY', evidence_quality='PROFILE_INCOMPLETE',
                            evaluation_mode=self.research_mode)
                plan['options_plan'] = {'status':'NOT_EXECUTABLE', 'reasons':['RESEARCH_ONLY_PROFILE_INCOMPLETE'],
                    'execution_status':'NOT_ENTERED', 'realized_pnl':None, 'paper_only':True}
            else:
                plan['options_plan'] = option_plan(plan, market, ts, self.config)
            if persist is not None and not self.research_only:
                try:
                    if persist(plan) is not True:
                        self.pending=None
                        return self._reject(result,'PLAN_JOURNAL_NOT_COMMITTED')
                except Exception:
                    self.pending=None
                    return self._reject(result,'PLAN_JOURNAL_WRITE_FAILED')
            self.plans.append(plan)
            result['plans']=list(self.plans)
            result['new_plan'] = plan
            by_setup=self.stats['plans_by_setup']
            by_setup[plan['setup_type']]=by_setup.get(plan['setup_type'],0)+1
        else:
            self._reject(result,reason)
        self.pending=None
        return result

    def _plan(self, amt, p, regime, bar, ts, day, state):
        sign = p['sign']; selected=p['level']; level_name=selected['name']; level=selected['level']
        setup=selected['intent']
        entry = number(bar.get('close')); extreme=number(p.get('extreme'))
        if entry is None or extreme is None:
            return None,'DEFENDED_SWING_EXTREME_UNAVAILABLE'
        stop = extreme-self.config.stop_buffer_points if sign == 1 else extreme+self.config.stop_buffer_points
        if sign*(entry-stop) <= self.config.tick_size or sign*(entry-extreme) <= 0:
            return None,'INVALID_STOP_GEOMETRY'
        poc, vah, val = (number(amt.get(k)) for k in ('vpoc','vah','val'))
        prev_high, prev_low = number(amt.get('previous_high')),number(amt.get('previous_low'))
        if setup == 'FAILED_AUCTION':
            if not (p.get('breach_bar_end') and p.get('return_bar_end') and
                    p['breach_bar_end'] < p['return_bar_end'] < bar['end_ts_ms']):
                return None,'FAILED_AUCTION_SEQUENCE_INCOMPLETE'
            targets=[selected['profile']['poc']]
        elif setup == 'VALUE_EDGE_REJECTION':
            if regime != 'BALANCED': return None,'BALANCED_REGIME_LOST'
            profile=selected.get('profile') or {}
            targets=[profile.get('poc'),profile.get('vah' if sign==1 else 'val')]
        elif setup == 'BREAKOUT_ACCEPTANCE_RETEST':
            if not selected.get('accepted_at') or selected['accepted_at'] >= p['event_ts']:
                return None,'BREAKOUT_ACCEPTANCE_NOT_PRIOR_TO_RETEST'
            ib_hi, ib_lo=number(amt.get('ib_high')),number(amt.get('ib_low'))
            extension=(ib_hi+(ib_hi-ib_lo) if sign==1 else ib_lo-(ib_hi-ib_lo)) if ib_hi is not None and ib_lo is not None else None
            targets=[prev_high if sign==1 else prev_low, extension,number(amt.get('session_high' if sign==1 else 'session_low'))]
        elif setup == 'TREND_PULLBACK_ABSORPTION':
            if regime != ('BULLISH_TREND' if sign==1 else 'BEARISH_TREND'):
                return None,'TREND_REGIME_LOST'
            bars=amt.get('recent_completed_bars') or []
            targets=[number(b.get('high' if sign==1 else 'low')) for b in bars[:-1]]
            targets += [prev_high if sign==1 else prev_low]
        else:
            return None,'REGIME_OR_SETUP_CONDITIONS_UNMET'
        targets=sorted(set(t for t in targets if t is not None and sign*(t-entry)>self.config.tick_size),reverse=sign<0)
        if not targets:
            return None,'NO_STRUCTURAL_TARGET_BEYOND_ENTRY'
        risk=round(abs(entry-stop),4)
        plan={'plan_id':f'AMTABS:{day}:{setup}:{p["event_id"]}:{ts}', 'session_date':day,
              'timestamp_ms':ts,'instrument':'NIFTY futures','setup_type':setup,'auction_regime':regime,
              'direction':'LONG' if sign==1 else 'SHORT','entry_trigger':'CLOSED_1M_RESPONSE',
              'entry_reference_price':entry,'stop_loss':round(stop,4),'target_1':targets[0],
              'target_2':targets[1] if len(targets)>1 else None,'initial_risk_points':risk,
              'gross_reward_risk_1':round(abs(targets[0]-entry)/risk,3),
              'gross_reward_risk_2':round(abs(targets[1]-entry)/risk,3) if len(targets)>1 else None,
              'absorption_evidence':p['event'],'auction_references':{'defended':{level_name:level},
                  'accepted_at_ms':selected.get('accepted_at'),
                  'breach_bar_end_ms':p.get('breach_bar_end'),
                  'return_bar_end_ms':p.get('return_bar_end'),
                  'defended_swing_extreme':extreme,
                  'profile_at_retest':selected.get('profile'),
                  'vah':vah,'val':val,'poc':poc,'ib_high':amt.get('ib_high'),'ib_low':amt.get('ib_low')},
              'invalidation':f'Futures crosses {round(stop,4)} or defended {level_name} fails before entry',
              'status':'PAPER_PLAN','data_quality':{'amt_coverage':amt.get('session_coverage'),
                  'event_age_ms':ts-p['event_ts'],'dom_optional':True},
              'explanation':f'{setup}: {p["event"]["direction"]} aggression stalled at {level_name} {level}; completed 1m bar responded.'}
        return plan,None


class StrategyPlanJournal:
    """Small append-only live journal. Replay frames carry their as-of plan history."""
    def __init__(self, root):
        self.root = Path(root)

    def _path(self, day):
        if datetime.fromisoformat(day).date().isoformat() != day:
            raise ValueError('invalid session date')
        return self.root / f'{day}.jsonl'

    def load(self, day):
        path = self._path(day)
        if not path.exists(): return []
        if path.stat().st_size > 5_000_000: raise ValueError('strategy journal exceeds startup limit')
        rows, seen = [], set()
        for line in path.read_text(encoding='utf-8').splitlines():
            try: row = json.loads(line)
            except json.JSONDecodeError: continue
            if (isinstance(row, dict) and row.get('session_date') == day and
                isinstance(row.get('plan_id'), str) and row['plan_id'] not in seen):
                seen.add(row['plan_id']); rows.append(row)
        return rows

    def append(self, plan):
        day = plan['session_date']
        if any(p['plan_id'] == plan['plan_id'] for p in self.load(day)):
            return False
        self.root.mkdir(parents=True, exist_ok=True)
        fd = os.open(str(self._path(day)), os.O_WRONLY|os.O_APPEND|os.O_CREAT, 0o600)
        with os.fdopen(fd, 'a', encoding='utf-8') as fp:
            fp.write(json.dumps(plan, separators=(',', ':'), allow_nan=False)+'\n')
            fp.flush(); os.fsync(fp.fileno())
        return True
