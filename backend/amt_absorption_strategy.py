"""Causal AMT/absorption V1 paper plans. Parameters are hypotheses for manual replay."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from zoneinfo import ZoneInfo
from math import isfinite, ceil
from typing import Any, Mapping
import json
import os
from pathlib import Path

from .manual_options_planner import DEFAULT_POLICY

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
    maximum_event_age_ms: int = 90_000
    maximum_confirmation_bars: int = 2
    stop_buffer_points: float = 1.0
    maximum_rupee_risk: float = 10_000.0
    maximum_capital: float = 50_000.0


def classify_regime(amt: Mapping[str, Any]) -> dict[str, Any]:
    """Only completed bars and as-of AMT references may establish a regime."""
    bars = amt.get('recent_completed_bars') or []
    vah, val, poc = (number(amt.get(k)) for k in ('vah', 'val', 'vpoc'))
    if (amt.get('session_coverage') != 'OPEN_ANCHORED' or
        amt.get('volume_status') == 'UNKNOWN' or len(bars) < 3 or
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


def option_plan(plan: Mapping[str, Any], market: Mapping[str, Any] | None, ts: int,
                config: StrategyConfig = StrategyConfig()) -> dict[str, Any]:
    """Quote-gated one-lot paper intent; no fill or premium P&L inference."""
    side = 'CE' if plan['direction'] == 'LONG' else 'PE'
    out = {'futures_plan_id': plan['plan_id'], 'status': 'NOT_EXECUTABLE', 'option_type': side,
           'paper_only': True, 'reasons': [], 'execution_status': 'NOT_ENTERED', 'realized_pnl': None}
    if not market or not market.get('options'):
        out['reasons'] = ['OPTION_CHAIN_UNAVAILABLE_AT_SIGNAL_TIME']; return out
    spot = number((market.get('spot') or {}).get('price'))
    spot_ts = (market.get('spot') or {}).get('ts_ms')
    if spot is None or not isinstance(spot_ts, int) or not 0 <= ts-spot_ts <= DEFAULT_POLICY['max_underlying_age_ms']:
        out['reasons'] = ['SPOT_MISSING_OR_STALE']; return out
    day = datetime.fromtimestamp(ts/1000, IST).date().isoformat()
    rows = [r for r in market['options'] if r.get('type') == side and r.get('underlying') == 'NIFTY'
            and isinstance(r.get('expiry'), str) and r['expiry'] >= day]
    if not rows:
        out['reasons'] = ['DATED_CALL_OR_PUT_UNAVAILABLE']; return out
    expiry = min(r['expiry'] for r in rows)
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
        if strike is None or lot is None or lot < 1 or int(lot) != lot or tick is None or tick <= 0:
            reasons.append('LOT_STRIKE_OR_TICK_INVALID')
        if bid is None or ask is None or bid <= 0 or ask <= bid:
            reasons.append('BID_ASK_UNAVAILABLE_OR_INVALID')
        elif (ask-bid)/ask > DEFAULT_POLICY['max_spread_pct']:
            reasons.append('SPREAD_TOO_WIDE')
        if not isinstance(qts, int) or not 0 <= ts-qts <= DEFAULT_POLICY['max_option_quote_age_ms']:
            reasons.append('QUOTE_STALE_OR_UNTIMED')
        if r.get('quote_source') != 'DHAN_FULL_PACKET_RECEIVE' or r.get('quote_time_kind') != 'COLLECTOR_PACKET_RECEIVE' or not isinstance(r.get('source_ref'), dict):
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
               planned_entry_premium=premium, capital_required=capital, maximum_planned_rupee_risk=capital,
               delta=r.get('delta'), gamma=r.get('gamma'), theta=r.get('theta'), iv=r.get('iv'),
               exit_conditions={'futures_stop':plan['stop_loss'], 'futures_target_1':plan['target_1'],
                                'futures_target_2':plan['target_2'], 'deadline_ist':'15:15'},
               execution_assumptions={'entry_slippage_ticks':DEFAULT_POLICY['entry_slippage_ticks'],
                                      'exit_slippage_ticks':DEFAULT_POLICY['exit_slippage_ticks'],
                                      'quote_age_limit_ms':DEFAULT_POLICY['max_option_quote_age_ms'],
                                      'unknown_exit_if_quote_missing':True}, reasons=[])
    return out


class StrategyEngineV1:
    def __init__(self, config: StrategyConfig | None = None):
        self.config = config or StrategyConfig()
        self.day = None
        self.last_ts = 0
        self.pending = None
        self.plans = []
        self.seen_bars = set()
        self.completed_events = set()

    def restore(self, day, plans):
        """Restore frozen original levels; never recompute from later context."""
        self.day = day
        self.plans = [dict(p) for p in plans if p.get('session_date') == day]
        self.completed_events = {p.get('absorption_evidence',{}).get('event_id') for p in self.plans}

    def on_market_state(self, state: Mapping[str, Any], market=None):
        ts = int(state['timestamp_ms'])
        day = datetime.fromtimestamp(ts/1000, IST).date().isoformat()
        if ts <= self.last_ts:
            return {'timestamp_ms':ts, 'regime':'UNKNOWN', 'absorption_status':'INSUFFICIENT_EVIDENCE',
                    'plans':[], 'reason':'OUT_OF_ORDER'}
        if day != self.day:
            self.day, self.pending, self.plans, self.seen_bars = day, None, [], set()
            self.completed_events.clear()
        self.last_ts = ts
        amt, execution = state.get('amt_5m') or {}, state.get('execution_1m') or {}
        regime = classify_regime(amt)
        result = {'timestamp_ms':ts, 'session_date':day, **regime, 'absorption_status':'INSUFFICIENT_EVIDENCE',
                  'plans':self.plans, 'reason':None}
        if regime['regime'] == 'UNKNOWN':
            result['reason']='AUCTION_UNKNOWN'; return result
        event = state.get('absorption') or {}
        price = number(state.get('futures'))
        if price is None:
            result['reason']='FUTURES_PRICE_MISSING'; return result
        bar = execution.get('last_completed_bar') or {}
        # Event Engine already tests classified aggression against limited progress.
        if (event.get('evidence_status') == 'CANDIDATE' and event.get('direction') in ('BUY','SELL')
            and event.get('event_id') is not None
            and event.get('event_id') not in self.completed_events
            and event.get('event_id') != (self.pending or {}).get('event_id')):
            sign = 1 if event['direction'] == 'SELL' else -1
            level = self._level(amt, state, price, sign)
            if level and abs(price-level[1]) <= self.config.boundary_proximity_points:
                self.pending = {'event_id':event.get('event_id'), 'event_ts':event.get('available_at_ms'),
                                'sign':sign, 'level':level, 'event':dict(event), 'test_price':price,
                                'test_bar_end':bar.get('end_ts_ms')}
        p = self.pending
        if not p:
            result['reason']='NO_LOCATED_ABSORPTION_CANDIDATE'; return result
        result['absorption_status']='ABSORPTION_CANDIDATE'
        if ts-p['event_ts'] > self.config.maximum_event_age_ms:
            self.completed_events.add(p['event_id']); self.pending=None; result['absorption_status']='ABSORPTION_FAILED'; result['reason']='NO_TIMELY_PRICE_RESPONSE'; return result
        if p['sign']*(price-p['level'][1]) < -self.config.boundary_proximity_points:
            self.completed_events.add(p['event_id']); self.pending=None; result['absorption_status']='ABSORPTION_FAILED'; result['reason']='DEFENDED_LEVEL_FAILED'; return result
        end = bar.get('end_ts_ms')
        if not end or not bar.get('closed') or end in self.seen_bars or end < p['event_ts'] or end > ts:
            return result
        self.seen_bars.add(end)
        close, high, low = (number(bar.get(k)) for k in ('close','high','low'))
        if None in (close,high,low) or p['sign']*(close-p['test_price']) < self.config.minimum_response_points:
            return result
        result['absorption_status']='ABSORPTION_CONFIRMED'
        self.completed_events.add(p['event_id'])
        plan, reason = self._plan(amt, p, regime['regime'], bar, ts, day, state)
        if plan:
            if any(old['plan_id'] == plan['plan_id'] for old in self.plans):
                self.pending=None
                return result
            plan['options_plan'] = option_plan(plan, market, ts, self.config)
            self.plans.append(plan)
            result['new_plan'] = plan
        else:
            result['reason']=reason
        self.pending=None
        return result

    def _level(self, amt, state, price, sign):
        keys = ('val','previous_val','ib_low','vpoc') if sign == 1 else ('vah','previous_vah','ib_high','vpoc')
        levels = [(k,number(amt.get(k))) for k in keys]
        zone = state.get('nearest_bid_zone' if sign == 1 else 'nearest_ask_zone') or {}
        if zone.get('state') in ('STRONG','DEVELOPING'):
            levels.append(('LIQUIDITY_ZONE',number(zone.get('price'))))
        levels = [(k,v) for k,v in levels if v is not None]
        return min(levels,key=lambda x:abs(price-x[1])) if levels else None

    def _plan(self, amt, p, regime, bar, ts, day, state):
        sign = p['sign']; level_name, level = p['level']
        entry = number(bar['close']); low, high = number(bar['low']), number(bar['high'])
        stop = min(low,p['test_price'],level)-self.config.stop_buffer_points if sign == 1 else max(high,p['test_price'],level)+self.config.stop_buffer_points
        if sign*(entry-stop) <= self.config.tick_size:
            return None,'INVALID_STOP_GEOMETRY'
        poc, vah, val = (number(amt.get(k)) for k in ('vpoc','vah','val'))
        prev_high, prev_low = number(amt.get('previous_high')),number(amt.get('previous_low'))
        # Failed auction needs a completed breach and return inside value.
        failed = ((min(low,p['test_price']) < level < entry if sign == 1 else
                   max(high,p['test_price']) > level > entry) and
                  level_name in ('val','vah','previous_val','previous_vah'))
        accepted = (state.get('execution_1m') or {}).get('acceptance') or {}
        acceptance = accepted.get('type') == ('TWO_1M_CLOSES_ABOVE_DEVELOPING_VAH' if sign == 1 else 'TWO_1M_CLOSES_BELOW_DEVELOPING_VAL')
        if failed:
            setup='FAILED_AUCTION'; targets=[poc]
        elif regime == 'BALANCED' and level_name in ('val','vah','previous_val','previous_vah'):
            setup='VALUE_EDGE_REJECTION'; targets=[poc, vah if sign==1 else val]
        elif acceptance and level_name in ('vah','val','ib_high','ib_low','previous_vah','previous_val'):
            setup='BREAKOUT_ACCEPTANCE_RETEST'
            ib_hi, ib_lo=number(amt.get('ib_high')),number(amt.get('ib_low'))
            extension=(ib_hi+(ib_hi-ib_lo) if sign==1 else ib_lo-(ib_hi-ib_lo)) if ib_hi is not None and ib_lo is not None else None
            targets=[prev_high if sign==1 else prev_low, extension,number(amt.get('session_high' if sign==1 else 'session_low'))]
        elif regime == ('BULLISH_TREND' if sign==1 else 'BEARISH_TREND'):
            setup='TREND_PULLBACK_ABSORPTION'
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
