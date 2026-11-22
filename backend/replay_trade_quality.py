"""Opt-in replay research checks for frozen AMT plans; never changes the strategy.

The quote gate uses recorded futures Full BBO as conditional evidence. It does
not certify a source generation, paper fill, option execution, or net return.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from math import isfinite
from typing import Mapping

IST = timezone(timedelta(hours=5, minutes=30))
ENTRY_WINDOW_MS = 2_500
EXIT_SLIPPAGE_TICKS = 2
STRUCTURE_TOLERANCE_POINTS = 5.0  # experimental grouping, not a strategy threshold


def _number(value):
    try:
        value = float(value)
    except (TypeError, ValueError):
        return None
    return value if isfinite(value) else None


def quote_integrity(quote: Mapping | None, contract: Mapping) -> str:
    """Validate one packet's two sides; never join sides from different times."""
    if quote is None:
        return 'QUOTE_EVIDENCE_UNAVAILABLE'
    if (str(quote.get('security_id')) != str(contract.get('security_id')) or
            quote.get('exchange_segment') != contract.get('exchange_segment')):
        return 'CONTRACT_IDENTITY_MISMATCH'
    bid, ask = _number(quote.get('bid')), _number(quote.get('ask'))
    if bid is None or ask is None or bid <= 0 or ask <= 0:
        return 'QUOTE_EVIDENCE_UNAVAILABLE'
    if bid > ask:
        return 'CROSSED_BOOK'
    if bid == ask:
        return 'LOCKED_BOOK'
    tick = _number(contract.get('tick'))
    if tick is None or tick <= 0:
        return 'CONTRACT_TICK_UNAVAILABLE'
    if any(abs(price / tick - round(price / tick)) > 1e-5 for price in (bid, ask)):
        return 'OFF_TICK_BBO'
    return 'VALID_RECORDED_BBO'


def first_entry_quote(plan: Mapping, quotes: list[Mapping], contract: Mapping):
    """First strictly later packet within the reviewed 2.5s entry window.

    Input must already be in original receive/ordinal order. An invalid first
    packet blocks entry instead of skipping forward to a favorable later quote.
    """
    signal = int(plan['timestamp_ms'])
    for quote in quotes:
        ts = quote.get('ts')
        if type(ts) is not int or ts <= signal:
            continue
        if ts - signal > ENTRY_WINDOW_MS:
            break
        return quote, quote_integrity(quote, contract)
    return None, 'QUOTE_EVIDENCE_UNAVAILABLE'


@dataclass(frozen=True)
class EntryScreen:
    max_deterioration_fraction: float | None = None
    max_spread_risk_fraction: float | None = None
    min_reward_remaining_fraction: float | None = None


def evaluate_entry(plan: Mapping, quote: Mapping | None, contract: Mapping,
                   *, screen: EntryScreen = EntryScreen(),
                   pre_entry_prices=(), replay_only: bool = True,
                   paper_research: bool = False) -> dict:
    """Record original and modeled geometry without mutating the frozen plan."""
    result = dict(status='NOT_EVALUATED', reasons=[], candidate_entry=None,
                  quote_status=None, original_entry=plan.get('entry_reference_price'),
                  original_stop=plan.get('stop_loss'), original_tp1=plan.get('target_1'),
                  original_tp2=plan.get('target_2'), original_rr=plan.get('gross_reward_risk_1'),
                  research_only=True, profile_incomplete=True,
                  source_qualified=False,
                  evaluation_mode='LIVE_PAPER_RESEARCH' if paper_research else 'REPLAY_ONLY')
    if not replay_only and not paper_research:
        result['reasons'] = ['REPLAY_ONLY']; return result
    signal = int(plan['timestamp_ms'])
    preclose = datetime.fromtimestamp(signal / 1000, IST).replace(
        hour=15, minute=24, second=57, microsecond=500_000)
    if signal >= int(preclose.timestamp() * 1000):
        result.update(status='REJECTED', reasons=['ENTRY_AFTER_PRECLOSE']); return result
    status = quote_integrity(quote, contract)
    result['quote_status'] = status
    if status != 'VALID_RECORDED_BBO':
        result.update(status='BLOCKED_DATA', reasons=[status]); return result
    ts = quote['ts']
    if type(ts) is not int or not signal < ts <= signal + ENTRY_WINDOW_MS:
        result.update(status='BLOCKED_DATA', reasons=['QUOTE_CHRONOLOGY_INVALID']); return result
    side = 1 if plan['direction'] == 'LONG' else -1
    original = _number(plan['entry_reference_price'])
    stop = _number(plan['stop_loss'])
    tp1 = _number(plan['target_1'])
    tick = _number(contract['tick'])
    if None in (original, stop, tp1, tick):
        result.update(status='BLOCKED_DATA', reasons=['PLAN_OR_TICK_UNAVAILABLE']); return result
    original_risk = side * (original - stop)
    original_reward = side * (tp1 - original)
    if original_risk <= 0 or original_reward <= 0:
        result.update(status='REJECTED', reasons=['INVALID_ENTRY_GEOMETRY']); return result
    entry = (_number(quote['ask']) if side == 1 else _number(quote['bid'])) + side * tick
    spread = _number(quote['ask']) - _number(quote['bid'])
    revised_risk = side * (entry - stop)
    remaining = side * (tp1 - entry)
    deterioration = side * (entry - original)
    net_remaining = remaining - EXIT_SLIPPAGE_TICKS * tick
    result.update(status='PASS', reasons=[], candidate_entry=round(entry, 6),
                  quote_ts=ts, quote_ordinal=quote.get('ordinal'),
                  original_risk=original_risk, original_reward=original_reward,
                  spread=round(spread, 6), revised_risk=round(revised_risk, 6),
                  remaining_reward=round(remaining, 6),
                  modeled_remaining_reward=round(net_remaining, 6),
                  revised_rr=round(remaining / revised_risk, 6) if revised_risk > 0 else None,
                  modeled_revised_rr=round(net_remaining / (revised_risk + EXIT_SLIPPAGE_TICKS*tick), 6)
                  if revised_risk > 0 else None,
                  deterioration_points=round(deterioration, 6),
                  deterioration_risk_fraction=round(deterioration / original_risk, 6),
                  spread_risk_fraction=round(spread / original_risk, 6),
                  spread_reward_fraction=round(spread / original_reward, 6),
                  reward_remaining_fraction=round(remaining / original_reward, 6))
    reasons = []
    for observed in pre_entry_prices:
        price = _number(observed)
        if price is not None and (side * (price - stop) <= 0 or side * (price - tp1) >= 0):
            reasons.append('TARGET_OR_INVALIDATION_ALREADY_REACHED'); break
    if side * (entry - stop) <= 0 or side * (tp1 - entry) <= 0:
        reasons.append('INVALID_ENTRY_GEOMETRY')
    if revised_risk <= 0 or remaining <= 0:
        if 'INVALID_ENTRY_GEOMETRY' not in reasons:
            reasons.append('INVALID_ENTRY_GEOMETRY')
    if remaining > 0 and net_remaining <= 0:
        reasons.append('SLIPPAGE_ELIMINATES_REWARD')
    if (screen.max_deterioration_fraction is not None and
            deterioration / original_risk > screen.max_deterioration_fraction):
        reasons.append('ENTRY_PRICE_DETERIORATED')
    if (screen.max_spread_risk_fraction is not None and
            spread / original_risk > screen.max_spread_risk_fraction):
        reasons.append('SPREAD_TOO_LARGE_RELATIVE_TO_RISK')
    if (screen.min_reward_remaining_fraction is not None and
            remaining / original_reward < screen.min_reward_remaining_fraction):
        reasons.append('INSUFFICIENT_REMAINING_REWARD')
    if reasons:
        result.update(status='REJECTED', reasons=list(dict.fromkeys(reasons)))
    return result


def _defended(plan):
    refs = plan.get('auction_references') or {}
    levels = refs.get('defended') or {}
    if len(levels) == 1:
        name, price = next(iter(levels.items()))
        return name, _number(price)
    return None, None


class OpportunityLedger:
    """Chronological experimental structural grouping, independent of positions."""

    def __init__(self, tolerance_points=STRUCTURE_TOLERANCE_POINTS):
        self.tolerance_points = tolerance_points
        self.opportunities = []
        self._counts = {}

    def _match(self, old, plan, name, level, contract):
        if old['session_date'] != plan['session_date'] or old['contract'] != str(contract['security_id']):
            return False
        if old['direction'] != plan['direction'] or old['setup_type'] != plan['setup_type']:
            return False
        if old['defended_name'] != name or level is None or old['defended_price'] is None:
            return False
        if abs(old['defended_price'] - level) > self.tolerance_points:
            return False
        if plan['setup_type'] == 'BREAKOUT_ACCEPTANCE_RETEST':
            accepted = (plan.get('auction_references') or {}).get('accepted_at_ms')
            return accepted is not None and old['accepted_at_ms'] == accepted
        if plan['setup_type'] == 'FAILED_AUCTION':
            return old['breach_bar_end_ms'] == (plan.get('auction_references') or {}).get('breach_bar_end_ms')
        return True

    def advance(self, quote: Mapping):
        """Only earlier observed LTP may complete/invalidate an active idea."""
        ts = quote.get('ts')
        px = _number(quote.get('ltp'))
        if type(ts) is not int:
            return
        for item in self.opportunities:
            if item['lifecycle'] != 'ACTIVE' or ts <= item['last_observed_ts']:
                continue
            if ts - item['last_observed_ts'] > ENTRY_WINDOW_MS:
                item['path_uncertain'] = True
            item['last_observed_ts'] = ts
            if (item['path_uncertain'] or px is None or
                    str(quote.get('security_id')) != item['contract'] or
                    quote.get('exchange_segment') != item['exchange_segment']):
                continue
            side = 1 if item['direction'] == 'LONG' else -1
            if side * (px - item['stop_loss']) <= 0:
                item['lifecycle'] = 'INVALIDATED'; item['ended_at_ms'] = ts
            elif side * (px - item['tp1']) >= 0:
                item['lifecycle'] = 'COMPLETED'; item['ended_at_ms'] = ts

    def add(self, plan: Mapping, gate: Mapping, contract: Mapping) -> dict:
        name, level = _defended(plan)
        matches = [x for x in self.opportunities if self._match(x, plan, name, level, contract)]
        active = next((x for x in reversed(matches) if x['lifecycle'] == 'ACTIVE'), None)
        is_new = active is None
        if is_new:
            day = plan['session_date']
            self._counts[day] = self._counts.get(day, 0) + 1
            active = dict(opportunity_id=f"TQV1:{day}:{self._counts[day]:04d}",
                          session_date=day, contract=str(contract['security_id']),
                          exchange_segment=contract['exchange_segment'],
                          direction=plan['direction'], setup_type=plan['setup_type'],
                          defended_name=name, defended_price=level,
                          accepted_at_ms=(plan.get('auction_references') or {}).get('accepted_at_ms'),
                          breach_bar_end_ms=(plan.get('auction_references') or {}).get('breach_bar_end_ms'),
                          first_plan_id=plan['plan_id'], selected_plan_id=None,
                          lifecycle='ACTIVE', path_uncertain=False,
                          stop_loss=plan['stop_loss'], tp1=plan['target_1'],
                          created_at_ms=plan['timestamp_ms'], last_observed_ts=plan['timestamp_ms'],
                          ended_at_ms=None, plan_ids=[])
            self.opportunities.append(active)
        active['plan_ids'].append(plan['plan_id'])
        first_eligible = gate.get('status') == 'PASS' and active['selected_plan_id'] is None
        if first_eligible:
            active['selected_plan_id'] = plan['plan_id']
        return dict(opportunity_id=active['opportunity_id'],
                    first_opportunity=is_new, repeated_opportunity=not is_new,
                    first_eligible=first_eligible,
                    lifecycle_event='NEW' if is_new else active['lifecycle'],
                    lifecycle=active['lifecycle'],
                    path_uncertain=active['path_uncertain'],
                    selected_plan_id=active['selected_plan_id'])

    def expire_session(self, session_date: str):
        for item in self.opportunities:
            if item['session_date'] == session_date and item['lifecycle'] == 'ACTIVE':
                item['lifecycle'] = 'EXPIRED'
