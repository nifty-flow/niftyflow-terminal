"""Phase 7: deterministic, evidence-only setup assembly.

Consumes versioned causal MarketState; it never reads engines or order feeds directly.
WATCH != SETUP_CANDIDATE; candidate != entry, position or recommendation.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, time
from math import isfinite
from threading import RLock
from typing import Any, Mapping
from zoneinfo import ZoneInfo

IST = ZoneInfo('Asia/Kolkata')
SCHEMA = 'NIFTYFlow-Setup-V1'
ENGINE = 'NIFTYFlow-Setup-Engine-V1'


def num(value: Any) -> float | None:
    try:
        if value is None or isinstance(value, bool):
            return None
        n = float(value)
        return n if isfinite(n) else None
    except (TypeError, ValueError, OverflowError):
        return None


def integer(value: Any) -> int | None:
    n = num(value)
    return int(n) if n is not None else None


@dataclass(frozen=True)
class SetupConfig:
    tick_size: float = 0.05
    max_execution_age_ms: int = 5000
    max_major_age_ms: int = 2500
    max_trigger_age_ms: int = 15000
    max_event_age_ms: int = 20000
    max_bar_gap_ms: int = 15000
    region_proximity_ticks: float = 80
    minimum_flow_imbalance: float = 0.20
    invalidation_buffer_ticks: float = 2
    minimum_risk_ticks: float = 2
    maximum_risk_ticks: float = 300
    max_regions_considered: int = 64
    max_event_location_distance_ticks: float = 100

    def __post_init__(self) -> None:
        if min(self.tick_size, self.max_execution_age_ms, self.max_major_age_ms,
               self.max_trigger_age_ms, self.max_event_age_ms, self.max_bar_gap_ms,
               self.region_proximity_ticks, self.invalidation_buffer_ticks,
               self.minimum_risk_ticks, self.maximum_risk_ticks,
               self.max_regions_considered, self.max_event_location_distance_ticks) <= 0:
            raise ValueError('setup thresholds must be positive')
        if not 0 < self.minimum_flow_imbalance <= 1:
            raise ValueError('minimum_flow_imbalance must be within (0,1]')


class SetupEngineV1:
    """One causal candidate per closed 1m trigger; never emits historical duplicates."""
    def __init__(self, config: SetupConfig | None = None) -> None:
        self.config = config or SetupConfig()
        self._lock = RLock()
        self._last_ts: int | None = None
        self._day: str | None = None
        self._latest: dict[str, Any] | None = None
        self._promoted: set[tuple[str, int]] = set()
        self._stats = {'evaluations': 0, 'out_of_order_ignored': 0,
                       'candidates_emitted': 0, 'session_resets': 0}

    @staticmethod
    def _default(ts: int | None, day: str | None, status: str, reasons: list[str] | None = None) -> dict[str, Any]:
        return {
            'type': 'setup_context', 'schema_version': SCHEMA, 'engine_version': ENGINE,
            'timestamp_ms': ts, 'session_date': day, 'status': status,
            'setup': None, 'directional_bias': None, 'setup_family': None,
            'trigger_confirmed_at_ms': None, 'candidate_id': None,
            'checks': {}, 'blocking_reasons': reasons or [],
            'quality': {'eligible': False, 'flags': reasons or []},
            'evidence_only': True, 'trade_signal': None, 'order': None,
            'interpretation': 'Research observation only; no execution, price target, recommendation or confirmed edge',
        }

    def on_market_state(self, state: Mapping[str, Any]) -> dict[str, Any]:
        ts = integer(state.get('timestamp_ms'))
        if ts is None or ts <= 0:
            raise ValueError('MarketState requires a positive timestamp_ms')
        dt = datetime.fromtimestamp(ts / 1000, IST)
        day = dt.date().isoformat()
        with self._lock:
            if self._last_ts is not None and ts <= self._last_ts:
                self._stats['out_of_order_ignored'] += 1
                return dict(self._latest or self._default(ts, day, 'NO_SETUP', ['OUT_OF_ORDER']))
            if day != self._day:
                if self._day is not None:
                    self._stats['session_resets'] += 1
                self._day = day
                self._promoted.clear()
            self._last_ts = ts
            self._stats['evaluations'] += 1
            result = self._evaluate(state, ts, day) if time(9, 15) <= dt.time() < time(15, 30) else self._default(ts, day, 'NO_SETUP', ['OUTSIDE_SESSION'])
            self._latest = result
            return dict(result)

    def _evaluate(self, m: Mapping[str, Any], ts: int, day: str) -> dict[str, Any]:
        c = self.config
        execution = m.get('execution_1m') or {}
        amt = m.get('amt_5m') or {}
        major = m.get('major_liquidity') or {}
        quality = m.get('data_quality') or {}
        if quality.get('volume_status') == 'UNKNOWN' or amt.get('volume_status') == 'UNKNOWN':
            return self._default(ts, day, 'NO_SETUP', ['VOLUME_LINEAGE_UNKNOWN'])
        source = quality.get('source_status') or {}
        pattern = None
        family, bias, region_side, expected_class, event_direction = (None,) * 5
        for name in ('rejection', 'acceptance'):
            p = execution.get(name)
            if not isinstance(p, Mapping):
                continue
            ptype = p.get('type')
            patterns = {
                'REENTRY_ABOVE_DEVELOPING_VAL': ('VALUE_REJECTION', 'BUY_BIAS', 'BID', 'ABSORPTION_CANDIDATE', 'SELL'),
                'REENTRY_BELOW_DEVELOPING_VAH': ('VALUE_REJECTION', 'SELL_BIAS', 'ASK', 'ABSORPTION_CANDIDATE', 'BUY'),
                'TWO_1M_CLOSES_ABOVE_DEVELOPING_VAH': ('VALUE_ACCEPTANCE', 'BUY_BIAS', 'BID', 'CONTINUATION_CANDIDATE', 'BUY'),
                'TWO_1M_CLOSES_BELOW_DEVELOPING_VAL': ('VALUE_ACCEPTANCE', 'SELL_BIAS', 'ASK', 'CONTINUATION_CANDIDATE', 'SELL'),
            }
            if ptype in patterns:
                pattern = dict(p)
                family, bias, region_side, expected_class, event_direction = patterns[ptype]
                break
        if pattern is None:
            return self._default(ts, day, 'NO_SETUP', ['NO_COMPLETED_1M_PATTERN'])

        triggers = integer(pattern.get('confirmed_at_ms'))
        completed = execution.get('last_completed_bar') or {}
        close_at = integer(completed.get('end_ts_ms'))
        checks: dict[str, bool] = {}
        checks['CAUSAL_CLOSED_BAR'] = bool(triggers is not None and close_at is not None and
            triggers == close_at and 0 <= ts - triggers <= c.max_trigger_age_ms and completed.get('closed') is True)
        checks['EXECUTION_CURRENT'] = bool(execution.get('available') and execution.get('status') == 'AVAILABLE' and
            (ets := integer(execution.get('timestamp_ms'))) is not None and 0 <= ts-ets <= c.max_execution_age_ms)
        checks['AMT_OPEN_ANCHORED'] = bool(amt.get('available') and amt.get('session_coverage') == 'OPEN_ANCHORED' and
            amt.get('status') == 'AVAILABLE' and (ats := integer(amt.get('timestamp_ms'))) is not None and 0 <= ts-ats <= 15000)
        checks['AUCTION_LEVEL_KNOWN'] = bool(num(pattern.get('level')) is not None and num(amt.get('vah')) is not None and num(amt.get('val')) is not None)
        checks['PRICE_SOURCE_FRESH'] = bool(source.get('flow') == 'FRESH' and num(m.get('futures')) is not None)
        checks['BOOK_SOURCE_FRESH'] = bool(source.get('book') == 'FRESH' and source.get('liquidity') == 'FRESH')
        checks['QUOTE_QUALITY'] = bool(quality.get('spread_status') == 'NORMAL' and not quality.get('book_crossed'))
        last_gap = integer(completed.get('largest_gap_ms'))
        checks['COMPLETED_BAR_CONTINUOUS'] = bool(last_gap is not None and 0 <= last_gap <= c.max_bar_gap_ms)
        exflags = (execution.get('data_quality') or {}).get('flags') or []
        checks['EXECUTION_QUALITY'] = bool((execution.get('data_quality') or {}).get('suitable_for_setup_research') and not exflags)
        amtflags = (amt.get('data_quality') or {}).get('flags') or []
        checks['AMT_PROFILE_COVERAGE'] = bool('PREVIOUS_SESSION_PARTIAL' not in amtflags or amt.get('previous_session_usable') is False)
        # The prior session is not required for *developing* value. Never use it as a level.
        majorflags = (major.get('data_quality') or {}).get('flags') or []
        checks['MAJOR_SOURCE_COMPLETE'] = bool(major.get('available') and major.get('status') == 'AVAILABLE' and
            (mts := integer(major.get('timestamp_ms'))) is not None and 0 <= ts-mts <= c.max_major_age_ms and
            (major.get('data_quality') or {}).get('source_complete') is True and 'INCOMPLETE_LIQUIDITY_SOURCE' not in majorflags)
        flow = execution.get('flow_window') or {}
        imbalance = num(flow.get('imbalance'))
        sign = 1 if bias == 'BUY_BIAS' else -1
        checks['CLASSIFIED_FLOW_CONFIRMATION'] = bool(flow.get('ready') is True and
            num(flow.get('directional_observations')) is not None and
            num(flow.get('directional_observations')) >= 5 and imbalance is not None and
            imbalance * sign >= c.minimum_flow_imbalance)

        price = num(m.get('futures'))
        low = num(completed.get('low')); high = num(completed.get('high'))
        boundary = num(pattern.get('level'))
        invalidation = ((low - c.invalidation_buffer_ticks * c.tick_size) if sign == 1 and low is not None else
                        (high + c.invalidation_buffer_ticks * c.tick_size) if sign == -1 and high is not None else None)
        risk_ticks = abs(price-invalidation)/c.tick_size if price is not None and invalidation is not None else None
        checks['STRUCTURAL_INVALIDATION'] = bool(price is not None and invalidation is not None and risk_ticks is not None and
           c.minimum_risk_ticks <= risk_ticks <= c.maximum_risk_ticks and (price-invalidation)*sign > 0)

        # Phase 6 can truncate *display*, not source: search only observable returned regions.
        # Truncation is conservatively refused, because it might omit the relevant region.
        checks['MAJOR_REGION_LIST_COMPLETE'] = bool(major.get('setup_candidates_complete') is True)
        regions = []
        if price is not None and major.get('setup_candidates_complete') is True and len(major.get('setup_candidate_regions') or []) <= c.max_regions_considered:
            for region in major.get('setup_candidate_regions') or []:
                if not isinstance(region, Mapping) or region.get('side') != region_side or region.get('major_candidate') is not True:
                    continue
                lo, hi = num(region.get('lower_price')), num(region.get('upper_price'))
                if lo is None or hi is None:
                    continue
                # Compare to the completed bar extreme as well as current price;
                # the last closed bar must actually have been near displayed liquidity.
                touch = low if sign == 1 else high
                if touch is None:
                    continue
                distance = max(lo-touch, 0.0, touch-hi) / c.tick_size
                if distance <= c.region_proximity_ticks:
                    regions.append((distance, region))
        regions.sort(key=lambda pair: (pair[0], int(pair[1].get('region_id') or 0)))
        nearest = dict(regions[0][1]) if regions else None
        checks['MAJOR_REGION_PROXIMITY'] = nearest is not None

        ev = m.get('latest_event') or {}
        event_ts = integer(ev.get('available_at_ms'))
        event_price = num(ev.get('price'))
        checks['EVENT_AT_TRIGGER_LOCATION'] = bool(event_price is not None and boundary is not None and
            abs(event_price - boundary) / c.tick_size <= c.max_event_location_distance_ticks)
        checks['EVENT_FAMILY_AND_SIDE'] = bool(ev.get('classification') == expected_class and
            ev.get('direction') == event_direction and ev.get('causal_window_complete') is True and
            event_ts is not None and triggers is not None and
            event_ts <= ts and 0 <= ts-event_ts <= c.max_event_age_ms and
            event_ts >= triggers - 60000)

        reasons = [k for k, passed in checks.items() if not passed]
        status = 'WATCH' if reasons else 'SETUP_CANDIDATE'
        candidate_key = (str(pattern['type']), int(triggers or 0))
        first_promotion = status == 'SETUP_CANDIDATE' and candidate_key not in self._promoted
        if first_promotion:
            self._promoted.add(candidate_key)
            self._stats['candidates_emitted'] += 1
        result = self._default(ts, day, status, reasons)
        result.update({
            'setup_family': family, 'directional_bias': bias,
            'trigger_confirmed_at_ms': triggers,
            'candidate_id': f'{day}:{pattern["type"]}:{triggers}' if status == 'SETUP_CANDIDATE' else None,
            'new_candidate': first_promotion,
            'checks': checks, 'quality': {'eligible': status == 'SETUP_CANDIDATE', 'flags': reasons},
            'setup': {
                'pattern': pattern['type'], 'family': family, 'directional_bias': bias,
                'trigger_level': boundary, 'confirmed_at_ms': triggers,
                'completed_bar': dict(completed),
                'auction': {'session_coverage': amt.get('session_coverage'), 'auction_state': amt.get('auction_state'),
                            'value_location': amt.get('value_location'), 'vah': num(amt.get('vah')), 'val': num(amt.get('val')),
                            'profile_method': amt.get('profile_method'), 'previous_session_usable': amt.get('previous_session_usable')},
                'major_region': nearest,
                'flow': {'imbalance': imbalance if flow.get('ready') else None,
                         'observations': integer(flow.get('directional_observations')), 'ready': flow.get('ready') is True},
                'event': {'classification': ev.get('classification'), 'direction': ev.get('direction'),
                          'price': event_price, 'available_at_ms': event_ts},
                'risk_context': {'reference_price': price, 'invalidation_level': round(invalidation, 4) if invalidation is not None else None,
                                 'invalidation_distance_ticks': round(risk_ticks, 2) if risk_ticks is not None else None,
                                 'objective': None, 'reward_to_risk': None, 'status': 'STRUCTURAL_REFERENCE_ONLY'},
            },
        })
        return result

    def context(self, ts: int | None = None) -> dict[str, Any]:
        with self._lock:
            if self._latest is None:
                return self._default(ts, self._day, 'NO_SESSION_DATA', ['NO_SESSION_DATA'])
            if ts is not None and self._last_ts is not None:
                if ts < self._last_ts:
                    return self._default(ts, self._day, 'NO_SESSION_DATA', ['FUTURE_CONTEXT_SUPPRESSED'])
                if ts-self._last_ts > self.config.max_execution_age_ms:
                    return self._default(ts, self._day, 'STALE', ['SETUP_CONTEXT_STALE'])
            return dict(self._latest)

    def health(self) -> dict[str, Any]:
        with self._lock:
            return {'engine_version': ENGINE, 'schema_version': SCHEMA, 'last_input_ts_ms': self._last_ts,
                    'status': self._latest.get('status') if self._latest else 'NO_SESSION_DATA',
                    'stats': dict(self._stats), 'session_date': self._day}
