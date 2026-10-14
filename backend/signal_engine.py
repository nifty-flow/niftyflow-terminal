"""Phase 8: conservative, deterministic, PAPER-ONLY Signal Engine V1.

Consumes an already-causal versioned MarketState after Phase 7 evaluation.
It does NOT submit broker orders, create fills, predict profits, or manage positions.
A PAPER_SIGNAL is a one-time research observation, not an executable instruction.
"""
from __future__ import annotations

from collections import deque
from dataclasses import dataclass
from datetime import datetime, time
from math import isfinite
from threading import RLock
from typing import Any, Mapping
from zoneinfo import ZoneInfo

IST = ZoneInfo('Asia/Kolkata')
SCHEMA = 'NIFTYFlow-Signal-V1'
ENGINE = 'NIFTYFlow-Paper-Signal-Engine-V1'


def _number(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        value = float(value)
        return value if isfinite(value) else None
    except (TypeError, ValueError, OverflowError):
        return None


def _integer(value: Any) -> int | None:
    n = _number(value)
    return int(n) if n is not None and n.is_integer() else None


@dataclass(frozen=True)
class SignalConfig:
    tick_size: float = 0.05
    max_setup_age_ms: int = 2500
    max_trigger_age_ms: int = 15000
    max_reference_drift_ticks: float = 80
    min_invalidation_ticks: float = 2
    max_invalidation_ticks: float = 300
    cooldown_ms: int = 180000
    max_paper_signals_per_day: int = 6
    max_history: int = 100
    session_start: time = time(9, 20)
    session_end: time = time(15, 15)

    def __post_init__(self) -> None:
        if not all(isfinite(float(x)) and float(x) > 0 for x in (
            self.tick_size, self.max_setup_age_ms, self.max_trigger_age_ms,
            self.max_reference_drift_ticks, self.min_invalidation_ticks,
            self.max_invalidation_ticks, self.max_paper_signals_per_day, self.max_history,
        )):
            raise ValueError('Phase 8 signal thresholds must be positive finite values')
        if self.cooldown_ms < 0 or self.max_invalidation_ticks < self.min_invalidation_ticks:
            raise ValueError('invalid cooldown or invalidation range')
        if self.session_start >= self.session_end:
            raise ValueError('signal session start must precede end')


class SignalEngineV1:
    """One-time paper observations; NO_TRADE when any gate fails."""
    def __init__(self, config: SignalConfig | None = None) -> None:
        self.config = config or SignalConfig()
        self._lock = RLock()
        self._day: str | None = None
        self._last_ts: int | None = None
        self._last_emission_ts: int | None = None
        self._latest: dict[str, Any] | None = None
        self._seen_ids: set[str] = set()
        self._history: deque[dict[str, Any]] = deque(maxlen=self.config.max_history)
        self._day_emissions = 0
        self._stats = {'evaluations': 0, 'paper_signals_emitted': 0,
                       'out_of_order_ignored': 0, 'session_resets': 0,
                       'duplicate_candidates_blocked': 0, 'quality_blocked': 0}

    @staticmethod
    def _no_trade(ts: int | None, day: str | None, reasons: list[str]) -> dict[str, Any]:
        return {
            'type': 'signal_context', 'schema_version': SCHEMA, 'engine_version': ENGINE,
            'timestamp_ms': ts, 'session_date': day, 'status': 'NO_TRADE',
            'paper_signal': None, 'signal_id': None, 'candidate_id': None,
            'checks': {}, 'blocking_reasons': reasons,
            'execution_enabled': False, 'paper_only': True,
            'broker_order': None, 'order': None, 'fill': None,
            'interpretation': 'Research-only paper observation; not an order, fill, recommendation, or proven edge',
        }

    def on_market_state(self, state: Mapping[str, Any]) -> dict[str, Any]:
        ts = _integer(state.get('timestamp_ms'))
        if ts is None or ts <= 0:
            raise ValueError('SignalEngine requires an integer positive MarketState timestamp_ms')
        clock = datetime.fromtimestamp(ts / 1000, IST)
        day = clock.date().isoformat()
        with self._lock:
            if self._last_ts is not None and ts <= self._last_ts:
                self._stats['out_of_order_ignored'] += 1
                return self._no_trade(ts, day, ['OUT_OF_ORDER_IGNORED'])
            if day != self._day:
                if self._day is not None:
                    self._stats['session_resets'] += 1
                self._day = day
                self._day_emissions = 0
                self._last_emission_ts = None
                self._seen_ids.clear()
            self._last_ts = ts
            self._stats['evaluations'] += 1
            result = self._evaluate(state, ts, day, clock.time())
            if self._history:
                last = self._history[-1]
                if datetime.fromtimestamp(last['observed_at_ms'] / 1000, IST).date().isoformat() == day:
                    result['last_paper_signal'] = {
                        'signal_id': last['signal_id'], 'observed_at_ms': last['observed_at_ms'],
                        'hypothetical_side': last['hypothetical_side'],
                        'reference_futures_price': last['reference_futures_price'],
                    }
            self._latest = result
            return dict(result)

    def _evaluate(self, m: Mapping[str, Any], ts: int, day: str, local_time: time) -> dict[str, Any]:
        c = self.config
        s = m.get('setup_v1')
        if not isinstance(s, Mapping) or s.get('status') != 'SETUP_CANDIDATE':
            reason = 'NO_SETUP_CANDIDATE' if not isinstance(s, Mapping) else f'SETUP_{s.get("status", "MISSING")}'
            return self._no_trade(ts, day, [reason])

        candidate_id = s.get('candidate_id')
        if not isinstance(candidate_id, str) or not candidate_id:
            return self._no_trade(ts, day, ['CANDIDATE_ID_MISSING'])
        if candidate_id in self._seen_ids:
            self._stats['duplicate_candidates_blocked'] += 1
            return self._no_trade(ts, day, ['DUPLICATE_CANDIDATE'])
        if s.get('new_candidate') is not True:
            return self._no_trade(ts, day, ['CANDIDATE_NOT_NEW'])

        setup = s.get('setup') or {}
        risk = setup.get('risk_context') or {}
        trigger_ts = _integer(s.get('trigger_confirmed_at_ms'))
        setup_ts = _integer(s.get('timestamp_ms'))
        trigger_pattern = setup.get('pattern')
        bias = s.get('directional_bias')
        sign = 1 if bias == 'BUY_BIAS' else -1 if bias == 'SELL_BIAS' else 0
        ref = _number(m.get('futures'))
        original_ref = _number(risk.get('reference_price'))
        invalidation = _number(risk.get('invalidation_level'))
        checks: dict[str, bool] = {}
        checks['SESSION_WINDOW'] = bool(c.session_start <= local_time < c.session_end)
        checks['SETUP_FRESH'] = bool(setup_ts is not None and 0 <= ts - setup_ts <= c.max_setup_age_ms)
        checks['TRIGGER_CAUSAL_AND_FRESH'] = bool(trigger_ts is not None and 0 <= ts-trigger_ts <= c.max_trigger_age_ms)
        expected_id = f'{day}:{trigger_pattern}:{trigger_ts}'
        checks['CANDIDATE_ID_MATCH'] = candidate_id == expected_id and bool(trigger_pattern)
        checks['ELIGIBLE_SETUP'] = bool(s.get('quality', {}).get('eligible') is True and
                                         not s.get('blocking_reasons') and
                                         s.get('checks') and all(v is True for v in s['checks'].values()))
        checks['DIRECTION'] = sign != 0 and setup.get('directional_bias') == bias
        completed = setup.get('completed_bar') or {}
        checks['COMPLETED_TRIGGER_BAR'] = bool(completed.get('closed') is True and
            _integer(completed.get('end_ts_ms')) == trigger_ts and
            _integer(setup.get('confirmed_at_ms')) == trigger_ts)
        mq = m.get('data_quality') or {}
        src = mq.get('source_status') or {}
        checks['MARKET_SOURCE_FRESH'] = bool(src.get('book') == 'FRESH' and src.get('flow') == 'FRESH' and
                                              src.get('liquidity') == 'FRESH')
        checks['QUOTE_QUALITY'] = bool(m.get('spread_status') == 'NORMAL' and
                                       not mq.get('book_crossed') and
                                       mq.get('spread_status') == 'NORMAL')
        amt = m.get('amt_5m') or {}
        major = m.get('major_liquidity') or {}
        execution = m.get('execution_1m') or {}
        checks['UPSTREAM_CONTEXTS'] = bool(amt.get('available') is True and amt.get('status') == 'AVAILABLE' and
            amt.get('session_coverage') == 'OPEN_ANCHORED' and
            execution.get('available') is True and execution.get('status') == 'AVAILABLE' and
            major.get('available') is True and major.get('status') == 'AVAILABLE' and
            (major.get('data_quality') or {}).get('source_complete') is True)
        checks['REFERENCE_STABILITY'] = bool(ref is not None and ref > 0 and original_ref is not None and
            abs(ref-original_ref)/c.tick_size <= c.max_reference_drift_ticks)
        distance = (ref-invalidation)*sign/c.tick_size if ref is not None and invalidation is not None else None
        checks['INVALIDATION_GEOMETRY'] = bool(sign != 0 and distance is not None and
            c.min_invalidation_ticks <= distance <= c.max_invalidation_ticks)
        checks['DAILY_PAPER_LIMIT'] = self._day_emissions < c.max_paper_signals_per_day
        checks['COOLDOWN'] = bool(self._last_emission_ts is None or
                                 ts-self._last_emission_ts >= c.cooldown_ms)
        reasons = [key for key, passed in checks.items() if not passed]
        if reasons:
            if any(r in reasons for r in ('QUOTE_QUALITY','MARKET_SOURCE_FRESH','UPSTREAM_CONTEXTS')):
                self._stats['quality_blocked'] += 1
            result = self._no_trade(ts, day, reasons)
            result['candidate_id'] = candidate_id
            result['checks'] = checks
            return result

        # Mark only successful observations as emitted. This never contacts a broker.
        self._seen_ids.add(candidate_id)
        self._day_emissions += 1
        self._last_emission_ts = ts
        self._stats['paper_signals_emitted'] += 1
        signal_id = f'PAPER:{candidate_id}'
        paper = {
            'signal_id': signal_id, 'candidate_id': candidate_id,
            'observed_at_ms': ts, 'trigger_confirmed_at_ms': trigger_ts,
            'hypothetical_side': 'BUY' if sign == 1 else 'SELL',
            'directional_bias': bias, 'setup_family': s.get('setup_family'),
            'pattern': trigger_pattern, 'reference_futures_price': round(ref, 4),
            'structural_invalidation_reference': round(invalidation, 4),
            'invalidation_distance_ticks': round(distance, 2),
            'trigger_level': _number(setup.get('trigger_level')),
            'major_region_id': (setup.get('major_region') or {}).get('region_id'),
            'event_classification': (setup.get('event') or {}).get('classification'),
            'estimated_fill_price': None, 'quantity': None, 'entry_order': None,
            'target_price': None, 'reward_to_risk': None, 'projected_profit': None,
            'fees_and_slippage_modeled': False,
            'execution_enabled': False, 'paper_only': True,
            'interpretation': 'Timestamped paper eligibility observation only; reference price is NOT an assumed fill',
        }
        self._history.append(dict(paper))
        result = self._no_trade(ts, day, [])
        result.update({'status': 'PAPER_SIGNAL', 'paper_signal': paper,
                       'signal_id': signal_id, 'candidate_id': candidate_id, 'checks': checks})
        return result

    def context(self, timestamp_ms: int | None = None) -> dict[str, Any]:
        with self._lock:
            if self._latest is None:
                return self._no_trade(timestamp_ms, self._day, ['NO_SESSION_DATA'])
            if timestamp_ms is not None and self._last_ts is not None:
                if timestamp_ms < self._last_ts:
                    return self._no_trade(timestamp_ms, self._day, ['FUTURE_CONTEXT_SUPPRESSED'])
                if timestamp_ms-self._last_ts > self.config.max_setup_age_ms:
                    return self._no_trade(timestamp_ms, self._day, ['SIGNAL_CONTEXT_STALE'])
            return dict(self._latest)

    def restore_paper_observations(self, day: str, observations: list[Mapping[str, Any]]) -> int:
        """Live-only restart deduplication from the append-only journal.

        Does not advance source timestamps or emit synthetic signals.
        """
        with self._lock:
            if self._last_ts is not None:
                raise RuntimeError('paper journal must be restored before live MarketState updates')
            self._day = day
            accepted: list[dict[str, Any]] = []
            for raw in observations:
                if not isinstance(raw, Mapping):
                    continue
                cid = raw.get('candidate_id')
                sid = raw.get('signal_id')
                ts = _integer(raw.get('observed_at_ms'))
                if not (isinstance(cid, str) and isinstance(sid, str) and
                        sid == f'PAPER:{cid}' and ts is not None and
                        datetime.fromtimestamp(ts / 1000, IST).date().isoformat() == day):
                    continue
                if cid in self._seen_ids:
                    continue
                self._seen_ids.add(cid)
                accepted.append(dict(raw))
            accepted.sort(key=lambda r: r['observed_at_ms'])
            self._day_emissions = len(accepted)
            if accepted:
                self._last_emission_ts = accepted[-1]['observed_at_ms']
            self._history.extend(accepted[-self.config.max_history:])
            return len(accepted)

    def recent_paper_observations(self, limit: int = 25) -> list[dict[str, Any]]:
        with self._lock:
            return [dict(x) for x in list(self._history)[-max(0, min(int(limit), self.config.max_history)):]]

    def health(self) -> dict[str, Any]:
        with self._lock:
            return {'engine_version': ENGINE, 'schema_version': SCHEMA,
                'status': self._latest.get('status', 'NO_TRADE') if self._latest else 'NO_TRADE',
                'session_date': self._day, 'last_input_ts_ms': self._last_ts,
                'paper_signals_today': self._day_emissions,
                'last_paper_signal_ms': self._last_emission_ts,
                'paper_history_size': len(self._history), 'stats': dict(self._stats),
                'execution_enabled': False}
