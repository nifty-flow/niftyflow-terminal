"""Opt-in, bounded evidence attached to existing event outputs; no I/O or decisions."""
from __future__ import annotations

import json
import math
import time
from collections import Counter
from datetime import datetime, timedelta, timezone
from threading import RLock
from typing import Callable, Mapping

SIGNIFICANT = frozenset(('ABSORPTION_CANDIDATE', 'EXHAUSTION_CANDIDATE', 'CONTINUATION_CANDIDATE'))
SCHEMA = 'NIFTYFlow-EventResearch-V1'


def _bounded(value, path, omitted, depth=0):
    if depth > 8:
        omitted.append(path)
        return None
    if isinstance(value, Mapping):
        if len(value) > 64:
            omitted.append(path)
        return {str(k): _bounded(v, path + '.' + str(k), omitted, depth + 1)
                for i, (k, v) in enumerate(value.items()) if i < 64}
    if isinstance(value, (list, tuple)):
        if len(value) > 64:
            omitted.append(path)
        return [_bounded(v, path + '[]', omitted, depth + 1) for v in value[:64]]
    if isinstance(value, str) and len(value) > 512:
        omitted.append(path)
        return value[:512]
    if isinstance(value, float) and not math.isfinite(value):
        omitted.append(path)
        return None
    return value if value is None or isinstance(value, (str, int, float, bool)) else str(type(value).__name__)


class EventResearchCapture:
    """One bounded capture budget per observed IST day, disabled by default.

    Event dictionaries, not a new journal/queue, own the resulting detached records.
    Deduplication covers captured IDs plus anchor/availability in this instance.
    """
    def __init__(self, enabled=False, max_records=1000):
        self.enabled = bool(enabled)
        self.max_records = max(1, min(int(max_records), 1000))
        self._seen = set()
        self._day = None
        self._lock = RLock()
        self._stats = Counter()
        self._max_ms = 0.0

    def capture(self, event, snapshot: Callable[[int], Mapping], *, replay_order=None, batch_budget=None):
        if not self.enabled or event.get('classification') not in SIGNIFICANT:
            return None
        started = time.perf_counter()
        with self._lock:
            try:
                available = event.get('finalized_timestamp_ms')
                anchor = event.get('anchor_timestamp_ms')
                if (isinstance(available, bool) or not isinstance(available, (int, float)) or
                        not math.isfinite(available) or available <= 0 or
                        not isinstance(anchor, (int, float)) or not math.isfinite(anchor) or
                        anchor > available or event.get('engine_event_id') is None):
                    self._stats['invalid_event_identity_or_time'] += 1
                    return None
                key = (str(event['engine_event_id']), anchor, available)
                day = datetime.fromtimestamp(available / 1000, timezone(timedelta(hours=5, minutes=30))).date().isoformat()
                if self._day is not None and day < self._day:
                    self._stats['earlier_day_skipped'] += 1
                    return None
                if day != self._day:
                    self._day = day
                    self._seen.clear()
                if key in self._seen:
                    self._stats['duplicates'] += 1
                    return None
                if len(self._seen) >= self.max_records:
                    self._stats['capacity_skipped'] += 1
                    return None
                if batch_budget is not None:
                    if batch_budget[0] <= 0:
                        self._stats['batch_skipped'] += 1
                        return None
                    batch_budget[0] -= 1
                record = dict(schema_version=SCHEMA, event_id=event['engine_event_id'],
                              session_date=day,
                              anchor_timestamp_ms=anchor, available_timestamp_ms=available,
                              logical_completion_timestamp_ms=event.get('logical_completion_timestamp_ms'),
                              classification=event['classification'], direction=event.get('direction'),
                              quantity_confidence=event.get('quantity_confidence'),
                              quantity_evidence_class=event.get('quantity_evidence_class'),
                              volume_status=event.get('volume_status', 'CONSISTENT'),
                              volume_reasons=list(event.get('volume_reasons', [])),
                              event_price=event.get('event_price'),
                              causal_window_complete=event.get('causal_window_complete'),
                              replay_order=list(replay_order) if replay_order is not None else None,
                              phase='AT_EMISSION_BEFORE_POST_CALLBACK_REFRESH',
                              context={}, omitted_paths=[])
                self._seen.add(key)
                state = snapshot(int(available))
                if state.get('timestamp_ms') != int(available):
                    raise ValueError('snapshot must be evaluated at actual availability')
                statuses = state.get('context_status') or {}
                for name, max_age in (('amt_5m', 15000), ('major_liquidity', 2500), ('execution_1m', 5000)):
                    context = state.get(name) or {}
                    ts = context.get('timestamp_ms')
                    status = 'MISSING'
                    age = None
                    if isinstance(ts, (int, float)) and math.isfinite(ts):
                        age = available - ts
                        status = 'FUTURE_REJECTED' if age < 0 else 'STALE' if age > max_age else statuses.get(name, context.get('status', 'UNKNOWN'))
                    record['context'][name] = dict(status=status, age_ms=age,
                        source_timestamp_ms=ts,
                        payload=_bounded(context, name, record['omitted_paths']) if age is not None and age >= 0 else None)
                for name, fields in {
                    'flow': ('flow_imbalance', 'flow_imbalance_raw', 'flow_imbalance_status', 'flow_window_direction', 'flow_features', 'quantity_confidence', 'quantity_evidence_class'),
                    'market': ('futures', 'spot', 'best_bid', 'best_ask', 'spread', 'spread_status'),
                    'source_quality': ('data_quality', 'source_timestamps_ms', 'availability'),
                }.items():
                    record['context'][name] = _bounded({k: state.get(k) for k in fields}, name, record['omitted_paths'])
                record['status'] = 'PARTIAL' if record['omitted_paths'] else 'CAPTURED'
                encoded = json.dumps(record, allow_nan=False, separators=(',', ':'))
                if len(encoded.encode('utf-8')) > 32768:
                    record.update(status='SIZE_LIMIT', context={}, omitted_paths=['context'])
                    self._stats['size_limited'] += 1
                # _bounded already detached all context containers. Keep JSON
                # serialization solely for strict size/finite-number validation.
                self._seen.add(key)
                self._stats['captured'] += 1
                return record
            except Exception:
                # Evidence failure never changes analytical ingestion/decisions.
                self._stats['capture_errors'] += 1
                return dict(schema_version=SCHEMA, event_id=event.get('engine_event_id'),
                            available_timestamp_ms=event.get('finalized_timestamp_ms'), status='CAPTURE_ERROR')
            finally:
                elapsed = (time.perf_counter() - started) * 1000
                self._stats['total_capture_ms'] += elapsed
                self._max_ms = max(self._max_ms, elapsed)

    def health(self):
        with self._lock:
            return dict(enabled=self.enabled, max_records=self.max_records,
                        budget_day=self._day, budget_used=len(self._seen),
                        max_record_bytes=32768, max_records_per_batch=16, max_capture_ms=self._max_ms, **self._stats)
