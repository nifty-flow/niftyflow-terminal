"""Append-only paper-observation journal; no broker calls or transaction claims.

For live deployment only. Historical replay does not use this journal.
Each NIFTY session gets one YYYY-MM-DD JSONL file. A best-effort journal
never changes the engine's causal decisions or claims orders were filled.
"""
from __future__ import annotations

import json
import os
from datetime import date
from pathlib import Path
from threading import RLock
from typing import Any, Mapping


class PaperSignalJournal:
    def __init__(self, root: str | Path) -> None:
        self.root = Path(root).expanduser()
        self._lock = RLock()
        self._known: dict[str, set[str]] = {}

    def _path(self, day: str) -> Path:
        if date.fromisoformat(day).isoformat() != day:
            raise ValueError('session date must be YYYY-MM-DD')
        return self.root / f'{day}.jsonl'

    def load_day(self, day: str) -> list[dict[str, Any]]:
        with self._lock:
            path = self._path(day)
            observations: list[dict[str, Any]] = []
            ids: set[str] = set()
            if path.exists():
                # Bounded by file size; the engine normally emits <=6 per day.
                if path.stat().st_size > 5_000_000:
                    raise ValueError('paper journal exceeds safe startup load size')
                with path.open('r', encoding='utf-8') as fp:
                    for line in fp:
                        try:
                            record = json.loads(line)
                        except json.JSONDecodeError:
                            continue  # tolerate interrupted trailing lines
                        if not isinstance(record, dict):
                            continue
                        envelope = record.get('observation')
                        context = envelope.get('signal_context') if isinstance(envelope, dict) else None
                        signal = (context.get('paper_signal') if isinstance(context, dict)
                                  else record.get('paper_signal'))
                        if (record.get('session_date') != day or
                            not isinstance(signal, dict) or signal.get('paper_only') is not True or
                            not isinstance(signal.get('signal_id'), str)):
                            continue
                        identity = signal['signal_id']
                        if identity not in ids:
                            ids.add(identity)
                            observations.append(signal)
            self._known[day] = ids
            return observations

    def load_observations(self, day: str) -> list[dict[str, Any]]:
        """Restore only complete original plan envelopes; legacy rows have none."""
        with self._lock:
            path = self._path(day)
            if not path.exists():
                return []
            if path.stat().st_size > 5_000_000:
                raise ValueError('paper journal exceeds safe startup load size')
            rows, ids = [], set()
            with path.open('r', encoding='utf-8') as fp:
                for line in fp:
                    try:
                        record = json.loads(line)
                    except json.JSONDecodeError:
                        continue
                    if not isinstance(record, dict) or record.get('type') != 'paper_observation_record':
                        continue
                    row = record.get('observation')
                    if not isinstance(row, dict):
                        continue
                    signal = row.get('signal_context')
                    if not isinstance(signal, dict):
                        continue
                    paper = signal.get('paper_signal')
                    plan = row.get('paper_plan')
                    if not isinstance(paper, dict) or not isinstance(plan, dict):
                        continue
                    sid = row.get('signal_id')
                    if (record.get('session_date') != day or row.get('type') != 'paper_observation' or
                        row.get('schema_version') != 'NIFTYFlow-PaperObservation-V1' or
                        signal.get('status') != 'PAPER_SIGNAL' or paper.get('paper_only') is not True or
                        not isinstance(sid, str) or not sid or sid in ids or
                        signal.get('signal_id') != sid or paper.get('signal_id') != sid or
                        plan.get('signal_id') != sid or plan.get('status') not in ('NO_PLAN', 'PROVISIONAL_PLAN') or
                        row.get('timestamp_ms') != signal.get('timestamp_ms') or
                        row.get('timestamp_ms') != paper.get('observed_at_ms') or
                        row.get('timestamp_ms') != plan.get('timestamp_ms')):
                        continue
                    ids.add(sid)
                    rows.append(row)
            return rows

    def append(self, day: str, paper_signal: Mapping[str, Any]) -> bool:
        signal_id = paper_signal.get('signal_id')
        if not isinstance(signal_id, str) or not signal_id or paper_signal.get('paper_only') is not True:
            raise ValueError('paper journal accepts only paper-only observations with signal_id')
        with self._lock:
            if day not in self._known:
                self.load_day(day)
            if signal_id in self._known[day]:
                return False
            self.root.mkdir(parents=True, exist_ok=True)
            data = json.dumps({'type': 'paper_signal_observation',
                               'session_date': day, 'paper_signal': dict(paper_signal)},
                              separators=(',', ':'), allow_nan=False) + '\n'
            fd = os.open(str(self._path(day)), os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o600)
            try:
                with os.fdopen(fd, 'a', encoding='utf-8') as fp:
                    fp.write(data)
                    fp.flush()
                    os.fsync(fp.fileno())
            except Exception:
                raise
            self._known[day].add(signal_id)
            return True

    def append_observation(self, day: str, observation: Mapping[str, Any]) -> bool:
        """Append one original signal-time envelope using the existing fsync path."""
        signal = observation.get('signal_context') if isinstance(observation, Mapping) else None
        paper = signal.get('paper_signal') if isinstance(signal, Mapping) else None
        plan = observation.get('paper_plan') if isinstance(observation, Mapping) else None
        sid = observation.get('signal_id') if isinstance(observation, Mapping) else None
        if (not isinstance(paper, Mapping) or not isinstance(plan, Mapping) or
            not isinstance(sid, str) or not sid or paper.get('signal_id') != sid or
            signal.get('status') != 'PAPER_SIGNAL' or signal.get('session_date') != day or
            plan.get('signal_id') != sid or plan.get('status') not in ('NO_PLAN', 'PROVISIONAL_PLAN') or
            observation.get('type') != 'paper_observation' or
            observation.get('schema_version') != 'NIFTYFlow-PaperObservation-V1' or
            observation.get('timestamp_ms') != signal.get('timestamp_ms') or
            observation.get('timestamp_ms') != paper.get('observed_at_ms') or
            observation.get('timestamp_ms') != plan.get('timestamp_ms')):
            raise ValueError('invalid paper observation')
        with self._lock:
            if day not in self._known:
                self.load_day(day)
            if sid in self._known[day]:
                return False
            self.root.mkdir(parents=True, exist_ok=True)
            data = json.dumps({'type': 'paper_observation_record', 'session_date': day,
                               'observation': dict(observation)},
                              separators=(',', ':'), allow_nan=False) + '\n'
            fd = os.open(str(self._path(day)), os.O_RDWR | os.O_APPEND | os.O_CREAT, 0o600)
            with os.fdopen(fd, 'a+', encoding='utf-8') as fp:
                start = os.fstat(fp.fileno()).st_size
                if start:
                    fp.seek(start - 1)
                    if fp.read(1) != '\n':
                        raise ValueError('paper journal has an incomplete tail')
                try:
                    fp.write(data)
                    fp.flush()
                    os.fsync(fp.fileno())
                except Exception:
                    # A failed fsync may leave readable but uncommitted bytes.
                    # Restore the prior boundary before allowing a later append.
                    os.ftruncate(fp.fileno(), start)
                    os.fsync(fp.fileno())
                    raise
            self._known[day].add(sid)
            return True
