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
                        signal = record.get('paper_signal')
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
