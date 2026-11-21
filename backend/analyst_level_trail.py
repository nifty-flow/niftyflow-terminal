"""Causal, sampled AMT display trails for NIFTYFlow analyst UI.

Read-only presentation data; no effect on AMT, setups or signals.
The sample timestamp is the observation time, never a candle's future close.
"""
from __future__ import annotations

from collections import deque
from pathlib import Path
import json
from threading import RLock
from typing import Any, Mapping

LEVEL_KEYS = ("vwap", "vah", "val", "vpoc", "ib_high", "ib_low")


def sample_from_context(context: Mapping[str, Any], observed_ts: int, source: str = "OBSERVED") -> dict[str, Any] | None:
    if not isinstance(context, Mapping) or context.get("available") is not True or context.get("status") != "AVAILABLE":
        return None
    def val(key: str) -> float | None:
        raw = context.get(key)
        if raw is None or isinstance(raw, bool):
            return None
        try:
            v = float(raw)
            if not (-1e10 < v < 1e10):
                return None
            return round(v, 5)
        except (TypeError, ValueError):
            return None
    session = context.get("session_date")
    if not isinstance(session, str) or not session:
        return None
    # Completed IB is price-derived and may remain valid when volume lineage
    # suppresses the developing profile and VWAP.
    ib_available = context.get("ib_available") is True
    if not any(val(key) is not None for key in ("vwap", "vah", "val", "vpoc")) and not (
        ib_available and val("ib_high") is not None and val("ib_low") is not None
    ):
        return None
    result: dict[str, Any] = {
        "ts": int(observed_ts), "session_date": session,
        "source": source, "session_coverage": context.get("session_coverage", "UNKNOWN"),
        "profile_method": context.get("profile_method"),
        "profile_quality": context.get("profile_quality", "UNKNOWN"),
        "unallocated_volume": context.get("unallocated_volume", 0),
    }
    for key in LEVEL_KEYS:
        result[key] = val(key) if key not in ("ib_high", "ib_low") or ib_available else None
    return result


class AnalystLevelTrail:
    """Stores bounded distinct observations; singleton shared by all live pages."""
    def __init__(self, interval_ms: int = 15_000, max_points: int = 2400, storage_dir: Path | None = None):
        self.interval_ms = max(1000, int(interval_ms))
        self.points: deque[dict[str, Any]] = deque(maxlen=max(20, int(max_points)))
        self.lock = RLock()
        self.storage_dir = Path(storage_dir) if storage_dir else None
        self.persist_errors = 0

    def _path(self, day: str) -> Path:
        if len(day) != 10 or not (day[:4].isdigit() and day[5:7].isdigit() and day[8:10].isdigit()):
            raise ValueError("invalid session date")
        if self.storage_dir is None:
            raise RuntimeError("storage disabled")
        return self.storage_dir / f"amt_trail_{day}.jsonl"

    def load_day(self, day: str) -> int:
        """Restore actual observed values, not fabricated intraday trajectories."""
        if self.storage_dir is None:
            return 0
        path = self._path(day)
        if not path.is_file():
            return 0
        found: dict[int, dict[str, Any]] = {}
        try:
            with path.open("r", encoding="utf-8") as file:
                for line in file:
                    try:
                        row = json.loads(line)
                        if row.get("session_date") != day or row.get("source") != "OBSERVED":
                            continue
                        point = sample_from_context({**row, "available": True, "status": "AVAILABLE",
                                                     "ib_available": row.get("ib_high") is not None and row.get("ib_low") is not None},
                                                    int(row["ts"]), "OBSERVED")
                        if point:
                            found[point["ts"]] = point
                    except (ValueError, TypeError, KeyError):
                        continue
        except OSError:
            self.persist_errors += 1
            return 0
        with self.lock:
            self.points.clear()
            self.points.extend(found[ts] for ts in sorted(found)[-self.points.maxlen:])
        return len(self.points)

    def observe(self, context: Mapping[str, Any], timestamp_ms: int) -> bool:
        point = sample_from_context(context, timestamp_ms)
        if point is None:
            return False
        with self.lock:
            latest = self.points[-1] if self.points else None
            if latest and latest["session_date"] != point["session_date"]:
                self.points.clear()
                latest = None
            if latest and point["ts"] <= latest["ts"]:
                return False
            if latest and point["ts"] - latest["ts"] < self.interval_ms:
                return False
            self.points.append(point)
            if self.storage_dir is not None:
                try:
                    path=self._path(point["session_date"])
                    path.parent.mkdir(parents=True, exist_ok=True)
                    with path.open("a", encoding="utf-8") as file:
                        file.write(json.dumps(point, separators=(",", ":")) + "\n")
                except (OSError, ValueError):
                    # Chart diagnostics never interrupt futures ingestion.
                    self.persist_errors += 1
            return True

    def seed_completed_bars(self, bars: list[Mapping[str, Any]], session_date: str) -> int:
        """Coarse true 5m-close checkpoints before finer observed journal history."""
        prepared: list[dict[str, Any]] = []
        for bar in sorted(bars, key=lambda b: int(b.get("end_ts_ms") or 0)):
            ts = int(bar.get("closed_at_ms") or bar.get("end_ts_ms") or 0)
            if not ts or not bar.get("closed"):
                continue
            point = sample_from_context({
                "available": True, "status": "AVAILABLE", "session_date": session_date,
                "vwap": bar.get("developing_vwap"), "vah": bar.get("developing_vah"),
                "val": bar.get("developing_val"), "vpoc": bar.get("developing_vpoc"),
                "session_coverage": "HISTORICAL_CHECKPOINT_ONLY",
                "profile_method": "FUTURES_CUMULATIVE_VOLUME_INCREMENT_ALLOCATED_TO_PACKET_LTP",
            }, ts, "RECOVERED_5M_CLOSE")
            if point:
                prepared.append(point)
        with self.lock:
            current = list(self.points)
            if current and current[-1]["session_date"] != session_date:
                return 0
            first_observed = min((r["ts"] for r in current if r["source"] == "OBSERVED"), default=float("inf"))
            existing_ts = {r["ts"] for r in current}
            before = [p for p in prepared if p["ts"] < first_observed and p["ts"] not in existing_ts]
            merged = {p["ts"]: p for p in before}
            merged.update({p["ts"]: p for p in current})
            self.points.clear()
            self.points.extend(merged[ts] for ts in sorted(merged)[-self.points.maxlen:])
            return len(before)

    def snapshot(self, limit: int = 2400) -> dict[str, Any]:
        with self.lock:
            values = list(self.points)[-max(1, min(int(limit), 2400)):]
        return {"type": "analyst_amt_levels", "schema_version": "NIFTYFlow-AMT-Trail-V1",
                "session_date": values[-1]["session_date"] if values else None,
                "sampling_interval_ms": self.interval_ms,
                "points": values, "observed_count": sum(x["source"] == "OBSERVED" for x in values),
                "checkpoint_count": sum(x["source"] != "OBSERVED" for x in values),
                "persist_errors": self.persist_errors}
