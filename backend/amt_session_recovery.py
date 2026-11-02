"""Phase 4.0.1 current-session futures-only recovery.

Call BEFORE starting the live adapter; no DOM work and no live order actions.
"""
from __future__ import annotations

from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from .engine import TradeEngine
from .replay_engine import list_parquet_files, dataframe_records, normalize_futures_packet

IST = timezone(timedelta(hours=5, minutes=30))


def restore_current_session(amt_engine, futures_dir: Path, day: str,
                            *, cutoff_ms: int, max_files: int = 600) -> dict[str, Any]:
    files = list_parquet_files(futures_dir, "futures_")
    if len(files) > max_files:
        return {"status": "NOT_RESTORED", "reason": "TOO_MANY_FILES", "files": len(files)}
    if not files:
        return {"status": "NO_ARCHIVE", "files": 0, "packets": 0}
    counters = Counter()
    items = []
    try:
        for f in files:
            for row in dataframe_records(f):
                normalized = normalize_futures_packet(row, counters)
                if normalized is None:
                    continue
                ts, payload = normalized
                if ts > cutoff_ms or datetime.fromtimestamp(ts / 1000, tz=IST).date().isoformat() != day:
                    continue
                items.append((ts, payload))
    except Exception as exc:
        return {"status": "NOT_RESTORED", "reason": type(exc).__name__, "files": len(files)}
    if not items:
        return {"status": "NO_VALID_PACKETS", "files": len(files), "packets": 0}
    if any(b[1]['_replay_source_ns'] < a[1]['_replay_source_ns'] for a,b in zip(items,items[1:])):
        amt_engine.mark_volume_unknown('SOURCE_ORDER_REVERSAL')
        return {"status": "NOT_RESTORED", "reason": "SOURCE_ORDER_REVERSAL", "files": len(files)}
    # Avoid duplicate packets from overlapping Parquet parts. Equal timestamps
    # with DIFFERENT content are preserved because they can represent trades.
    seen = set()
    trade = TradeEngine()
    normalized_trades = []
    for ts, payload in items:
        # Optional source provenance must not turn an old/new copy of the same
        # observation into an additional trade during recovery.
        key = (ts, repr(sorted((k, v) for k, v in payload.items() if k != "ltt_raw_epoch")))
        if key in seen:
            continue
        seen.add(key)
        raw = dict(payload)
        raw["__replay_timestamp_ms"] = ts
        normalized_trades.append(trade.apply(raw))
    outcome = amt_engine.replace_current_from_backfill(normalized_trades, expected_date=day)
    return {"status": "RESTORED", "files": len(files), "packets": len(normalized_trades), **outcome}
