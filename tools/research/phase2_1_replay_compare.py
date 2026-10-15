"""
Phase 2.1 Liquidity Zone lifecycle/accounting replay comparator.

Runs the SAME reconstructed 200-level depth stream through two zone engines:
  1) legacy_v0_8_lifecycle=True  -> reproduces the pre-fix accounting semantics
  2) legacy_v0_8_lifecycle=False -> hardened Phase 2.1 semantics

The comparison is intentionally depth-only. The Phase 2.1 bug is local to
liquidity-zone lifecycle accounting, so rerunning Futures/Spot/Event Engine is
unnecessary and would make the audit much slower without adding evidence.
"""

from __future__ import annotations

import argparse
import csv
import json
import time
from collections import Counter
from datetime import datetime, time as dt_time, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, Iterator, List, Mapping, Optional, Tuple

from backend.liquidity_zone_engine import LiquidityZoneEngineV1, LiquidityZoneEngineConfig
from backend.replay_engine import iter_depth_books, list_parquet_files

IST = timezone(timedelta(hours=5, minutes=30))
VERSION = "NIFTYFlow-Phase2.1-Replay-Comparison-V1"


def parse_cli_time(value: str) -> dt_time:
    try:
        hour, minute = value.strip().split(":", 1)
        return dt_time(int(hour), int(minute))
    except Exception as exc:
        raise argparse.ArgumentTypeError(f"invalid HH:MM time: {value}") from exc


def session_bounds(date_text: str, start: str, end: str) -> Tuple[int, int]:
    try:
        d = datetime.strptime(date_text, "%Y-%m-%d").date()
    except ValueError as exc:
        raise SystemExit(f"Invalid --date: {date_text}; expected YYYY-MM-DD") from exc
    start_dt = datetime.combine(d, parse_cli_time(start), tzinfo=IST)
    end_dt = datetime.combine(d, parse_cli_time(end), tzinfo=IST)
    if end_dt <= start_dt:
        raise SystemExit("--end must be after --start")
    return int(start_dt.timestamp() * 1000), int(end_dt.timestamp() * 1000)


def pct_reduction(legacy: float, fixed: float) -> Optional[float]:
    if legacy == 0:
        return None
    return 100.0 * (legacy - fixed) / legacy


def write_csv(path: Path, rows: Iterable[Mapping[str, Any]], fieldnames: List[str]) -> None:
    with path.open("w", newline="", encoding="utf-8") as fp:
        writer = csv.DictWriter(fp, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def compare(
    date_text: str,
    depth_dir: Path,
    output_dir: Path,
    start: str,
    end: str,
    max_files: Optional[int] = None,
    progress_every: int = 5000,
) -> Dict[str, Any]:
    start_ms, end_ms = session_bounds(date_text, start, end)
    files = list_parquet_files(depth_dir, "depth200_", max_files)
    if not files:
        raise SystemExit(f"No depth200_*.parquet files found in {depth_dir}")

    source_stats: Counter = Counter()
    legacy = LiquidityZoneEngineV1(
        LiquidityZoneEngineConfig(),
        legacy_v0_8_lifecycle=True,
        lifecycle_history_max=20000,
    )
    hardened = LiquidityZoneEngineV1(
        LiquidityZoneEngineConfig(),
        legacy_v0_8_lifecycle=False,
        lifecycle_history_max=20000,
    )

    output_dir.mkdir(parents=True, exist_ok=True)
    started = time.monotonic()
    processed = 0
    skipped_outside = 0
    for record in iter_depth_books(files, source_stats):
        ts = int(record.timestamp_ms)
        if ts < start_ms or ts > end_ms:
            skipped_outside += 1
            continue
        book = record.payload
        legacy.on_book(book)
        hardened.on_book(book)
        processed += 1
        if progress_every and processed % progress_every == 0:
            elapsed = max(0.001, time.monotonic() - started)
            rate = processed / elapsed
            print(f"Processed {processed:,} depth snapshots | {rate:,.0f} books/s", flush=True)

    elapsed = time.monotonic() - started

    legacy_audit = legacy.lifecycle_audit()
    hardened_audit = hardened.lifecycle_audit()

    metric_names = [
        "zones_created",
        "zones_removed",
        "zones_crossed",
        "zones_stale_pruned",
        "zones_cap_pruned",
        "level_missing_observations",
        "terminal_zone_reappearances",
        "zones_became_strong",
        "zones_became_weakening",
        "zone_state_transitions",
        "lifecycle_events_recorded",
    ]

    metric_rows: List[Dict[str, Any]] = []
    for name in metric_names:
        lv = int(legacy_audit.get(name, 0))
        hv = int(hardened_audit.get(name, 0))
        reduction = pct_reduction(lv, hv)
        metric_rows.append({
            "metric": name,
            "legacy_v0_8": lv,
            "hardened_v2_1": hv,
            "delta_hardened_minus_legacy": hv - lv,
            "legacy_to_hardened_reduction_pct": "" if reduction is None else round(reduction, 4),
        })

    write_csv(
        output_dir / "zone_lifecycle_comparison.csv",
        metric_rows,
        ["metric", "legacy_v0_8", "hardened_v2_1", "delta_hardened_minus_legacy", "legacy_to_hardened_reduction_pct"],
    )

    lifecycle_fields = [
        "timestamp_ms", "zone_id", "side", "price", "state_from", "state_to",
        "reason", "score", "current_qty", "missing_books", "interactions", "replenishment_cycles",
    ]
    write_csv(output_dir / "legacy_lifecycle_tail.csv", legacy.lifecycle_history_snapshot(20000), lifecycle_fields)
    write_csv(output_dir / "hardened_lifecycle_tail.csv", hardened.lifecycle_history_snapshot(20000), lifecycle_fields)

    legacy_stats = dict(legacy.stats)
    hardened_stats = dict(hardened.stats)
    summary = {
        "comparison_version": VERSION,
        "date": date_text,
        "start": start,
        "end": end,
        "runtime_seconds": round(elapsed, 3),
        "depth_files": [str(x) for x in files],
        "depth_files_count": len(files),
        "processed_depth_snapshots": processed,
        "skipped_depth_snapshots_outside_window": skipped_outside,
        "source_reader_stats": dict(source_stats),
        "legacy": {
            "audit": legacy_audit,
            "health": legacy.health(),
        },
        "hardened": {
            "audit": hardened_audit,
            "health": hardened.health(),
        },
        "key_findings": {
            "zones_removed_legacy": int(legacy_audit["zones_removed"]),
            "zones_removed_hardened": int(hardened_audit["zones_removed"]),
            "zones_removed_reduction_pct": pct_reduction(
                int(legacy_audit["zones_removed"]),
                int(hardened_audit["zones_removed"]),
            ),
            "terminal_reappearances_hardened": int(hardened_audit["terminal_zone_reappearances"]),
            "stale_pruned_hardened": int(hardened_audit["zones_stale_pruned"]),
        },
    }
    (output_dir / "comparison_summary.json").write_text(
        json.dumps(summary, indent=2, default=str), encoding="utf-8"
    )

    print("=" * 88)
    print("NIFTYFlow Phase 2.1 Replay Comparison")
    print("=" * 88)
    print(f"Date             : {date_text}")
    print(f"Time window      : {start} - {end} IST")
    print(f"Depth files      : {len(files)}")
    print(f"Depth snapshots  : {processed:,}")
    print(f"Runtime          : {elapsed:.2f}s")
    print()
    print("METRIC                         LEGACY v0.8      HARDENED v2.1")
    print("-" * 72)
    for row in metric_rows:
        print(f"{row['metric']:<30} {int(row['legacy_v0_8']):>13,} {int(row['hardened_v2_1']):>16,}")
    print()
    print(f"REMOVAL REDUCTION  : {summary['key_findings']['zones_removed_reduction_pct']}")
    print(f"OUTPUT             : {output_dir}")
    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description="Compare legacy v0.8 vs hardened Phase 2.1 zone lifecycle/accounting on the same depth replay.")
    parser.add_argument("--date", required=True)
    parser.add_argument("--depth-dir", type=Path)
    parser.add_argument("--output-dir", type=Path)
    parser.add_argument("--start", default="09:15")
    parser.add_argument("--end", default="15:40")
    parser.add_argument("--max-files", type=int, default=None)
    parser.add_argument("--progress-every", type=int, default=5000)
    args = parser.parse_args()

    project_root = Path(__file__).resolve().parents[2]
    date_parts = args.date.split("-")
    if len(date_parts) != 3:
        raise SystemExit("--date must be YYYY-MM-DD")
    year, month, day = date_parts
    depth_dir = args.depth_dir or (project_root / "data" / "nifty" / "depth_200" / year / month / day)
    output_dir = args.output_dir or (project_root / "replay_comparisons" / args.date / "phase2_1")

    compare(args.date, depth_dir, output_dir, args.start, args.end, args.max_files, args.progress_every)


if __name__ == "__main__":
    main()
