from pathlib import Path
from unittest.mock import patch

from tools.research import phase2_1_replay_compare as cmp
from backend.replay_engine import ReplayRecord


def book(ts, include_target=True, target_qty=2000):
    bids = {
        22500.0: target_qty,
        22499.95: 100,
        22499.90: 120,
        22499.85: 150,
    }
    if not include_target:
        bids.pop(22500.0)
    asks = {22505.0: 1800, 22505.05: 90, 22505.10: 110, 22505.15: 130}
    return {
        "timestamp_ms": ts,
        "best_bid": max(bids),
        "best_ask": min(asks),
        "bids": bids,
        "asks": asks,
    }


def fake_records(files, stats):
    import datetime as _dt
    base = int(_dt.datetime(2026, 1, 1, 9, 15, tzinfo=_dt.timezone(_dt.timedelta(hours=5, minutes=30))).timestamp() * 1000)
    rows = [
        ReplayRecord(base + 1000, 0, 1, "depth", book(base + 1000, True)),
        ReplayRecord(base + 2000, 0, 2, "depth", book(base + 2000, False)),
        ReplayRecord(base + 3000, 0, 3, "depth", book(base + 3000, False)),
        ReplayRecord(base + 4000, 0, 4, "depth", book(base + 4000, False)),
        ReplayRecord(base + 5000, 0, 5, "depth", book(base + 5000, False)),
    ]
    stats["depth_snapshots"] = len(rows)
    yield from rows


def test_comparison_demonstrates_accounting_fix(tmp_path: Path):
    depth_dir = tmp_path / "depth"
    depth_dir.mkdir(parents=True, exist_ok=True)
    output_dir = tmp_path / "out"
    with patch.object(cmp, "list_parquet_files", return_value=[depth_dir / "depth200_test.parquet"]), patch.object(cmp, "iter_depth_books", side_effect=fake_records):
        summary = cmp.compare("2026-01-01", depth_dir, output_dir, "00:00", "23:59", progress_every=0)

    legacy_removed = summary["legacy"]["audit"]["zones_removed"]
    fixed_removed = summary["hardened"]["audit"]["zones_removed"]
    assert legacy_removed > fixed_removed
    assert fixed_removed == 1
    assert summary["hardened"]["audit"]["level_missing_observations"] >= 1
    assert (output_dir / "comparison_summary.json").exists()
    assert (output_dir / "zone_lifecycle_comparison.csv").exists()
    assert (output_dir / "legacy_lifecycle_tail.csv").exists()
    assert (output_dir / "hardened_lifecycle_tail.csv").exists()


if __name__ == "__main__":
    test_comparison_demonstrates_accounting_fix(Path("/tmp/phase21_compare_test"))
    print("PASS test_comparison_demonstrates_accounting_fix")
    print("Phase 2.1 Replay Comparison tests: PASS")
