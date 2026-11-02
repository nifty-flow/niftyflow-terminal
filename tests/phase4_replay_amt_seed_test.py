from __future__ import annotations

import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

from backend.replay_engine import ReplayConfig, ReplayEngineV1
from backend.replay_timeline import _seed_previous_session_amt

IST = timezone(timedelta(hours=5, minutes=30))


def epoch_ms(day: str, hh: int, mm: int) -> int:
    dt = datetime.strptime(day, "%Y-%m-%d").replace(hour=hh, minute=mm, tzinfo=IST)
    return int(dt.timestamp() * 1000)


def prior_session_rows():
    """Full prior-session samples inside the unchanged 2.5s futures-age limit."""
    day = "2026-10-09"
    start = datetime.strptime(day, "%Y-%m-%d").replace(hour=9, minute=15, tzinfo=IST)
    end = datetime.strptime(day, "%Y-%m-%d").replace(hour=15, minute=30, tzinfo=IST)
    cursor = start
    rows = []
    i = 0
    prices = (100.0, 100.25, 100.5, 100.25)
    while cursor < end:
        rows.append({
            "received_at": int(cursor.timestamp() * 1000),
            "ltp": prices[i % len(prices)],
            "volume": i * 10,
            "ltq": 10,
        })
        cursor += timedelta(seconds=2)
        i += 1
    return rows


class Phase4ReplayAMTSeedTests(unittest.TestCase):
    def test_replay_seed_uses_nearest_prior_complete_session(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "futures_full"
            current_dir = root / "2026" / "10" / "12"
            config = ReplayConfig(
                date="2026-10-12",
                depth_dir=Path(td) / "depth_200" / "2026" / "10" / "12",
                futures_dir=current_dir,
            )
            replay = ReplayEngineV1()
            prior_file = root / "2026" / "10" / "09" / "futures_20261009_000.parquet"

            def list_files(directory: Path, prefix: str, limit=None):
                if directory == root / "2026" / "10" / "09":
                    return [prior_file]
                return []

            rows = prior_session_rows()
            with patch("backend.replay_timeline.list_parquet_files", side_effect=list_files), patch(
                "backend.replay_timeline.dataframe_records", side_effect=lambda _path: iter(rows)
            ):
                result = _seed_previous_session_amt(config, replay)

            self.assertEqual(result["status"], "SEEDED")
            self.assertEqual(result["session_date"], "2026-10-09")
            self.assertEqual(result["coverage_status"], "COMPLETE")
            self.assertEqual(result["packets"], len(rows))

            current = replay.amt_context_engine.on_trade({
                "ts": epoch_ms("2026-10-12", 9, 15),
                "ltp": 102.0,
                "volume_delta": 0.0,
            })
            self.assertEqual(current["previous_session"]["coverage_status"], "COMPLETE")
            self.assertEqual(current["opening_location"], "ABOVE_VALUE")

    def test_partial_nearest_session_is_not_replaced_by_older_session(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "futures_full"
            config = ReplayConfig(
                date="2026-10-12",
                depth_dir=Path(td) / "depth_200" / "2026" / "10" / "12",
                futures_dir=root / "2026" / "10" / "12",
            )
            replay = ReplayEngineV1()
            prior_file = root / "2026" / "10" / "09" / "futures_20261009_000.parquet"
            sparse_rows = [
                {"received_at": epoch_ms("2026-10-09", 9, 15), "ltp": 100.0, "volume": 0},
                {"received_at": epoch_ms("2026-10-09", 9, 30), "ltp": 101.0, "volume": 100},
            ]

            def list_files(directory: Path, prefix: str, limit=None):
                if directory == root / "2026" / "10" / "09":
                    return [prior_file]
                # Simulate an older session with files too. It must not be substituted.
                if directory == root / "2026" / "10" / "08":
                    return [root / "2026" / "10" / "08" / "futures_20261008_000.parquet"]
                return []

            with patch("backend.replay_timeline.list_parquet_files", side_effect=list_files), patch(
                "backend.replay_timeline.dataframe_records", side_effect=lambda _path: iter(sparse_rows)
            ):
                result = _seed_previous_session_amt(config, replay)

            self.assertEqual(result["status"], "SEEDED_PARTIAL")
            self.assertEqual(result["session_date"], "2026-10-09")
            self.assertEqual(result["coverage_status"], "PARTIAL")

            current = replay.amt_context_engine.on_trade({
                "ts": epoch_ms("2026-10-12", 9, 15),
                "ltp": 102.0,
                "volume_delta": 0.0,
            })
            self.assertEqual(current["opening_location"], "UNKNOWN")
            self.assertIn("PREVIOUS_SESSION_PARTIAL", current["data_quality"]["flags"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
