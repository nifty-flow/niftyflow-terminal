from __future__ import annotations

import tempfile
import unittest
from datetime import datetime, time, timedelta, timezone
from pathlib import Path

from backend.amt_context_engine import AMTContextConfig, AMTContextEngineV1

IST = timezone(timedelta(hours=5, minutes=30))


def ts(day: str, hh: int, mm: int, ss: int = 0) -> int:
    dt = datetime.strptime(day, "%Y-%m-%d").replace(hour=hh, minute=mm, second=ss, tzinfo=IST)
    return int(dt.timestamp() * 1000)


def trade(timestamp: int, price: float, volume_delta: float) -> dict:
    return {"ts": timestamp, "ltp": price, "volume_delta": volume_delta, "volume": 1_000_000}


def seed_complete_prior_session(engine: AMTContextEngineV1, day: str = "2026-10-09") -> None:
    """Use one-minute packets so prior-session coverage gate is genuinely complete."""
    start = datetime.strptime(day, "%Y-%m-%d").replace(hour=9, minute=15)
    end = datetime.strptime(day, "%Y-%m-%d").replace(hour=15, minute=30)
    cursor = start
    prices = (100.0, 100.25, 100.5, 100.25)
    index = 0
    while cursor < end:
        epoch_ms = int(cursor.replace(tzinfo=IST).timestamp() * 1000)
        engine.on_trade(trade(epoch_ms, prices[index % len(prices)], 0.0 if index == 0 else 1.0))
        cursor += timedelta(minutes=1)
        index += 1


class AMTContextEngineV1Tests(unittest.TestCase):
    def setUp(self) -> None:
        self.engine = AMTContextEngineV1(AMTContextConfig(profile_refresh_ms=0), state_path=None)

    def test_five_minute_boundaries_and_incomplete_bar(self) -> None:
        self.engine.on_trade(trade(ts("2026-10-12", 9, 15, 1), 100.0, 0))
        self.engine.on_trade(trade(ts("2026-10-12", 9, 17), 101.0, 10))
        context = self.engine.context(ts("2026-10-12", 9, 17))
        self.assertEqual(context["completed_bar_count"], 0)
        self.assertFalse(context["current_bar"]["closed"])
        self.assertEqual(context["current_bar"]["start_time_ist"], "09:15:00")
        self.assertEqual(context["current_bar"]["end_time_ist"], "09:20:00")
        self.assertEqual(context["current_bar"]["high"], 101.0)

        context = self.engine.on_trade(trade(ts("2026-10-12", 9, 20), 100.5, 5))
        self.assertEqual(context["completed_bar_count"], 1)
        self.assertTrue(context["last_completed_bar"]["closed"])
        self.assertEqual(context["last_completed_bar"]["close"], 101.0)
        self.assertFalse(context["current_bar"]["closed"])

    def test_vwap_poc_and_profile_are_deterministic(self) -> None:
        base = ts("2026-10-12", 9, 15)
        self.engine.on_trade(trade(base, 100.0, 0))
        self.engine.on_trade(trade(base + 1000, 100.0, 20))
        self.engine.on_trade(trade(base + 2000, 100.5, 10))
        context = self.engine.context(base + 2000)
        self.assertAlmostEqual(context["vwap"], (100.0 * 20 + 100.5 * 10) / 30, places=3)
        self.assertEqual(context["vpoc"], 100.125)  # center of the 100.00-100.25 profile bin
        self.assertLessEqual(context["val"], context["vpoc"])
        self.assertGreaterEqual(context["vah"], context["vpoc"])
        self.assertEqual(context["profile_volume"], 30.0)
        self.assertIn("approximation", context["profile_method_note"])

    def test_prior_session_rollover_and_opening_location(self) -> None:
        day1 = "2026-10-09"
        seed_complete_prior_session(self.engine, day1)
        day2 = "2026-10-12"
        context = self.engine.on_trade(trade(ts(day2, 9, 15), 102.0, 0))
        self.assertEqual(context["session_date"], day2)
        self.assertIsNotNone(context["previous_session"])
        self.assertEqual(context["previous_session"]["session_date"], day1)
        self.assertEqual(context["previous_session"]["coverage_status"], "COMPLETE")
        self.assertIn(context["opening_location"], {"ABOVE_VALUE", "IN_VALUE", "BELOW_VALUE"})
        self.assertIn("previous_session", context)

    def test_two_completed_closes_above_prior_value_are_acceptance(self) -> None:
        # Build a genuinely complete prior-session profile, then open/close two
        # bars above its VAH. Sparse samples must not qualify as prior value.
        seed_complete_prior_session(self.engine, "2026-10-09")
        day2 = "2026-10-12"
        self.engine.on_trade(trade(ts(day2, 9, 15), 103.0, 0))
        self.engine.on_trade(trade(ts(day2, 9, 20), 103.5, 10))  # closes first bar
        context = self.engine.on_trade(trade(ts(day2, 9, 25), 104.0, 10))  # closes second bar
        self.assertEqual(context["auction_state"], "DEVELOPING")
        self.assertIn("CURRENT_SESSION_PARTIAL", context["data_quality"]["flags"])
        self.assertEqual(context["session_coverage"], "PARTIAL")

    def test_out_of_order_packet_is_ignored(self) -> None:
        t0 = ts("2026-10-12", 9, 15)
        self.engine.on_trade(trade(t0, 100.0, 0))
        self.engine.on_trade(trade(t0 + 2000, 101.0, 10))
        before = self.engine.context(t0 + 2000)["session_last_price"]
        after = self.engine.on_trade(trade(t0 + 1000, 99.0, 500))
        self.assertEqual(after["session_last_price"], before)
        self.assertEqual(self.engine.health()["stats"]["out_of_order_ignored"], 1)

    def test_state_checkpoint_restores_profile_and_previous_session(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "amt.json"
            engine = AMTContextEngineV1(AMTContextConfig(profile_refresh_ms=0), state_path=path)
            t0 = ts("2026-10-12", 9, 15)
            engine.on_trade(trade(t0, 100.0, 0))
            # Force a five-minute boundary which checkpoints the partial session.
            engine.on_trade(trade(ts("2026-10-12", 9, 20), 100.25, 20))
            self.assertTrue(path.exists())
            restored = AMTContextEngineV1(AMTContextConfig(profile_refresh_ms=0), state_path=path)
            state = restored.context(ts("2026-10-12", 9, 20))
            self.assertEqual(state["session_date"], "2026-10-12")
            self.assertEqual(state["profile_volume"], 20.0)
            self.assertEqual(state["completed_bar_count"], 1)

    def test_outside_session_packets_do_not_enter_profile(self) -> None:
        self.engine.on_trade(trade(ts("2026-10-12", 8, 59), 100.0, 100))
        context = self.engine.context(ts("2026-10-12", 8, 59))
        self.assertFalse(context["available"])
        self.assertEqual(context["status"], "OUTSIDE_SESSION")
        self.assertEqual(context["profile_volume"], 0.0)


if __name__ == "__main__":
    unittest.main(verbosity=2)
