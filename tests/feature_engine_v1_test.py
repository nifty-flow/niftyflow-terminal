from __future__ import annotations

import unittest

from backend.feature_engine import (
    FeatureEngineConfig,
    UnifiedFeatureEngineV1,
)


class UnifiedFeatureEngineV1Tests(unittest.TestCase):
    def setUp(self) -> None:
        self.engine = UnifiedFeatureEngineV1(
            FeatureEngineConfig(
                tick_size=0.05,
                top_depth_levels=2,
                flow_window_ms=10_000,
                max_price_reference_lag_ms=2_000,
                max_book_age_ms=2_000,
                max_flow_age_ms=2_000,
                max_spot_age_ms=5_000,
                max_liquidity_age_ms=2_000,
                max_event_age_ms=10_000,
            )
        )

    def test_book_features_and_nearest_liquidity_zones(self) -> None:
        self.engine.on_book({
            "timestamp_ms": 1_000,
            "bids": {99.95: 20, 99.90: 30, 99.85: 100},
            "asks": {100.05: 10, 100.10: 20, 100.15: 500},
        })
        self.engine.on_trade({
            "type": "trade", "ts": 1_000, "ltp": 100.05,
            "classification": "buy", "volume_delta": 10,
            "cvd": 10, "estimated_delta": 10, "volume": 1_000,
            "quantity_confidence": "HIGH", "quantity_evidence_class": "SINGLE_TRADE_CONSISTENT",
            "quote_integrity": "VALID", "unknown_volume": 0,
        })
        self.engine.on_liquidity({
            "type": "liquidity_zones", "ts": 1_000,
            "zones": [
                {"zone_id": 1, "side": "BID", "price": 99.95, "state": "STRONG", "score": 75,
                 "current_qty": 20, "persistence_ms": 5_000, "replenishment_cycles": 2, "reduction_events": 1},
                {"zone_id": 2, "side": "ASK", "price": 100.10, "state": "DEVELOPING", "score": 55,
                 "current_qty": 15, "persistence_ms": 3_000, "replenishment_cycles": 0, "reduction_events": 2},
            ],
        })

        state = self.engine.snapshot(1_000, record=False)
        self.assertEqual(state["schema_version"], "NIFTYFlow-MarketState-V1.5")
        self.assertAlmostEqual(state["mid"], 100.0)
        self.assertAlmostEqual(state["spread_ticks"], 2.0)
        self.assertEqual(state["spread_status"], "NORMAL")
        # Only the nearest two price levels per side are considered.
        self.assertAlmostEqual(state["book_features"]["imbalance_top_n"], 20 / 80)
        self.assertEqual(state["strong_bid_zone_count"], 1)
        self.assertEqual(state["strong_ask_zone_count"], 0)
        self.assertAlmostEqual(state["nearest_bid_zone"]["distance_ticks"], 2.0)
        self.assertEqual(state["nearest_ask_zone"]["zone_id"], 2)
        self.assertIsNone(state["vpoc"])
        self.assertEqual(state["context_status"]["amt_5m"], "NO_SESSION_DATA")

    def test_flow_window_and_causal_price_displacement(self) -> None:
        self.engine.on_trade({
            "type": "trade", "ts": 1_000, "ltp": 100.00,
            "classification": "buy", "volume_delta": 10,
            "cvd": 10, "estimated_delta": 10, "volume": 100,
            "quantity_confidence": "HIGH", "quantity_evidence_class": "SINGLE_TRADE_CONSISTENT",
            "quote_integrity": "VALID", "unknown_volume": 0,
        })
        self.engine.on_trade({
            "type": "trade", "ts": 2_000, "ltp": 100.10,
            "classification": "sell", "volume_delta": 20,
            "cvd": -10, "estimated_delta": -10, "volume": 120,
            "quantity_confidence": "MEDIUM", "quantity_evidence_class": "SMALL_INTERVAL",
            "quote_integrity": "VALID", "unknown_volume": 0,
        })
        state = self.engine.snapshot(2_000, record=False)
        self.assertEqual(state["delta"], -20)
        self.assertEqual(state["cvd"], -10)
        self.assertEqual(state["flow_direction"], "SELL")
        self.assertIsNone(state["flow_imbalance"])
        self.assertAlmostEqual(state["flow_imbalance_raw"], -1 / 3, places=5)
        self.assertEqual(state["flow_imbalance_status"], "INSUFFICIENT_OBSERVATIONS")
        self.assertIsNone(state["delta_rate"])
        self.assertEqual(state["delta_rate_status"], "INSUFFICIENT_OBSERVATIONS")
        self.assertAlmostEqual(state["delta_rate_raw"], -1.0)
        self.assertEqual(state["flow_features"]["directional_observations"], 2)
        self.assertEqual(state["latest_packet_status"], "CLASSIFIED_SELL")
        self.assertTrue(state["flow_features"]["cvd_and_estimated_delta_equal"])
        self.assertIn("not independent confirmation", state["flow_semantics"]["estimated_delta"])
        self.assertAlmostEqual(state["displacement"]["1s"]["ticks"], 2.0)
        self.assertEqual(state["displacement"]["5s"]["ticks"], None)

    def test_flow_imbalance_requires_minimum_directional_observations(self) -> None:
        for ts, side, qty in [
            (1_000, "buy", 10),
            (2_000, "buy", 10),
            (3_000, "buy", 10),
            (4_000, "sell", 5),
            (5_000, "sell", 5),
        ]:
            self.engine.on_trade({
                "ts": ts, "ltp": 100.0, "classification": side,
                "volume_delta": qty, "cvd": 0, "estimated_delta": 0,
                "quantity_confidence": "HIGH", "quantity_evidence_class": "SINGLE_TRADE_CONSISTENT",
            })
        state = self.engine.snapshot(5_000, record=False)
        self.assertEqual(state["flow_imbalance_status"], "READY")
        self.assertAlmostEqual(state["flow_imbalance"], 0.5)
        self.assertAlmostEqual(state["flow_imbalance_raw"], 0.5)
        self.assertEqual(state["flow_window_direction"], "BUY")
        self.assertEqual(state["delta_rate_status"], "READY")
        self.assertAlmostEqual(state["delta_rate"], 2.0)

    def test_same_millisecond_packets_do_not_fake_minimum_observation_count(self) -> None:
        for side, qty in [("buy", 10), ("buy", 10), ("buy", 10), ("sell", 5), ("sell", 5)]:
            self.engine.on_trade({
                "ts": 1_000, "ltp": 100.0, "classification": side,
                "volume_delta": qty, "cvd": 0, "estimated_delta": 0,
            })
        state = self.engine.snapshot(1_000, record=False)
        self.assertEqual(state["flow_features"]["directional_observations"], 1)
        self.assertEqual(state["flow_imbalance_status"], "INSUFFICIENT_OBSERVATIONS")
        self.assertIsNone(state["flow_imbalance"])

    def test_wide_spread_and_crossed_book_are_explicit_quality_flags(self) -> None:
        self.engine.on_book({"timestamp_ms": 1_000, "bids": {100.0: 20}, "asks": {102.0: 10}})
        wide = self.engine.snapshot(1_000, record=False)
        self.assertEqual(wide["spread_ticks"], 40.0)
        self.assertEqual(wide["spread_status"], "VERY_WIDE")
        self.assertIn("VERY_WIDE_SPREAD", wide["data_quality"]["quality_flags"])

        self.engine.on_book({"timestamp_ms": 2_000, "bids": {102.0: 20}, "asks": {100.0: 10}})
        crossed = self.engine.snapshot(2_000, record=False)
        self.assertEqual(crossed["spread_status"], "CROSSED")
        self.assertIn("CROSSED_BOOK", crossed["data_quality"]["quality_flags"])

    def test_event_is_not_visible_before_its_available_timestamp(self) -> None:
        event = {
            "engine_event_id": 44,
            "anchor_timestamp_ms": 1_500,
            "finalized_timestamp_ms": 3_000,
            "classification": "CONTINUATION_CANDIDATE",
            "direction": "BUY",
            "event_side": "ASK",
            "event_price": 100.0,
            "absorption_score": 4,
            "exhaustion_score": 3,
            "continuation_score": 8,
            "absorption_strength": "LOW",
            "exhaustion_strength": "LOW",
            "continuation_strength": "HIGH",
            "causal_window_complete": True,
            "evidence_basis": "CAUSAL_2S_ONLY",
        }
        self.engine.on_event(event)
        before = self.engine.snapshot(2_999, record=False)
        self.assertIsNone(before["latest_event"])
        at_available_time = self.engine.snapshot(3_000, record=False)
        self.assertEqual(at_available_time["latest_event"]["event_id"], "44")
        self.assertEqual(at_available_time["continuation"]["score"], 8)
        self.assertEqual(at_available_time["continuation"]["evidence_status"], "CANDIDATE")
        self.assertEqual(at_available_time["continuation"]["component_strength"], "HIGH")
        self.assertEqual(at_available_time["absorption"]["strength"], "UNCONFIRMED")
        self.assertIn("not a confirmed", at_available_time["continuation"]["interpretation"])
        self.engine.on_event(event)
        self.assertEqual(self.engine.health()["stats"]["duplicate_events_ignored"], 1)

    def test_stale_sources_are_flagged_and_future_sources_are_hidden(self) -> None:
        self.engine.on_book({"timestamp_ms": 5_000, "bids": {99.95: 10}, "asks": {100.05: 20}})
        self.engine.on_trade({"ts": 6_000, "ltp": 100.05, "classification": "unknown", "cvd": 0})
        future_state = self.engine.snapshot(5_500, record=False)
        self.assertIsNone(future_state["futures"])
        self.assertIsNone(future_state["volume"])
        self.assertFalse(future_state["availability"]["flow"])
        stale_state = self.engine.snapshot(10_000, record=False)
        self.assertFalse(stale_state["availability"]["book"])
        self.assertFalse(stale_state["availability"]["flow"])
        self.assertEqual(stale_state["data_quality"]["source_status"]["flow"], "STALE")

    def test_out_of_order_source_updates_do_not_rewind_state(self) -> None:
        self.engine.on_book({"timestamp_ms": 2_000, "bids": {100.0: 20}, "asks": {100.1: 10}})
        self.engine.on_book({"timestamp_ms": 1_000, "bids": {90.0: 20}, "asks": {90.1: 10}})
        state = self.engine.snapshot(2_000, record=False)
        self.assertEqual(state["source_timestamps_ms"]["book"], 2_000)
        self.assertAlmostEqual(state["best_bid"], 100.0)
        self.assertEqual(self.engine.health()["stats"]["out_of_order_updates_ignored"], 1)

    def test_strong_component_score_is_not_event_strength_without_matching_classification(self) -> None:
        self.engine.on_event({
            "engine_event_id": 88,
            "anchor_timestamp_ms": 1_000,
            "finalized_timestamp_ms": 3_000,
            "classification": "NO_CLEAR_EVIDENCE",
            "direction": "BUY",
            "event_side": "ASK",
            "event_price": 100.0,
            "absorption_score": 11,
            "exhaustion_score": 4,
            "continuation_score": 4,
            "absorption_strength": "STRONG",
            "exhaustion_strength": "DEVELOPING",
            "continuation_strength": "DEVELOPING",
            "causal_window_complete": True,
            "evidence_basis": "CAUSAL_2S_ONLY",
        })
        state = self.engine.snapshot(3_000, record=False)
        self.assertEqual(state["absorption"]["component_strength"], "STRONG")
        self.assertEqual(state["absorption"]["strength"], "UNCONFIRMED")
        self.assertEqual(state["absorption"]["evidence_status"], "NO_CLEAR_EVIDENCE")

    def test_partial_window_candidate_is_not_promoted_to_effective_strength(self) -> None:
        self.engine.on_event({
            "engine_event_id": 89,
            "anchor_timestamp_ms": 1_000,
            "finalized_timestamp_ms": 2_000,
            "classification": "ABSORPTION_CANDIDATE",
            "direction": "SELL",
            "event_side": "BID",
            "event_price": 100.0,
            "absorption_score": 12,
            "exhaustion_score": 3,
            "continuation_score": 2,
            "absorption_strength": "STRONG",
            "exhaustion_strength": "LOW",
            "continuation_strength": "LOW",
            "causal_window_complete": False,
            "evidence_basis": "PARTIAL_CAUSAL_WINDOW",
        })
        state = self.engine.snapshot(2_000, record=False)
        self.assertEqual(state["absorption"]["component_strength"], "STRONG")
        self.assertEqual(state["absorption"]["strength"], "UNCONFIRMED")
        self.assertEqual(state["absorption"]["evidence_status"], "PARTIAL_OR_UNKNOWN_WINDOW")


if __name__ == "__main__":
    unittest.main(verbosity=2)
