from __future__ import annotations

from backend.event_engine import EventEngineConfig, NIFTYFlowEventEngineV1


CFG = EventEngineConfig(
    tick_size=0.5,
    direct_window_ms=2000.0,
    max_book_age_ms=500.0,
    min_evidence_score=6,
)


def make_book(ts: float, ask_qty: float = 1000.0, bid_qty: float = 1000.0):
    return {
        "timestamp_ms": ts,
        "best_bid": 23000.0,
        "best_ask": 23000.5,
        "bids": {23000.0: bid_qty},
        "asks": {23000.5: ask_qty},
    }


def make_flow(ts: float, volume: float = 800.0):
    return {
        "timestamp_ms": ts,
        "direction": "BUY",
        "price": 23000.5,
        "volume": volume,
        "quantity_confidence": "HIGH",
        "quantity_class": "SINGLE_TRADE_CONSISTENT",
        "ltp": 23000.5,
    }


def test_exact_boundary_book_is_included() -> None:
    engine = NIFTYFlowEventEngineV1(CFG)
    engine.on_flow(make_flow(1_000_000), make_book(999_900))

    # The exact expiry boundary belongs to the causal window and must be
    # observed before finalization.
    emitted = engine.on_book(make_book(1_002_000, ask_qty=600.0))
    assert len(emitted) == 1
    event = emitted[0]
    assert event["displayed_reduction_quantity"] == 400.0
    assert event["price_sample_count"] == 1
    assert event["causal_window_complete"] is True
    assert event["finalization_reason"] == "window_expired"


def test_exact_boundary_price_is_included() -> None:
    engine = NIFTYFlowEventEngineV1(CFG)
    engine.on_flow(make_flow(2_000_000), make_book(1_999_900))
    emitted = engine.on_price({"timestamp_ms": 2_002_000, "ltp": 23002.5})
    assert len(emitted) == 1
    event = emitted[0]
    assert event["price_2s_ltp"] == 23002.5
    assert event["price_2s_ticks"] == 4.0


def test_future_causal_book_is_rejected() -> None:
    engine = NIFTYFlowEventEngineV1(CFG)
    emitted = engine.on_flow(make_flow(3_000_000), make_book(3_000_100))
    assert emitted == []
    assert engine.pending_events_count() == 0 if hasattr(engine, "pending_events_count") else len(engine.pending) == 0
    assert engine.stats["future_book_rejected"] == 1
    assert engine.stats["flow_missing_book"] == 1


def test_out_of_order_inputs_are_ignored() -> None:
    engine = NIFTYFlowEventEngineV1(CFG)
    engine.on_flow(make_flow(4_000_000), make_book(3_999_900))
    engine.on_price({"timestamp_ms": 4_000_200, "ltp": 23000.5})
    before_books = len(engine.pending[0].price_samples)

    assert engine.on_price({"timestamp_ms": 4_000_100, "ltp": 22999.5}) == []
    assert engine.stats["price_out_of_order"] == 1
    assert len(engine.pending[0].price_samples) == before_books

    # Book timestamp moves forward once, then an older book must not rewind
    # the latest state or mutate the candidate.
    engine.on_book(make_book(4_000_300, ask_qty=900.0))
    held_books = engine.pending[0].held_books
    engine.on_book(make_book(4_000_250, ask_qty=500.0))
    assert engine.stats["book_out_of_order"] == 1
    assert engine.pending[0].held_books == held_books

    # Flow timestamp regression must not disturb the pending queue.
    assert engine.on_flow(make_flow(3_999_999)) == []
    assert engine.stats["flow_out_of_order"] == 1
    assert len(engine.pending) == 1


def test_payload_and_health_classification_contract_are_consistent() -> None:
    engine = NIFTYFlowEventEngineV1(CFG)
    engine.on_flow(make_flow(5_000_000), make_book(4_999_900))
    emitted = engine.on_book(make_book(5_002_000, ask_qty=600.0))
    assert len(emitted) == 1
    event = emitted[0]

    assert event["classification"] == event["causal_live_class"]
    assert event["ui_payload"]["classification"] == event["classification"]
    assert event["ui_payload"]["causal_window_complete"] is True

    health = engine.health()
    assert health["emitted_events"] == 1
    assert health["classification_counts"][event["classification"]] == 1
    assert health["classification_count_consistent"] is True


def test_manual_finalize_marks_partial_window_without_future_timestamp() -> None:
    engine = NIFTYFlowEventEngineV1(CFG)
    engine.on_flow(make_flow(6_000_000), make_book(5_999_900))
    engine.on_price({"timestamp_ms": 6_001_200, "ltp": 23001.0})

    emitted = engine.finalize_all()
    assert len(emitted) == 1
    event = emitted[0]
    assert event["finalization_reason"] == "manual_finalize"
    assert event["direct_window_elapsed_ms"] == 1200.0
    assert event["causal_window_complete"] is False
    assert event["evidence_basis"].startswith("CAUSAL_PARTIAL_WINDOW")
    assert event["finalized_timestamp_ms"] == 6_001_200
    assert engine.health()["stats"]["partial_window_events"] == 1


def test_discontinuity_discards_pending_but_keeps_finalized_history() -> None:
    engine = NIFTYFlowEventEngineV1(CFG)
    engine.on_flow(make_flow(7_000_000), make_book(6_999_900))
    assert len(engine.on_book(make_book(7_002_000))) == 1
    engine.on_flow(make_flow(7_003_000), make_book(7_002_900))
    assert len(engine.pending) == 1

    engine.discard_pending_at_discontinuity()

    assert len(engine.pending) == 0
    assert len(engine.emitted) == 1
    assert engine.latest_book is None
    assert engine.stats["pending_discarded_at_discontinuity"] == 1
    assert engine.on_price({"timestamp_ms": 7_005_000, "ltp": 23002.0}) == []
    assert len(engine.emitted) == 1


def main() -> None:
    tests = [
        test_exact_boundary_book_is_included,
        test_exact_boundary_price_is_included,
        test_future_causal_book_is_rejected,
        test_out_of_order_inputs_are_ignored,
        test_payload_and_health_classification_contract_are_consistent,
        test_manual_finalize_marks_partial_window_without_future_timestamp,
        test_discontinuity_discards_pending_but_keeps_finalized_history,
    ]
    for test in tests:
        test()
        print(f"PASS {test.__name__}")
    print("Phase 1 Event Engine hardening tests: PASS")


if __name__ == "__main__":
    main()
