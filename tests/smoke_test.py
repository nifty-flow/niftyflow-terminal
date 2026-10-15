from __future__ import annotations

from backend.engine import OrderBookEngine, TradeEngine
from backend.event_engine import EventEngineConfig, NIFTYFlowEventEngineV1
from backend.dhan_adapter import DhanAdapter


def main() -> None:
    book_engine = OrderBookEngine(security_id=68407)
    book_engine.apply_side(
        "bid",
        [{"price": 23000.0, "quantity": 1000, "orders": 5}],
        1_000_000,
    )
    book_payload = book_engine.apply_side(
        "ask",
        [{"price": 23000.5, "quantity": 1000, "orders": 5}],
        1_000_000,
    )
    assert book_payload is not None
    book = book_engine.normalized_book()
    assert book is not None

    trade = TradeEngine()
    trade.apply(
        {
            "ltp": 23000.5,
            "ltq": 65,
            "volume": 1000,
            "ltt": 1,
            "best_bid_price": 23000.0,
            "best_ask_price": 23000.5,
        }
    )
    payload = trade.apply(
        {
            "ltp": 23000.5,
            "ltq": 65,
            "volume": 1065,
            "ltt": 2,
            "best_bid_price": 23000.0,
            "best_ask_price": 23000.5,
        }
    )
    assert payload["classification"] == "buy"
    assert trade.last_flow_event is not None

    engine = NIFTYFlowEventEngineV1(
        EventEngineConfig(
            tick_size=0.5,
            direct_window_ms=2000.0,
            max_book_age_ms=500.0,
            min_evidence_score=6,
        )
    )

    # New flow arrives after the causal book. The engine must use only this
    # book or an older book, never a future book.
    flow = dict(trade.last_flow_event)
    flow["timestamp_ms"] = 1_000_100
    engine.on_flow(flow, book)
    engine.on_price({"timestamp_ms": 1_000_900, "ltp": 23000.5})
    engine.on_book(
        {
            "timestamp_ms": 1_001_500,
            "best_bid": 23000.0,
            "best_ask": 23000.5,
            "bids": {23000.0: 1000},
            "asks": {23000.5: 900},
        }
    )
    events = engine.on_price(
        {"timestamp_ms": 1_002_200, "ltp": 23000.5}
    )

    assert events, "Event Engine did not finalize the pending event"
    result = events[0]
    assert result["engine_version"] == "NIFTYFlow-Event-Engine-V1"
    assert result["event_side"] == "ASK"
    assert result["evidence_basis"].startswith("CAUSAL_2S_ONLY")
    assert result["ui_payload"]["type"] == "event"

    # Dhan Futures Full wire-format normalization sanity check (no network).
    raw_full = {
        "type": "Full Data",
        "security_id": 48704,
        "LTP": "22637.20",
        "LTQ": 65,
        "LTT": "09:15:04",
        "volume": 1000,
        "OI": 19151925,
        "depth": [
            {
                "bid_price": "22636.95",
                "ask_price": "22637.20",
                "bid_quantity": 260,
                "ask_quantity": 130,
                "bid_orders": 1,
                "ask_orders": 2,
            },
            {
                "bid_price": "22636.90",
                "ask_price": "22637.30",
                "bid_quantity": 325,
                "ask_quantity": 65,
                "bid_orders": 2,
                "ask_orders": 1,
            },
        ],
    }
    normalized = DhanAdapter._normalize_futures_packet(raw_full)
    assert normalized["ltp"] == "22637.20"
    assert normalized["ltq"] == 65
    assert normalized["volume"] == 1000
    assert normalized["open_interest"] == 19151925
    assert normalized["best_bid_price"] == 22636.95
    assert normalized["best_ask_price"] == 22637.20

    # Feed-reliability sanity checks (no network connection is opened).
    assert DhanAdapter._is_rate_limited_error(
        Exception("server rejected WebSocket connection: HTTP 429")
    )
    assert not DhanAdapter._is_rate_limited_error(Exception("timeout"))
    assert DhanAdapter._reconnect_delay("market", Exception("timeout"), 1) == 5.0
    assert DhanAdapter._reconnect_delay("market", Exception("HTTP 429"), 1) == 30.0
    assert DhanAdapter._reconnect_delay("market", Exception("HTTP 429"), 5) == 300.0

    print("NIFTYFlow Event Engine V1 + feed reliability + packet normalization smoke test: PASS")
    print(
        f"classification={result['causal_live_class']} "
        f"flow={result['flow_volume']} "
        f"anchor_qty={result['anchor_qty']}"
    )


if __name__ == "__main__":
    main()
