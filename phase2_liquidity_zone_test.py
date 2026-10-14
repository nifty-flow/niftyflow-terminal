from backend.liquidity_zone_engine import LiquidityZoneEngineV1, LiquidityZoneEngineConfig


def book(ts, bid_qty=2000, ask_qty=1800, bid_price=22500.0, ask_price=22505.0):
    bids = {
        bid_price: bid_qty,
        bid_price - 0.05: 100,
        bid_price - 0.10: 120,
        bid_price - 0.15: 150,
    }
    asks = {
        ask_price: ask_qty,
        ask_price + 0.05: 90,
        ask_price + 0.10: 110,
        ask_price + 0.15: 130,
    }
    return {
        "timestamp_ms": ts,
        "best_bid": bid_price,
        "best_ask": ask_price,
        "bids": bids,
        "asks": asks,
    }


def test_size_alone_not_strong():
    engine = LiquidityZoneEngineV1(LiquidityZoneEngineConfig())
    snap = engine.on_book(book(1000))
    zone = next(z for z in snap["zones"] if z["side"] == "BID" and z["price"] == 22500.0)
    assert zone["state"] in {"NEW", "DEVELOPING"}
    assert zone["score"] < 70.0


def test_persistence_replenishment_and_interaction_build_strength():
    engine = LiquidityZoneEngineV1(LiquidityZoneEngineConfig())
    ts = 1000
    qty = 2000
    for i in range(10):
        if i in {2, 4, 6, 8}:
            qty = 1000
        elif i in {3, 5, 7, 9}:
            qty = 1300
        else:
            qty = 2000
        snap = engine.on_book(book(ts, bid_qty=qty))
        engine.on_flow({
            "timestamp_ms": ts + 1,
            "direction": "SELL",
            "price": 22500.0,
            "volume": 500,
        })
        ts += 1000
    zone = next(z for z in snap["zones"] if z["side"] == "BID" and z["price"] == 22500.0)
    assert zone["replenishment_cycles"] >= 3, zone
    assert zone["interactions"] >= 8, zone
    assert zone["observed_books"] == 10, zone
    assert zone["score"] >= 70.0, zone
    assert zone["state"] == "STRONG", zone


def test_missing_books_remove_zone():
    engine = LiquidityZoneEngineV1(LiquidityZoneEngineConfig(removal_missing_books=2))
    engine.on_book(book(1000))
    engine.on_book(book(2000, bid_qty=100, ask_qty=1800))
    engine.on_book({
        "timestamp_ms": 3000,
        "best_bid": 22499.0,
        "best_ask": 22505.0,
        "bids": {22499.0: 100, 22498.95: 90, 22498.9: 80},
        "asks": {22505.0: 1800, 22505.05: 90, 22505.10: 80},
    })
    snap = engine.on_book({
        "timestamp_ms": 4000,
        "best_bid": 22499.0,
        "best_ask": 22505.0,
        "bids": {22499.0: 100, 22498.95: 90, 22498.9: 80},
        "asks": {22505.0: 1800, 22505.05: 90, 22505.10: 80},
    })
    all_zones = snap["zones"]
    # Snapshot exposes active zones; inspect diagnostics for removed status.
    zone = next(z for z in engine.zones.values() if z.side == "BID" and z.price == 22500.0)
    assert zone.state == "REMOVED", zone.as_public_dict(engine.reference_price, engine.config.tick_size)


def test_out_of_order_books_do_not_rewind():
    engine = LiquidityZoneEngineV1()
    engine.on_book(book(2000))
    engine.on_book(book(1000, bid_qty=3000))
    assert engine.last_book_ts_ms == 2000
    assert engine.stats["book_out_of_order"] == 1


def test_flow_interacts_only_with_opposing_side():
    engine = LiquidityZoneEngineV1()
    engine.on_book(book(1000))
    engine.on_flow({"timestamp_ms": 1001, "direction": "BUY", "price": 22505.0, "volume": 500})
    ask_zone = next(z for z in engine.zones.values() if z.side == "ASK" and z.price == 22505.0)
    bid_zone = next(z for z in engine.zones.values() if z.side == "BID" and z.price == 22500.0)
    assert ask_zone.interactions == 1
    assert bid_zone.interactions == 0

    engine.on_flow({"timestamp_ms": 1002, "direction": "SELL", "price": 22500.0, "volume": 600})
    assert ask_zone.interactions == 1
    assert bid_zone.interactions == 1


def test_price_cross_marks_zone_crossed():
    engine = LiquidityZoneEngineV1()
    # Create an ask zone above the market.
    engine.on_book(book(1000, ask_qty=2500, ask_price=22510.0))
    assert any(z.side == "ASK" and z.price == 22510.0 for z in engine.zones.values())
    engine.on_price({"timestamp_ms": 1100, "ltp": 22505.0})
    engine.on_price({"timestamp_ms": 1200, "ltp": 22512.0})
    zone = next(z for z in engine.zones.values() if z.side == "ASK" and z.price == 22510.0)
    assert zone.crossed is True
    assert zone.state == "CROSSED"


if __name__ == "__main__":
    tests = [
        test_size_alone_not_strong,
        test_persistence_replenishment_and_interaction_build_strength,
        test_missing_books_remove_zone,
        test_out_of_order_books_do_not_rewind,
        test_flow_interacts_only_with_opposing_side,
        test_price_cross_marks_zone_crossed,
    ]
    for test in tests:
        test()
        print(f"PASS {test.__name__}")
    print("Phase 2 Liquidity Zone Engine V1 tests: PASS")
