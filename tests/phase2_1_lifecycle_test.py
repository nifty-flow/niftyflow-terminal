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


def missing_book(ts):
    return {
        "timestamp_ms": ts,
        "best_bid": 22499.0,
        "best_ask": 22505.0,
        "bids": {22499.0: 100, 22498.95: 90, 22498.90: 80},
        "asks": {22505.0: 1800, 22505.05: 90, 22505.10: 80},
    }


def test_removal_counted_once_and_terminal_zone_frozen():
    engine = LiquidityZoneEngineV1(LiquidityZoneEngineConfig(removal_missing_books=2))
    engine.on_book(book(1000))
    engine.on_book(missing_book(2000))
    engine.on_book(missing_book(3000))
    zone = next(z for z in engine.zones.values() if z.side == "BID" and z.price == 22500.0)
    assert zone.state == "REMOVED", zone.as_public_dict(engine.reference_price, engine.config.tick_size)
    assert engine.stats["zones_removed"] == 1, engine.stats
    assert engine.stats["level_missing_observations"] == 2, engine.stats
    removal_ts = zone.last_update_ts_ms
    engine.on_book(missing_book(4000))
    engine.on_book(missing_book(5000))
    assert engine.stats["zones_removed"] == 1, engine.stats
    assert zone.last_update_ts_ms == removal_ts, (zone.last_update_ts_ms, removal_ts)


def test_terminal_reappearance_starts_new_lifecycle():
    engine = LiquidityZoneEngineV1(LiquidityZoneEngineConfig(removal_missing_books=2))
    engine.on_book(book(1000))
    original = next(z for z in engine.zones.values() if z.side == "BID" and z.price == 22500.0)
    original_id = original.zone_id
    engine.on_book(missing_book(2000))
    engine.on_book(missing_book(3000))
    assert original.state == "REMOVED"

    engine.on_book(book(4000, bid_qty=2500))
    replacement = next(z for z in engine.zones.values() if z.side == "BID" and z.price == 22500.0)
    assert replacement.zone_id != original_id
    assert replacement.first_seen_ts_ms == 4000
    assert replacement.observed_books == 1
    assert engine.stats["terminal_zone_reappearances"] == 1


def test_legacy_mode_reproduces_repeated_removal_metric_for_comparison():
    engine = LiquidityZoneEngineV1(
        LiquidityZoneEngineConfig(removal_missing_books=2),
        legacy_v0_8_lifecycle=True,
    )
    engine.on_book(book(1000))
    for ts in (2000, 3000, 4000, 5000):
        engine.on_book(missing_book(ts))
    assert engine.stats["zones_removed"] == 3, engine.stats
    zone = next(z for z in engine.zones.values() if z.side == "BID" and z.price == 22500.0)
    assert zone.state == "REMOVED"


def test_lifecycle_audit_exposes_explicit_counters():
    engine = LiquidityZoneEngineV1()
    engine.on_book(book(1000))
    audit = engine.lifecycle_audit()
    required = {
        "mode",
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
    }
    assert required.issubset(audit), audit
    assert audit["mode"] == "hardened_v2_1"


def test_state_transition_history_records_reason():
    engine = LiquidityZoneEngineV1()
    for ts in range(1000, 11000, 1000):
        engine.on_book(book(ts))
    rows = engine.lifecycle_history_snapshot()
    assert rows, rows
    assert {"state_from", "state_to", "reason", "zone_id"}.issubset(rows[0]), rows[0]


if __name__ == "__main__":
    tests = [
        test_removal_counted_once_and_terminal_zone_frozen,
        test_terminal_reappearance_starts_new_lifecycle,
        test_legacy_mode_reproduces_repeated_removal_metric_for_comparison,
        test_lifecycle_audit_exposes_explicit_counters,
        test_state_transition_history_records_reason,
    ]
    for test in tests:
        test()
        print(f"PASS {test.__name__}")
    print("Phase 2.1 Lifecycle/Accounting tests: PASS")
