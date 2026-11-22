"""Pure-engine tests for deterministic replay orchestration.

These tests deliberately avoid reading Parquet so they can run even when the
optional replay dependency (pyarrow) is not installed.
"""
from __future__ import annotations

from backend.replay_engine import ReplayEngineV1, ReplayRecord, parse_timestamp_ms, side_normalize
from backend.engine import TradeEngine


def make_book(ts: int, bid_qty: float = 100.0, ask_qty: float = 200.0):
    return {
        "timestamp_ms": ts,
        "best_bid": 100.0,
        "best_ask": 100.5,
        "bids": {100.0: bid_qty, 99.5: 50.0, 99.0: 40.0},
        "asks": {100.5: ask_qty, 101.0: 60.0, 101.5: 40.0},
    }


def futures(ts: int, ltp: float, volume: int):
    return {
        "timestamp_ms": ts,
        "ltp": ltp,
        "ltq": max(1, volume),
        "volume": volume,
        "ltt": ts,
        "best_bid_price": 100.0,
        "best_ask_price": 100.5,
    }


def test_timestamp_normalization():
    assert parse_timestamp_ms(1_760_000_000) == 1_760_000_000_000
    assert parse_timestamp_ms(1_760_000_000_000) == 1_760_000_000_000
    assert side_normalize("bid") == "BID"
    assert side_normalize("ask") == "ASK"
    print("PASS timestamp and side normalization")



def test_trade_engine_uses_explicit_replay_timestamp():
    trade = TradeEngine()
    first = trade.apply({
        "__replay_timestamp_ms": 1_700_000_000_000,
        "ltp": 100.5, "ltq": 10, "volume": 100,
        "best_bid_price": 100.0, "best_ask_price": 100.5,
    })
    second = trade.apply({
        "__replay_timestamp_ms": 1_700_000_001_250,
        "ltp": 100.0, "ltq": 5, "volume": 105,
        "best_bid_price": 100.0, "best_ask_price": 100.5,
    })
    assert first["ts"] == 1_700_000_000_000
    assert second["ts"] == 1_700_000_001_250
    assert trade.last_flow_event is not None
    assert trade.last_flow_event["timestamp_ms"] == 1_700_000_001_250
    print("PASS TradeEngine replay timestamp is deterministic")

def test_deterministic_replay_emits_complete_event():
    records = []
    seq = 0
    # Seed causal book.
    for ts, qty in [
        (1_700_000_000_000, 100),
        (1_700_000_000_500, 100),
        (1_700_000_001_000, 95),
        (1_700_000_001_500, 105),
        (1_700_000_002_000, 100),
        (1_700_000_002_500, 100),
        (1_700_000_003_000, 100),
    ]:
        seq += 1
        records.append(ReplayRecord(ts, 0, seq, "depth", make_book(ts, bid_qty=qty)))

    # First packet seeds cumulative volume; second creates a SELL flow at bid.
    for ts, volume in [
        (1_700_000_000_000, 1000),
        (1_700_000_000_600, 1010),
        (1_700_000_001_200, 1015),
        (1_700_000_001_800, 1020),
        (1_700_000_002_000, 1025),
        (1_700_000_002_500, 1030),
        (1_700_000_003_000, 1035),
    ]:
        seq += 1
        records.append(ReplayRecord(ts, 1, seq, "futures", futures(ts, 100.0, volume)))

    records.sort(key=lambda x: x.sort_key())
    replay = ReplayEngineV1()
    summary = replay.run(records)

    assert summary["events"]["total"] >= 1, summary
    assert summary["events"]["complete_causal_windows"] >= 1, summary
    assert summary["event_engine"]["classification_count_consistent"] is True
    print("PASS deterministic replay emits complete causal event")


def test_replay_gap_discards_pending_event_window():
    start=1_700_000_000_000
    records=[ReplayRecord(start,0,1,'depth',make_book(start,bid_qty=100)),
             ReplayRecord(start,1,2,'futures',futures(start,100.0,1000)),
             ReplayRecord(start+500,0,3,'depth',make_book(start+500,bid_qty=100)),
             ReplayRecord(start+600,1,4,'futures',futures(start+600,100.0,1010)),
             ReplayRecord(start+5000,1,5,'futures',futures(start+5000,100.0,1050))]
    replay=ReplayEngineV1()
    summary=replay.run(records)
    assert summary['stats']['flow_events']==1
    assert summary['events']['total']==0
    assert summary['event_engine']['stats']['pending_discarded_at_discontinuity']>=1
    assert replay.trade_engine.unallocated_volume==40


def test_future_book_cannot_be_causal():
    replay = ReplayEngineV1()
    future_book = make_book(2_000)
    flow = futures(1_000, 100.0, 10)
    # Force TradeEngine seed first, then a real flow later would otherwise need
    # an earlier causal book. Here we only verify the engine rejects a supplied
    # future book through the live Event Engine contract.
    replay.event_engine.on_book(future_book)
    result = replay.event_engine.on_flow(
        {"timestamp_ms": 1_000, "direction": "SELL", "price": 100.0, "volume": 10, "ltp": 100.0},
        future_book,
    )
    assert result == []
    assert replay.event_engine.stats["future_book_rejected"] >= 1
    print("PASS replay/event engine rejects future causal book")


def main():
    test_timestamp_normalization()
    test_trade_engine_uses_explicit_replay_timestamp()
    test_deterministic_replay_emits_complete_event()
    test_future_book_cannot_be_causal()
    print("Replay Engine V1 pure-engine tests: PASS")


if __name__ == "__main__":
    main()
