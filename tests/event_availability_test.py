"""Finalized evidence becomes observable at emission, not logical expiry."""
from copy import deepcopy

import pytest

from backend.event_engine import NIFTYFlowEventEngineV1
from backend.feature_engine import UnifiedFeatureEngineV1
from tests.phase1_event_engine_test import CFG, make_book, make_flow

ANCHOR = 1_000_000


def candidate(anchor=ANCHOR):
    engine = NIFTYFlowEventEngineV1(CFG)
    engine.on_flow(make_flow(anchor), make_book(anchor - 100))
    engine.on_book(make_book(anchor + 100, ask_qty=600))
    return engine


@pytest.mark.parametrize("trigger", ["flush", "book", "price", "flow"])
@pytest.mark.parametrize("ui_only", [False, True])
def test_delayed_emission_is_not_available_at_logical_expiry(trigger, ui_only):
    engine = candidate()
    features = UnifiedFeatureEngineV1()
    captured = features.snapshot(ANCHOR + 3000, record=False)
    saved = deepcopy(captured)
    now = ANCHOR + 5000
    if trigger == "flush":
        output = engine.flush(now)
    elif trigger == "book":
        output = engine.on_book(make_book(now))
    elif trigger == "price":
        output = engine.on_price({"timestamp_ms": now, "ltp": 23000.5})
    else:
        output = engine.on_flow(make_flow(now), make_book(now - 100))
    event = output[0]
    features.on_event(event["ui_payload"] if ui_only else event)
    assert features.snapshot(ANCHOR + 3000, record=False)["latest_event"] is None
    assert features.snapshot(now - 1, record=False)["latest_event"] is None
    assert features.snapshot(now, record=False)["latest_event"]["available_at_ms"] == now
    assert captured == saved
    assert event["finalized_timestamp_ms"] == now
    assert event["ui_payload"]["ts"] == now
    assert event["logical_completion_timestamp_ms"] == ANCHOR + 2000
    assert event["ui_payload"]["logical_completion_timestamp_ms"] == ANCHOR + 2000
    assert event["direct_window_elapsed_ms"] == 2000
    assert event["causal_window_complete"] is True
    assert engine.flush(now) == []


def test_delay_preserves_evidence_and_deterministic_results():
    timely = candidate().flush(ANCHOR + 2000)[0]
    delayed = candidate().flush(ANCHOR + 5000)[0]
    assert delayed == candidate().flush(ANCHOR + 5000)[0]
    timely["finalized_timestamp_ms"] = delayed["finalized_timestamp_ms"]
    timely["ui_payload"]["ts"] = delayed["ui_payload"]["ts"]
    timely["ui_payload"]["finalized_timestamp_ms"] = delayed["ui_payload"]["finalized_timestamp_ms"]
    assert timely == delayed


def test_manual_partial_finalization_preserves_elapsed_window():
    engine = candidate()
    event = engine.finalize_all()[0]
    assert event["finalized_timestamp_ms"] == ANCHOR + 100
    assert event["logical_completion_timestamp_ms"] == ANCHOR + 100
    assert event["direct_window_elapsed_ms"] == 100
    assert event["causal_window_complete"] is False


def test_wall_clock_flush_uses_actual_flush_time(monkeypatch):
    monkeypatch.setattr("backend.event_engine.time.time", lambda: (ANCHOR + 5000) / 1000)
    event = candidate().flush()[0]
    assert event["finalized_timestamp_ms"] == ANCHOR + 5000
    assert event["logical_completion_timestamp_ms"] == ANCHOR + 2000


def test_capacity_finalization_remains_partial():
    from dataclasses import replace
    engine = NIFTYFlowEventEngineV1(replace(CFG, max_pending_events=1))
    engine.on_flow(make_flow(ANCHOR), make_book(ANCHOR - 100))
    event = engine.on_flow(make_flow(ANCHOR + 500), make_book(ANCHOR + 400))[0]
    assert event["finalization_reason"] == "capacity"
    assert event["finalized_timestamp_ms"] == ANCHOR + 500
    assert event["logical_completion_timestamp_ms"] == ANCHOR + 500
    assert event["causal_window_complete"] is False


def test_replay_end_of_stream_uses_latest_stream_clock_without_extending_evidence():
    from backend.replay_engine import ReplayEngineV1, ReplayRecord
    replay = ReplayEngineV1()
    replay.event_engine = candidate()
    replay.run([
        ReplayRecord(ANCHOR + 5000, 2, 1, "spot", {"ltp": 23000., "timestamp_ms": ANCHOR + 5000})
    ])
    event = replay._event_records[0]
    assert event["finalized_timestamp_ms"] == ANCHOR + 5000
    assert event["logical_completion_timestamp_ms"] == ANCHOR + 100
    assert event["causal_window_complete"] is False
    assert replay.feature_engine.snapshot(ANCHOR + 3000, record=False)["latest_event"] is None


def test_replay_cache_seek_and_captured_frames_respect_emission(tmp_path, monkeypatch):
    from datetime import time
    from backend.replay_engine import ReplayConfig, ReplayEngineV1, ReplayRecord
    import backend.replay_timeline as timeline
    from tests.phase10_backend_test import ts

    anchor = ts(9, 15, 0)
    records = [
        ReplayRecord(anchor + 1000, 0, 1, "depth", make_book(anchor + 1000)),
        ReplayRecord(anchor + 3000, 2, 2, "spot", {"ltp": 23000., "timestamp_ms": anchor + 3000}),
        ReplayRecord(anchor + 5000, 0, 3, "depth", make_book(anchor + 5000)),
    ]

    def replay_factory(**kwargs):
        replay = ReplayEngineV1(**kwargs)
        replay.event_engine = candidate(anchor)
        return replay

    monkeypatch.setattr(timeline, "ReplayEngineV1", replay_factory)
    monkeypatch.setattr(timeline, "merge_records", lambda config, stats: (iter(records), {}))
    config = ReplayConfig(date="2026-10-12", depth_dir=tmp_path, futures_dir=tmp_path,
                          start_time=time(9, 15), end_time=time(9, 16), warmup_minutes=0)
    results = []
    for index in range(2):
        path = tmp_path / f"synthetic-{index}.sqlite"
        timeline.ReplayTimelineBuilderV1(path).build(config)
        cache = timeline.ReplayCache.open(path)
        try:
            before = cache.get_frame(1)
            saved = deepcopy(before)
            assert before["market_state"]["latest_event"] is None
            assert cache.events(until_ts=anchor + 3000) == []
            assert cache.events(until_ts=anchor + 4999) == []
            events = cache.events(until_ts=anchor + 5000)
            assert len(events) == 1
            assert events[0]["finalized_timestamp_ms"] == anchor + 5000
            assert cache.get_frame(2)["market_state"]["latest_event"]["available_at_ms"] == anchor + 5000
            assert cache.get_frame(1) == saved
            results.append(events)
        finally:
            cache.close()
    assert results[0] == results[1]
