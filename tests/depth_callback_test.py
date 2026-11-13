"""Offline actual-app callback regressions; never import app or read live config."""
import ast
from collections import Counter, deque
import json
from pathlib import Path
import socket
import threading
import time
from typing import Any

import pytest

from backend.engine import LiveState, OrderBookEngine, TradeEngine
from backend.event_engine import NIFTYFlowEventEngineV1
from backend.liquidity_zone_engine import LiquidityZoneEngineV1
from backend.feature_engine import UnifiedFeatureEngineV1
from backend.major_liquidity_engine import MajorLiquidityZoneEngineV1
from backend.amt_context_engine import AMTContextEngineV1
from backend.execution_context_engine import ExecutionContextEngineV1
from backend.setup_engine import SetupEngineV1
from backend.signal_engine import SignalEngineV1


def callback_harness(source=None):
    """Compile production functions, injecting isolated engines and a UI sink."""
    ns = dict(Any=Any, time=time, state=LiveState(OrderBookEngine(99), TradeEngine()),
        event_engine=NIFTYFlowEventEngineV1(), liquidity_zone_engine=LiquidityZoneEngineV1(),
        feature_engine=UnifiedFeatureEngineV1(), major_liquidity_engine=MajorLiquidityZoneEngineV1(),
        amt_context_engine=AMTContextEngineV1(state_path=None), execution_context_engine=ExecutionContextEngineV1(),
        setup_engine=SetupEngineV1(), signal_engine=SignalEngineV1(),
        liquidity_zone_lock=threading.RLock(), event_engine_lock=threading.RLock(),
        event_history_lock=threading.RLock(), event_history=deque(maxlen=100),
        event_display_sequence=0,
        feature_publish_lock=threading.Lock(), last_feature_publish_monotonic=0,
        FEED_SOURCE='local', adapter=None)
    counts = Counter(); events = []
    def broadcast(payload):
        counts[payload['type']] += 1
        if payload['type'] == 'event': events.append(payload)
    from backend.event_research import EventResearchCapture
    ns['event_research_capture'] = EventResearchCapture()
    ns['schedule_broadcast'] = broadcast
    names = {'on_depth', 'refresh_major_liquidity', 'handle_engine_outputs', 'volume_evidence',
             'publish_market_state', 'combined_health_snapshot'}
    tree = ast.parse(source or Path('backend/app.py').read_text(encoding='utf-8'))
    selected = [n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name in names]
    assert len(selected) == len(names)
    exec(compile(ast.Module(body=selected, type_ignores=[]), 'backend/app.py', 'exec'), ns)
    ns['broadcast_counts'], ns['ui_events'] = counts, events
    return ns


def rows(side):
    return [dict(price=25000+(-1 if side == 'bid' else 1)*(j+1)*.05,
                 quantity=75, orders=2) for j in range(200)]


def seed_expiry_burst(ns, ts, count=2000):
    # The default pending cap is 2000; this is an adversarial bounded burst,
    # not a claim about the observed production futures rate.
    ns['on_depth']('bid', rows('bid'), ts)
    ns['on_depth']('ask', rows('ask'), ts+1)
    book = ns['state'].orderbook.normalized_book()
    for i in range(count):
        observed = ts+2+i//5
        ns['feature_engine'].on_trade(dict(ts=observed, ltp=25000.05, volume_delta=75, classification='BUY'))
        assert ns['event_engine'].on_flow(dict(timestamp_ms=observed, direction='BUY',
            price=25000.05, volume=75, quantity_confidence='HIGH',
            quantity_class='SINGLE_TRADE_CONSISTENT', ltp=25000.05), book) == []
    # The next atomic pair triggers expiry only at ASK availability.
    ns['broadcast_counts'].clear()
    return ts+2501


def legacy_handler(ns):
    # Exact baseline handler retained only as the comparison oracle.
    def handle(outputs):
        for result in outputs:
            if isinstance(result, dict): ns['feature_engine'].on_event(result)
            ui = result.get('ui_payload')
            if not isinstance(ui, dict): continue
            with ns['event_history_lock']: ns['event_history'].append(result)
            ns['schedule_broadcast'](ui)
            ns['publish_market_state'](force=True)
    return handle


def test_expiry_batch_preserves_every_event_and_final_features():
    old, new = callback_harness(), callback_harness()
    old['handle_engine_outputs'] = legacy_handler(old)
    ts = int(time.time()*1000)-3000
    for ns in (old, new):
        end = seed_expiry_burst(ns, ts)
        ns['on_depth']('bid', rows('bid'), end)
        assert ns['event_engine'].pending
        ns['on_depth']('ask', rows('ask'), end+1)
        assert not ns['event_engine'].pending
        assert len(ns['ui_events']) == 2000
        assert len(ns['event_history']) == 100  # Existing production retention cap.
        assert ns['feature_engine'].health()['stats']['events_received'] == 2000
    assert new['broadcast_counts']['market_state'] == 1
    assert old['broadcast_counts']['market_state'] == 2000
    def without_display_id(rows):
        return [{k: v for k, v in row.items() if k != 'display_history_id'} for row in rows]
    assert without_display_id(old['ui_events']) == without_display_id(new['ui_events'])
    assert len({row['display_history_id'] for row in new['ui_events']}) == 2000
    assert [row['ui_payload']['display_history_id'] for row in new['event_history']] == [
        row['display_history_id'] for row in new['ui_events'][-100:]]
    assert old['feature_engine'].snapshot(ts+3000, record=False) == new['feature_engine'].snapshot(ts+3000, record=False)


def test_empty_or_non_ui_batch_does_not_force_publication():
    ns = callback_harness()
    ns['handle_engine_outputs']([])
    ns['handle_engine_outputs']([{}])
    assert not ns['broadcast_counts']


def callback_load(path, monkeypatch, *, baseline=False):
    from tools.ops import unified_ipc_load_verify as load
    original = load.LocalAdapter
    original_publisher = load.Publisher
    instances = {}
    # Construct historical fixture state before starting acquisition/transport.
    # Building 2,000 candidates is test setup, not work done by on_depth. Doing
    # it inside the first callback competes with publisher/readers for the GIL.
    prepared = callback_harness()
    if baseline:
        prepared['handle_engine_outputs'] = legacy_handler(prepared)
    seed_expiry_burst(prepared, int(time.time()*1000)-3000)
    current = [prepared]
    consumed = []
    delivered_events = []
    def adapter(depth, futures, spot, status, reset):
        def reset_all(reason):
            # The hello/session callbacks precede the fixture's first input.
            # Every subsequent reset discards it, just like the real engines.
            current[0] = callback_harness() if consumed else prepared
            reset(reason)
        def actual_depth(side, values, ts):
            if not consumed:
                consumed.append(True)
            current[0]['on_depth'](side, values, ts)
            if current[0]['ui_events'] and not delivered_events:
                delivered_events.extend(current[0]['ui_events'])
        instances['adapter'] = original(actual_depth, futures, spot, status, reset_all)
        return instances['adapter']
    def publisher(*args, **kwargs):
        instances['publisher'] = original_publisher(*args, **kwargs)
        return instances['publisher']
    monkeypatch.setattr(load, 'LocalAdapter', adapter)
    monkeypatch.setattr(load, 'Publisher', publisher)
    report = load.run_load(path, burst_equities=True)
    assert len(delivered_events) == 2000
    closed = instances['publisher'].health()['recent_disconnects']
    report['terminal_queue_high_water'] = max(r['queue_high_water'] for r in closed if r['consumer'] == 'terminal')
    counts = instances['adapter'].subscriber.counters
    report['terminal_rejections'] = counts['invalid_events']
    report['processing_overflows'] = counts['processing_overflows']
    report['slow_callbacks'] = counts['slow_callbacks']
    return report


def test_expiry_fixture_is_prepared_before_transport_starts(tmp_path, monkeypatch):
    from tools.ops import unified_ipc_load_verify as load
    seeded = []
    original = seed_expiry_burst
    def prepare(*args, **kwargs):
        result = original(*args, **kwargs)
        seeded.append(True)
        return result
    class TransportBoundary(Exception):
        pass
    def transport(*args, **kwargs):
        assert seeded == [True]
        raise TransportBoundary
    monkeypatch.setattr(__name__+'.seed_expiry_burst', prepare)
    monkeypatch.setattr(load, 'run_load', transport)
    with pytest.raises(TransportBoundary):
        callback_load(tmp_path/'unused.sock', monkeypatch)


@pytest.mark.skipif(not hasattr(socket, 'AF_UNIX'), reason='Real Unix sockets required')
def test_actual_depth_callback_under_sustained_ipc_bursts(tmp_path, monkeypatch):
    report = callback_load(tmp_path/'depth.sock', monkeypatch)
    assert report['terminal_drops'] == report['transport_gaps'] == 0
    assert report['callbacks_max_ms'] <= 2500
    assert report['equity_coverage'] == 50
    print(json.dumps(report, sort_keys=True))


def benchmark():
    results = []
    for label in ('baseline', 'corrected'):
        ns = callback_harness()
        if label == 'baseline': ns['handle_engine_outputs'] = legacy_handler(ns)
        ts = int(time.time()*1000)-3000
        end = seed_expiry_burst(ns, ts)
        began = time.perf_counter()
        ns['on_depth']('bid', rows('bid'), end)
        ns['on_depth']('ask', rows('ask'), end+1)
        results.append(dict(version=label, callback_ms=(time.perf_counter()-began)*1000,
            events=len(ns['ui_events']), snapshots=ns['broadcast_counts']['market_state']))
    print(json.dumps(results, indent=2))


if __name__ == '__main__':
    import sys
    import tempfile
    if '--ipc' in sys.argv:
        if not hasattr(socket, 'AF_UNIX'):
            raise SystemExit('Real Unix sockets required')
        for baseline in (True, False):
            with tempfile.TemporaryDirectory(prefix='depth-burst-') as root, pytest.MonkeyPatch.context() as mp:
                try:
                    result = callback_load(Path(root)/'market.sock', mp, baseline=baseline)
                except AssertionError as exc:
                    result = dict(status='REJECTED', evidence=str(exc))
                print(json.dumps(dict(version='baseline' if baseline else 'corrected', result=result)))
                if not baseline and result['status'] != 'PASS':
                    raise SystemExit(1)
    else:
        benchmark()
