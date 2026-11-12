"""Synthetic delivery/caching checks; no live config, files or replay rebuild."""
import ast
import asyncio
from copy import deepcopy
from datetime import time as clock
import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from backend.paper_plan_integration import PaperPlanIntegration, evaluate_signal
from backend.paper_signal_journal import PaperSignalJournal
from backend.replay_api import ReplayConnection
from backend.replay_engine import ReplayConfig, ReplayEngineV1, ReplayRecord
from backend.replay_jobs import ReplayPreparationManager, _clock_ms, _stable_id
from backend.replay_timeline import ReplayCache, ReplayTimelineBuilderV1, _json_pack
from backend.replay_view import ReplayCacheView
from backend.signal_engine import SignalEngineV1
from tests.paper_plan_integration_test import bundle_file, identity
from tests.paper_plan_test import case, policy
from tests.replay_ui_integration_test import make_book, futures


def test_live_callback_bypasses_market_state_throttle_and_retains_original(tmp_path):
    from tests.depth_callback_test import callback_harness
    _, original, market = case()
    saved = deepcopy(original)
    ns = callback_harness()
    plans = PaperPlanIntegration(bundle_file(tmp_path))
    journal = PaperSignalJournal(tmp_path / 'live-journal')
    ns.update(paper_plans=plans, evaluate_signal=evaluate_signal, local_journal_ready=True,
        local_amt_needs_recovery=False, analyst_amt_trail=Mock(), paper_signal_journal=journal,
        combined_health_snapshot=lambda: {'type': 'health'},
        feature_engine=SimpleNamespace(snapshot=Mock(return_value=market), on_trade=Mock(),
            on_liquidity=Mock(), update_context=Mock()))
    tree = ast.parse(Path('backend/app.py').read_text(encoding='utf-8'))
    selected = [n for n in tree.body if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))
                and n.name in ('on_futures', 'api_paper_observations')]
    for node in selected: node.decorator_list = []
    exec(compile(ast.Module(body=selected, type_ignores=[]), 'backend/app.py', 'exec'), ns)
    ns['last_feature_publish_monotonic'] = ns['time'].monotonic() + 1000
    row = dict(ltp=market['futures'], ltq=1, volume=1,
               __local_received_ts_ms=market['timestamp_ms'], __local_futures_identity=identity())
    ns['on_futures'](row)
    ns['on_futures'](row)
    assert ns['broadcast_counts']['market_state'] == 0
    assert ns['broadcast_counts']['paper_observation'] == 1
    observation = plans.signal_observations(market['timestamp_ms'])[0]
    assert observation['signal_context'] == saved
    assert observation['paper_plan']['signal_id'] == saved['signal_id']
    assert journal._path(saved['session_date']).read_text().count('\n') == 1
    restarted = PaperPlanIntegration()
    restarted.restore_observations(PaperSignalJournal(tmp_path / 'live-journal').load_observations(saved['session_date']))
    assert restarted.signal_observations(market['timestamp_ms']) == [observation]
    # Recovery endpoint used by reconnect bootstrap is independent of latest NO_TRADE.
    snapshot = asyncio.run(ns['api_paper_observations']())
    assert snapshot['observations'] == [observation]
    observation['signal_context']['paper_signal'].clear()
    assert plans.signal_observations(market['timestamp_ms'])[0]['signal_context'] == saved


def test_failed_journal_write_does_not_publish_or_restore_plan(tmp_path):
    from tests.depth_callback_test import callback_harness
    _, _, market = case()
    ns = callback_harness()
    plans = PaperPlanIntegration(bundle_file(tmp_path))
    journal = PaperSignalJournal(tmp_path / 'failed-journal')
    journal.append_observation = Mock(side_effect=OSError('synthetic write failure'))
    ns.update(paper_plans=plans, evaluate_signal=evaluate_signal, local_journal_ready=True,
        logger=Mock(),
        local_amt_needs_recovery=False, analyst_amt_trail=Mock(), paper_signal_journal=journal,
        combined_health_snapshot=lambda: {'type': 'health'},
        feature_engine=SimpleNamespace(snapshot=Mock(return_value=market), on_trade=Mock(),
            on_liquidity=Mock(), update_context=Mock()))
    tree = ast.parse(Path('backend/app.py').read_text(encoding='utf-8'))
    function = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == 'on_futures')
    exec(compile(ast.Module(body=[function], type_ignores=[]), 'backend/app.py', 'exec'), ns)
    ns['on_futures'](dict(ltp=market['futures'], ltq=1, volume=1,
        __local_received_ts_ms=market['timestamp_ms'], __local_futures_identity=identity()))
    assert journal.append_observation.call_count == 1
    assert ns['broadcast_counts']['paper_observation'] == 0
    assert plans.signal_observations(market['timestamp_ms']) == []
    assert ns['feature_engine'].update_context.call_args.kwargs['signal_v1']['status'] == 'PAPER_SIGNAL'


def test_live_ui_overflow_recovery_does_not_lose_retained_observation():
    from backend.live_broadcast import BoundedBroadcaster
    async def run():
        _, _, market = case()
        plans = PaperPlanIntegration()
        signal = SignalEngineV1()
        sent, recovered = [], []
        async def send(payload): sent.append(payload)
        async def resync(): recovered.extend(plans.signal_observations(market['timestamp_ms']))
        broadcaster = BoundedBroadcaster(asyncio.get_running_loop(), send, resync, capacity=1)
        broadcaster.submit({'type': 'market_state'})
        evaluate_signal(signal, market, identity(), plans, on_observation=broadcaster.submit)
        for _ in range(4): await asyncio.sleep(0)
        assert broadcaster.drops == 1
        assert len(recovered) == 1 and recovered[0]['paper_plan']['status'] == 'NO_PLAN'
        assert recovered[0]['paper_plan']['reasons'] == ['REVIEWED_EVIDENCE_UNAVAILABLE']
        await broadcaster.stop()
    asyncio.run(run())


def build_sparse_cache(tmp_path, monkeypatch, *, repeated_signal=False):
    import backend.replay_timeline as timeline
    day = '2026-10-13'
    start = _clock_ms(day, '09:15')
    t = start + 1000
    _, signal, _ = case()
    def paper(ts, suffix):
        value = deepcopy(signal)
        value.update(signal_id='PAPER:'+suffix, candidate_id=suffix,
                     timestamp_ms=ts, session_date=day)
        value['paper_signal'].update(signal_id='PAPER:'+suffix, candidate_id=suffix, observed_at_ms=ts)
        return value
    # The first same-ms depth is before the signal; the next is decimated.
    records = [ReplayRecord(t, 0, 1, 'depth', make_book(t)),
        ReplayRecord(t, 1, 2, 'futures', futures(t, 100, 100)),
        ReplayRecord(t, 0, 3, 'depth', make_book(t)),
        ReplayRecord(t+1, 1, 4, 'futures', futures(t+1, 100, 101)),
        ReplayRecord(t+1000, 0, 5, 'depth', make_book(t+1000)),
        # A second observation after the last depth must remain queryable.
        ReplayRecord(t+1500, 1, 6, 'futures', futures(t+1500, 100, 102))]
    def factory(**kwargs):
        replay = ReplayEngineV1(**kwargs)
        replay.signal_engine = SimpleNamespace(on_market_state=Mock(side_effect=[
            paper(t, 'first'), paper(t, 'first') if repeated_signal else {'status': 'NO_TRADE'},
            paper(t+1500, 'last')]), health=lambda: {})
        return replay
    monkeypatch.setattr(timeline, 'ReplayEngineV1', factory)
    monkeypatch.setattr(timeline, 'merge_records', lambda *a: (iter(records), {}))
    cfg = ReplayConfig(date=day, depth_dir=tmp_path, futures_dir=tmp_path,
                       start_time=clock(9,15), end_time=clock(9,16), warmup_minutes=0)
    path = tmp_path/'sparse.sqlite'
    ReplayTimelineBuilderV1(path, 250).build(cfg)
    return path, day, t


def test_capture_before_sampling_original_order_and_as_of_boundaries(tmp_path, monkeypatch):
    path, day, t = build_sparse_cache(tmp_path, monkeypatch)
    cache = ReplayCache.open(path)
    try:
        assert cache.frame_count() == 2
        assert cache.paper_observations(t-1) == []
        first = cache.paper_observations(t)
        assert [o['signal_id'] for o in first] == ['PAPER:first']
        assert first[0]['paper_plan']['status'] == 'NO_PLAN'
        assert cache.get_frame(1)['paper_observations'] == []  # same-ms future packet
        assert cache.get_frame(2)['paper_observations'] == first
        assert cache.frames_window(2)[0]['paper_observations'] == []
        assert len(cache.paper_observations(t+1499)) == 1
        assert len(cache.paper_observations(t+1500)) == 2  # no subsequent depth
        cache.get_frame(2)['paper_observations'][0]['signal_context'].clear()
        assert cache.get_frame(2)['paper_observations'] == first
        assert cache.get_frame(1)['paper_observations'] == []  # backward seek
    finally: cache.close()
    view = ReplayCacheView(path, day, '09:15', '09:16')
    try:
        assert view.paper_observations(t-1) == []
        assert len(view.paper_observations(t+1500)) == 2
        assert view.paper_observations(t+999999) == view.paper_observations(view.end_ms)
    finally: view.close()


def test_websocket_seek_delivers_between_frames_without_future(tmp_path, monkeypatch):
    path, day, t = build_sparse_cache(tmp_path, monkeypatch)
    async def run():
        sent = []
        ws = SimpleNamespace(send_json=Mock())
        async def send(value): sent.append(value)
        ws.send_json = send
        session = ReplayConnection(ws, None)
        await session.load(path, day, '09:15', '09:16')
        assert sent[-1]['paper_observations'] == []  # before same-ms futures record
        await session.set_ts(t+1500)
        assert len(sent[-1]['paper_observations']) == 2
        await session.set_ts(t-1)
        assert sent[-1]['paper_observations'] == []
        assert sent[-1]['frame']['paper_observations'] == []
        await session.set_ts(t)
        assert [o['signal_id'] for o in sent[-1]['paper_observations']] == ['PAPER:first']
        await session.close_cache()
    asyncio.run(run())


def test_repeated_replay_signal_and_read_only_as_of_route(tmp_path, monkeypatch):
    from fastapi import FastAPI
    from backend.replay_api import register_replay_routes
    path, day, t = build_sparse_cache(tmp_path, monkeypatch, repeated_signal=True)
    app = FastAPI()
    manager = register_replay_routes(app, tmp_path/'api')
    monkeypatch.setattr(manager, 'find_ready', lambda *a: {'cache_path': str(path)})
    endpoint = next(r.endpoint for r in app.routes if r.path == '/api/replay/paper-observations')
    try:
        assert asyncio.run(endpoint(day, t-1, '09:15', '09:16', 0))['observations'] == []
        result = asyncio.run(endpoint(day, t+1500, '09:15', '09:16', 0))
        assert [o['signal_id'] for o in result['observations']] == ['PAPER:first', 'PAPER:last']
        assert result['observations'][0]['timestamp_ms'] == t
        assert result['observations'][0]['signal_context']['timestamp_ms'] == t
        monkeypatch.setattr(manager, 'find_ready', lambda *a: None)
        assert asyncio.run(endpoint(day, t)) == {'status': 'missing', 'observations': []}
        assert manager.jobs == {}  # reading never schedules a build
    finally: manager._executor.shutdown(wait=True)


def test_view_observations_respect_requested_window(tmp_path):
    from tests.phase10_4_replay_test import fake_cache
    path = tmp_path/'window.sqlite'
    day = '2026-10-13'
    fake_cache(path, day=day)
    cache = ReplayCache.open(path)
    for i, clock_text in enumerate(('09:16', '09:17', '09:19', '09:20')):
        ts = _clock_ms(day, clock_text)
        payload = dict(signal_id=str(i), timestamp_ms=ts)
        cache.conn.execute('INSERT INTO paper_observations VALUES(?,?,?,?)',
                           (str(i), ts, i, _json_pack(payload)))
    cache.conn.commit(); cache.close()
    view = ReplayCacheView(path, day, '09:17', '09:19')
    try:
        assert view.paper_observations(_clock_ms(day, '09:16')) == []
        assert [o['signal_id'] for o in view.paper_observations(_clock_ms(day, '09:17'))] == ['1']
        assert [o['signal_id'] for o in view.paper_observations(_clock_ms(day, '09:20'))] == ['1','2']
    finally: view.close()


def test_cache_identity_changes_with_reviewed_inputs_policy_and_old_files_preserved(tmp_path, monkeypatch):
    from tests.phase10_4_replay_test import fake_cache
    import backend.paper_plan_integration as integration
    path = bundle_file(tmp_path)
    manager = ReplayPreparationManager(tmp_path/'manager', paper_evidence_path=path)
    args = ('2026-10-13', '09:15', '09:30', 5)
    old_path = manager._cache_path(*args)
    fake_cache(old_path)
    cache = ReplayCache.open(old_path)
    cache.conn.execute('INSERT OR REPLACE INTO meta VALUES(?,?)',
        ('paper_plan_compatibility', json.dumps(manager.paper_inputs.compatibility())))
    cache.conn.execute('INSERT OR REPLACE INTO meta VALUES(?,?)',
        ('source_signature', json.dumps(manager._source_signature(*args))))
    cache.conn.commit(); cache.close()
    before = old_path.read_bytes()
    assert manager.find_ready(*args)
    # Explicit dated policy changes produce a different bundle digest, even if ID reused.
    bundle = json.loads(path.read_text())
    bundle['reviewed_cost_policy'] = policy(case()[2]['timestamp_ms'])
    path.write_text(json.dumps(bundle))
    changed = ReplayPreparationManager(tmp_path/'manager', paper_evidence_path=path)
    try:
        assert changed.find_ready(*args) is None
        assert changed._cache_path(*args) != old_path
        assert changed.resolve(*args)['status'] == 'missing'  # no rebuild triggered
        old_id = _stable_id(*args, changed.paper_inputs.compatibility())
        monkeypatch.setattr(integration, 'PLANNING_POLICY', 'synthetic-next-policy')
        assert changed.find_ready(*args) is None
        assert _stable_id(*args, changed.paper_inputs.compatibility()) != old_id
        assert old_path.read_bytes() == before
        assert changed.paper_inputs.fork().observations() == []
        cfg = changed._config(*args)
        with pytest.raises(ValueError, match='Incompatible cache preserved'):
            ReplayTimelineBuilderV1(old_path, paper_plans=changed.paper_inputs.fork()).build(cfg)
        assert old_path.read_bytes() == before
    finally:
        manager._executor.shutdown(wait=True)
        changed._executor.shutdown(wait=True)
