"""Named regressions for all six production-readiness findings."""
import ast
import asyncio
from collections import defaultdict
from datetime import datetime, time as dt_time
import logging
from pathlib import Path
import threading
import time
from types import SimpleNamespace
from unittest.mock import Mock

import pandas as pd
import pytest
from dhanhq import MarketFeed
from collectors.unified_market import SYMBOLS, EquityQuotes, resolve_equities, market_route
from tests.unified_reliability_test import definitions
from tests.unified_ipc_test import subscriber, event, handshake, warm
from tests.unified_sdk_test import quote_packet


def test_p1_two_days_rebuild_workers_changed_futures_and_equities():
    ns = dict(threading=threading, time=time, logger=logging.getLogger('test'),
        SESSION_FEED_THREADS=[], SESSION_FEED_THREADS_LOCK=threading.Lock(),
        SESSION_ACTIVE=threading.Event(), SESSION_STOP_EVENT=threading.Event(), STOP_EVENT=threading.Event(),
        MARKET_CLOSE=dt_time(15,40), FEED_RECEIVE_TIMEOUT_SECONDS=.1,
        FEED_OBJECTS_LOCK=threading.Lock(), FEED_OBJECTS={}, close_active_feeds=lambda:None,
        MARKETS={'NIFTY':{'futures_security_id':99}}, EQUITY_QUOTES=EquityQuotes({'1':'A'}))
    recorded = []
    def worker(*args):
        recorded.append((threading.current_thread().name, ns['MARKETS']['NIFTY']['futures_security_id'],
                         dict(ns['EQUITY_QUOTES'].mapping)))
        ns['SESSION_STOP_EVENT'].wait(3)
    ns.update(depth_collector=worker, combined_market_collector=worker, option_collector=worker)
    definitions({'start_session_feed_threads','stop_session_feeds'}, ns)
    first_mapping={str(i+1):symbol for i,symbol in enumerate(SYMBOLS)}
    second_mapping={str(i+1001):symbol for i,symbol in enumerate(SYMBOLS)}
    for day, sid, mapping in ((1,99,first_mapping),(2,100,second_mapping)):
        ns['MARKETS']['NIFTY']['futures_security_id'] = sid
        ns['EQUITY_QUOTES'] = EquityQuotes(mapping)
        ns['SESSION_ACTIVE'].set()
        workers = ns['start_session_feed_threads']()
        deadline = time.monotonic()+2
        while len(recorded) < day*3 and time.monotonic() < deadline: time.sleep(.01)
        with pytest.raises(RuntimeError): ns['start_session_feed_threads']()
        ns['stop_session_feeds']()
        assert not any(t.is_alive() for t in workers)
    assert [r[1:] for r in recorded[:3]] == [(99,first_mapping)]*3
    assert [r[1:] for r in recorded[3:]] == [(100,second_mapping)]*3
    # The real feed loops must terminate on the per-session stop event too.
    tree = ast.parse(Path('collectors/dhan_depth_collector.py').read_text(encoding='utf-8'))
    for name in ('depth_collector','combined_market_collector','option_collector'):
        fn = next(n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name == name)
        loop = next(n for n in fn.body if isinstance(n,ast.While))
        assert 'SESSION_STOP_EVENT' in ast.unparse(loop.test)


@pytest.mark.parametrize('state', ['STALE','CONNECTING','DISCONNECTED','RECONNECTING','RATE_LIMITED','RECOVERING','UNKNOWN'])
def test_p1_unhealthy_control_blocks_all_engine_ingestion(state):
    s, emitted, *_ = subscriber(); handshake(s)
    ts = int(time.time()*1000)
    control = event(1,ts=ts); control.update(stream='control',payload={'state':state})
    s.consume(control,ts)
    for e in (event(2,ts=ts),event(3,side='ask',ts=ts),event(4,'spot',ts=ts),event(5,'futures',ts=ts)):
        s.consume(e,ts)
    assert not emitted and not s.ready
    healthy = event(6,ts=ts); healthy.update(stream='control',payload={'state':'RECEIVING'})
    s.consume(healthy,ts)
    for e in (event(7,ts=ts),event(8,side='ask',ts=ts),event(9,'spot',ts=ts),event(10,'futures',ts=ts)):
        s.consume(e,ts)
    assert len(emitted) == 4 and s.ready


def test_p1_missing_heartbeat_and_slow_callback_fail_closed():
    s, emitted, *_ = subscriber(); handshake(s)
    ts = int(time.time()*1000); warm(s,ts)
    before = len(emitted)
    s.consume(event(5,'futures',ts=ts+2600),ts+2600)
    assert not s.ready and len(emitted) == before
    s, *_ = subscriber(); handshake(s)
    s.on_event = lambda _:time.sleep(.01)
    s.max_lag_ms = 5
    with pytest.raises(ValueError): warm(s,int(time.time()*1000))
    assert not s.ready and s.counters['slow_callbacks'] == 1


def _run_market_session(sid, at=None):
    from tests.unified_golden_test import contracts, AT
    from collectors.unified_market import source_timestamp, futures_ltt_raw_epoch
    import struct
    mapping={str(sid+i):symbol for i,symbol in enumerate(SYMBOLS)}
    at=at or AT
    ns = contracts()
    frames = [dict(type='Quote Data',exchange_segment=1,security_id=sid,
                   _wire_packet=quote_packet(sid=sid)),
              dict(type='Quote Data',exchange_segment=1,security_id=sid,
                   _wire_packet=quote_packet(sid=sid)[:8]+struct.pack('<f',float('nan'))+quote_packet(sid=sid)[12:]),
              dict(type='Full Data',exchange_segment=2,security_id=sid,LTP='100',volume=100,LTQ=1),
              dict(type='Ticker Data',exchange_segment=0,security_id=sid,LTP='99')]
    stop = threading.Event()
    def get_data():
        if frames: return frames.pop(0)
        stop.set(); return None
    feed = SimpleNamespace(run_forever=lambda:None,get_data=get_data)
    active = threading.Event(); active.set()
    ns.update(MarketFeed=MarketFeed, MARKETS={'NIFTY':{'futures_security_id':sid,'index_security_id':sid}},
        EQUITY_QUOTES=EquityQuotes(mapping), UNIFIED_EQUITIES=True, UNIFIED_ACTIVE=True,
        DhanContext=lambda *a:None, ResilientMarketFeed=Mock(return_value=feed),
        CLIENT_ID='SYNTHETIC', DHAN_ACCESS_TOKEN='SYNTHETIC', TOKEN_GENERATION=1,TOKEN_LOCK=threading.Lock(),
        STOP_EVENT=stop, SESSION_STOP_EVENT=threading.Event(), SESSION_ACTIVE=active,
        logger=logging.getLogger('test'), time=time, now_ist=lambda:at, is_trading_session=lambda _:True,
        ensure_access_token_valid=Mock(), _register_feed=Mock(), _unregister_feed=Mock(), _token_rotated=lambda _:False,
        source_timestamp=source_timestamp, futures_ltt_raw_epoch=futures_ltt_raw_epoch,
        market_route=market_route, EQUITY_WRITER=SimpleNamespace(put=Mock()),
        publish_local=Mock(), safe_queue_put=Mock(), futures_queue='futures',spot_queue='spot',
        STATE_LOCK=threading.Lock(), STATE={},MARKET_STATE=defaultdict(dict),note_feed_success=Mock(),
        force_close_feed=Mock(), wait_feed_reconnect=Mock(), probe_token_after_feed_error=Mock(),send_throttled_error=Mock(),
        FUTURES_ID_TO_MARKET={str(sid):'NIFTY'},INDEX_ID_TO_MARKET={str(sid):'NIFTY'})
    definitions({'combined_market_collector'},ns)
    ns['combined_market_collector']()
    assert ns['EQUITY_QUOTES'].counters['invalid_packets'] == 1
    assert ns['EQUITY_WRITER'].put.call_count == 1
    assert [c.args[0] for c in ns['safe_queue_put'].call_args_list] == ['futures','spot']
    ns['wait_feed_reconnect'].assert_not_called()
    instruments = ns['ResilientMarketFeed'].call_args.args[1]
    assert len(instruments) == 52
    assert (2,str(sid),21) in instruments and (0,str(sid),15) in instruments
    assert (1,str(sid),17) in instruments
    return ns


@pytest.mark.parametrize('sid', [13,99])
def test_p1_equity_fault_isolation_and_p2_complete_tuple_dispatch(sid):
    _run_market_session(sid)


def test_two_calendar_days_actual_market_loop_changed_contract_and_all_equity_ids():
    from collectors.unified_market import IST
    first=_run_market_session(99,datetime(2026,10,15,9,15,tzinfo=IST))
    second=_run_market_session(100,datetime(2026,10,16,9,15,tzinfo=IST))
    assert first['EQUITY_QUOTES'].mapping != second['EQUITY_QUOTES'].mapping
    for ns,day,sid in ((first,'2026-10-15',99),(second,'2026-10-16',100)):
        rows=ns['EQUITY_WRITER'].put.call_args.args[0]
        assert rows['session_date'] == day
        assert ns['ResilientMarketFeed'].call_count == 1
        assert ns['safe_queue_put'].call_args_list[0].args[1]['security_id'] == str(sid)


def test_mapping_performance_realistic_master_without_row_iteration(monkeypatch):
    n = 100000
    master = pd.DataFrame(dict(SECURITY_ID=list(range(1,n+51)), EXCH_ID=['NSE']*(n+50),
        SEGMENT=['D']*n+['E']*50, SERIES=['']*n+['EQ']*50,
        TRADING_SYMBOL=['OTHER']*n+SYMBOLS))
    monkeypatch.setattr(pd.DataFrame,'iterrows',lambda _:(_ for _ in ()).throw(AssertionError('full row iteration')))
    started = time.perf_counter()
    result = resolve_equities(master)
    assert len(result) == 50 and time.perf_counter()-started < 5


def test_runtime_absolute_paths_and_original_lock_inode(tmp_path):
    import json
    from collectors.unified_market import RUNTIME_PATH_KEYS, verify_runtime_layout
    env={key:str(tmp_path/key.lower()) for key in RUNTIME_PATH_KEYS}
    lock=Path(env['COLLECTOR_LOCK_FILE']); lock.write_text('synthetic lock')
    info=lock.stat()
    layout={'paths':dict(env),'baseline_paths':dict(env),'baseline_lock_identity':[info.st_dev,info.st_ino]}
    path=tmp_path/'layout.json'; path.write_text(json.dumps(layout)); env['UNIFIED_LAYOUT_MANIFEST']=str(path)
    verify_runtime_layout(env)
    bad=dict(env,COLLECTOR_DATA_ROOT='relative/data')
    with pytest.raises(ValueError): verify_runtime_layout(bad)
    layout['baseline_lock_identity']=[0,0]; path.write_text(json.dumps(layout))
    with pytest.raises(ValueError): verify_runtime_layout(env)


def test_p1_bounded_browser_work_and_slow_client_resync():
    from backend.live_broadcast import BoundedBroadcaster
    async def run():
        gate = asyncio.Event(); resets=[]
        async def send(_): await gate.wait()
        async def resync(): resets.append(True)
        b = BoundedBroadcaster(asyncio.get_running_loop(),send,resync,capacity=4)
        for i in range(10000): b.submit({'i':i})
        assert b.queue.qsize() == 4 and b.drops == 9996
        await asyncio.sleep(.02)
        assert resets == [True] and b.queue.empty()
        await b.stop()
    asyncio.run(run())


def test_p1_real_broadcast_timeout_closes_stalled_browser():
    import json
    from unittest.mock import AsyncMock
    tree=ast.parse(Path('backend/app.py').read_text(encoding='utf-8'))
    node=next(n for n in tree.body if isinstance(n,ast.AsyncFunctionDef) and n.name=='broadcast')
    async def run():
        async def stuck(*args): await asyncio.sleep(10)
        client=SimpleNamespace()
        # Namespace is unhashable; use a regular synthetic WebSocket object.
        class Client: pass
        client=Client(); client.send_text=stuck; client.close=AsyncMock()
        ns=dict(asyncio=asyncio,json=json,Any=object,WebSocket=object,clients={client},clients_lock=asyncio.Lock())
        exec(compile(ast.Module(body=[node],type_ignores=[]),'<broadcast regression>','exec'),ns)
        await ns['broadcast']({'type':'health'})
        assert not ns['clients']; client.close.assert_awaited_once()
    asyncio.run(run())


def test_p1_prior_amt_preservation_and_causal_reconstruction(tmp_path):
    from backend.local_amt_recovery import recover_local_amt
    from backend.amt_context_engine import AMTContextConfig
    from tests.phase4_replay_amt_seed_test import prior_session_rows, epoch_ms
    root = tmp_path/'futures_full'
    prior_dir = root/'2026/10/09'; prior_dir.mkdir(parents=True)
    pd.DataFrame(prior_session_rows()).to_parquet(prior_dir/'futures_prior.parquet',index=False)
    current_dir = root/'2026/10/12'; current_dir.mkdir(parents=True)
    boundary = epoch_ms('2026-10-12',10,0)
    pd.DataFrame([{'received_at':epoch_ms('2026-10-12',9,15),'ltp':102.,'volume':10,'ltq':1},
                  {'received_at':boundary+60000,'ltp':99999.,'volume':99999,'ltq':1}]).to_parquet(
                      current_dir/'futures_current.parquet',index=False)
    engine, status = recover_local_amt(AMTContextConfig(),root,boundary)
    context = engine.context(boundary)
    assert status['prior']['status'] == 'SEEDED'
    assert context['previous_session']['session_date'] == '2026-10-09'
    assert context['previous_session_usable'] and context['session_high'] < 99999
    assert engine.chart_bars()['last_input_ts_ms'] < boundary
    resumed, status = recover_local_amt(engine.config,root,boundary,engine)
    assert status['prior']['status'] == 'PRESERVED'
    assert resumed.context(boundary)['previous_session'] == context['previous_session']
    # Next day preserves the actually observed previous day, never substitutes
    # the older complete day for a nearer partial day.
    next_day, status = recover_local_amt(engine.config,root,epoch_ms('2026-10-13',9,15),engine)
    assert next_day.context(epoch_ms('2026-10-13',9,15))['previous_session']['session_date'] == '2026-10-12'
    assert not next_day.context(epoch_ms('2026-10-13',9,15))['previous_session_usable']
