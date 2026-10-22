"""16 October incident regressions. Synthetic data only; no Oracle access."""
import ast
from collections import Counter
from datetime import datetime, timedelta
import json
import logging
from pathlib import Path
from queue import Queue, Empty
import subprocess
import threading
import time
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
import pyarrow.parquet as pq
from backend.amt_context_engine import AMTContextConfig, AMTContextEngineV1
from backend import local_amt_recovery as recovery
from collectors.local_ipc import CallbackBudgetExceeded
from tests.unified_ipc_test import subscriber, handshake, warm, event
from tests.unified_reliability_test import definitions
from tests.unified_golden_test import contracts, synthetic_rows, AT
from tests.unified_release_test import plan
from tests.emergency_recovery_test import live, identity
from tools.ops import unified_deploy_remote as remote


def test_callback_49830ms_is_consumer_fault_and_still_resyncs(monkeypatch):
    s,_,resets,_=subscriber(); ts=int(time.time()*1000); handshake(s,ts); warm(s,ts)
    clock=[0.0]
    monkeypatch.setattr(time,'monotonic',lambda:clock[0])
    s.on_event=lambda e:clock.__setitem__(0,49.83001)
    with pytest.raises(CallbackBudgetExceeded): s.consume(event(5,'futures',ts=ts),ts)
    assert not s.ready and s.counters['slow_callbacks']==1
    assert s.counters['max_callback_ms']==49830 and s.counters['max_callback_stream']=='futures'
    assert s.counters['invalid_events']==0 and resets[-1]=='callback_budget'


def test_collector_metrics_keep_original_receipt_time_after_disconnect():
    from backend.local_adapter import LocalAdapter
    adapter=LocalAdapter(*[lambda *a:None for _ in range(5)])
    adapter.status(dict(state='RECEIVING',received_ts_ms=1000,collector={'equity_fresh_count':50}))
    adapter.status(dict(state='STALE'))
    assert adapter.collector_health_ts_ms==1000
    assert adapter.collector_health['equity_fresh_count']==50


def test_no_archive_io_in_callback_preserves_causal_prepared_prior(monkeypatch,tmp_path):
    prior=AMTContextEngineV1(AMTContextConfig())
    prior.seed_previous_session(dict(session_date='2026-10-15',coverage_status='PARTIAL'))
    cutoff=int(datetime(2026,10,16,12,34,tzinfo=recovery.IST).timestamp()*1000)
    forbidden=Mock(side_effect=AssertionError('archive scan inside IPC callback'))
    monkeypatch.setattr(recovery,'_seed_previous_session_amt',forbidden)
    monkeypatch.setattr(recovery,'restore_current_session',forbidden)
    engine,status=recovery.recover_local_amt(prior.config,tmp_path,cutoff,prior,allow_archive=False)
    assert engine.context(cutoff)['previous_session']['session_date']=='2026-10-15'
    assert not engine.context(cutoff)['previous_session_usable']
    assert status['current']['reason']=='ARCHIVE_DISABLED_IN_CALLBACK'
    forbidden.assert_not_called()


def test_callback_cannot_reuse_future_amt_or_invent_complete_context(monkeypatch,tmp_path):
    prior=AMTContextEngineV1(AMTContextConfig())
    cutoff=int(datetime(2026,10,16,12,34,tzinfo=recovery.IST).timestamp()*1000)
    prior.on_trade(dict(ts=cutoff+60000,ltp=99999,volume=10,ltq=1))
    engine,status=recovery.recover_local_amt(prior.config,tmp_path,cutoff,prior,allow_archive=False)
    assert engine is not prior and engine.chart_bars()['last_input_ts_ms'] is None
    assert status['prior']['status']=='UNAVAILABLE'


def test_local_warmup_precedes_adapter_and_first_future_never_scans_archives(tmp_path):
    import os,sys
    code='''
import time
from backend import app
from backend import local_amt_recovery as r
from backend.amt_context_engine import AMTContextEngineV1
def prepare(config,root,cutoff,previous):
 e=AMTContextEngineV1(config)
 e.seed_previous_session(dict(session_date='2026-10-15',coverage_status='PARTIAL'))
 return e,dict(cutoff_ms=cutoff,synthetic_preparation=True)
app.recover_local_amt=prepare
import asyncio
class PreparedAdapter:
 def start(self): pass
 def stop(self): pass
app.create_adapter=lambda **kw:PreparedAdapter()
asyncio.run(app.start_live_adapter())
app.adapter=None  # This unit test drives callbacks directly, without IPC.
app.reset_local_state('handshake')
assert app.local_amt_previous_engine.health()['previous_session_available']
app.recover_local_amt=r.recover_local_amt
def forbidden(*a,**kw): raise AssertionError('archive touched by live callback')
r._seed_previous_session_amt=forbidden; r.restore_current_session=forbidden
from datetime import datetime
from zoneinfo import ZoneInfo
ts=int(datetime(2026,10,16,12,34,tzinfo=ZoneInfo('Asia/Kolkata')).timestamp()*1000)
app.on_futures(dict(LTP=100,LTQ=1,volume=1,__local_received_ts_ms=ts))
assert app.state.health['local_amt_preparation']['synthetic_preparation']
assert app.amt_context_engine.context(ts)['previous_session']['session_date']=='2026-10-15'
'''
    env=dict(os.environ,NIFTYFLOW_FEED_SOURCE='local',NIFTY_DATA_ROOT=str(tmp_path/'data'),
             PAPER_SIGNAL_JOURNAL_ROOT=str(tmp_path/'journal'),ANALYST_AMT_TRAIL_ROOT=str(tmp_path/'trail'))
    result=subprocess.run([sys.executable,'-c',code],env=env,capture_output=True,text=True)
    assert result.returncode==0,result.stderr
    tree=ast.parse(Path('backend/app.py').read_text(encoding='utf-8'))
    initializer=next(n for n in tree.body if isinstance(n,ast.AsyncFunctionDef) and n.name=='start_live_adapter')
    text=ast.unparse(initializer)
    assert text.index('await asyncio.to_thread(prepare_local_amt)')<text.index('adapter.start()')


def worker(tmp_path):
    service=object.__new__(remote.EmergencyServices)
    service.plan=plan(); service.settings={}; service.rendered=tmp_path/'units'
    service.evidence={}; service.keep_terminal=False; service.started=time.time(); service.before={}
    service.progress_path=tmp_path/'live-validation-progress.json'
    return service


def test_worker_has_reporting_margin_and_preserves_predicate_result(tmp_path,monkeypatch):
    service=worker(tmp_path)
    monkeypatch.setattr(remote.time,'monotonic',lambda:100.0)
    evidence=dict(failure='Market-open feed is not ready/healthy',failure_kind='predicate_deadline')
    runner=Mock(return_value=SimpleNamespace(stdout=json.dumps(dict(accepted=False,evidence=evidence))))
    monkeypatch.setattr(remote.subprocess,'run',runner)
    assert not service.local_health() and service.live_evidence==evidence
    request=json.loads(runner.call_args.kwargs['input'])
    assert request['deadline']==515 and runner.call_args.kwargs['timeout']==420


@pytest.mark.parametrize('failure',['timeout','exit','protocol'])
def test_worker_failure_classification_keeps_last_checkpoint(tmp_path,monkeypatch,failure):
    service=worker(tmp_path)
    remote.save(service.progress_path,dict(revision=service.plan['revision'],phase='terminal_health',attempts=12,
                failure='Market-open feed is not ready/healthy',acquisition={'control_state':'RECEIVING'}))
    if failure=='timeout': error=subprocess.TimeoutExpired('worker',420)
    elif failure=='exit': error=subprocess.CalledProcessError(1,'worker',stderr='token=secret wss://feed/?auth=hidden')
    else: error=ValueError('bad JSON')
    monkeypatch.setattr(remote.subprocess,'run',Mock(side_effect=error))
    assert not service.local_health()
    assert service.live_evidence['phase']=='terminal_health' and service.live_evidence['attempts']==12
    assert service.live_evidence['failure_kind']==dict(timeout='hard_timeout',exit='worker_exit',protocol='worker_protocol')[failure]
    assert 'secret' not in json.dumps(service.live_evidence) and 'hidden' not in json.dumps(service.live_evidence)


def test_failed_terminal_retains_healthy_acquisition_evidence_and_strict_gates(tmp_path,monkeypatch):
    service=worker(tmp_path); clock=[0.0]
    monkeypatch.setattr(remote.time,'monotonic',lambda:clock[0])
    monkeypatch.setattr(remote.time,'sleep',lambda n:clock.__setitem__(0,clock[0]+n))
    monkeypatch.setattr(remote,'collector_identity',lambda *a:identity())
    monkeypatch.setattr(remote,'established_tls',lambda pid:2)
    sample,health,market=live(); health['local_feed']['ready']=False
    monkeypatch.setattr(remote,'ipc_observation',lambda:sample)
    monkeypatch.setattr(remote,'get_json',lambda p:health if p=='/health' else market)
    assert not service._live_until(5)
    saved=json.loads(service.progress_path.read_text())
    assert saved['failure_kind']=='predicate_deadline' and saved['acquisition']['counts']['futures']==2
    assert saved['terminal']['ready'] is False and saved['rejected_phase']=='terminal_market_state'
    health['local_feed']['ready']=True; sample['control']['collector']['subscriber_drops']=2
    with pytest.raises(ValueError,match='data loss'): remote.validate_live_sample(sample,health,market)


def test_shutdown_waits_for_all_final_bucket_writes_and_preserves_existing_parts(tmp_path):
    ns=contracts(); stop=threading.Event(); force=threading.Event(); state=Counter()
    ns.update(STOP_EVENT=stop,SESSION_STOP_EVENT=threading.Event(),SESSION_ACTIVE=threading.Event(),
        FORCE_FLUSH_EVENT=force,EQUITY_WRITER_STOP=threading.Event(),EQUITY_THREAD=None,IPC_PUBLISHER=None,
        SESSION_FEED_THREADS_LOCK=threading.Lock(),SESSION_FEED_THREADS=[],
        stop_session_feeds=Mock(),time=time,Empty=Empty,STATE_LOCK=threading.Lock(),STATE=state,
        MARKET_STATE={'NIFTY':Counter()},logger=logging.getLogger('drain-test'),
        send_throttled_error=Mock(),now_ist=lambda:AT,market_data_dir=lambda market,kind:tmp_path/kind)
    definitions({'_multi_market_writer','should_force_flush','shutdown'},ns)
    rows=synthetic_rows(ns); threads=[]; existing={}; writes=[]
    original=ns['write_rows_to_chunk']
    for kind,part in rows.items():
        prefix={'depth_200':'depth200','futures_full':'futures','spot':'spot','options_chain':'options'}[kind]
        original(part,tmp_path/kind,prefix)
        path=next((tmp_path/kind).rglob('*.parquet')); existing[path]=path.read_bytes()
    def slow_write(*args):
        time.sleep(.03); result=original(*args); writes.append(True); return result
    ns['write_rows_to_chunk']=slow_write
    for key,(kind,part) in zip(('depth_queue','futures_queue','spot_queue','options_queue'),rows.items()):
        queue=ns[key]=Queue(); queue.put(part)
        prefix={'depth_200':'depth200','futures_full':'futures','spot':'spot','options_chain':'options'}[kind]
        thread=threading.Thread(target=ns['_multi_market_writer'],args=(queue,kind,prefix,kind,kind),daemon=True)
        thread.start(); threads.append(thread)
    ns['PARQUET_WRITER_THREADS']=threads
    ns['shutdown']()
    assert not any(t.is_alive() for t in threads) and len(writes)>=4
    assert ns['EQUITY_WRITER_STOP'].is_set() and ns['stop_session_feeds'].call_count==1
    ns['send_throttled_error'].assert_not_called()
    for path,content in existing.items(): assert path.read_bytes()==content
    for kind,part in rows.items():
        files=list((tmp_path/kind).rglob('*.parquet'))
        assert sum(pq.ParquetFile(f).metadata.num_rows for f in files)==2*len(part)


def test_health_warning_classifies_delivery_loss_and_does_not_spam_unchanged_counts():
    count=[0]
    def wait(n): count[0]+=1; return count[0]>5
    metrics=dict(subscriber_drops=2)
    ns=dict(STOP_EVENT=SimpleNamespace(wait=wait),IPC_PUBLISHER=SimpleNamespace(health=lambda:dict(metrics)),
        market_data_gate=lambda market:(True,[]),EQUITY_QUOTES=None,UNIFIED_EQUITIES=False,
        EQUITY_WRITER=SimpleNamespace(errors=0,drops=0),SESSION_ACTIVE=SimpleNamespace(is_set=lambda:True),
        time=SimpleNamespace(monotonic=lambda:1),ERROR_ALERT_COOLDOWN_SECONDS=300,
        publish_local=Mock(),now_ist=lambda:AT,send_throttled_error=Mock())
    definitions({'ipc_monitor'},ns); ns['ipc_monitor']()
    ns['send_throttled_error'].assert_called_once()
    message=ns['send_throttled_error'].call_args.args[1]
    assert 'acquisition=FRESH' in message and 'subscriber_drops_total=2 (downstream delivery)' in message
