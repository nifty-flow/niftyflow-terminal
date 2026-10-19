"""2026-10-16 b7defbe IPC rejection, attribution and observer cleanup."""
import contextlib
import io
import json
import os
import socket
import struct
import subprocess
import time
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from collectors.local_ipc import Publisher, Subscriber, CallbackFailed, encode
from tools.ops import unified_deploy_remote as remote
from tests.emergency_recovery_test import live
from tests.unified_ipc_test import event


def test_all_historical_strict_blockers_are_reported_together():
    sample,health,market=live()
    sample['control']['collector']['subscriber_drops']=4
    health['local_feed'].update(invalid_events=1,slow_callbacks=0,max_callback_ms=495)
    with pytest.raises(remote.LivePredicateError) as caught: remote.validate_live_sample(sample,health,market)
    failed={p['predicate']:p for p in caught.value.failed}
    assert set(failed)=={'collector_subscriber_drops','terminal_invalid_events'}
    assert failed['collector_subscriber_drops']['actual']==4 and failed['terminal_invalid_events']['required']==0
    assert all(p['passed'] for p in caught.value.predicates if 'callback' in p['predicate'])


@pytest.mark.parametrize('counter',['invalid_events','subscriber_send_timeouts'])
def test_publisher_faults_remain_strict_even_with_fresh_data(counter):
    sample,health,market=live(); sample['control']['collector'][counter]=1
    with pytest.raises(remote.LivePredicateError) as caught: remote.validate_live_sample(sample,health,market)
    assert 'collector_'+counter in {p['predicate'] for p in caught.value.failed}


def test_callback_failure_and_nonboolean_readiness_cannot_pass():
    sample,health,market=live(); health['local_feed']['callback_errors']=1; health['market_open']=1
    with pytest.raises(remote.LivePredicateError) as caught: remote.validate_live_sample(sample,health,market)
    assert {p['predicate'] for p in caught.value.failed}=={'market_open','terminal_callback_errors'}


@pytest.mark.parametrize('kind',['market','control','callback','status_callback','gate'])
def test_terminal_fault_categories_are_distinct(kind):
    s=Subscriber('unused',Mock(),Mock(),Mock()); ts=int(time.time()*1000)
    s.consume(dict(schema_version=1,event_type='hello',epoch='e',sequence=0),ts)
    e=event(1,stream='control',ts=ts); e.update(epoch='e',payload={'state':'RECEIVING'})
    if kind=='control': e['payload']=[]
    if kind=='market': e['stream']='spot'; e['session_date']='1900-01-01'
    if kind=='callback':
        s.on_event=Mock(side_effect=ValueError('private callback text'))
        with pytest.raises(CallbackFailed): s._deliver(e,ts)
        # consume catches the typed callback error separately from wire faults.
        s._consume=Mock(side_effect=CallbackFailed())
    if kind=='status_callback': s.on_status=Mock(side_effect=ValueError('private callback text'))
    if kind=='gate': e['stream']='spot'
    if kind=='gate':
        s.consume(e,ts)
        assert s.counters['upstream_gated_not_receiving']==1 and s.counters['invalid_events']==0
    else:
        with pytest.raises(ValueError): s.consume(e,ts)
        assert s.counters['invalid_events']==(0 if kind in ('callback','status_callback') else 1)
        if kind in ('callback','status_callback'): assert s.counters['callback_errors']==1
        else: assert s.counters['invalid_'+kind+'_events']==1
        assert 'private callback text' not in json.dumps(s.counters)


def test_invalid_wire_frame_is_not_attributed_to_callback_or_control(monkeypatch):
    s=Subscriber('unused',Mock(),Mock(),Mock())
    monkeypatch.setattr('collectors.local_ipc.receive',Mock(side_effect=ValueError('invalid length')))
    with pytest.raises(ValueError): s._receive()
    assert s.counters['wire_decode_errors']==s.counters['invalid_events']==1
    assert s.counters['callback_errors']==0
    assert s.counters['last_rejection']['reason']=='wire_decode_ValueError'


def observer(monkeypatch,events,tail=b''):
    hello=dict(schema_version=1,event_type='hello',epoch='e',sequence=0)
    buffer=bytearray(encode(hello)+b''.join(encode(e) for e in events)+tail)
    class Socket:
        def __enter__(self): return self
        def __exit__(self,*a): pass
        def settimeout(self,t): pass
        def connect(self,p): pass
        def sendall(self,b):
            assert json.loads(b[4:])['consumer']=='validation_observer'
        def recv(self,n):
            if not buffer: raise TimeoutError()
            b=bytes(buffer[:n]); del buffer[:n]; return b
    monkeypatch.setattr(socket,'socket',lambda *a:Socket())
    monkeypatch.setattr(socket,'AF_UNIX',1,raising=False)
    monkeypatch.setattr(os,'nice',Mock(),raising=False)
    def command(args,**kw):
        assert args[-5:-2]==['-I','-S','-B'] and kw['isolated'] is True
        out=io.StringIO()
        with contextlib.redirect_stdout(out): exec(args[-1],{})
        return out.getvalue()
    monkeypatch.setattr(remote,'command',command)
    return remote.ipc_observation()


@pytest.mark.parametrize('fault',['none','stale','gap','side','quantity','orders','partial','control'])
def test_observer_reports_actual_predicate_and_threshold(monkeypatch,fault):
    ts=int(time.time()*1000)
    e=event(1,ts=ts); e['epoch']='e'
    expected={'stale':'event_age_ms','gap':'sequence','side':'depth_side','quantity':'depth_values',
              'orders':'depth_values','partial':'frame_complete','control':'payload'}
    if fault=='stale': e['received_ts_ms']-=3000
    if fault=='gap': e['sequence']=2
    if fault=='side': e['payload']['side']='other'
    if fault=='quantity': e['payload']['rows'][0]['quantity']=-1
    if fault=='orders': e['payload']['rows'][0]['orders']='bad'
    if fault=='control': e.update(stream='control',payload=[])
    tail=struct.pack('!I',200)+b'{}' if fault=='partial' else b''
    if fault=='none':
        sample=observer(monkeypatch,[e],tail)
        assert sample['phase']=='complete' and sample['counts']['depth']==1 and not sample['failed_predicates']
    else:
        with pytest.raises(remote.IPCObservationError) as caught: observer(monkeypatch,[e],tail)
        failed=caught.value.sample['failed_predicates']
        assert failed[0]['predicate']==expected[fault]
        assert 'actual' in failed[0] and 'required' in failed[0]


def test_observer_timeout_keeps_last_partial_report(monkeypatch):
    report=dict(phase='observing',counts={'depth':3},failed_predicates=[])
    monkeypatch.setattr(remote,'command',Mock(side_effect=subprocess.TimeoutExpired(['private'],5,output=json.dumps(report))))
    with pytest.raises(remote.IPCObservationError) as caught: remote.ipc_observation()
    assert caught.value.sample['counts']=={'depth':3}
    assert caught.value.sample['failed_predicates'][0]['predicate']=='observer_process'


def test_observer_timeout_kills_entire_process_group_and_reaps_launcher(monkeypatch):
    process=Mock(pid=123,returncode=None)
    process.communicate.side_effect=[subprocess.TimeoutExpired(['observer'],5),('partial','diagnostic')]
    context=Mock(); context.__enter__=Mock(return_value=process); context.__exit__=Mock(return_value=False)
    monkeypatch.setattr(remote.subprocess,'Popen',Mock(return_value=context))
    kill=Mock(); monkeypatch.setattr(remote.os,'killpg',kill,raising=False)
    monkeypatch.setattr(remote.signal,'SIGKILL',9,raising=False)
    with pytest.raises(subprocess.TimeoutExpired) as caught: remote.command(['observer'],isolated=True,timeout=5)
    kill.assert_called_once_with(123,9)
    assert process.communicate.call_count==2 and caught.value.stdout=='partial'


def test_consumer_loss_attribution_is_bounded_and_never_exempted():
    from queue import Queue
    p=Publisher('unused')
    class Socket:
        def shutdown(self,*a): pass
        def close(self): pass
    for i in range(40):
        sock=Socket(); p.clients[sock]=Queue(maxsize=1)
        p.client_records[sock]=dict(id=str(i),consumer='validation_observer',pid=123,uid=1,gid=1)
        p._disconnect(sock,'queue_full')
    assert len(p.health()['recent_disconnects'])==32
    assert all(r['consumer']=='validation_observer' and r['pid']==123 for r in p.health()['recent_disconnects'])
    sample,health,market=live()
    sample['control']['collector'].update(subscriber_drops=1,subscriber_drops_validation_observer=1)
    with pytest.raises(remote.LivePredicateError): remote.validate_live_sample(sample,health,market)


def test_read_ahead_overflow_is_explicit_and_never_calls_engines(monkeypatch):
    from queue import Queue
    import threading
    callback=Mock(); s=Subscriber('unused',callback,Mock(),Mock(),processing_capacity=1)
    s.ready=True; queue=Queue(maxsize=1); failed=threading.Event(); errors=[]; sock=Mock()
    events=[event(i,stream='spot') for i in (1,2)]
    monkeypatch.setattr('collectors.local_ipc.receive',Mock(side_effect=events))
    s._read_ahead(sock,queue,failed,errors)
    assert failed.is_set() and not s.ready and s.counters['processing_overflows']==1
    assert s.counters['invalid_events']==s.counters['callback_errors']==0
    assert s.counters['last_processing_failure']['sequence']==2
    assert queue.get_nowait()['sequence']==1
    callback.assert_not_called(); sock.shutdown.assert_called_once()
    assert errors and 'overflow' in str(errors[0])


def test_full_sender_queue_gets_bounded_handoff_outside_shared_lock():
    from queue import Queue
    import json,struct
    p=Publisher('unused',client_capacity=1)
    sock=Mock()
    class YieldingQueue(Queue):
        def put(self,item,block=True,timeout=None):
            if block:
                assert timeout==.005 and not p.lock.locked()
                self.get_nowait()  # An already runnable sender drains its slot.
            return super().put(item,block,timeout)
    queue=YieldingQueue(maxsize=1); queue.put_nowait(b'hello')
    p.clients[sock]=queue
    p.client_records[sock]=dict(consumer='terminal',enqueued=0,queue_high_water=1)
    assert p.publish('spot',dict(LTP=100),1000,13,0)
    original=p.queue.get
    def get(*args,**kwargs):
        result=original(*args,**kwargs); p.stop_event.set(); return result
    p.queue.get=get
    p._distribute()
    assert p.counters['sender_handoffs']==1 and p.counters['subscriber_drops']==0
    frame,queued,stamp=queue.get_nowait()
    assert struct.unpack('!I',frame[:4])[0]==len(frame)-4
    decoded=json.loads(frame[4:])
    assert decoded['received_ts_ms']==stamp==1000 and decoded['sequence']==1
    assert p.client_capacity==1
