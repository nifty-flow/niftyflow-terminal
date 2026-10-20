"""Acceptance timing must allow the deliberately disconnected peer to resync."""
from types import SimpleNamespace
from collections import Counter
import json
import socket
import threading
import time

import pytest

from tools.ops import unified_ipc_load_verify as load


@pytest.mark.parametrize('fault',['ready','coverage','freshness','forced','pause','observer',
    'invalid_events','processing_overflows','gaps','callback_errors','slow_callbacks',
    'callback_latency','terminal_drops','publisher_drops','reconnects','read_ahead','delivered'])
def test_each_integrity_failure_remains_fatal_and_identified(fault):
    now=int(time.time()*1000)
    terminal=SimpleNamespace(ready=True,max_lag_ms=2500,freshness={k:now for k in ('depth','futures','spot')},
        counters=Counter(reconnects=1,processing_queue_high_water=10,max_callback_ms=500))
    health=dict(subscriber_drops_validation_observer=1)
    delivered=Counter({k:20 for k in ('depth','futures','spot','equity_quote')})
    equities=set(range(50)); forced=True; pauses=[True]
    expected=fault
    if fault=='ready': terminal.ready=False; expected='terminal_ready'
    elif fault=='coverage': equities.remove(0); expected='equity_coverage'
    elif fault=='freshness': terminal.freshness['spot']=now-2501; expected='fresh_core'
    elif fault=='forced': forced=False; expected='forced_disconnect'
    elif fault=='pause': pauses=[]; expected='slow_consumer_exercised'
    elif fault=='observer': health['subscriber_drops_validation_observer']=0; expected='observer_drops'
    elif fault=='callback_latency': terminal.counters['max_callback_ms']=2501
    elif fault=='terminal_drops': health['subscriber_drops_terminal']=1
    elif fault=='publisher_drops': health['publisher_drops']=1
    elif fault=='reconnects': terminal.counters['reconnects']=0; expected='reconnected'
    elif fault=='read_ahead': terminal.counters['processing_queue_high_water']=1; expected='read_ahead_exercised'
    elif fault=='delivered': delivered['depth']=10; expected='delivered_depth'
    else: terminal.counters[fault]=1
    with pytest.raises(AssertionError,match='IPC load acceptance: ') as caught:
        load.require_load_acceptance(terminal,health,forced,pauses,equities,delivered,['disconnect_or_gap'])
    evidence=json.loads(str(caught.value).split('IPC load acceptance: ',1)[1])
    assert expected in evidence['failed'] and evidence['predicates'][expected] is False
    assert evidence['terminal']==dict(terminal.counters) and evidence['publisher']==health


@pytest.mark.skipif(not hasattr(socket,'AF_UNIX'),reason='Real Unix sockets required')
def test_late_test_driver_disconnect_still_requires_fresh_recovery(tmp_path,monkeypatch):
    # Delay only the test driver. Acquisition, socket readers, callbacks and
    # production reconnect backoff continue normally on their own threads.
    driver=threading.get_ident(); started=time.monotonic(); delayed=[]
    def sleep(seconds):
        if threading.get_ident()==driver and seconds==.02 and not delayed and time.monotonic()-started>2.3:
            delayed.append(True); time.sleep(2.8)
        time.sleep(seconds)
    monkeypatch.setattr(load,'time',SimpleNamespace(time=time.time,monotonic=time.monotonic,sleep=sleep))
    report=load.run_load(tmp_path/'market.sock',burst_equities=True)
    assert delayed and report['status']=='PASS'
    assert report['terminal_drops']==report['transport_gaps']==0
    assert report['equity_coverage']==50 and report['forced_disconnects']==1
    assert report['research_continuity']=='PARTIAL_ACROSS_FORCED_DISCONNECT'
