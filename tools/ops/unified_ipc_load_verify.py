"""Private synthetic IPC load test. No broker imports, credentials or services."""
from collections import Counter
import json
from pathlib import Path
import socket
import threading
import time

from collectors.local_ipc import Publisher, encode, receive
from backend.local_adapter import LocalAdapter
from backend.engine import OrderBookEngine, TradeEngine
from backend.feature_engine import UnifiedFeatureEngineV1
from backend.amt_context_engine import AMTContextConfig
from backend.local_amt_recovery import recover_local_amt


def require_load_acceptance(terminal,health,forced,pauses,equities,delivered,generations):
    """Snapshot each predicate before cleanup changes readiness/counters."""
    counters=dict(terminal.counters); now=int(time.time()*1000)
    predicates=dict(forced_disconnect=forced,slow_consumer_exercised=bool(pauses),terminal_ready=terminal.ready,
        equity_coverage=len(equities)==50,reconnected=counters.get('reconnects',0)>=1 and 'disconnect_or_gap' in generations,
        fresh_core=all(0<=now-terminal.freshness.get(k,0)<=terminal.max_lag_ms for k in ('depth','futures','spot')),
        publisher_drops=health.get('publisher_drops',0)==0,terminal_drops=health.get('subscriber_drops_terminal',0)==0,
        observer_drops=health.get('subscriber_drops_validation_observer',0)==1,
        read_ahead_exercised=counters.get('processing_queue_high_water',0)>1,
        callback_latency=counters.get('max_callback_ms',0)<=terminal.max_lag_ms)
    for key in ('invalid_events','processing_overflows','gaps','callback_errors','slow_callbacks'):
        predicates[key]=counters.get(key,0)==0
    for key in ('depth','futures','spot','equity_quote'): predicates['delivered_'+key]=delivered[key]>10
    failed=[name for name,passed in predicates.items() if not passed]
    if failed:
        raise AssertionError('IPC load acceptance: '+json.dumps(dict(failed=failed,predicates=predicates,
            forced=forced,pauses=bool(pauses),ready=terminal.ready,equity_coverage=len(equities),
            delivered=dict(delivered),terminal=counters,publisher=health,reset_reasons=list(generations)),sort_keys=True))


def run_load(path,acquire=lambda *args:None,seconds=6,burst_equities=False):
    """20 Hz 200-level sides + futures/spot + all 50 equities, two consumers.

    acquire is an independent collector/writer sink, invoked before publication.
    The real analytical consumer pauses for 500ms, then is forced to reconnect.
    Nothing can place orders; all paths must be private test paths.
    """
    path=Path(path); cold_root=path.parent/'empty-futures'
    cold_root.mkdir(exist_ok=True)
    cutoff=int(time.time()*1000)
    amt,prepared=recover_local_amt(AMTContextConfig(),cold_root,cutoff)
    engines=dict(book=OrderBookEngine(99),trade=TradeEngine(),feature=UnifiedFeatureEngineV1(),amt=amt)
    generations=[]; delivered=Counter(); equities=set(); order=[]; pauses=[]
    failures=[]; finished=threading.Event(); reset_count=[0]; needs_recovery=[True]
    def reset(reason):
        reset_count[0]+=1; generations.append(reason)
        equities.clear()  # Coverage must be rebuilt on the current connection.
        engines['book']=OrderBookEngine(99); engines['trade']=TradeEngine(); engines['feature']=UnifiedFeatureEngineV1()
        needs_recovery[0]=True
    def depth(side,rows,ts):
        engines['book'].apply_side(side,rows,ts)
        book=engines['book'].normalized_book()
        if book: engines['feature'].on_book(book)
    def futures(row):
        ts=row.pop('__local_received_ts_ms')
        if needs_recovery[0]:
            engines['amt'],status=recover_local_amt(engines['amt'].config,cold_root,ts,engines['amt'],allow_archive=False)
            current=status['current']
            assert (current.get('reason')=='ARCHIVE_DISABLED_IN_CALLBACK' or
                    (current.get('status')=='PRESERVED_OBSERVATIONS' and current['last_input_ts_ms']<=ts))
            needs_recovery[0]=False
        row['__replay_timestamp_ms']=ts
        trade=engines['trade'].apply(row)
        engines['feature'].on_trade(trade); engines['amt'].on_trade(trade)
    def spot(row): engines['feature'].on_spot(dict(timestamp_ms=row['__local_received_ts_ms'],ltp=float(row['LTP'])))
    adapter=LocalAdapter(depth,futures,spot,lambda *a:None,reset)
    terminal=adapter.subscriber; terminal.path=str(path)
    callback=terminal.on_event
    started=time.monotonic()
    def process(event):
        # One bounded pause reproduces the historical socket-reader coupling.
        if not pauses and event['stream']=='depth' and time.monotonic()-started>.7:
            pauses.append(True); time.sleep(.5)
        generation=reset_count[0]
        if order and order[-1][0]==generation: assert event['sequence']>order[-1][1]
        order.append((generation,event['sequence']))
        try: callback(event)
        except Exception as exc:
            failures.append(exc); raise
        delivered[event['stream']]+=1
        if event['stream']=='equity_quote': equities.add(event['security_id'])
    terminal.on_event=process
    publisher=Publisher(path,capacity=10000); publisher.start()
    slow=socket.socket(socket.AF_UNIX,socket.SOCK_STREAM)
    slow.setsockopt(socket.SOL_SOCKET,socket.SO_RCVBUF,1024); slow.settimeout(2)
    acquired=Counter()
    def publish(stream,payload,ts,sid=None,segment=None):
        acquire(stream,payload,ts); acquired[stream]+=1
        if not publisher.publish(stream,payload,ts,sid,segment): raise AssertionError('Collector publisher queue overflow')
    def produce():
        i=0
        try:
            while not finished.is_set():
                ts=int(time.time()*1000); i+=1
                publish('control',dict(state='RECEIVING'),ts)
                for side in ('bid','ask'):
                    rows=[dict(price=100-n*.05 if side=='bid' else 101+n*.05,quantity=10+n,orders=2) for n in range(200)]
                    publish('depth',dict(side=side,rows=rows),ts,99,2)
                publish('futures',dict(type='Full Data',LTP='100.5',LTQ=2,LTT='04:32:00',volume=1000+i*2,
                                      security_id=99,exchange_segment=2),ts,99,2)
                publish('spot',dict(type='Ticker Data',LTP='100.25',security_id=13,exchange_segment=0),ts,13,0)
                rounds=(5 if i%5==1 else 0) if burst_equities else 1
                for repeat in range(rounds):
                    for sid in range(1000,1050): publish('equity_quote',dict(ltp=100,volume=i,security_id=str(sid)),ts,sid,1)
                if i%20==0: acquire('options',dict(ltp=100,volume=i),ts)
                finished.wait(.05)
        except BaseException as exc: failures.append(exc); finished.set()
    producer=threading.Thread(target=produce)
    try:
        terminal.start()
        slow.connect(str(path)); slow.sendall(encode(dict(schema_version=1,event_type='subscribe',consumer='validation_observer')))
        receive(slow); producer.start()
        # A hello-only diagnostic must never acquire a market-data queue.
        with socket.socket(socket.AF_UNIX,socket.SOCK_STREAM) as probe:
            probe.settimeout(2); probe.connect(str(path))
            probe.sendall(encode(dict(schema_version=1,event_type='inspect')))
            assert receive(probe)['event_type']=='hello' and probe.recv(1)==b''
        deadline=time.monotonic()+seconds
        forced=False; recovery_deadline=deadline
        while not failures:
            now=time.monotonic()
            recovered=terminal.ready and terminal.counters['reconnects']>=1 and len(equities)==50
            # The driver may be scheduled late. Give the deliberate disconnect
            # its own bounded recovery window while continuing real traffic.
            # Never retry the test or forgive cumulative integrity failures.
            if now>=deadline and (not forced or recovered or now>=recovery_deadline): break
            if not forced and time.monotonic()-started>2.5 and terminal.ready:
                assert terminal.counters['invalid_events']==terminal.counters['processing_overflows']==terminal.counters['gaps']==0, (
                    'IPC pre-disconnect integrity: '+json.dumps(dict(terminal=dict(terminal.counters),publisher=publisher.health())))
                assert publisher.health().get('subscriber_drops_terminal',0)==0, (
                    'IPC pre-disconnect terminal loss: '+json.dumps(dict(terminal=dict(terminal.counters),publisher=publisher.health())))
                terminal.sock.shutdown(socket.SHUT_RDWR); forced=True
                recovery_deadline=time.monotonic()+seconds
            time.sleep(.02)
        if failures: raise failures[0]
        health=publisher.health()
        require_load_acceptance(terminal,health,forced,pauses,equities,delivered,generations)
        return dict(status='PASS',acquired=dict(acquired),delivered=dict(delivered),equity_coverage=len(equities),
                    equity_burst_size=250 if burst_equities else 50,
                    callbacks_max_ms=terminal.counters['max_callback_ms'],processing_high_water=terminal.counters['processing_queue_high_water'],
                    forced_disconnects=1,observer_drops=1,terminal_drops=0,transport_gaps=0,
                    hello_only_probe_subscriptions=0,
                    cold_amt_prepared_before_subscribe=bool(prepared),reset_reasons=list(generations),
                    research_continuity='PARTIAL_ACROSS_FORCED_DISCONNECT')
    finally:
        finished.set()
        if producer.ident: producer.join(timeout=3)
        terminal.stop(); slow.close(); publisher.stop()
        assert not producer.is_alive() and not terminal.thread.is_alive()
