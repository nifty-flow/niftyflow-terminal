import json
import os
from pathlib import Path
from queue import Queue
import socket
import struct
import subprocess
import sys
import threading
import time
import tempfile

import pytest

from collectors.local_ipc import Publisher, Subscriber, VERSION, MAX_FRAME, encode, receive
from backend.local_adapter import create_adapter, normalize_futures
from backend.dhan_adapter import DhanAdapter


def subscriber():
    emitted, resets, statuses = [], [], []
    return Subscriber('unused', emitted.append, resets.append, statuses.append), emitted, resets, statuses


def event(seq, stream='depth', side='bid', ts=None):
    ts = ts or int(time.time()*1000)
    from collectors.local_ipc import IST
    from datetime import datetime
    payload = {'side':side, 'rows':[{'price':100 if side == 'bid' else 101, 'quantity':10, 'orders':1}]}
    if stream != 'depth': payload = {'LTP':'100.50', 'volume':100, 'LTQ':1}
    return dict(schema_version=1, epoch='test', sequence=seq, stream=stream, event_type='update',
                received_ts_ms=ts, source_ts_ms=None, session_date=datetime.fromtimestamp(ts/1000, IST).date().isoformat(),
                security_id='13' if stream == 'spot' else '99', exchange_segment=0 if stream == 'spot' else 2, payload=payload)


def handshake(s, ts=None):
    s.consume(dict(schema_version=1, event_type='hello', epoch='test', sequence=-1))
    control = event(0,ts=ts)
    control.update(stream='control', payload={'state':'RECEIVING'})
    s.consume(control)


def warm(s, ts):
    for e in (event(1, ts=ts), event(2, side='ask', ts=ts), event(3, 'spot', ts=ts), event(4, 'futures', ts=ts)):
        s.consume(e, ts)


def test_frames_version_size_eof_and_chunking():
    left, right = socket.socketpair()
    try:
        payload = dict(schema_version=1, stream='control')
        frame = encode(payload)
        def send():
            for byte in frame: left.sendall(bytes([byte]))
        t = threading.Thread(target=send); t.start()
        assert receive(right) == payload
        t.join()
        left.sendall(struct.pack('!I', MAX_FRAME+1))
        with pytest.raises(ValueError): receive(right)
        left.sendall(encode({'schema_version':2}))
        with pytest.raises(ValueError): receive(right)
        left.close()
        with pytest.raises(EOFError): receive(right)
    finally:
        left.close(); right.close()
    with pytest.raises(ValueError): encode({'payload':'x'*MAX_FRAME})
    with pytest.raises(ValueError): encode({'payload':float('nan')})


def test_pair_gap_stale_version_epoch_and_session():
    s, emitted, resets, statuses = subscriber()
    ts = int(time.time()*1000)
    handshake(s,ts)
    s.consume(event(1, ts=ts), ts)
    assert not emitted
    s.consume(event(2, side='ask', ts=ts), ts)
    assert not emitted  # futures/spot required as well as a fresh pair
    s.consume(event(3, 'spot', ts=ts), ts)
    s.consume(event(4, 'futures', ts=ts), ts)
    assert s.ready and len(emitted) == 4
    for bad in ({**event(6, ts=ts)}, {**event(5, ts=ts), 'epoch':'other'},
                {**event(5, ts=ts), 'schema_version':2}, event(5, ts=ts-5000),
                {**event(5, ts=ts), 'session_date':'2020-01-01'},
                {**event(5, ts=ts), 'exchange_segment':1}):
        with pytest.raises(ValueError): s.consume(bad, ts)
        assert not s.ready
        handshake(s,ts); warm(s, ts)
    # A healthy stream cannot mask stale depth. No post-gap trade enters engines.
    before = len(emitted)
    s.consume(event(5, 'futures', ts=ts+3000), ts+3000)
    assert not s.ready and len(emitted) == before


def test_stale_reset_logs_pre_reset_stream_ages(caplog):
    s, emitted, resets, _ = subscriber()
    ts = int(time.time()*1000)
    handshake(s, ts)
    warm(s, ts)
    s.freshness['spot'] = ts-2600
    with caplog.at_level('WARNING', logger='collectors.local_ipc'):
        s.consume(event(5, 'futures', ts=ts+100), ts+100)
    assert resets[-1] == 'stream_stale'
    assert not s.ready and 'spot' not in s.freshness
    records = [record.getMessage() for record in caplog.records if 'IPC stream stale reset:' in record.getMessage()]
    assert len(records) == 1
    diagnostic = json.loads(records[0].split('IPC stream stale reset: ', 1)[1])
    assert diagnostic['stale_streams'] == ['spot']
    assert diagnostic['depth_age_ms'] == diagnostic['futures_age_ms'] == 100
    assert diagnostic['spot_age_ms'] == 2700
    assert diagnostic['threshold_ms'] == 2500
    assert diagnostic['trigger_stream'] == 'futures'
    assert diagnostic['trigger_sequence'] == 5
    assert diagnostic['trigger_age_ms'] == 0
    assert diagnostic['utc_timestamp'].endswith('+00:00')


def test_invalid_depth_and_futures_contract_mismatch():
    for payload in ({'side':'bid','rows':[]}, {'side':'bid','rows':[{'price':float('nan'),'quantity':1,'orders':1}]},
                    {'side':'ask','rows':[{'price':1,'quantity':0,'orders':1}]}):
        s, *_ = subscriber(); handshake(s)
        with pytest.raises(ValueError): s.consume({**event(1),'payload':payload})
    s, *_ = subscriber(); handshake(s)
    s.consume(event(1))
    with pytest.raises(ValueError): s.consume({**event(2, 'futures'), 'security_id':'different'})


def wait_for(predicate):
    deadline = time.monotonic()+4
    while time.monotonic() < deadline:
        if predicate(): return
        time.sleep(.01)
    assert predicate()


@pytest.mark.skipif(not hasattr(socket, 'AF_UNIX'), reason='Unix sockets unavailable')
def test_real_local_socket_restart_has_no_upstream_effect(tmp_path):
    # socket paths have a platform size limit; pytest's temp dir can be long.
    root = Path(__file__).resolve().parents[1]/'tmp'
    root.mkdir(exist_ok=True)
    temporary = tempfile.TemporaryDirectory(dir=root, prefix='ipc-')
    path = Path(temporary.name)/'feed.sock'
    p = Publisher(path); p.start()
    clients = []
    try:
        for _ in range(2):
            c = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM); c.settimeout(2); c.connect(str(path))
            c.sendall(encode(dict(schema_version=1,event_type='subscribe')))
            hello = receive(c)
            assert hello['event_type'] == 'hello'
            p.publish('spot', {'LTP':100}, int(time.time()*1000), 13, 0)
            update = receive(c)
            assert update['sequence'] == hello['sequence']+1 and update['epoch'] == hello['epoch']
            c.close()
            clients.append(c)
        assert p.health()['published'] == 2
        # An existing endpoint must never be unlinked by a competing publisher.
        other = Publisher(path)
        with pytest.raises(OSError): other.start()
        assert path.exists()
    finally:
        for c in clients: c.close()
        p.stop()
    assert not path.exists()
    temporary.cleanup()


def test_backpressure_never_waits_on_client():
    p = Publisher('unused', capacity=1, client_capacity=1)
    assert p.publish('spot', {}, 1)
    assert not p.publish('spot', {}, 1)
    assert p.counters['publisher_drops'] == 1
    class Slow:
        def shutdown(self, *_): pass
        def close(self): pass
    slow = Slow()
    queue = Queue(maxsize=1); queue.put(b'hello')
    p.clients[slow] = queue
    worker = threading.Thread(target=p._distribute); worker.start()
    wait_for(lambda: slow not in p.clients)
    assert p.queue.empty()
    slow = Slow(); p.clients[slow] = queue
    p.publish('spot', {}, 1)
    wait_for(lambda: p.counters['subscriber_drops'] == 1)
    p.stop_event.set(); worker.join(timeout=2)
    assert not worker.is_alive()


def test_normalization_matches_direct_adapter():
    for row in ({'LTP':'100','LTQ':4,'LTT':'09:15:00','volume':100,'OI':10,
                 'depth':[{'bid_price':'99','ask_price':'101'}, {'bid_price':'98','ask_price':'102'}]},
                {'ltp':100, 'ltq':1, 'ltt':0, 'Volume':100}, {'depth':[None, {'bid_price':'bad'}]}):
        assert normalize_futures(row) == DhanAdapter._normalize_futures_packet(row)


def test_local_factory_never_imports_sdk_or_requires_credentials():
    code = '''
import importlib.abc, sys
class NoDhan(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname == 'dhanhq' or fullname.startswith('dhanhq.'):
            raise AssertionError('local mode attempted SDK import')
sys.meta_path.insert(0, NoDhan())
from backend.local_adapter import create_adapter
a = create_adapter(source='local', on_depth=lambda *a:None, on_futures=lambda *a:None,
                   on_spot=lambda *a:None, on_status=lambda *a:None, on_reset=lambda *a:None)
assert 'dhanhq' not in sys.modules
try: create_adapter(source='invalid')
except ValueError: pass
else: raise AssertionError('invalid feed source accepted')
'''
    env = dict(os.environ)
    for key in ('CLIENT_ID','DHAN_CLIENT_ID','DHAN_ACCESS_TOKEN','DHAN_PIN','DHAN_TOTP_SECRET'):
        env.pop(key, None)
    result = subprocess.run([sys.executable, '-c', code], env=env, capture_output=True, text=True)
    assert result.returncode == 0, result.stderr


def test_local_application_timestamp_and_reset_without_sdk(tmp_path):
    code = '''
import importlib.abc, sys, time
class NoDhan(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname == 'dhanhq' or fullname.startswith('dhanhq.'):
            raise AssertionError('local app imported SDK')
sys.meta_path.insert(0, NoDhan())
from backend import app
assert app.amt_context_engine.state_path is None
adapter = app.create_adapter(source='local', on_depth=app.on_depth, on_futures=app.on_futures,
    on_spot=app.on_spot, on_status=app.on_feed_status, on_reset=app.reset_local_state)
ts = int(time.time()*1000)-100
for side in ('bid', 'ask'):
    adapter.on_event(dict(stream='depth', received_ts_ms=ts,
        payload=dict(side=side, rows=[dict(price=100 if side=='bid' else 101,quantity=10,orders=1)])))
adapter.on_event(dict(stream='spot', received_ts_ms=ts, payload={'LTP':100}))
adapter.on_event(dict(stream='futures', received_ts_ms=ts, payload={'LTP':100,'volume':100,'LTQ':1}))
assert app.state.health['last_futures_ms'] == ts
assert app.state.health['last_spot_ms'] == ts
assert app.state.orderbook.last_complete_ts == ts
config = app.signal_engine.config
app.event_history.append(dict(ui_payload=dict(type='event', event_id=1, display_history_id='live:1')))
app.reset_local_state('test-gap')
assert len(app.event_history) == 1
assert app.signal_engine.config == config
assert app.state.orderbook.normalized_book() is None
assert app.state.health['last_futures_ms'] == 0
assert app.state.trade.prev_volume is None
assert app.feature_engine.snapshot(record=False)['signal_v1'].get('status') != 'PAPER_SIGNAL'
app.reset_local_state('session')
assert not app.event_history
def broken_journal(day): raise ValueError('synthetic corrupt journal')
app.paper_signal_journal.load_day = broken_journal
app.reset_local_state('journal-fault')
assert not app.local_journal_ready
def forbidden_signal(state): raise AssertionError('paper engine evaluated after failed journal restore')
app.signal_engine.on_market_state = forbidden_signal
adapter.on_event(dict(stream='futures', received_ts_ms=ts+1, payload={'LTP':100,'volume':100,'LTQ':1}))
assert app.feature_engine.snapshot(record=False)['signal_v1']['blocking_reasons'] == ['LOCAL_JOURNAL_RECOVERY_FAILED']
assert 'dhanhq' not in sys.modules
'''
    env = dict(os.environ, NIFTYFLOW_FEED_SOURCE='local', PAPER_SIGNAL_JOURNAL_ROOT=str(tmp_path/'journal'),
               NIFTY_DATA_ROOT=str(tmp_path/'data'), ANALYST_AMT_TRAIL_ROOT=str(tmp_path/'trail'))
    result = subprocess.run([sys.executable, '-c', code], env=env, capture_output=True, text=True)
    assert result.returncode == 0, result.stderr


def test_session_rollover_cannot_reuse_old_bootstrap():
    s, emitted, resets, _ = subscriber()
    ts = int(time.time()*1000)
    handshake(s); warm(s,ts)
    before = len(emitted)
    s.consume(event(5,ts=ts+86400000),ts+86400000)
    assert not s.ready and len(emitted) == before and resets[-1] == 'session'
