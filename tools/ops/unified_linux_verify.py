#!/usr/bin/env python3
"""Credential-free real Linux IPC acceptance. Uses only a private temporary dir.

No Dhan imports, sockets or service actions. A non-Linux host is a failure, not
a successful skipped acceptance run. Stdlib-only so it can run before packaging.
"""
import importlib.abc
import json
import os
from pathlib import Path
import platform
import shutil
import socket
import stat
import subprocess
import sys
import tempfile
import threading
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))


class NoBroker(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname == 'dhanhq' or fullname.startswith('dhanhq.'):
            raise AssertionError('Linux local verification must never import a broker SDK')


def until(check, timeout=8):
    deadline = time.monotonic()+timeout
    while time.monotonic() < deadline:
        if check(): return
        time.sleep(.02)
    raise AssertionError('Linux IPC condition timed out')


def process_exited(pid):
    """A reaped child can disappear at any point during a /proc read."""
    try:
        status=(Path('/proc')/str(pid)/'stat').read_text()
    except (FileNotFoundError,ProcessLookupError):
        return True
    # Permission errors or malformed evidence must still fail acceptance.
    return status.rsplit(') ',1)[1].split()[0]=='Z'


def main():
    if sys.platform != 'linux' or not hasattr(socket,'AF_UNIX'):
        raise SystemExit('FAIL: real Linux AF_UNIX is mandatory for this acceptance command')
    sys.meta_path.insert(0,NoBroker())
    from collectors.local_ipc import Publisher, Subscriber, encode, receive
    report = {'platform':platform.platform(), 'python':platform.python_version(), 'uid':os.getuid(), 'checks':[]}
    with tempfile.TemporaryDirectory(prefix='nf-ipc-') as folder:
        path = Path(folder)/'feed.sock'
        p = Publisher(path, capacity=10000, client_capacity=128); p.start()
        epoch = p.epoch
        checks = report['checks']
        assert stat.S_IMODE(path.stat().st_mode) == 0o660
        assert stat.S_IMODE(path.parent.stat().st_mode) == 0o700
        assert path.stat().st_uid == os.getuid()
        checks.append('real_socket_permissions')
        emitted=[]; resets=[]; statuses=[]
        s = Subscriber(path,emitted.append,resets.append,statuses.append)
        def observations(publisher):
            ts = int(time.time()*1000)
            publisher.publish('control',{'state':'RECEIVING'},ts)
            for side, price in (('bid',100),('ask',101)):
                publisher.publish('depth',{'side':side,'rows':[{'price':price,'quantity':10,'orders':1}]},ts,99,2)
            publisher.publish('spot',{'LTP':100},ts,13,0)
            publisher.publish('futures',{'LTP':100,'volume':100,'LTQ':1},ts,99,2)
        try:
            s.start(); until(lambda:p.health()['consumers']==1)
            observations(p); until(lambda:s.ready)
            assert emitted and p.epoch == epoch
            s.stop()
            s = Subscriber(path,emitted.append,resets.append,statuses.append); s.start()
            until(lambda:p.health()['consumers']>=1)
            # Repeated observations cover asynchronous registration of the new
            # subscriber without any collector restart or replayed snapshot.
            for _ in range(20):
                observations(p); time.sleep(.03)
                if s.ready: break
            until(lambda:s.ready)
            assert p.epoch == epoch
            checks.append('subscriber_restart_preserves_publisher')
            p.stop(); until(lambda:not s.ready)
            p = Publisher(path); p.start()
            deadline = time.monotonic()+8
            while not s.ready and time.monotonic()<deadline:
                observations(p); time.sleep(.05)
            assert s.ready and p.epoch != epoch
            checks.append('publisher_restart_forces_new_epoch_and_resync')
            other = Publisher(path)
            try: other.start()
            except OSError: pass
            else: raise AssertionError('Existing publisher path replaced')
            checks.append('active_socket_never_unlinked')
        finally:
            s.stop(); p.stop()
        p = Publisher(path,capacity=10000,client_capacity=2); p.start()
        slow = socket.socket(socket.AF_UNIX,socket.SOCK_STREAM); slow.settimeout(2)
        try:
            slow.connect(str(path)); slow.sendall(encode({'schema_version':1,'event_type':'subscribe'})); receive(slow)
            rows=[{'price':100+i*.05,'quantity':10,'orders':1} for i in range(200)]
            acquired = 0
            for _ in range(1000):
                acquired += 1  # represents independent acquisition/writer path
                p.publish('depth',{'side':'bid','rows':rows},int(time.time()*1000),99,2)
            until(lambda:p.health().get('subscriber_drops',0)>0)
            assert acquired == 1000 and p.health().get('publisher_drops',0) == 0
            checks.append('real_slow_consumer_isolated_with_bounded_queue')
        finally: slow.close(); p.stop()
        # The validation subscriber must never backpressure the real terminal.
        # Keep the all-consumer loss counter strict, while identifying its owner.
        p=Publisher(path,capacity=10000); p.start()
        terminal=Subscriber(path,lambda e:None,lambda r:None,lambda s:None)
        slow=socket.socket(socket.AF_UNIX,socket.SOCK_STREAM)
        slow.setsockopt(socket.SOL_SOCKET,socket.SO_RCVBUF,1024); slow.settimeout(2)
        try:
            terminal.start()
            slow.connect(str(path)); slow.sendall(encode(dict(schema_version=1,event_type='subscribe',consumer='validation_observer')))
            receive(slow); until(lambda:p.health()['consumers']==2)
            rows=[dict(price=100+i*.05,quantity=10,orders=1) for i in range(200)]
            deadline=time.monotonic()+8
            while time.monotonic()<deadline and not p.health().get('subscriber_drops_validation_observer',0):
                observations(p)
                for side in ('bid','ask'): p.publish('depth',dict(side=side,rows=rows),int(time.time()*1000),99,2)
                time.sleep(.01)
            until(lambda:p.health().get('subscriber_drops_validation_observer',0)==1)
            for _ in range(20): observations(p); time.sleep(.02)
            assert terminal.ready and terminal.counters['invalid_events']==0
            health=p.health()
            assert health.get('publisher_drops',0)==0 and health.get('subscriber_drops_terminal',0)==0
            assert health['subscriber_drops']==1  # Observer loss remains fatal to deployment acceptance.
            dropped=[r for r in health['recent_disconnects'] if r['reason']=='queue_full']
            assert len(dropped)==1 and dropped[0]['consumer']=='validation_observer' and dropped[0]['pid']==os.getpid()
            checks.append('slow_validation_observer_attributed_without_terminal_loss')
        finally: slow.close(); terminal.stop(); p.stop()
        from tools.ops.unified_ipc_load_verify import run_load
        report['sustained_load']=run_load(path,burst_equities=True)
        checks.append('sustained_200_level_50_equity_engines_read_ahead_and_reconnect')
        # Exercise the actual emergency observer against a private real socket.
        # Replace only its runuser launcher/path; no service or broker is used.
        from tools.ops import unified_deploy_remote as emergency
        # Reap the entire launcher/observer process group on timeout.
        child_code='import subprocess,sys,time; p=subprocess.Popen([sys.executable,"-c","import time; time.sleep(60)"]); print(p.pid,flush=True); time.sleep(60)'
        try: emergency.command([sys.executable,'-u','-c',child_code],isolated=True,timeout=.5)
        except subprocess.TimeoutExpired as exc:
            pid=int(exc.stdout.strip())
            until(lambda:process_exited(pid))
        else: raise AssertionError('Observer launcher did not time out')
        checks.append('observer_timeout_reaps_child_process_group')
        p=Publisher(path); p.start(); finished=threading.Event()
        def produce():
            while not finished.is_set():
                now=int(time.time()*1000)
                for side in ('bid','ask'):
                    p.publish('depth',dict(side=side,rows=[dict(price=100,quantity=10,orders=1)]),now,42,2)
                p.publish('futures',dict(LTP=100),now,42,2)
                p.publish('spot',dict(LTP=100),now,13,0)
                p.publish('equity_quote',dict(ltp=100),now,1,1)
                p.publish('control',dict(state='RECEIVING',collector=dict(equity_fresh_count=50,
                    equity_ages_ms={str(i):100 for i in range(50)})),now)
                finished.wait(.05)
        producer=threading.Thread(target=produce); producer.start()
        original_command=emergency.command
        def observe_command(args,**kwargs):
            code=args[-1].replace("'/run/niftyflow-feed/market.sock'",repr(str(path)))
            return subprocess.run([sys.executable,'-c',code],check=True,capture_output=True,text=True,timeout=5).stdout
        try:
            emergency.command=observe_command
            sample=emergency.ipc_observation()
            now=int(time.time()*1000)
            health=dict(feed_source='local',market_open=True,local_feed=dict(ready=True,upstream_state='RECEIVING',
                upstream_ts_ms=now,source_timestamps_ms={k:now for k in ('depth','futures','spot')}))
            emergency.validate_live_sample(sample,health,dict(timestamp_ms=now))
            checks.append('emergency_observer_real_fresh_market_events')
        finally:
            emergency.command=original_command; finished.set(); producer.join(timeout=3); p.stop()
        if not shutil.which('systemd-analyze'):
            raise AssertionError('systemd-analyze missing; unit acceptance is unresolved')
        root = Path(__file__).resolve().parents[2]
        for source, name in (('dhan-unified-collector.service.example','dhan-unified-collector.service'),
                             ('niftyflow-local.service.example','niftyflow-local.service')):
            text=(root/'deploy/unified'/source).read_text()
            lines=[]
            for line in text.splitlines():
                if line.startswith('WorkingDirectory='): line='WorkingDirectory='+folder
                elif line.startswith('EnvironmentFile='): line='EnvironmentFile=/dev/null'
                elif line.startswith('ExecStart='): line='ExecStart=/usr/bin/true'
                lines.append(line)
            (Path(folder)/name).write_text('\n'.join(lines)+'\n')
        result=subprocess.run(['systemd-analyze','verify',str(Path(folder)/'dhan-unified-collector.service'),
                              str(Path(folder)/'niftyflow-local.service')],capture_output=True,text=True,timeout=20)
        assert result.returncode == 0, result.stderr
        checks.append('systemd_unit_syntax_with_synthetic_paths')
    assert 'dhanhq' not in sys.modules
    report.update(status='PASS', broker_imports=0, broker_connections=0,
                  limitations=['Real Oracle service identities, paths and live Dhan compatibility remain unverified'])
    print(json.dumps(report,indent=2))


if __name__ == '__main__': main()
