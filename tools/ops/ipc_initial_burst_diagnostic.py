"""Bounded test-only initial-burst tracing; never imported by production.

Runs the existing callback_load exactly once. No traffic/capacity/timeout changes.
Trace hooks perturb scheduling; baseline comparison is mandatory, not a retry.
"""
import argparse
import ast
import inspect
import json
import os
from pathlib import Path
from queue import Full
import sys
import tempfile
import textwrap
import threading
import time

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
import collectors.local_ipc as ipc


class Trace:
    def __init__(self):
        self.records = []
        self.frames = {}
        self.active = False
        self.capped = False
        self.start = 0

    def emit(self, phase, *, critical=False, **fields):
        now = time.monotonic_ns()
        if not self.active or (not critical and now-self.start > 1_500_000_000):
            return
        if len(self.records) >= 100_000:
            self.capped = True
            return
        self.records.append(dict(n=len(self.records),mono_ns=now,
            cpu_ns=time.thread_time_ns(),thread=threading.get_ident(),phase=phase,**fields))

    def meta(self, item):
        if isinstance(item, dict):
            return dict(object_id=id(item),sequence=item.get('sequence'),stream=item.get('stream'),
                        event_type=item.get('event_type'))
        frame = item[0] if isinstance(item, tuple) else item
        return self.frames.get(id(frame), dict(frame_bytes=len(frame)))


def instrument_call(function, expression, label, trace):
    """Insert timestamps at one specified call, preserving the function AST."""
    tree = ast.parse(textwrap.dedent(inspect.getsource(function)))
    found = 0
    class Hook(ast.NodeTransformer):
        def visit_Expr(self, node):
            nonlocal found
            if ast.unparse(node.value) != expression:
                return self.generic_visit(node)
            found += 1
            before=ast.parse(f"_trace.emit('{label}_begin', socket_id=id(sock) if 'sock' in locals() else id(self.sock))").body[0]
            after=ast.parse(f"_trace.emit('{label}_end', socket_id=id(sock) if 'sock' in locals() else id(self.sock))").body[0]
            return [before,node,after]
    tree=Hook().visit(tree)
    if found != 1:
        raise ValueError('Diagnostic hook no longer matches exactly one call')
    scope=dict(function.__globals__,_trace=trace)
    exec(compile(ast.fix_missing_locations(tree),inspect.getsourcefile(function),'exec'),scope)
    return scope[function.__name__]


def install(mp, trace):
    original_queue=ipc.Queue
    class Queue(original_queue):
        def _put(self,item):
            super()._put(item)
            trace.emit('enqueue',queue_id=id(self),capacity=self.maxsize,occupancy=len(self.queue),**trace.meta(item))
        def _get(self):
            item=super()._get()
            trace.emit('dequeue',queue_id=id(self),capacity=self.maxsize,occupancy=len(self.queue),**trace.meta(item))
            return item
        def put(self,item,block=True,timeout=None):
            try:
                if timeout is not None:
                    trace.emit('handoff_begin',queue_id=id(self),timeout=timeout,**trace.meta(item))
                result=super().put(item,block,timeout)
                if timeout is not None:trace.emit('handoff_end',queue_id=id(self))
                return result
            except Full:
                trace.emit('put_full',critical=timeout is not None,queue_id=id(self),timeout=timeout,**trace.meta(item))
                raise
    mp.setattr(ipc,'Queue',Queue)
    encode=ipc.encode
    def encoded(event):
        frame=encode(event)
        if trace.active and time.monotonic_ns()-trace.start<=1_500_000_000:
            meta=trace.meta(event)
            if len(trace.frames)<20_000:
                trace.frames[id(frame)]=meta
            else:trace.capped=True
            trace.emit('encoded',frame_bytes=len(frame),**meta)
        return frame
    mp.setattr(ipc,'encode',encoded)
    start=ipc.Publisher.start
    def started(self):
        trace.start=time.monotonic_ns();trace.active=True
        trace.emit('publisher_start',critical=True,wall_ns=time.time_ns(),queue_id=id(self.queue))
        return start(self)
    mp.setattr(ipc.Publisher,'start',started)
    send=instrument_call(ipc.Publisher._send,"sock.sendall(b''.join((part[0] for part in parts)))",'send',trace)
    def sending(self,sock,queue):
        record=self.client_records.get(sock,{})
        trace.emit('sender_start',critical=True,socket_id=id(sock),queue_id=id(queue),
            consumer=record.get('consumer'),connected_ts_ms=record.get('connected_ts_ms'))
        return send(self,sock,queue)
    mp.setattr(ipc.Publisher,'_send',sending)
    disconnect=ipc.Publisher._disconnect
    def disconnected(self,sock,reason='peer_closed'):
        trace.emit('disconnect',critical=True,socket_id=id(sock),reason=reason,
            record=dict(self.client_records.get(sock,{})))
        return disconnect(self,sock,reason)
    mp.setattr(ipc.Publisher,'_disconnect',disconnected)
    mp.setattr(ipc.Subscriber,'run',instrument_call(ipc.Subscriber.run,'self.sock.connect(self.path)','connect',trace))
    receive=ipc.receive
    def received(sock,metrics=None):
        trace.emit('read_begin',socket_id=id(sock),terminal=metrics is not None)
        event=receive(sock,metrics)
        trace.emit('read_end',socket_id=id(sock),terminal=metrics is not None,**trace.meta(event))
        return event
    mp.setattr(ipc,'receive',received)
    reader=ipc.Subscriber._read_ahead
    def reading(self,sock,queue,failed,errors):
        trace.emit('reader_start',critical=True,socket_id=id(sock),queue_id=id(queue))
        return reader(self,sock,queue,failed,errors)
    mp.setattr(ipc.Subscriber,'_read_ahead',reading)
    deliver=ipc.Subscriber._deliver
    def delivered(self,event,observed_now):
        trace.emit('callback_begin',**trace.meta(event))
        try:return deliver(self,event,observed_now)
        finally:trace.emit('callback_end',**trace.meta(event))
    mp.setattr(ipc.Subscriber,'_deliver',delivered)
    consume=ipc.Subscriber.consume
    def consumed(self,event):
        before=self.ready
        try:return consume(self,event)
        finally:
            if self.ready != before:
                trace.emit('readiness_change',critical=True,ready=self.ready,**trace.meta(event))
    mp.setattr(ipc.Subscriber,'consume',consumed)


def run(mode, output, cpus=None):
    import pytest
    from tests.depth_callback_test import callback_load
    if cpus:
        os.sched_setaffinity(0, {int(x) for x in cpus.split(',')})
    output=Path(output)
    output.mkdir(parents=True,exist_ok=False)
    trace=Trace()
    result=dict(mode=mode,python=sys.version,affinity=sorted(os.sched_getaffinity(0)),
                utc_start=time.time_ns(),trace_window_ns=1_500_000_000,trace_limit=100_000)
    try:
        with tempfile.TemporaryDirectory(prefix='ipc-initial-') as temp, pytest.MonkeyPatch.context() as mp:
            if mode=='trace':install(mp,trace)
            result['report']=callback_load(Path(temp)/'test.sock',mp)
        result['status']='PASS'
    except BaseException as exc:
        result.update(status='FAIL',error_type=type(exc).__name__,error=str(exc))
    finally:
        trace.active=False
        result.update(utc_end=time.time_ns(),trace_capped=trace.capped,trace_records=len(trace.records))
        # Synthetic messages only. No payload or price fields enter the trace.
        (output/'result.json').write_text(json.dumps(result,indent=2)+'\n')
        with (output/'trace.jsonl').open('x') as f:
            for row in trace.records:f.write(json.dumps(row,separators=(',',':'))+'\n')
    print(json.dumps(dict(output=str(output),status=result['status'],trace_records=len(trace.records),trace_capped=trace.capped)))


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--mode',choices=('baseline','trace'),required=True)
    p.add_argument('--output',required=True)
    p.add_argument('--cpus')
    a=p.parse_args()
    run(a.mode,a.output,a.cpus)
