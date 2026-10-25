"""Synthetic same-input provenance benchmark; never imports live configuration.

Uses the real SDK parser and AST-extracted collector/test harness. This requires
development dependencies. Outputs are synthetic and must stay outside Git.
"""
import argparse
from collections import defaultdict
import ctypes
from datetime import timedelta
from functools import lru_cache
import gc
import hashlib
import json
import os
from pathlib import Path
import platform
import random
import statistics
import struct
import sys
import threading
import time

def distribution(values):
    values = sorted(values)
    def percentile(q):
        k=(len(values)-1)*q
        lo=int(k);hi=min(lo+1,len(values)-1)
        return values[lo]+(values[hi]-values[lo])*(k-lo)
    return dict(n=len(values),median_us=statistics.median(values)/1000,p99_us=percentile(.99)/1000,
                p999_us=percentile(.999)/1000,max_us=max(values)/1000) if values else dict(n=0)


@lru_cache(maxsize=1)
def _windows_memory_api():
    # Cache ctypes types/signatures too; constructing them per sample would
    # itself perturb the memory experiment. No service or process is created.
    from ctypes import wintypes
    class Counters(ctypes.Structure):
        _fields_ = [('cb', wintypes.DWORD), ('faults', wintypes.DWORD)] + [
            (name, ctypes.c_size_t) for name in (
                'peak_rss', 'rss', 'peak_paged', 'paged', 'peak_nonpaged',
                'nonpaged', 'pagefile', 'peak_pagefile', 'private')]
    kernel = ctypes.WinDLL('kernel32', use_last_error=True)
    kernel.GetCurrentProcess.restype = wintypes.HANDLE
    api = ctypes.WinDLL('psapi', use_last_error=True).GetProcessMemoryInfo
    api.argtypes = (wintypes.HANDLE, ctypes.POINTER(Counters), wintypes.DWORD)
    return Counters, kernel.GetCurrentProcess, api


def process_memory():
    """Current/peak process RSS; no optional dependency or sampling thread."""
    if os.name == 'nt':
        Counters, current, api = _windows_memory_api()
        value = Counters()
        value.cb = ctypes.sizeof(value)
        if not api(current(), ctypes.byref(value), value.cb):
            raise ctypes.WinError()
        return dict(rss=value.rss, peak_rss=value.peak_rss, private=value.private)
    values = {line.split(':')[0]: int(line.split()[1])*1024
              for line in Path('/proc/self/status').read_text().splitlines()
              if line.startswith(('VmRSS:', 'VmHWM:'))}
    return dict(rss=values['VmRSS'], peak_rss=values['VmHWM'])


def instrument(observer, namespace):
    """Optional intrusive profile; never used for acceptance measurements."""
    import collectors.depth_provenance as module
    metrics = defaultdict(list)
    def wrap(name, function):
        def measured(*args, **kwargs):
            wall, cpu = time.perf_counter_ns(), time.thread_time_ns()
            try:
                return function(*args, **kwargs)
            finally:
                consumed = time.thread_time_ns()-cpu
                metrics[name].append((time.perf_counter_ns()-wall, consumed))
        return measured
    original_vector = module._vector
    def vector(rows, normalized=False):
        return wrap('normalized_copy' if normalized else 'sdk_copy', original_vector)(rows, normalized)
    module._vector = vector
    original_hook = namespace['depth_provenance_call']
    def hook(method, *args):
        if not observer.active:
            return original_hook(method, *args)
        return wrap('hook_'+method, original_hook)(method, *args)
    namespace['depth_provenance_call'] = hook
    original_write = observer._write
    def write(stream, record, **kwargs):
        return wrap('writer_'+record['kind'], original_write)(stream, record, **kwargs)
    observer._write = write
    original_lock = observer.lock
    class Lock:
        def acquire(self, *args, **kwargs):
            if threading.current_thread() is threading.main_thread():
                return wrap('lock_acquire', original_lock.acquire)(*args, **kwargs)
            return original_lock.acquire(*args, **kwargs)
        def release(self):
            original_lock.release()
        def __enter__(self):
            self.acquire()
            return self
        def __exit__(self, *args):
            self.release()
    observer.lock = Lock()
    return metrics, lambda: setattr(module, '_vector', original_vector)


def run(output, samples=2000, pause_s=.01, *, profile=False):
    import importlib.metadata
    from collectors.depth_provenance import DepthProvenance
    from tests.depth_provenance_test import harness, AT
    from tools.research.depth_provenance_compare import compare
    if not 2 <= samples <= 6000 or samples%2 or not 0 <= pause_s <= .05:
        raise ValueError('Even sample count 2..6000 and bounded pause required')
    output=Path(output);output.mkdir(parents=True,exist_ok=False)
    arms={False:harness(), True:harness()}
    for h in arms.values(): h[0]['time']=time
    def step(h, received):
        ns,feed,normalizer,queue,primary=h
        update=feed.get_data()
        token=getattr(feed,'_depth_provenance_packet',None)
        if ns['DEPTH_PROVENANCE'] is not None:
            ns['depth_provenance_call']('normalizing',token,received,'NIFTY',99)
        rows=normalizer['normalize_depth_response'](update,received,'NIFTY')
        if ns['DEPTH_PROVENANCE'] is not None:
            ns['depth_provenance_call']('normalized',token,rows)
        ns['safe_queue_put'](queue,rows,'depth_nifty')
        return update,rows
    # Fixed warmup in BOTH arms, outside capture. No retries or observer rearming.
    for i in range(32):
        for h in arms.values():
            step(h,AT+timedelta(microseconds=i-32));h[4].clear()
    gc.collect()
    before=process_memory()
    observer=DepthProvenance(output/'diagnostic',99,enabled=True).start()
    after_start=process_memory()
    arms[True][0]['DEPTH_PROVENANCE']=observer
    metrics,restore=instrument(observer,arms[True][0]) if profile else ({},lambda:None)
    pairs=[];rows_equal=updates_equal=True;sampled_peak=after_start['rss'];audit={False:[],True:[]}
    # Balanced, reproducible order within four-pair blocks avoids coupling
    # deterministic allocation/GC cadence to a strict DE/ED alternation.
    rng=random.Random(340038);first=[]
    for start in range(0,samples,4):
        block=[False,True] if samples-start==2 else [False,False,True,True]
        if len(block)==4:rng.shuffle(block)
        first.extend(block)
    gc_events=[]
    def gc_trace(phase,info):
        gc_events.append([time.perf_counter_ns(),phase,info['generation']])
    gc.callbacks.append(gc_trace)
    try:
        for i in range(samples):
            active=observer.active
            pair=dict(index=i,order='ED' if first[i] else 'DE')
            received=AT+timedelta(microseconds=i);values={}
            for mode in (first[i],not first[i]):
                wall,cpu=time.perf_counter_ns(),time.thread_time_ns()
                values[mode]=step(arms[mode],received)
                consumed=time.thread_time_ns()-cpu
                pair['enabled' if mode else 'disabled']=[time.perf_counter_ns()-wall,consumed]
            rows_equal &= values[False][1]==values[True][1]
            updates_equal &= values[False][0]==values[True][0]
            if i<2:
                for mode in (False,True):audit[mode].extend(values[mode][1])
            for h in arms.values():h[4].clear()
            # Include triggering pair; exclude BOTH members after disarm.
            if active:pairs.append(pair)
            sampled_peak=max(sampled_peak,process_memory()['rss'])
            if pause_s:time.sleep(pause_s)
        observer.close()
        after_close=process_memory()
        results=dict(schema=2,design='balanced DE/ED blocks, seed 340038, fixed 32-side warmup, matched active pairs',
                     pairs_requested=samples,pairs_active=len(pairs),profile=profile,
                     all_samples_instrumented=len(pairs)==samples,rows_equal=rows_equal,
                     updates_equal=updates_equal,primary_rows_per_arm=samples*200,
                     ws_receives_per_arm={str(k):h[1].ws.recv.await_count-16 for k,h in arms.items()},
                     diagnostic_stop_reason=observer.reason,diagnostic_error=observer.error,
                     diagnostic_high_water=observer.high_water,output_bytes=observer.bytes_written,
                     memory=dict(before=before,after_start=after_start,after_close=after_close,
                                 sampled_peak=sampled_peak,extra_sampled_rss=sampled_peak-before['rss'],
                                 peak_rss_increase=after_close['peak_rss']-before['peak_rss']))
        for name in ('disabled','enabled'):
            results[name]={label:distribution([p[name][col] for p in pairs]) for col,label in enumerate(('wall','cpu'))}
        results['paired_added_latency']=distribution([p['enabled'][0]-p['disabled'][0] for p in pairs])
        results['paired_added_cpu']=distribution([p['enabled'][1]-p['disabled'][1] for p in pairs])
        results['costs']={name:{label:distribution([v[col] for v in values]) for col,label in enumerate(('wall','cpu'))}
                          for name,values in metrics.items()}
        # Bounded 400-row audit through the existing writer; full stream equality
        # is checked above. Do not retain 200k+ primary dicts during measurement.
        digests={}
        for mode in (False,True):
            root=output/('enabled' if mode else 'disabled')
            arms[mode][2]['write_rows_to_chunk'](audit[mode],root,'depth200')
            digests[str(mode)]=[hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted(root.rglob('*.parquet'))]
        results['audit_parquet_identical']=digests['False']==digests['True']
        results['audit_rows_per_arm']=400
        comparison=compare(observer.output_dir/'capture.jsonl')
        retained=comparison['sides']
        results.update(retained_side_records=len(retained),requested_not_retained=samples-len(retained),
                       all_message_offsets_reconciled=comparison['all_message_offsets_reconciled'],
                       capture_complete=comparison['capture_complete'],
                       all_retained_transformations_match=all(
                           s['websocket_to_sdk']==s['sdk_to_normalizer']=='MATCH' for s in retained))
        results.update(runtime=sys.version,platform=platform.platform(),processor=platform.processor(),
                       benchmark_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
                       diagnostic_sha256=hashlib.sha256(Path('collectors/depth_provenance.py').read_bytes()).hexdigest(),
                       sdk=importlib.metadata.version('dhanhq'),pause_s=pause_s,
                       limitation='Synthetic noncongested sink; no live IPC/freshness proof. RSS includes benchmark allocator/history; profile is intrusive. Windows thread CPU accounting may be coarse. Warmed RSS alone does not bound cold startup or full-queue RSS.')
        (output/'samples.json').write_text(json.dumps(dict(pairs=pairs,gc_events=gc_events)),encoding='utf-8')
    finally:
        gc.callbacks.remove(gc_trace);observer.close();restore()
        for h in arms.values():h[1].loop.close()
    (output/'benchmark.json').write_text(json.dumps(results,indent=2),encoding='utf-8')
    print(json.dumps(results),flush=True)
    return results


def _memory_packet(side='Bid', nonfinite=False):
    values=[(100.+i*.1,2**32-1,2**32-2) for i in range(200)]
    if nonfinite:values[-1]=(float('nan'),values[-1][1],values[-1][2])
    raw=struct.pack('<hBBiI',3212,41 if side=='Bid'else 51,2,99,200)
    raw+=b''.join(struct.pack('<dII',*row)for row in values)
    return raw,dict(type=side,security_id=99,exchange_segment=2,
                    depth=[dict(zip(('price','quantity','orders'),struct.unpack_from('<dII',raw,12+16*i)))
                           for i in range(200)])


def memory_pressure(output, payload='messages'):
    """Fresh-process RSS including first diagnostic source import/preparation.

    Ordinary collector dependencies load before baseline, without collector
    configuration, authenticated instances or the AST-extracted test harness.
    Source-compiling the diagnostic module also includes a cold bytecode-cache
    miss. No RSS high-water reset, trimming or post-preparation baseline is used.
    """
    if payload not in ('messages','sides','nonfinite'):
        raise ValueError('Unsupported memory fixture')
    if 'collectors.depth_provenance' in sys.modules:
        raise ValueError('Cold memory fixture requires a fresh process')
    # These are existing primary collector dependencies, not diagnostic work.
    import dhanhq, pandas, pyarrow
    import importlib.util
    output=Path(output);output.mkdir(parents=True,exist_ok=False)
    gc.collect();before=process_memory()
    path=Path('collectors/depth_provenance.py').resolve()
    spec=importlib.util.spec_from_file_location('collectors.depth_provenance',path)
    module=importlib.util.module_from_spec(spec)
    sys.modules[spec.name]=module
    code=compile(path.read_bytes(),str(path),'exec')
    exec(code,module.__dict__)
    del code
    after_import=process_memory()
    entered,release=threading.Event(),threading.Event();observed=[]
    observer=module.DepthProvenance(output/'diagnostic',99,enabled=True)
    original=observer._write
    def write(stream,record,**kwargs):
        if record['kind']=='header':entered.set();release.wait(2)
        observed.append(process_memory())
        try:return original(stream,record,**kwargs)
        finally:observed.append(process_memory())
    observer._write=write
    try:
        observer.start()
        if not entered.wait(1):raise AssertionError('Memory fixture writer did not start')
        started=process_memory();owner=object()
        from datetime import datetime,timezone
        at=datetime(2026,10,25,4,0,tzinfo=timezone.utc)
        for i in range(33):
            if payload=='messages':
                raw=(_memory_packet()[0]+_memory_packet('Ask')[0])*10
                observer.received(bytes(bytearray(raw)),owner)
            else:
                raw,update=_memory_packet('Bid'if i%2==0 else'Ask',payload=='nonfinite')
                context=observer.received(raw,owner)
                if not observer.active:break
                began=observer.decode_start(context,len(raw))
                token=observer.decoded(context,len(raw),update,0,began)
                observer.normalizing(token,at,'NIFTY',99)
                rows=[dict(market='NIFTY',snapshot_id=i+1,received_at=at,security_id=99,
                           side=update['type'],level=j+1,**row)for j,row in enumerate(update['depth'])]
                observer.normalized(token,rows)
                observer.queue_start('depth_nifty',rows)
                observer.queue_outcome('depth_nifty',rows,'ACCEPTED')
            if not observer.active:break
        queued=process_memory();release.set()
        if not observer.close():raise AssertionError('Memory fixture worker did not close')
        ended=process_memory()
        result=dict(schema=3,fixture=payload,cold_diagnostic_source_import=True,
                    baseline_before_all_diagnostic_preparation=True,
                    before=before,after_import=after_import,started=started,queued=queued,ended=ended,
                    worker_max_rss=max(v['rss'] for v in observed),
                    extra_peak_rss=ended['peak_rss']-before['peak_rss'],
                    # Conservative bound also exposes earlier primary-import
                    # peaks. It never subtracts or hides preparation allocations.
                    extra_peak_rss_upper_bound=ended['peak_rss']-before['rss'],
                    baseline_prior_peak_margin=before['peak_rss']-before['rss'],
                    extra_rss=max(after_import['rss'],started['rss'],queued['rss'],max(v['rss'] for v in observed))-before['rss'],
                    slots=observer.high_water,held=observer.held,sides=observer.sides,
                    reason=observer.reason,error=observer.error,output_bytes=observer.bytes_written,
                    runtime=sys.version,platform=platform.platform(),sdk=importlib.metadata.version('dhanhq'),
                    diagnostic_sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
                    benchmark_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest())
        (output/'memory.json').write_text(json.dumps(result,indent=2),encoding='utf-8');print(json.dumps(result))
        return result
    finally:release.set();observer.close()


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output-dir',type=Path,required=True)
    parser.add_argument('--samples',type=int,default=2000)
    parser.add_argument('--pause-s',type=float,default=.01)
    parser.add_argument('--profile',action='store_true',help='Intrusive costs, not acceptance')
    parser.add_argument('--memory-pressure',action='store_true',help='Separate cold/full-queue memory fixture')
    parser.add_argument('--memory-payload',choices=('messages','sides','nonfinite'),default='messages')
    args=parser.parse_args()
    if args.memory_pressure:
        memory_pressure(args.output_dir,args.memory_payload)
    else:
        run(args.output_dir,args.samples,args.pause_s,profile=args.profile)
