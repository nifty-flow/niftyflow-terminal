"""Synthetic same-input provenance benchmark; never imports live configuration.

Uses the real SDK parser and AST-extracted collector/test harness. This requires
development dependencies. Outputs are synthetic and must stay outside Git.
"""
import argparse
from datetime import timedelta
import hashlib
import importlib.metadata
import json
from pathlib import Path
import platform
import statistics
import sys
import time

from collectors.depth_provenance import DepthProvenance
from tests.depth_provenance_test import harness, AT
from tools.research.depth_provenance_compare import compare


def distribution(values):
    values = sorted(values)
    def percentile(q):
        k=(len(values)-1)*q
        lo=int(k);hi=min(lo+1,len(values)-1)
        return values[lo]+(values[hi]-values[lo])*(k-lo)
    return dict(n=len(values),median_us=statistics.median(values)/1000,p99_us=percentile(.99)/1000,
                p999_us=percentile(.999)/1000,max_us=max(values)/1000) if values else dict(n=0)


def run(output, samples=1000, pause_s=.001):
    if not 2 <= samples <= 6000 or samples%2 or not 0 <= pause_s <= .05:
        raise ValueError('Even sample count 2..6000 and bounded pause required')
    output=Path(output);output.mkdir(parents=True,exist_ok=False)
    results={};timings={};observed=[]
    for enabled in (False,True):
        name='enabled' if enabled else 'disabled'
        observer=DepthProvenance(output/name/'diagnostic',99,enabled=enabled).start()
        h=harness(observer if enabled else None)
        ns,feed,normalizer,queue,primary=h
        ns['time']=time
        values=[];all_rows=[];active_indices=[]
        try:
            for i in range(samples):
                # Deterministic original receipt times and IDs, identical in both arms.
                received=AT+timedelta(microseconds=i)
                active=enabled and observer.active
                began=time.monotonic_ns()
                update=feed.get_data()
                token=getattr(feed,'_depth_provenance_packet',None)
                if enabled:
                    ns['depth_provenance_call']('normalizing',token,received,'NIFTY',99)
                rows=normalizer['normalize_depth_response'](update,received,'NIFTY')
                if enabled:
                    ns['depth_provenance_call']('normalized',token,rows)
                ns['safe_queue_put'](queue,rows,'depth_nifty')
                values.append(time.monotonic_ns()-began)
                if active:active_indices.append(i)
                all_rows.extend(rows);primary.clear()  # identical downstream work, outside timing
                if pause_s:time.sleep(pause_s)
            observer.close()
            root=output/name/'primary'
            normalizer['write_rows_to_chunk'](all_rows,root,'depth200')
            files=sorted(root.rglob('*.parquet'))
            digests=[hashlib.sha256(p.read_bytes()).hexdigest() for p in files]
            result=dict(primary_rows=len(all_rows),primary_parquet_sha256=digests,primary_queue_drops=0,
                        latency=distribution([values[i] for i in active_indices] if enabled else values),
                        ws_receives=feed.ws.recv.await_count,diagnostic_stop_reason=observer.reason,
                        diagnostic_error=observer.error,diagnostic_high_water=observer.high_water,
                        reserved_peak_bytes=observer.high_water*128*1024,
                        output_bytes=observer.bytes_written,all_samples_instrumented=len(active_indices)==samples if enabled else None)
            if enabled:
                report=compare(observer.output_dir/'capture.jsonl',files,flushed=True)
                result['side_records']=len(report['sides'])
                result['all_transformations_match']=(len(report['sides'])==samples and all(
                    s['websocket_to_sdk']==s['sdk_to_normalizer']==s['persistence']=='MATCH' for s in report['sides']))
                observed=active_indices
            timings[name]=values;results[name]=result
        finally:
            observer.close();feed.loop.close()
    delta=[timings['enabled'][i]-timings['disabled'][i] for i in observed]
    results.update(runtime=sys.version,platform=platform.platform(),processor=platform.processor(),
                   benchmark_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
                   sdk=importlib.metadata.version('dhanhq'),samples=samples,pause_s=pause_s,
                   paired_added_latency=distribution(delta),
                   primary_parquet_identical=results['enabled']['primary_parquet_sha256']==results['disabled']['primary_parquet_sha256'],
                   limitation='Synthetic parser/normalizer/queue hooks; no live IPC, producer congestion, exchange wire or whole-host RSS certification. Per-mode primary writes are outside callback timing.')
    (output/'benchmark.json').write_text(json.dumps(results,indent=2),encoding='utf-8')
    print(json.dumps(results),flush=True)
    return results


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output-dir',type=Path,required=True)
    parser.add_argument('--samples',type=int,default=1000)
    parser.add_argument('--pause-s',type=float,default=.001)
    args=parser.parse_args()
    run(args.output_dir,args.samples,args.pause_s)
