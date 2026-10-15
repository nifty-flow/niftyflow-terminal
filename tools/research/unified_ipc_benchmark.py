"""Synthetic encode/enqueue microbenchmark; no sockets, market data or credentials.

This cannot establish VPS end-to-end throughput or Parquet isolation under load.
Run from repository root: python -m tools.research.unified_ipc_benchmark
"""
import argparse
import json
import platform
import statistics
import time
from collectors.local_ipc import Publisher, encode


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--events', type=int, default=5000)
    args = parser.parse_args()
    if not 1 <= args.events <= 100000: parser.error('events must be 1..100000')
    rows = [dict(price=25000+i*.05, quantity=1000, orders=10) for i in range(200)]
    p = Publisher('not-started', capacity=1)
    event = dict(schema_version=1, stream='depth', event_type='update', exchange_segment=2, security_id='99',
                 session_date='2026-10-15', source_ts_ms=None, received_ts_ms=1792035900000,
                 epoch='synthetic', sequence=1, payload={'side':'bid','rows':rows})
    start = time.perf_counter()
    for _ in range(args.events): frame = encode(event)
    encode_seconds = time.perf_counter()-start
    timings = []
    for _ in range(args.events):
        start = time.perf_counter_ns()
        p.publish('depth', event['payload'], event['received_ts_ms'], '99', 2)
        timings.append(time.perf_counter_ns()-start)
    timings.sort()
    print(json.dumps(dict(platform=platform.platform(), processor=platform.processor(), python=platform.python_version(),
                         events=args.events, depth_levels=200, frame_bytes=len(frame), encode_seconds=encode_seconds,
                         encode_events_per_second=args.events/encode_seconds,
                         full_queue_enqueue_p50_us=statistics.median(timings)/1000,
                         full_queue_enqueue_p99_us=timings[int(.99*(len(timings)-1))]/1000,
                         explicit_drops=p.counters['publisher_drops'],
                         scope='synthetic encode/enqueue only; no baseline comparison or network benchmark'), indent=2))


if __name__ == '__main__': main()
