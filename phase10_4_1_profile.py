"""Safe, independent Phase 10.4.1 replay benchmark (never modifies UI caches).

Reads the same captured futures/depth/spot streams and builds an isolated
SQLite cache in replay_cache/benchmarks/. Defaults to deleting that benchmark
cache after reporting timings. It never changes live trading state or orders.

Example:
  python phase10_4_1_profile.py --date 2026-10-13 --start 09:15 --end 09:30 \\
      --baseline-seconds 546.507
"""
from __future__ import annotations
import argparse
import json
import os
import time
from datetime import datetime
from pathlib import Path

from backend.replay_engine import ReplayConfig, parse_cli_time
from backend.replay_timeline import ReplayTimelineBuilderV1


def format_stages(stages: dict) -> str:
    if not stages: return '  No stage timings present.'
    rows=sorted(stages.items(),key=lambda pair:-float(pair[1].get('seconds',0)))
    rendered=['  Stage                              Total s    Calls    Avg ms',
              '  -------------------------------------------------------------------']
    for name,item in rows:
        rendered.append(f"  {name:<35} {item.get('seconds',0):>7.3f} {item.get('calls',0):>8} {item.get('avg_ms',0):>9.3f}")
    return '\n'.join(rendered)


def main() -> int:
    ap=argparse.ArgumentParser(description='Profile a fresh replay build in a dedicated benchmark directory.')
    ap.add_argument('--date',required=True,help='YYYY-MM-DD in IST')
    ap.add_argument('--start',default='09:15',help='HH:MM IST')
    ap.add_argument('--end',default='09:30',help='HH:MM IST')
    ap.add_argument('--warmup',type=int,default=5)
    ap.add_argument('--data-root',default=os.getenv('NIFTY_DATA_ROOT',str(Path.home()/'trading-bot/dhan-pipeline/data/nifty')))
    ap.add_argument('--output-dir',default='replay_cache/benchmarks')
    ap.add_argument('--baseline-seconds',type=float,default=None,help='Optional prior ENGINE_AND_FRAMES_SECONDS for same date/window')
    ap.add_argument('--keep-cache',action='store_true',help='Keep separate benchmark SQLite; never registered as a UI cache')
    args=ap.parse_args()
    datetime.strptime(args.date,'%Y-%m-%d')
    start,end=parse_cli_time(args.start),parse_cli_time(args.end)
    if start>=end or args.warmup<0:
        ap.error('start must be before end and warmup must be nonnegative')
    root=Path(args.data_root).expanduser()
    y,m,d=args.date.split('-')
    out=Path(args.output_dir).expanduser().resolve()
    out.mkdir(parents=True,exist_ok=True)
    cache=out/f"benchmark_{args.date.replace('-','')}_{args.start.replace(':','')}_{args.end.replace(':','')}.sqlite"
    # Refuse to replace a previous benchmark artifact, so an accidental rerun
    # cannot overwrite another report or a cache from a previous inspection.
    if cache.exists() or Path(str(cache)+'.tmp').exists():
        ap.error(f'benchmark cache path already exists: {cache}; move it before running again')
    cfg=ReplayConfig(date=args.date,depth_dir=root/'depth_200'/y/m/d,
                     futures_dir=root/'futures_full'/y/m/d,
                     spot_dir=root/'spot'/y/m/d,output_dir=out,
                     start_time=start,end_time=end,warmup_minutes=args.warmup,
                     include_spot=True)
    print(f'Profiling {args.date} {args.start}–{args.end} IST | data={root}',flush=True)
    print(f'Benchmark artifact only: {cache}',flush=True)
    began=time.monotonic()
    last_message=0.0
    def progress(change:dict)->None:
        nonlocal last_message
        now=time.monotonic()
        if now-last_message>=8.0 or change.get('stage') in ('READY','SEEDING_PREVIOUS_SESSION','REPLAYING_ENGINES') and not last_message:
            print(f"  {change.get('stage','...')} {change.get('progress_pct','?')}% "
                  f"records={change.get('records_processed',0)} frames={change.get('frames_written',0)} ",flush=True)
            last_message=now
    meta=ReplayTimelineBuilderV1(cache,250).build(cfg,progress_callback=progress)
    profile=meta.get('build_profile',{})
    elapsed=round(time.monotonic()-began,3)
    report={'date':args.date,'start':args.start,'end':args.end,
            'elapsed_total_seconds':elapsed,'build_profile':profile,
            'frame_count':meta.get('frame_count'),'event_count':meta.get('event_count'),
            'zone_update_count':meta.get('zone_update_count'),
            'source_stats':meta.get('source_stats'),
            'cache_bytes':cache.stat().st_size,
            'report_type':'offline_replay_benchmark_no_orders'}
    report_path=out/f"benchmark_{args.date.replace('-','')}_{args.start.replace(':','')}_{args.end.replace(':','')}_profile.json"
    report_path.write_text(json.dumps(report,indent=2,default=str),encoding='utf-8')
    print(f"\nCompleted: {elapsed:.3f}s total; engine and frames {profile.get('engine_and_frames_seconds')}s",flush=True)
    print(f"Records: {profile.get('records_processed')} | Frames: {meta.get('frame_count')} | Events: {meta.get('event_count')}")
    if args.baseline_seconds and args.baseline_seconds>0:
        comparable=float(profile.get('engine_and_frames_seconds') or 0)
        print(f"Prior engine+frames: {args.baseline_seconds:.3f}s | new: {comparable:.3f}s | speed ratio: {args.baseline_seconds/max(comparable,.001):.2f}x")
        print('Caution: machine load, source changes and timing instrumentation affect comparison.')
    print('\nTimed stages (nested timers must not be added together):')
    print(format_stages(profile.get('stage_timings',{})))
    print(f'\nReport: {report_path}')
    if args.keep_cache:
        print(f'Isolated benchmark SQLite retained: {cache}')
    else:
        cache.unlink(missing_ok=True)
        print('Isolated benchmark SQLite deleted after report. Existing READY UI caches were not touched.')
    return 0


if __name__=='__main__':raise SystemExit(main())
