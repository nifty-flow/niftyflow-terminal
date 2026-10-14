"""Quick read-only Phase 10.4.3 analyst history probe (NO REBUILD, NO ORDERS).

Example:
    python -m tools.replay.phase10_4_3_cache_probe --date 2026-10-13 --start 09:15 --end 09:30
"""
from __future__ import annotations
import argparse
import json
import time
from pathlib import Path
from backend.replay_jobs import ReplayPreparationManager, _clock_ms
from backend.replay_view import ReplayCacheView


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--date', required=True)
    parser.add_argument('--start', default='09:15')
    parser.add_argument('--end', default='09:30')
    parser.add_argument('--warmup', type=int, default=5)
    args = parser.parse_args()
    project=Path(__file__).resolve().parents[2]
    mgr=ReplayPreparationManager(project)
    ready=mgr.find_ready(args.date,args.start,args.end,args.warmup,250)
    if not ready:
        print(json.dumps({'status':'NOT_READY','note':'Existing completed cache not found; this script never creates a job'},indent=2))
        return 1
    path=Path(ready['cache_path'])
    view=ReplayCacheView(path,args.date,args.start,args.end)
    try:
        begun=time.perf_counter()
        frames=view.frame_count()
        start_ms=_clock_ms(args.date,args.start)
        end_ms=min(_clock_ms(args.date,args.end), start_ms+10*60000)
        samples,source=view.analyst_samples(start_ms,end_ms)
        elapsed=time.perf_counter()-begun
        print(json.dumps({
            'status':'READY',
            'cache_file':str(path),
            'cache_size_mib':round(path.stat().st_size/(1024**2),2),
            'view_frames':frames,
            'visual_history_source':source,
            'sample_window_start':args.start,
            'sample_window_end_ms':end_ms,
            'sample_count':len(samples),
            'first_sample_ts_ms':samples[0]['ts'] if samples else None,
            'last_sample_ts_ms':samples[-1]['ts'] if samples else None,
            'read_seconds':round(elapsed,3),
            'note':'Uses only previously-prepared SQLite data, with no strategy recomputation or broker action',
        },indent=2))
    finally:
        view.close()
    return 0

if __name__=='__main__':raise SystemExit(main())
