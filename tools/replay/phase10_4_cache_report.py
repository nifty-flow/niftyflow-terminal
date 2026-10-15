"""Inspect Phase 10.4 replay cache and durable job progress on the VPS."""
from __future__ import annotations
import argparse
import json
import os
from pathlib import Path

from backend.replay_jobs import ReplayPreparationManager


def main():
    p=argparse.ArgumentParser(description='NIFTYFlow Phase 10.4 replay cache report')
    p.add_argument('--root',default='.',help='NIFTYFlow project root')
    p.add_argument('--date',default=None)
    p.add_argument('--start',default='09:15')
    p.add_argument('--end',default='09:30')
    args=p.parse_args()
    manager=ReplayPreparationManager(Path(args.root).resolve())
    try:
        caches=list(manager.cache_root.glob('*_phase10_4_capture250.sqlite'))
        print('Phase 10.4 completed cache files:',len(caches))
        print('Phase 10.4 cache sizes (MiB):',round(sum(f.stat().st_size for f in caches)/1024**2,2))
        jobs=manager.list_jobs()
        print('Persistent jobs:',len(jobs))
        for j in jobs[:10]:
            print(j.get('job_id'),j.get('date'),j.get('start'),j.get('end'),
                  j.get('status'),j.get('stage'),f"{j.get('progress_pct',0)}%",
                  f"frames={j.get('frames_written',0)}",f"records={j.get('records_processed',0)}",
                  (j.get('error') or '')[:100])
        if args.date:
            print('Requested window:',json.dumps(manager.resolve(args.date,args.start,args.end,5),indent=2,default=str)[:5000])
    finally:
        manager._executor.shutdown(wait=False,cancel_futures=True)

if __name__=='__main__':main()
