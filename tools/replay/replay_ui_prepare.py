#!/usr/bin/env python3
"""Synchronously prepare an interactive replay SQLite cache."""
from __future__ import annotations

import argparse
import json
import os
from datetime import datetime
from pathlib import Path

from backend.replay_api import ReplayPreparationManager
from backend.replay_timeline import ReplayTimelineBuilderV1, ReplayCache


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument('--date', required=True)
    p.add_argument('--start', default='09:15')
    p.add_argument('--end', default='15:40')
    p.add_argument('--warmup', type=int, default=5)
    p.add_argument('--frame-interval-ms', type=int, default=100)
    p.add_argument('--mode', choices=('strict','approximate'), default='strict')
    args = p.parse_args()

    manager = ReplayPreparationManager(Path(__file__).resolve().parents[2])
    try:
        config = manager._config(args.date, args.start, args.end, args.warmup)
        cache_path = manager._cache_path(args.date, args.start, args.end, args.warmup, args.frame_interval_ms,
                                         args.mode)
        if cache_path.exists():
            print(f'Interactive replay cache already exists: {cache_path}')
            return 0
        print(f'Preparing interactive replay cache: {cache_path}')
        meta = ReplayTimelineBuilderV1(cache_path, frame_interval_ms=args.frame_interval_ms,
                                       replay_mode=args.mode).build(config)
        signature = manager._source_signature(args.date, args.start, args.end, args.warmup)
        cache = ReplayCache.open(cache_path)
        try:
            cache.conn.execute('INSERT OR REPLACE INTO meta(key,value) VALUES(?,?)',
                               ('source_signature', json.dumps(signature)))
            cache.conn.commit()
        finally:
            cache.close()
    except Exception as exc:
        print(f'ERROR: {exc}')
        return 2

    print('Preparation complete.')
    print(f"Date          : {meta.get('date')}")
    print(f"Frames        : {meta.get('frame_count')}")
    print(f"Events        : {meta.get('event_count')}")
    print(f"Zone updates  : {meta.get('zone_update_count')}")
    print(f"Cache         : {cache_path}")
    return 0

if __name__ == '__main__':
    raise SystemExit(main())
