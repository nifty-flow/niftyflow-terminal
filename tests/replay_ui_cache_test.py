from __future__ import annotations

import tempfile
from datetime import time as dt_time
from pathlib import Path

from backend.replay_engine import ReplayConfig, ReplayRecord
from backend.replay_timeline import ReplayCache, ReplayTimelineBuilderV1, _json_pack


def test_cache_roundtrip():
    with tempfile.TemporaryDirectory() as td:
        p=Path(td)/'x.sqlite'
        # Exercise serialization directly; no parquet required for this cache contract test.
        import sqlite3, json
        conn=sqlite3.connect(p)
        conn.execute('CREATE TABLE meta(key TEXT PRIMARY KEY,value TEXT NOT NULL)')
        conn.execute('CREATE TABLE frames(seq INTEGER PRIMARY KEY,ts INTEGER NOT NULL,payload BLOB NOT NULL)')
        conn.execute('CREATE INDEX idx_frames_ts ON frames(ts)')
        conn.execute('CREATE TABLE events(id INTEGER PRIMARY KEY,ts INTEGER NOT NULL,payload BLOB NOT NULL)')
        conn.execute('CREATE INDEX idx_events_ts ON events(ts)')
        conn.execute('CREATE TABLE zone_updates(id INTEGER PRIMARY KEY,ts INTEGER NOT NULL,payload BLOB NOT NULL)')
        conn.execute('CREATE INDEX idx_zone_updates_ts ON zone_updates(ts)')
        conn.execute('INSERT INTO meta VALUES(?,?)', ('frame_count', json.dumps(2)))
        for i,ts in [(1,1000),(2,1100)]:
            conn.execute('INSERT INTO frames VALUES(?,?,?)',(i,ts,_json_pack({'ts':ts,'seq':i})))
        conn.commit(); conn.close()
        c=ReplayCache.open(p)
        assert c.frame_count()==2
        assert c.get_frame(2)['ts']==1100
        assert len(c.frames_window(2,160))==2
        assert c.nearest_seq_at_or_after_ts(1050)==2
        c.close()
        print('PASS replay cache roundtrip / seek primitives')

if __name__=='__main__':
    test_cache_roundtrip(); print('Replay UI cache tests: PASS')
