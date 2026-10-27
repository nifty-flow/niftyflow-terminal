"""Fast, offline Phase 10.4 replay manager/cache correctness tests."""
import json
import os
import sqlite3
import tempfile
import threading
import time
import unittest
from datetime import time as dt_time
from pathlib import Path
from unittest.mock import patch

from fastapi import FastAPI

from backend.replay_engine import select_time_partition_files
from backend.replay_engine import LEGACY_DEPTH_RECONSTRUCTION
from backend.replay_jobs import ReplayPreparationManager, CAPTURE_INTERVAL_MS, CACHE_SUFFIX, _clock_ms
from backend.replay_timeline import CACHE_VERSION, ReplayTimelineBuilderV1, ReplayCache, _json_pack
from backend.replay_view import ReplayCacheView
from backend.replay_api import register_replay_routes


def fake_cache(path,day='2026-10-13',start='09:15',end='09:30',warmup=5,interval=250):
    """Create the exact DB tables used by the real timeline builder."""
    b=ReplayTimelineBuilderV1(path, interval)
    c=b._init_db()
    t=_clock_ms(day,start)
    for i in range(6):
        ts=t+i*60_000
        c.execute('INSERT INTO frames(seq,ts,payload) VALUES(?,?,?)',
            (i+1,ts,_json_pack({'ts':ts,'market_state':{'status':'test'},'book':{'levels':[]}})))
    for i in (0,3,5):
        ts=t+i*60_000
        c.execute('INSERT INTO events(id,ts,payload) VALUES(?,?,?)',
            (i+1,ts,_json_pack({'finalized_timestamp_ms':ts,'classification':'ABSORPTION_CANDIDATE'})))
    for i in (1,3,5):
        ts=t+i*60_000
        c.execute('INSERT INTO chart_bars(interval_ms,start_ts,available_ts,payload) VALUES(?,?,?,?)',
            (60000,ts-60000,ts,_json_pack({'start_ts_ms':ts-60000,'closed':True})))
        c.execute('INSERT INTO amt_level_trail(ts,payload) VALUES(?,?)',(ts,_json_pack({'ts':ts,'vwap':23000+i})))
    meta={'cache_version':CACHE_VERSION,'date':day,'start_time':start,'end_time':end,
        'depth_reconstruction':LEGACY_DEPTH_RECONSTRUCTION,
        'paper_plan_compatibility':b.paper_plans.compatibility(),
        'warmup_minutes':warmup,'frame_interval_ms':interval,'frame_count':6,
        'event_count':3,'zone_update_count':0}
    for k,v in meta.items():c.execute('INSERT INTO meta(key,value) VALUES(?,?)',(k,json.dumps(v)))
    c.commit();c.close()
    return meta


class Tests(unittest.TestCase):
    def setUp(self):
        self._root=tempfile.TemporaryDirectory()
        self._env=patch.dict(os.environ, {'NIFTY_DATA_ROOT':str(Path(self._root.name)/'data')})
        self._env.start()

    def tearDown(self):
        self._env.stop()
        self._root.cleanup()

    def test_partition_pruning_safe_and_conservative(self):
        fs=[Path(f'depth200_20261013_{x}_part0.parquet') for x in ('0910','0915','0920','0930','0950')]
        selected=select_time_partition_files(fs,'2026-10-13',dt_time(9,15),dt_time(9,30),5)
        self.assertNotIn(fs[-1],selected)
        self.assertIn(fs[0],selected)
        self.assertIn(fs[-2],selected)
        self.assertEqual(select_time_partition_files(fs+[Path('unparseable.parquet')],
            '2026-10-13',dt_time(9,15),dt_time(9,30),5),fs+[Path('unparseable.parquet')])

    def test_temp_db_has_no_wal(self):
        with tempfile.TemporaryDirectory() as d:
            path=Path(d)/'x.sqlite'
            conn=ReplayTimelineBuilderV1(path)._init_db()
            self.assertEqual(conn.execute('PRAGMA journal_mode').fetchone()[0],'off')
            conn.close()
            self.assertFalse(path.with_name(path.name+'-wal').exists())

    def test_window_slicing_no_future(self):
        with tempfile.TemporaryDirectory() as d:
            path=Path(d)/'x.sqlite';fake_cache(path)
            v=ReplayCacheView(path,'2026-10-13','09:17','09:19')
            self.assertEqual(v.frame_count(),3)
            self.assertEqual(v.get_frame(1)['seq'],1)
            self.assertEqual(v.get_frame(3)['seq'],3)
            self.assertIsNone(v.get_frame(4))
            self.assertEqual([x['seq'] for x in v.frames_window(3,20)],[1,2,3])
            self.assertEqual(len(v.all_events()),1)
            self.assertEqual(len(v.chart_bars(60000)),1)
            self.assertEqual(len(v.amt_level_trail()),1)
            self.assertIsNone(v.next_event_ts(_clock_ms('2026-10-13','09:18')))
            self.assertEqual(v.meta()['start_time'],'09:17')
            v.close()

    def test_dedup_queue_and_ready_reuse(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d)
            mgr=ReplayPreparationManager(root)
            gate=threading.Event()
            def fake_build(builder,cfg,progress_callback=None):
                if cfg.end_time==dt_time(9,30):
                    gate.wait(timeout=3)
                meta=fake_cache(builder.cache_path,day=cfg.date,
                    start=cfg.start_time.strftime('%H:%M'),end=cfg.end_time.strftime('%H:%M'),
                    warmup=cfg.warmup_minutes,interval=builder.frame_interval_ms)
                if progress_callback:progress_callback({'stage':'READY','progress_pct':100})
                return meta
            with patch('backend.replay_jobs.ReplayTimelineBuilderV1.build',new=fake_build):
                first=mgr.prepare('2026-10-13','09:15','09:30',5,100)
                again=mgr.prepare('2026-10-13','09:15','09:30',5,500)
                self.assertEqual(first['job_id'],again['job_id'])
                self.assertIn(again['status'],('preparing','queued'))
                second=mgr.prepare('2026-10-13','09:15','09:20',5,100)
                self.assertEqual(second['status'],'queued')
                gate.set()
                stop=time.monotonic()+8
                while time.monotonic()<stop and (mgr.job(first['job_id'])['status']!='ready' or mgr.job(second['job_id'])['status']!='ready'):
                    time.sleep(.03)
                self.assertEqual(mgr.job(first['job_id'])['status'],'ready',mgr.job(first['job_id']))
                self.assertEqual(mgr.job(second['job_id'])['status'],'ready')
            # Larger cached session can serve a later shorter window.
            sub=mgr.resolve('2026-10-13','09:17','09:19',5,50)
            self.assertEqual(sub['status'],'ready',sub)
            self.assertTrue(sub['reused_larger_window'])
            self.assertEqual(sub['capture_interval_ms'],CAPTURE_INTERVAL_MS)
            self.assertTrue(Path(sub['cache_path']).exists())
            fresh=ReplayPreparationManager(root)
            self.assertEqual(fresh.resolve('2026-10-13','09:17','09:19',5)['status'],'ready')
            self.assertEqual(fresh.prepare('2026-10-13','09:15','09:30',5,500)['status'],'ready')
            mgr._executor.shutdown(wait=True)
            fresh._executor.shutdown(wait=True)

    def test_source_change_invalidates(self):
        with tempfile.TemporaryDirectory() as d:
            mgr=ReplayPreparationManager(Path(d))
            cfg=mgr._config('2026-10-13','09:15','09:30',5)
            source=cfg.depth_dir/'depth200_20261013_0915_part0.parquet'
            source.parent.mkdir(parents=True)
            source.write_bytes(b'original')
            path=mgr._cache_path('2026-10-13','09:15','09:30',5)
            fake_cache(path)
            c=ReplayCache.open(path)
            c.conn.execute('INSERT INTO meta(key,value) VALUES(?,?)',('source_signature',json.dumps(mgr._source_signature('2026-10-13','09:15','09:30',5))))
            c.conn.commit();c.close()
            self.assertIsNotNone(mgr.find_ready('2026-10-13','09:15','09:30',5))
            source.write_bytes(b'changed longer content')
            self.assertIsNone(mgr.find_ready('2026-10-13','09:15','09:30',5))
            mgr._executor.shutdown(wait=True)

    def test_interrupted_recovery(self):
        with tempfile.TemporaryDirectory() as d:
            mgr=ReplayPreparationManager(Path(d));jid='abcdef1234567890'
            job={'job_id':jid,'status':'preparing','date':'2026-10-13','start':'09:15','end':'09:30',
                 'warmup':5,'progress_pct':50}
            mgr._save(job,force=True)
            recovered=ReplayPreparationManager(Path(d))
            self.assertEqual(recovered.job(jid)['status'],'interrupted')
            self.assertTrue((Path(d)/'replay_cache/jobs'/f'{jid}.json').exists())
            mgr._executor.shutdown(wait=True);recovered._executor.shutdown(wait=True)

    def test_route_registration(self):
        with tempfile.TemporaryDirectory() as d:
            app=FastAPI()
            manager=register_replay_routes(app,Path(d))
            paths={route.path for route in app.routes}
            self.assertTrue({'/api/replay/resolve','/api/replay/jobs','/api/replay/prepare','/ws/replay'}.issubset(paths))
            manager._executor.shutdown(wait=True)

if __name__=='__main__':unittest.main(verbosity=2)
