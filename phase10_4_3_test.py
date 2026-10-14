"""Phase 10.4.3 prepared-cache historical presentation and safety tests."""
from __future__ import annotations
import sqlite3
import tempfile
import unittest
from pathlib import Path
from backend.replay_timeline import ReplayCache, ReplayTimelineBuilderV1, _json_pack, compact_analyst_sample
from backend.replay_view import ReplayCacheView
from backend.replay_jobs import _clock_ms
from fastapi import FastAPI
from backend.replay_api import register_replay_routes

T=_clock_ms('2026-10-13','09:15')
def make_frame(i):
    ts=T+i*2500
    return {'ts':ts,'book':{'levels':[{'price':22500+i,'bid':1000,'ask':0}]},
      'zones':[{'zone_id':1,'side':'BID','price':22480,'current_qty':1000,'score':80,'state':'STRONG'}],
      'market_state':{'futures':22500+i,'major_liquidity':{'available':True,'status':'AVAILABLE','regions':[]},
       'data_quality':{'source_status':{'book':'FRESH'}},'nearest_bid_zone':None,'nearest_ask_zone':None}}

class Phase1043(unittest.TestCase):
    def db(self,legacy=False):
        tmp=tempfile.TemporaryDirectory()
        path=Path(tmp.name)/'ready.sqlite'
        builder=ReplayTimelineBuilderV1(path)
        conn=builder._init_db()
        if legacy:conn.execute('DROP TABLE analyst_samples')
        for i in range(12):
            f=make_frame(i)
            conn.execute('INSERT INTO frames(seq,ts,payload) VALUES(?,?,?)',(i+1,f['ts'],_json_pack(f)))
            if not legacy:conn.execute('INSERT INTO analyst_samples(ts,payload) VALUES(?,?)',
                (f['ts'],_json_pack(compact_analyst_sample(f))))
        conn.commit();conn.close()
        return tmp,path
    def test_indexed_history_exact_observation(self):
        tmp,path=self.db()
        try:
            cache=ReplayCache.open(path)
            samples,src=cache.analyst_samples(T,T+20000)
            self.assertEqual(src,'INDEXED')
            self.assertEqual(len(samples),9)
            self.assertEqual(samples[0]['futures'],22500)
            self.assertEqual(samples[0]['zones'][0]['price'],22480)
            self.assertEqual(samples[-1]['ts'],T+20000)
            cache.close()
        finally:tmp.cleanup()
    def test_legacy_ready_cache_extracted_without_rebuild(self):
        tmp,path=self.db(legacy=True)
        try:
            cache=ReplayCache.open(path)
            rows,src=cache.analyst_samples(T,T+20000)
            self.assertEqual(src,'EXISTING_FRAMES')
            self.assertEqual(len(rows),9)
            self.assertEqual(rows[-1]['ts'],T+20000)
            self.assertEqual(cache.frame_count(),12)
            self.assertFalse(cache.conn.execute("SELECT 1 FROM sqlite_master WHERE name='analyst_samples'").fetchone())
            cache.close()
        finally:tmp.cleanup()
    def test_empty_optional_index_falls_back_to_prepared_frames(self):
        tmp,path=self.db()
        try:
            conn=sqlite3.connect(path)
            conn.execute('DELETE FROM analyst_samples')
            conn.commit();conn.close()
            cache=ReplayCache.open(path)
            rows,src=cache.analyst_samples(T,T+7500)
            self.assertEqual(src,'EXISTING_FRAMES')
            self.assertEqual(len(rows),4)
            cache.close()
        finally:tmp.cleanup()

    def test_bounds_and_cache_memoization(self):
        tmp,path=self.db()
        try:
            v=ReplayCacheView(path,'2026-10-13','09:15','09:16')
            a=v.get_frame(1);a['ts']=0
            self.assertEqual(v.get_frame(1)['ts'],T,'Decoded frame cache must not be mutated by caller')
            rows,src=v.analyst_samples(T-1000,T+999999)
            self.assertLessEqual(rows[-1]['ts'],v.end_ms)
            v.close()
            c=ReplayCache.open(path)
            with self.assertRaises(ValueError):c.analyst_samples(T,T+20*60000+1)
            c.close()
        finally:tmp.cleanup()
    def test_route_registration(self):
        with tempfile.TemporaryDirectory() as d:
            app=FastAPI();register_replay_routes(app,Path(d))
            routes=[getattr(r,'path',None) for r in app.routes]
            self.assertIn('/api/replay/analyst-history',routes)

if __name__=='__main__':unittest.main(verbosity=2)
