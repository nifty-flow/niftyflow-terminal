"""Lightweight Phase 10 contracts; requires no Dhan WebSocket or Parquet archive."""
import sqlite3
import tempfile
import unittest
from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo
from backend.amt_context_engine import AMTContextEngineV1
from backend.execution_context_engine import ExecutionContextEngineV1
from backend.event_engine import NIFTYFlowEventEngineV1, EventEngineConfig
from backend.replay_timeline import ReplayCache, ReplayTimelineBuilderV1, _json_pack
IST=ZoneInfo('Asia/Kolkata')

def ts(h,m,s):return int(datetime(2026,10,12,h,m,s,tzinfo=IST).timestamp()*1000)

class Tests(unittest.TestCase):
    def test_live_1m_read_only_history(self):
        e=ExecutionContextEngineV1()
        def state(t,p):return {'timestamp_ms':t,'futures':p,'flow_features':{},'data_quality':{'source_status':{'book':'FRESH','flow':'FRESH'}},'amt_5m':{'session_coverage':'OPEN_ANCHORED'}}
        e.on_market_state(state(ts(9,15,20),23000))
        e.on_market_state(state(ts(9,16,1),23002))
        before=e.health().copy()
        d=e.chart_bars()
        self.assertEqual(d['bars'][0]['open'],23000)
        self.assertEqual(d['bars'][0]['close'],23000)
        self.assertTrue(d['bars'][0]['closed'])
        self.assertFalse(d['current_bar']['closed'])
        self.assertEqual(before,e.health())

    def test_amt_chart_bars_read_only(self):
        engine=AMTContextEngineV1()
        with engine._lock:
            engine._completed_bars.append({'start_ts_ms':ts(9,15,0),'open':23000,'high':23002,'low':22999,'close':23001,'closed':True})
        self.assertEqual(len(engine.chart_bars()['bars']),1)

    def test_replay_cache_candles_available_timestamp_preserved(self):
        with tempfile.TemporaryDirectory() as d:
            path=Path(d)/'cache.sqlite'
            builder=ReplayTimelineBuilderV1(path)
            db=builder._init_db()
            db.execute('INSERT INTO chart_bars(interval_ms,start_ts,available_ts,payload) VALUES(?,?,?,?)',
                (60000,ts(9,15,0),ts(9,16,2),_json_pack({'start_ts_ms':ts(9,15,0),'open':1,'high':2,'low':1,'close':2,'closed':True})))
            db.commit();db.close()
            cache=ReplayCache.open(path)
            try:
                bars=cache.chart_bars(60000)
                self.assertEqual(bars[0]['available_ts_ms'],ts(9,16,2))
                self.assertEqual(cache.chart_bars(120000),[])
            finally:cache.close()

    def test_replay_builder_captures_later_known_candles(self):
        from datetime import time as dt_time
        from backend.replay_engine import ReplayConfig, ReplayRecord
        import backend.replay_timeline as rt
        records=[]
        n=0
        def book(t):
            return {'timestamp_ms':t,'best_bid':23000.,'best_ask':23000.5,
                    'bids':{23000.:1000.,22999.5:200.},'asks':{23000.5:1000.,23001.:200.},
                    'bid_orders':{23000.:1},'ask_orders':{23000.5:1}}
        for h,m,sec in [(9,15,1),(9,15,31),(9,16,2),(9,17,4),(9,20,2)]:
            t=ts(h,m,sec)
            n+=1;records.append(ReplayRecord(t,0,n,'depth',book(t)))
            n+=1;records.append(ReplayRecord(t+20,1,n,'futures',
                {'timestamp_ms':t+20,'ltp':23000.+(m-15)*.5,'ltq':10,'volume':1000+n*10,
                 'best_bid_price':23000.,'best_ask_price':23000.5}))
        records.sort(key=lambda r:r.sort_key())
        original=rt.merge_records
        def fake_merge(config,stats):
            return iter(records),{'date':config.date,'start_time':'09:15','end_time':'09:25',
                'warmup_minutes':0,'depth_files':[],'futures_files':[],'spot_files':[]}
        rt.merge_records=fake_merge
        try:
            with tempfile.TemporaryDirectory() as d:
                path=Path(d)/'cache.sqlite'
                cfg=ReplayConfig(date='2026-10-12',depth_dir=Path(d),futures_dir=Path(d),
                    start_time=dt_time(9,15),end_time=dt_time(9,25),warmup_minutes=0)
                rt.ReplayTimelineBuilderV1(path,frame_interval_ms=100).build(cfg)
                cache=ReplayCache.open(path)
                try:
                    m1=cache.chart_bars(60000)
                    m5=cache.chart_bars(300000)
                    self.assertGreaterEqual(len(m1),2)
                    self.assertGreaterEqual(len(m5),1)
                    for b in m1+m5:
                        self.assertGreaterEqual(b['available_ts_ms'],b['end_ts_ms'])
                    self.assertEqual(cache.meta()['cache_version'],rt.CACHE_VERSION)
                finally:cache.close()
        finally:rt.merge_records=original

    def test_live_websocket_event_finalization_price_numeric(self):
        engine=NIFTYFlowEventEngineV1(EventEngineConfig(tick_size=.5,direct_window_ms=2000,max_book_age_ms=500,min_evidence_score=6))
        book={'timestamp_ms':ts(9,15,0)-100,'best_bid':23000.,'best_ask':23000.5,'bids':{23000.:1000.},'asks':{23000.5:1000.}}
        engine.on_flow({'timestamp_ms':ts(9,15,0),'direction':'BUY','price':23000.5,'volume':800,'quantity_confidence':'HIGH','quantity_class':'SINGLE_TRADE_CONSISTENT','ltp':23000.5},book)
        out=engine.on_book({**book,'timestamp_ms':ts(9,15,2),'asks':{23000.5:600.}})
        self.assertEqual(len(out),1)
        ui=out[0]['ui_payload']
        self.assertEqual(ui['ts'],out[0]['finalized_timestamp_ms'])
        self.assertEqual(ui['event_price'],23000.5)
        self.assertEqual(ui['price'],23000.5)
        self.assertIsInstance(ui['price_evidence'],dict)
        self.assertNotEqual(ui['anchor_timestamp_ms'],ui['finalized_timestamp_ms'])

if __name__=='__main__':unittest.main(verbosity=2)
