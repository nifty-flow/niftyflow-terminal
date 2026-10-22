"""Read-only bounded replay view over an already-prepared longer SQLite cache.

Frame IDs are translated to a view-local 1..N sequence. No events or candles
beyond the requested end are exported; the UI still performs frame-time gating.
"""
from __future__ import annotations
from pathlib import Path
from typing import Any, Optional

from .replay_timeline import ReplayCache
from .replay_jobs import _clock_ms, CAPTURE_INTERVAL_MS


class ReplayCacheView:
    def __init__(self,path:Path,date:str,start:str,end:str):
        self.base=ReplayCache.open(path)
        self.date,self.start,self.end=date,start,end
        self.start_ms=_clock_ms(date,start)
        self.end_ms=_clock_ms(date,end)
        r=self.base.conn.execute(
            'SELECT MIN(seq),MAX(seq),COUNT(*) FROM frames WHERE ts>=? AND ts<=?',
            (self.start_ms,self.end_ms)).fetchone()
        self.first=int(r[0]) if r[0] is not None else 1
        self.last=int(r[1]) if r[1] is not None else 0
        self.count=int(r[2])
        if self.count<1:
            self.close()
            raise ValueError('Prepared cache has no frames inside the requested window')

    def close(self):
        self.base.close()

    def meta(self)->dict[str,Any]:
        d=self.base.meta()
        d['prepared_start_time']=d.get('start_time')
        d['prepared_end_time']=d.get('end_time')
        d['start_time']=self.start
        d['end_time']=self.end
        d['frame_count']=self.count
        d['capture_interval_ms']=d.get('frame_interval_ms',CAPTURE_INTERVAL_MS)
        d['reused_larger_window']=(d['prepared_start_time']!=self.start or d['prepared_end_time']!=self.end)
        return d

    def frame_count(self)->int:
        return self.count

    def _seq(self,seq:int)->int:
        return self.first+int(seq)-1

    def get_frame(self,seq:int)->Optional[dict[str,Any]]:
        if not (1<=int(seq)<=self.count):
            return None
        f=self.base.get_frame(self._seq(seq))
        if f:
            f['seq']=int(seq)
            f['paper_observations'] = [o for o in f.get('paper_observations', [])
                                       if self.start_ms <= o['timestamp_ms'] <= self.end_ms]
        return f

    def frames_window(self,end_seq:int,count:int=160)->list[dict[str,Any]]:
        end=max(1,min(self.count,int(end_seq)))
        frames=self.base.frames_window(self._seq(end),min(max(1,count),end))
        return [{**f,'seq':f['seq']-self.first+1,
                 'paper_observations': [o for o in f.get('paper_observations', [])
                                       if self.start_ms <= o['timestamp_ms'] <= self.end_ms]}
                for f in frames if self.first<=f['seq']<=self.last]

    def paper_observations(self, as_of_ms:int)->list[dict[str,Any]]:
        return self.base.paper_observations(min(int(as_of_ms),self.end_ms), from_ts=self.start_ms)

    def nearest_seq_at_or_after_ts(self,ts:int)->Optional[int]:
        seq=self.base.nearest_seq_at_or_after_ts(max(self.start_ms,ts))
        if seq is None or seq>self.last:
            return None
        return max(1,seq-self.first+1)

    def nearest_seq_at_or_before_ts(self,ts:int)->Optional[int]:
        seq=self.base.nearest_seq_at_or_before_ts(min(self.end_ms,ts))
        if seq is None or seq<self.first:
            return None
        return min(self.count,seq-self.first+1)

    def all_events(self)->list[dict[str,Any]]:
        rows=self.base.conn.execute('SELECT payload FROM events WHERE ts>=? AND ts<=? ORDER BY ts,id',
            (self.start_ms,self.end_ms)).fetchall()
        from .replay_timeline import _json_unpack
        return [_json_unpack(x[0]) for x in rows]

    def next_event_ts(self,ts:int,direction:int=1)->Optional[int]:
        if direction>=1:
            row=self.base.conn.execute('SELECT ts FROM events WHERE ts>? AND ts<=? ORDER BY ts,id LIMIT 1',
                (max(self.start_ms,ts),self.end_ms)).fetchone()
        else:
            row=self.base.conn.execute('SELECT ts FROM events WHERE ts<? AND ts>=? ORDER BY ts DESC,id DESC LIMIT 1',
                (min(self.end_ms,ts),self.start_ms)).fetchone()
        return int(row[0]) if row else None

    def chart_bars(self,interval_ms:int)->list[dict[str,Any]]:
        # Include only candles available in this playback window; availability
        # timestamp is the observed closure, never the theoretical bar boundary.
        if interval_ms not in (60000,300000):return []
        from .replay_timeline import _json_unpack
        rows=self.base.conn.execute(
            'SELECT available_ts,payload FROM chart_bars WHERE interval_ms=? AND available_ts>=? AND available_ts<=? ORDER BY start_ts',
            (interval_ms,self.start_ms,self.end_ms)).fetchall()
        return [{**_json_unpack(blob),'available_ts_ms':int(ts)} for ts,blob in rows]

    def analyst_samples(self, from_ts:int, to_ts:int)->tuple[list[dict],str]:
        a=max(int(from_ts),self.start_ms)
        z=min(int(to_ts),self.end_ms)
        if z < a:return [], 'EMPTY'
        return self.base.analyst_samples(a,z)

    def amt_level_trail(self)->list[dict[str,Any]]:
        from .replay_timeline import _json_unpack
        rows=self.base.conn.execute(
            'SELECT payload FROM amt_level_trail WHERE ts>=? AND ts<=? ORDER BY ts',
            (self.start_ms,self.end_ms)).fetchall()
        return [_json_unpack(x[0]) for x in rows]
