"""Phase 10.4 durable, deduplicated replay preparation and cache discovery.

One worker per process; job status persists on disk. Browser reload reattaches;
process restarts mark incomplete jobs INTERRUPTED (not resumable mid-engine).
Only READY atomic SQLite artifacts are made available for playback.
"""
from __future__ import annotations

import hashlib
import json
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, time as dt_time, timedelta
from pathlib import Path
from typing import Any, Optional

from .replay_engine import ReplayConfig, list_parquet_files, select_time_partition_files
from .replay_timeline import CACHE_VERSION, ReplayCache, ReplayTimelineBuilderV1
from .paper_plan_integration import PaperPlanIntegration

CAPTURE_INTERVAL_MS = 250  # One reproducible data capture interval, independent of UI playback speed.
CACHE_SUFFIX = '_phase10_4_capture250.sqlite'
FINAL_STATES = {'ready', 'error', 'interrupted', 'cancelled'}


def _time(t: str) -> dt_time:
    try:
        parsed = datetime.strptime(t, '%H:%M').time()
    except ValueError as exc:
        raise ValueError('start/end must be HH:MM') from exc
    return parsed


def _clock_ms(day: str, clock: str) -> int:
    # Exchange-local IST, never the VPS's default timezone.
    from datetime import timezone
    ist = timezone(timedelta(hours=5, minutes=30))
    return int(datetime.combine(datetime.strptime(day, '%Y-%m-%d').date(), _time(clock)).replace(tzinfo=ist).timestamp() * 1000)


def _stable_id(date: str, start: str, end: str, warmup: int, compatibility=None, mode: str='strict') -> str:
    value = json.dumps([CACHE_VERSION, CAPTURE_INTERVAL_MS, date, start, end, warmup, mode,
                        compatibility if compatibility is not None else PaperPlanIntegration().compatibility()], sort_keys=True)
    return hashlib.sha256(value.encode()).hexdigest()[:16]


class ReplayPreparationManager:
    def __init__(self, base_dir: Path, *, paper_evidence_path=None) -> None:
        self.base_dir = Path(base_dir)
        self.paper_inputs = PaperPlanIntegration(paper_evidence_path)
        self.data_root = Path(os.getenv('NIFTY_DATA_ROOT', '~/trading-bot/dhan-pipeline/data/nifty')).expanduser()
        self.cache_root = self.base_dir / 'replay_cache'
        self.cache_root.mkdir(parents=True, exist_ok=True)
        self.job_root = self.cache_root / 'jobs'
        self.job_root.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix='niftyflow-replay')
        self.jobs: dict[str, dict[str, Any]] = {}
        self._last_save: dict[str, float] = {}
        self._read_jobs()

    def _validate(self, date: str, start: str, end: str, warmup: int) -> None:
        try:
            datetime.strptime(date, '%Y-%m-%d')
        except ValueError as exc:
            raise ValueError('date must be YYYY-MM-DD') from exc
        a, b = _time(start), _time(end)
        if a < dt_time(9, 15) or b > dt_time(15, 40) or a >= b:
            raise ValueError('Replay time must be within 09:15–15:40 IST and start before end')
        if not 0 <= int(warmup) <= 30:
            raise ValueError('warmup must be between 0 and 30 minutes')

    def _cache_path(self, date: str, start: str, end: str, warmup: int, frame_ms: int = 100,
                    mode: str = 'strict') -> Path:
        self._validate(date, start, end, warmup)
        if mode not in ('strict', 'approximate'):
            raise ValueError('mode must be strict or approximate')
        identity = _stable_id(date, start, end, warmup, self.paper_inputs.compatibility(), mode)
        return self.cache_root / f'replay_{date.replace("-", "")}_{start.replace(":", "")}_{end.replace(":", "")}_w{warmup}_{identity}{CACHE_SUFFIX}'

    def _config(self, date: str, start: str, end: str, warmup: int) -> ReplayConfig:
        self._validate(date, start, end, warmup)
        y, m, d = date.split('-')
        return ReplayConfig(date=date,
            depth_dir=self.data_root/'depth_200'/y/m/d,
            futures_dir=self.data_root/'futures_full'/y/m/d,
            spot_dir=self.data_root/'spot'/y/m/d,
            output_dir=self.cache_root, start_time=_time(start),end_time=_time(end),
            include_spot=True,warmup_minutes=warmup)

    def _source_signature(self, date: str, start: str, end: str, warmup: int) -> str:
        cfg = self._config(date, start, end, warmup)
        sources=[]
        for folder, prefix in ((cfg.depth_dir,'depth200_'),(cfg.futures_dir,'futures_'),(cfg.spot_dir,'spot_')):
            files=list_parquet_files(folder,prefix)
            files=select_time_partition_files(files,date,cfg.start_time,cfg.end_time,warmup)
            sources.extend(files)
        # Prior session futures are an input to the AMT reference. Include its
        # nearest observed date, not an older substitute if partial.
        target=datetime.strptime(date,'%Y-%m-%d').date()
        root=self.data_root/'futures_full'
        for offset in range(1,15):
            past=target-timedelta(days=offset)
            f=list_parquet_files(root/past.strftime('%Y')/past.strftime('%m')/past.strftime('%d'),'futures_')
            if f:
                sources.extend(f)
                break
        h=hashlib.sha256()
        for path in sorted(set(sources)):
            try:
                stat=path.stat()
                h.update(f'{path.relative_to(self.data_root)}|{stat.st_size}|{stat.st_mtime_ns}\n'.encode())
            except (FileNotFoundError, ValueError):
                h.update(f'MISSING:{path}\n'.encode())
        return h.hexdigest()

    def _read_jobs(self) -> None:
        for path in self.job_root.glob('*.json'):
            try:
                job=json.loads(path.read_text(encoding='utf-8'))
                if not isinstance(job,dict) or not job.get('job_id'):
                    continue
                if job.get('status') in ('preparing','queued'):
                    job.update(status='interrupted',stage='SERVER_RESTARTED',
                        error='Preparation stopped with the server; select Prepare to rebuild. Partial .tmp files are not reusable.')
                    self._save(job,force=True)
                self.jobs[job['job_id']]=job
            except (OSError,ValueError):
                continue

    def _save(self, job: dict[str,Any], *, force: bool=False) -> None:
        jobid=job['job_id']
        now=time.monotonic()
        if not force and now-self._last_save.get(jobid,-1e9)<2.0:
            return
        self._last_save[jobid]=now
        out=self.job_root/(jobid+'.json')
        tmp=self.job_root/(jobid+'.json.tmp')
        tmp.write_text(json.dumps(job,default=str,indent=2),encoding='utf-8')
        os.replace(tmp,out)

    def _cache_meta(self,path:Path) -> Optional[dict[str,Any]]:
        try:
            if not path.is_file():
                return None
            cache=ReplayCache.open(path)
            try:
                meta=cache.meta()
                from .replay_engine import LEGACY_DEPTH_RECONSTRUCTION
                if (meta.get('cache_version')!=CACHE_VERSION or int(meta.get('frame_count') or 0)<=0
                        or meta.get('depth_reconstruction') != LEGACY_DEPTH_RECONSTRUCTION):
                    return None
                if meta.get('paper_plan_compatibility') != self.paper_inputs.compatibility():
                    return None
                if cache.frame_count()!=int(meta['frame_count']):
                    return None
                return meta
            finally:
                cache.close()
        except Exception:
            return None

    def find_ready(self, date: str, start: str, end: str, warmup: int, frame_ms: int=100,
                   mode: str='strict') -> Optional[dict[str,Any]]:
        self._validate(date,start,end,warmup)
        if mode not in ('strict', 'approximate'):
            raise ValueError('mode must be strict or approximate')
        candidates=[]
        # Only new validated atomic caches, never .tmp / WAL, and never old incompatible versions.
        for p in self.cache_root.glob('replay_*'+CACHE_SUFFIX):
            meta=self._cache_meta(p)
            if not meta or meta.get('replay_mode', 'strict')!=mode or meta.get('date')!=date or int(meta.get('warmup_minutes',-1))!=warmup:
                continue
            a,b=meta.get('start_time'),meta.get('end_time')
            if not (a and b and a<=start and b>=end):
                continue
            if meta.get('source_signature')!=self._source_signature(date,a,b,warmup):
                continue
            candidates.append(((_clock_ms(date,b)-_clock_ms(date,a)),p,meta))
        if not candidates:
            return None
        candidates.sort(key=lambda r:r[0]);_,path,meta=candidates[0]
        return {'status':'ready','cache_path':str(path),'meta':meta,
            'reused_larger_window':meta.get('start_time')!=start or meta.get('end_time')!=end,
            'requested_start':start,'requested_end':end,
            'capture_interval_ms':CAPTURE_INTERVAL_MS}

    def find_cache(self,date_text:str,start:str='09:15',end:str='15:40',warmup:int=5,frame_ms:int=100)->Optional[Path]:
        ready=self.find_ready(date_text,start,end,warmup,frame_ms)
        return Path(ready['cache_path']) if ready else None

    def resolve(self,date:str,start:str,end:str,warmup:int=5,frame_ms:int=100,mode:str='strict')->dict[str,Any]:
        ready=self.find_ready(date,start,end,warmup,frame_ms,mode)
        if ready:
            return ready
        jid=_stable_id(date,start,end,warmup,self.paper_inputs.compatibility(),mode)
        with self._lock:
            job=self.jobs.get(jid)
            if job:
                if job.get('status') == 'ready':
                    return {**job,'status':'stale', 'stage':'CACHE_MISSING_OR_SOURCE_CHANGED',
                        'error':'The prior cache is unavailable or source data changed. Press Prepare to rebuild.'}
                return dict(job)
        return {'status':'missing','date':date,'start':start,'end':end,
            'capture_interval_ms':CAPTURE_INTERVAL_MS}

    def prepare(self,date_text:str,start:str,end:str,warmup:int=5,frame_ms:int=100,mode:str='strict')->dict[str,Any]:
        self._validate(date_text,start,end,warmup)
        ready=self.find_ready(date_text,start,end,warmup,frame_ms,mode)
        if ready:
            return ready
        jid=_stable_id(date_text,start,end,warmup,self.paper_inputs.compatibility(),mode)
        path=self._cache_path(date_text,start,end,warmup,frame_ms,mode)
        with self._lock:
            existing=self.jobs.get(jid)
            if existing and existing.get('status') in ('preparing','queued'):
                return dict(existing)
            running=sum(1 for x in self.jobs.values() if x.get('status') in ('preparing','queued'))
            if running>=3:
                return {'status':'busy','error':'Replay queue is full (1 active + 2 queued). Wait for an existing preparation to complete.'}
            job={'job_id':jid,'status':'queued' if running else 'preparing',
                'stage':'QUEUED' if running else 'STARTING','progress_pct':0,
                'date':date_text,'start':start,'end':end,'warmup':warmup,
                'replay_mode':mode,
                'frame_interval_ms':CAPTURE_INTERVAL_MS,'capture_interval_ms':CAPTURE_INTERVAL_MS,
                'cache_path':str(path),'error':None,'created_at':time.time(),
                'updated_at':time.time(),'records_processed':0,'frames_written':0}
            self.jobs[jid]=job
            self._save(job,force=True)
            self._executor.submit(self._run_job,jid)
            return dict(job)

    def _progress(self,jid:str,updates:dict[str,Any])->None:
        with self._lock:
            job=self.jobs[jid]
            job.update(updates)
            job['updated_at']=time.time()
            self._save(job, force=job.get('stage') in ('READY','WRITING_METADATA'))

    def _run_job(self,jid:str)->None:
        with self._lock:
            job=self.jobs[jid]
            job['status']='preparing'
            job['stage']='STARTING'
            job['started_at']=time.time()
            self._save(job,force=True)
            params=dict(date=job['date'],start=job['start'],end=job['end'],warmup=job['warmup'])
            path=Path(job['cache_path'])
        started=time.monotonic()
        try:
            signature=self._source_signature(**params)
            cfg=self._config(**params)
            def progress(message:dict[str,Any])->None:
                self._progress(jid,message)
            builder=ReplayTimelineBuilderV1(path,frame_interval_ms=CAPTURE_INTERVAL_MS,
                                            paper_plans=self.paper_inputs.fork(),
                                            replay_mode=job.get('replay_mode', 'strict'))
            meta=builder.build(cfg,progress_callback=progress)
            if self._source_signature(**params)!=signature:
                path.unlink(missing_ok=True)
                raise RuntimeError('Source Parquet files changed during preparation. Retry after collector files settle.')
            # Add provenance to the atomically completed database.
            cache=ReplayCache.open(path)
            try:
                cache.conn.execute('INSERT OR REPLACE INTO meta(key,value) VALUES(?,?)',('source_signature',json.dumps(signature)))
                cache.conn.commit()
            finally:
                cache.close()
            meta['source_signature']=signature
            self._progress(jid,{'status':'ready','stage':'READY','progress_pct':100,
                'meta':meta,'elapsed_seconds':round(time.monotonic()-started,2), 'finished_at':time.time()})
        except Exception as exc:
            self._progress(jid,{'status':'error','stage':'ERROR','error':f'{type(exc).__name__}: {exc}',
                'elapsed_seconds':round(time.monotonic()-started,2),'finished_at':time.time()})

    def job(self,jid:str)->Optional[dict[str,Any]]:
        with self._lock:
            job=self.jobs.get(jid)
            return dict(job) if job else None

    def list_jobs(self,limit:int=20)->list[dict[str,Any]]:
        with self._lock:
            items=sorted(self.jobs.values(),key=lambda j:j.get('updated_at',0),reverse=True)[:max(1,min(50,limit))]
            return [dict(j) for j in items]
