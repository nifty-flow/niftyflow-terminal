from __future__ import annotations

import asyncio
import os
import threading
import uuid
from datetime import datetime, time as dt_time, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, Optional

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse

from .replay_engine import ReplayConfig
from .replay_timeline import CACHE_VERSION
from .replay_jobs import ReplayPreparationManager
from .replay_view import ReplayCacheView

IST = timezone(timedelta(hours=5, minutes=30))
MARKET_OPEN = dt_time(9, 15)
MARKET_CLOSE = dt_time(15, 40)


class ReplayConnection:
    def __init__(self, websocket: WebSocket, manager: ReplayPreparationManager) -> None:
        self.websocket = websocket
        self.manager = manager
        self.cache: Optional[ReplayCacheView] = None
        self.date: Optional[str] = None
        self.cursor: int = 1
        self.speed: float = 1.0
        self.playing: bool = False
        self.play_task: Optional[asyncio.Task] = None
        self.range_end_ts: Optional[int] = None

    async def send(self, payload: Dict[str, Any]) -> None:
        await self.websocket.send_json(payload)

    async def close_cache(self) -> None:
        if self.play_task:
            self.playing = False
            self.play_task.cancel()
            self.play_task = None
        if self.cache:
            self.cache.close()
            self.cache = None

    async def load(self, path: Path, date: str, start: str, end: str) -> None:
        await self.close_cache()
        self.cache = ReplayCacheView(path, date, start, end)
        meta = self.cache.meta()
        self.date = str(meta.get("date"))
        self.cursor = 1
        self.range_end_ts = self.cache.end_ms
        frame = self.cache.get_frame(self.cursor)
        await self.send({
            "type": "replay_loaded",
            "cache_version": CACHE_VERSION,
            "date": self.date,
            "meta": meta,
            "frame": frame,
            "paper_observations": frame.get('paper_observations', []) if frame else [],
            "window": self.cache.frames_window(self.cursor, 160) if frame else [],
            "events": self.cache.all_events(),
            "candles_1m": self.cache.chart_bars(60000),
            "candles_5m": self.cache.chart_bars(300000),
            "amt_levels": self.cache.amt_level_trail(),
        })

    async def send_cursor_window(self, *, as_of_ms=None) -> None:
        if not self.cache:
            return
        count = self.cache.frame_count()
        self.cursor = max(1, min(self.cursor, count))
        frame = self.cache.get_frame(self.cursor)
        clock = int(frame['ts']) if as_of_ms is None else int(as_of_ms)
        window = self.cache.frames_window(self.cursor, 160)
        for item in ([frame] if frame else []) + window:
            item['paper_observations'] = [o for o in item.get('paper_observations', [])
                                          if o['timestamp_ms'] <= clock]
        await self.send({
            "type": "replay_frame", "frame": frame,
            "window": window,
            "paper_observations": (self.cache.paper_observations(clock) if as_of_ms is not None
                                   else frame.get('paper_observations', [])),
            "paper_observations_as_of_ms": clock,
        })

    async def set_ts(self, ts: int) -> None:
        if not self.cache:
            return
        seq = self.cache.nearest_seq_at_or_before_ts(int(ts))
        if seq is None:
            seq = 1
        self.cursor = seq
        await self.send_cursor_window(as_of_ms=int(ts))

    async def playback(self) -> None:
        try:
            while self.playing and self.cache:
                frame = self.cache.get_frame(self.cursor)
                if frame is None:
                    self.playing = False
                    break
                ts = int(frame.get("ts") or 0)
                if self.range_end_ts is not None and ts > self.range_end_ts:
                    self.playing = False
                    break
                await self.send({"type": "replay_frame", "frame": frame,
                                 "paper_observations": frame.get('paper_observations', [])})

                next_seq = self.cursor + 1
                next_frame = self.cache.get_frame(next_seq)
                if next_frame is None:
                    self.playing = False
                    await self.send({"type": "replay_ended", "ts": ts})
                    break
                next_ts = int(next_frame.get("ts") or ts)
                delay = max(0.003, min(1.0, max(0, next_ts - ts) / 1000.0 / max(0.1, self.speed)))
                self.cursor = next_seq
                await asyncio.sleep(delay)
        except asyncio.CancelledError:
            pass
        finally:
            self.playing = False

    async def play(self, speed: Optional[float] = None) -> None:
        if speed is not None:
            self.speed = max(0.25, min(20.0, float(speed)))
        if not self.cache:
            await self.send({"type": "replay_error", "error": "No replay loaded."})
            return
        if self.playing:
            return
        self.playing = True
        self.play_task = asyncio.create_task(self.playback())

    async def pause(self) -> None:
        self.playing = False
        if self.play_task:
            self.play_task.cancel()
            try:
                await self.play_task
            except asyncio.CancelledError:
                pass
            self.play_task = None
        await self.send({"type": "replay_paused", "seq": self.cursor})



def register_replay_routes(app: FastAPI, base_dir: Path, *, paper_evidence_path=None) -> ReplayPreparationManager:
    manager = ReplayPreparationManager(base_dir, paper_evidence_path=paper_evidence_path)

    @app.get('/api/replay/trade-quality-v1')
    async def replay_trade_quality_v1(date: str, as_of_ms: int, mode: str = 'strict') -> Dict[str, Any]:
        # Optional offline sidecar. It never changes a replay cache or live state.
        if mode != 'approximate':
            return dict(status='disabled', decisions=[])
        try:
            datetime.strptime(date, '%Y-%m-%d')
        except ValueError:
            return dict(status='error', error='Invalid replay date', decisions=[])
        path = base_dir / 'outputs' / 'niftyflow_trade_quality_v1' / 'all_136_plan_quality_decisions_v1_1.csv'
        if not path.is_file():
            return dict(status='missing', error='Run the detached trade quality audit locally', decisions=[])
        import csv
        visible = ('plan_id', 'signal_ts_ms', 'entry_quality_available_at_ms',
                   'COMBINED_25_25_75_status', 'COMBINED_25_25_75_reasons',
                   'candidate_entry', 'modeled_revised_rr', 'spread',
                   'opportunity_id', 'first_opportunity', 'repeated_opportunity',
                   'combined_first_eligible')
        def _read():
            with path.open(newline='', encoding='utf-8-sig') as handle:
                return [{key: row.get(key) for key in visible} for row in csv.DictReader(handle)
                        if row.get('date') == date and
                        int(row.get('entry_quality_available_at_ms') or 0) > 0 and
                        int(row['entry_quality_available_at_ms']) <= as_of_ms]
        return dict(status='ready', as_of_ms=as_of_ms, decisions=await asyncio.to_thread(_read),
                    label='RESEARCH_ONLY / PROFILE_INCOMPLETE')

    @app.get('/api/replay/paper-observations')
    async def replay_paper_observations(date: str, as_of_ms: int, start: str='09:15',
                                        end: str='15:40', warmup: int=5) -> Dict[str, Any]:
        ready = manager.find_ready(date, start, end, warmup)
        if not ready:
            return dict(status='missing', observations=[])
        view = ReplayCacheView(Path(ready['cache_path']), date, start, end)
        try:
            return dict(status='ready', as_of_ms=as_of_ms,
                        observations=view.paper_observations(as_of_ms))
        finally:
            view.close()

    @app.get("/replay")
    async def replay_page() -> FileResponse:
        return FileResponse(base_dir / "frontend" / "replay.html")

    @app.get("/api/replay/dates")
    async def replay_dates() -> Dict[str, Any]:
        root = manager.data_root
        dates = []
        for path in sorted(root.glob("depth_200/*/*/*")):
            if path.is_dir():
                try:
                    date_text = f"{path.parts[-3]}-{path.parts[-2]}-{path.parts[-1]}"
                    datetime.strptime(date_text, "%Y-%m-%d")
                except ValueError:
                    continue
                fut = root / "futures_full" / path.parts[-3] / path.parts[-2] / path.parts[-1]
                if fut.exists() and any(fut.glob("futures_*.parquet")):
                    dates.append(date_text)
        return {"dates": dates}

    @app.post("/api/replay/prepare")
    async def replay_prepare(payload: Dict[str, Any]) -> Dict[str, Any]:
        date_text = str(payload.get("date", ""))
        start = str(payload.get("start", "09:15"))
        end = str(payload.get("end", "15:40"))
        warmup = int(payload.get("warmup", 5))
        frame_ms = int(payload.get("frame_interval_ms", 100))
        mode = str(payload.get('mode', 'strict'))
        try:
            return manager.prepare(date_text, start, end, warmup, frame_ms, mode)
        except Exception as exc:
            return {"status": "error", "error": str(exc)}

    @app.get("/api/replay/resolve")
    async def replay_resolve(date: str, start: str="09:15", end: str="15:40", warmup:int=5, frame_interval_ms:int=100, mode:str='strict')->Dict[str,Any]:
        try:
            return manager.resolve(date,start,end,warmup,frame_interval_ms,mode)
        except Exception as exc:
            return {"status":"error","error":str(exc)}

    @app.get("/api/replay/analyst-history")
    async def replay_analyst_history(date: str, start: str="09:15", end: str="15:40",
                                     warmup: int=5, from_ts: int=0, to_ts: int=0,
                                     mode: str='strict') -> Dict[str, Any]:
        # Bounded, read-only access to *completed* timeline data. This endpoint
        # never initiates a replay job or touches the live ingestion pipeline.
        if from_ts <= 0 or to_ts < from_ts or to_ts-from_ts > 20*60_000:
            return {"status":"error","error":"Invalid window; maximum 20 minutes"}
        try:
            ready = manager.find_ready(date,start,end,warmup,250,mode)
            if not ready:
                return {"status":"not_ready","samples":[]}
            path=Path(ready['cache_path'])
            def _read():
                view=ReplayCacheView(path,date,start,end)
                try:
                    samples,source=view.analyst_samples(from_ts,to_ts)
                    return {"status":"ready","samples":samples,"source":source,
                            "from_ts":from_ts,"to_ts":to_ts,"sample_interval_ms":2500}
                finally:
                    view.close()
            # Large legacy-cache decompression must not block live websockets.
            return await asyncio.to_thread(_read)
        except (ValueError, OSError, RuntimeError) as exc:
            return {"status":"error","error":str(exc)}

    @app.get("/api/replay/jobs")
    async def replay_jobs(limit:int=20)->Dict[str,Any]:
        return {"jobs":manager.list_jobs(limit)}

    @app.get("/api/replay/status/{job_id}")
    async def replay_status(job_id: str) -> Dict[str, Any]:
        job = manager.job(job_id)
        if not job:
            return {"status": "unknown", "error": "job not found"}
        return job

    @app.get("/api/replay/meta")
    async def replay_meta(date: str, start: str = "09:15", end: str = "15:40", warmup: int = 5, frame_interval_ms: int = 100, mode: str='strict') -> Dict[str, Any]:
        ready = manager.find_ready(date, start, end, warmup, frame_interval_ms, mode)
        if not ready:
            return {"status":"missing", "date":date}
        cache = ReplayCacheView(Path(ready['cache_path']),date,start,end)
        try:
            return {"status":"ready", "meta":cache.meta(), "reused_larger_window":ready['reused_larger_window']}
        finally:
            cache.close()

    @app.get("/api/replay/events")
    async def replay_events(date: str, start: str = "09:15", end: str = "15:40", warmup: int = 5, frame_interval_ms: int = 100, mode: str='strict') -> Dict[str, Any]:
        ready = manager.find_ready(date,start,end,warmup,frame_interval_ms,mode)
        if not ready:return {"status":"missing","events":[]}
        cache=ReplayCacheView(Path(ready['cache_path']),date,start,end)
        try:
            events=cache.all_events()
            return {"status":"ready","count":len(events),"events":events}
        finally:
            cache.close()

    @app.websocket("/ws/replay")
    async def replay_websocket(websocket: WebSocket) -> None:
        await websocket.accept()
        session = ReplayConnection(websocket, manager)
        await session.send({"type": "replay_hello", "cache_version": CACHE_VERSION})
        try:
            while True:
                message = await websocket.receive_json()
                action = str(message.get("action", "")).strip().lower()

                if action == "load":
                    date_text = str(message.get("date", ""))
                    start = str(message.get("start", "09:15"))
                    end = str(message.get("end", "15:40"))
                    warmup = int(message.get("warmup", 5))
                    frame_ms = int(message.get("frame_interval_ms", 100))
                    mode = str(message.get('mode', 'strict'))
                    ready = manager.find_ready(date_text,start,end,warmup,frame_ms,mode)
                    if ready:
                        await session.load(Path(ready['cache_path']),date_text,start,end)
                    else:
                        await session.send({"type": "replay_not_ready", "date": date_text})

                elif action == "play":
                    await session.play(message.get("speed"))
                elif action == "pause":
                    await session.pause()
                elif action == "seek":
                    await session.pause()
                    await session.set_ts(int(message.get("ts", 0)))
                elif action == "seek_seq":
                    await session.pause()
                    session.cursor = int(message.get("seq", 1))
                    await session.send_cursor_window()
                elif action == "step":
                    await session.pause()
                    if session.cache:
                        session.cursor = max(1, min(session.cache.frame_count(), session.cursor + int(message.get("delta", 1))))
                        await session.send_cursor_window()
                elif action == "seek_ts":
                    await session.pause()
                    if session.cache:
                        try:
                            seek_ts = int(message.get("ts"))
                        except (ValueError, TypeError):
                            await session.send({"type": "replay_error", "error": "Invalid seek timestamp"})
                        else:
                            await session.set_ts(seek_ts)
                elif action == "jump_event":
                    await session.pause()
                    if session.cache:
                        current = session.cache.get_frame(session.cursor) or {}
                        current_ts = int(current.get("ts") or 0)
                        direction = 1 if str(message.get("direction", "next")).lower() != "prev" else -1
                        event_ts = session.cache.next_event_ts(current_ts, direction)
                        if event_ts is not None:
                            session.cursor = session.cache.nearest_seq_at_or_after_ts(event_ts) or session.cache.frame_count()
                            await session.send_cursor_window()
                elif action == "set_speed":
                    session.speed = max(0.25, min(20.0, float(message.get("speed", 1.0))))
                    await session.send({"type": "replay_speed", "speed": session.speed})
                elif action == "set_range":
                    session.range_end_ts = int(message.get("end_ts")) if message.get("end_ts") is not None else None
                    start_ts = message.get("start_ts")
                    if start_ts is not None:
                        await session.pause()
                        await session.set_ts(int(start_ts))
                    await session.send({"type": "replay_range", "start_ts": start_ts, "end_ts": session.range_end_ts})
                elif action == "window":
                    await session.send_cursor_window()
                elif action == "ping":
                    await session.send({"type": "pong"})
                else:
                    await session.send({"type": "replay_error", "error": f"Unknown action: {action}"})
        except WebSocketDisconnect:
            pass
        finally:
            await session.close_cache()

    return manager
