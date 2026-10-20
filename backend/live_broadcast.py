"""Bound cross-thread UI work independently of analytical ingestion."""
import asyncio
from queue import Queue, Full, Empty
import threading


class BoundedBroadcaster:
    def __init__(self, loop, send, resync, capacity=128):
        self.loop, self.send, self.resync = loop, send, resync
        self.queue = Queue(maxsize=capacity)
        self.lock = threading.Lock()
        self.scheduled = False
        self.overflow = False
        self.closed = False
        self.task = None
        self.drops = 0

    def submit(self, payload):
        with self.lock:
            if self.closed: return
            try: self.queue.put_nowait(payload)
            except Full:
                self.drops += 1
                self.overflow = True
            if not self.scheduled:
                self.scheduled = True
                self.loop.call_soon_threadsafe(self._start)

    def _start(self):
        self.task = self.loop.create_task(self._drain())

    async def _drain(self):
        try:
            while True:
                with self.lock:
                    overflow = self.overflow
                    self.overflow = False
                    if overflow:
                        while True:
                            try: self.queue.get_nowait()
                            except Empty: break
                    try: payload = self.queue.get_nowait()
                    except Empty:
                        if not overflow:
                            return
                        payload = None
                if overflow: await self.resync()
                if payload is not None: await self.send(payload)
        finally:
            with self.lock:
                self.scheduled = False
                if not self.closed and (not self.queue.empty() or self.overflow):
                    self.scheduled = True
                    self.loop.call_soon(self._start)

    async def stop(self):
        with self.lock: self.closed = True
        if self.task:
            self.task.cancel()
            await asyncio.gather(self.task, return_exceptions=True)
