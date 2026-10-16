"""Version 1 local-only market transport. No broker imports or credentials.

4-byte network-order byte length followed by UTF-8 JSON, max 1 MiB.
Global sequences order data/control events within a publisher UUID. A connection
starts at a hello boundary and receives only subsequent observations, never a
cached snapshot. Sequence numbers describe transport, not exchange continuity.
"""
from __future__ import annotations

from collections import Counter
from datetime import datetime
import json
import math
import os
import random
from pathlib import Path
from queue import Queue, Empty, Full
import socket
import stat
import struct
import threading
import time
import uuid
from zoneinfo import ZoneInfo

VERSION = 1
MAX_FRAME = 1024 * 1024
IST = ZoneInfo('Asia/Kolkata')


def encode(event):
    body = json.dumps(event, separators=(',', ':'), allow_nan=False).encode()
    if not 0 < len(body) <= MAX_FRAME:
        raise ValueError('IPC frame size exceeded')
    return struct.pack('!I', len(body)) + body


def receive(sock):
    def exact(size):
        data = bytearray()
        while len(data) < size:
            block = sock.recv(size-len(data))
            if not block:
                raise EOFError('IPC closed')
            data.extend(block)
        return data
    size = struct.unpack('!I', exact(4))[0]
    if not 0 < size <= MAX_FRAME:
        raise ValueError('Invalid IPC frame length')
    result = json.loads(exact(size))
    if not isinstance(result, dict) or result.get('schema_version') != VERSION:
        raise ValueError('Unsupported IPC schema')
    return result


class Publisher:
    def __init__(self, path, capacity=1024, client_capacity=128, max_clients=8):
        self.path = Path(path)
        self.queue = Queue(maxsize=capacity)
        self.client_capacity = client_capacity
        self.max_clients = max_clients
        self.clients = {}
        self.lock = threading.Lock()
        self.stop_event = threading.Event()
        self.counters = Counter()
        self.sequence = 0
        self.epoch = uuid.uuid4().hex
        self.server = None
        self.threads = []

    def start(self):
        # Require a private, administrator-created directory. Never unlink a
        # preexisting socket: it may belong to an active publisher.
        self.path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        if os.name != 'nt' and self.path.parent.stat().st_mode & 0o007:
            raise ValueError('IPC directory must deny other-user access')
        self.server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            self.server.bind(str(self.path))
            os.chmod(self.path, 0o660)
            self.server.listen(self.max_clients)
            self.server.settimeout(.25)
            self.socket_inode = self.path.stat().st_ino
        except Exception:
            self.server.close()
            raise
        for target in (self._accept, self._distribute):
            thread = threading.Thread(target=target, daemon=True)
            self.threads.append(thread); thread.start()

    def publish(self, stream, payload, received_ts_ms, security_id=None, exchange_segment=None,
                source_ts_ms=None, event_type='update'):
        event = dict(schema_version=VERSION, stream=stream, event_type=event_type,
                     exchange_segment=exchange_segment, security_id=str(security_id) if security_id is not None else None,
                     session_date=datetime.fromtimestamp(received_ts_ms/1000, IST).date().isoformat(),
                     source_ts_ms=source_ts_ms, received_ts_ms=int(received_ts_ms), payload=payload)
        try:
            self.queue.put_nowait(event)
            return True
        except Full:
            self.counters['publisher_drops'] += 1
            return False

    def _disconnect(self, sock):
        self.clients.pop(sock, None)
        try:
            sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        sock.close()

    def _accept(self):
        while not self.stop_event.is_set():
            try:
                sock, _ = self.server.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            sock.settimeout(2)
            try:
                hello = receive(sock)
                if hello.get('event_type') != 'subscribe':
                    raise ValueError('Expected subscription negotiation')
                with self.lock:
                    if len(self.clients) >= self.max_clients:
                        raise ValueError('IPC subscriber limit')
                    queue = Queue(maxsize=self.client_capacity)
                    queue.put_nowait(encode(dict(schema_version=VERSION, event_type='hello',
                                                epoch=self.epoch, sequence=self.sequence)))
                    self.clients[sock] = queue
                threading.Thread(target=self._send, args=(sock, queue), daemon=True).start()
            except (OSError, ValueError, EOFError):
                sock.close(); self.counters['rejected_clients'] += 1

    def _send(self, sock, queue):
        try:
            while not self.stop_event.is_set():
                try:
                    data = queue.get(timeout=.25)
                except Empty:
                    with self.lock:
                        if sock not in self.clients: return
                    continue
                sock.sendall(data)
        except OSError:
            pass
        finally:
            with self.lock:
                self._disconnect(sock)

    def _distribute(self):
        dropped = 0
        while not self.stop_event.is_set():
            try:
                event = self.queue.get(timeout=.25)
            except Empty:
                continue
            with self.lock:
                if dropped != self.counters['publisher_drops']:
                    dropped = self.counters['publisher_drops']
                    for sock in list(self.clients): self._disconnect(sock)
                    # Discard backlog after loss. A new subscriber starts from
                    # future observations and must rebuild a complete pair.
                    while True:
                        try: self.queue.get_nowait()
                        except Empty: break
                    self.sequence += 1
                    continue
                self.sequence += 1
                event.update(epoch=self.epoch, sequence=self.sequence)
                try:
                    frame = encode(event)
                except (ValueError, TypeError):
                    self.counters['invalid_events'] += 1
                    for sock in list(self.clients): self._disconnect(sock)
                    continue
                for sock, queue in list(self.clients.items()):
                    try: queue.put_nowait(frame)
                    except Full:
                        self.counters['subscriber_drops'] += 1
                        self._disconnect(sock)
                self.counters['published'] += 1

    def health(self):
        with self.lock:
            return dict(self.counters, backlog=self.queue.qsize(), consumers=len(self.clients), sequence=self.sequence)

    def stop(self):
        self.stop_event.set()
        if self.server: self.server.close()
        with self.lock:
            for sock in list(self.clients): self._disconnect(sock)
        for thread in self.threads: thread.join(timeout=3)
        if self.server and self.path.exists() and self.path.stat().st_ino == self.socket_inode:
            self.path.unlink()


class CallbackBudgetExceeded(ValueError):
    """A slow engine callback is a consumer fault, not malformed wire data."""


class Subscriber:
    def __init__(self, path, on_event, on_reset, on_status, max_lag_ms=2500):
        self.path = str(path)
        self.on_event, self.on_reset, self.on_status = on_event, on_reset, on_status
        self.max_lag_ms = max_lag_ms
        self.stop_event = threading.Event()
        self.sock = None
        self.thread = None
        self.counters = Counter()
        self.session = None
        self.epoch = None
        self.sequence = None
        self.sides = {}
        self.ready = False
        self.freshness = {}
        self.bootstrap = {}
        self.identities = {}
        self.upstream_state = 'RECOVERING'
        self.upstream_ts = None

    def start(self):
        if not hasattr(socket, 'AF_UNIX'):
            raise RuntimeError('Local market transport requires an AF_UNIX-capable Python host')
        self.thread = threading.Thread(target=self.run, daemon=True); self.thread.start()

    def _reset(self, reason):
        self.ready = False; self.sides.clear(); self.freshness.clear(); self.bootstrap.clear(); self.identities.clear()
        if reason != 'stream_stale':
            self.upstream_state = 'RECOVERING'
            self.upstream_ts = None
        self.on_reset(reason)

    def consume(self, event, now_ms=None):
        try:
            return self._consume(event, now_ms)
        except CallbackBudgetExceeded:
            self._reset('callback_budget')
            raise
        except (ValueError, KeyError, TypeError, OverflowError):
            self.counters['invalid_events'] += 1
            self._reset('invalid_or_gap')
            raise

    def _consume(self, event, now_ms=None):
        now_ms = int(time.time()*1000) if now_ms is None else now_ms
        if event.get('schema_version') != VERSION:
            raise ValueError('Unknown IPC version')
        if event.get('event_type') == 'hello':
            self.epoch, self.sequence = event['epoch'], event['sequence']
            self._reset('handshake'); return
        if event.get('epoch') != self.epoch or event.get('sequence') != self.sequence + 1:
            self.counters['gaps'] += 1
            raise ValueError('IPC transport gap')
        self.sequence = event['sequence']
        ts = event['received_ts_ms']
        day = datetime.fromtimestamp(ts/1000, IST).date().isoformat()
        if day != event['session_date'] or day != datetime.fromtimestamp(now_ms/1000, IST).date().isoformat():
            raise ValueError('Stale IPC session')
        if not 0 <= now_ms-ts <= self.max_lag_ms:
            raise ValueError('Stale or future IPC event')
        self.counters['last_lag_ms'] = now_ms-ts
        if self.session != day:
            self.session = day; self._reset('session')
        stream, payload = event['stream'], event['payload']
        if self.ready and any(now_ms-self.freshness.get(s, 0) > self.max_lag_ms for s in ('depth', 'futures', 'spot')):
            self._reset('stream_stale')
        if stream == 'control':
            if not isinstance(payload, dict): raise ValueError('Invalid upstream health payload')
            state = payload.get('state', 'DISCONNECTED')
            if state != 'RECEIVING' and (self.ready or self.freshness): self._reset('upstream')
            self.upstream_state, self.upstream_ts = state, ts
            if state == 'RECEIVING' and not self.ready: state = 'RECOVERING'
            self.on_status({**payload, 'state':state, 'received_ts_ms':ts})
            return
        if self.upstream_state != 'RECEIVING' or self.upstream_ts is None or not 0 <= now_ms-self.upstream_ts <= self.max_lag_ms:
            self.counters['upstream_gated_events'] += 1
            if self.ready or self.freshness: self._reset('upstream_timeout')
            return
        if stream not in {'depth', 'futures', 'spot', 'equity_quote'} or not isinstance(payload, dict):
            raise ValueError('Unknown IPC stream or payload')
        if ts < self.freshness.get(stream, 0):
            raise ValueError('Out-of-order IPC observation')
        expected_segment = {'depth': 2, 'futures': 2, 'spot': 0, 'equity_quote': 1}[stream]
        if str(event.get('exchange_segment')) != str(expected_segment) or not str(event.get('security_id', '')).isdigit():
            raise ValueError('Invalid IPC instrument identity')
        if stream != 'equity_quote':
            identity = event['security_id']
            if stream in self.identities and self.identities[stream] != identity:
                raise ValueError('IPC contract changed without reset')
            self.identities[stream] = identity
            if 'depth' in self.identities and 'futures' in self.identities and self.identities['depth'] != self.identities['futures']:
                raise ValueError('IPC depth/futures contract mismatch')
        if stream == 'depth':
            rows = payload.get('rows')
            if payload.get('side') not in {'bid', 'ask'} or not isinstance(rows, list) or not 1 <= len(rows) <= 200:
                raise ValueError('Invalid IPC depth side')
            if not all(isinstance(r, dict) and all(isinstance(r.get(k), (int, float)) and math.isfinite(r[k]) and r[k] >= 0
                       for k in ('price', 'quantity', 'orders')) for r in rows):
                raise ValueError('Invalid IPC depth values')
            if not any(r['price'] > 0 and r['quantity'] > 0 for r in rows):
                raise ValueError('Empty IPC book side')
        elif stream in {'futures', 'spot'}:
            try: price = float(payload.get('LTP', payload.get('ltp')))
            except (ValueError, TypeError): raise ValueError('Invalid IPC price')
            if not math.isfinite(price) or price <= 0: raise ValueError('Invalid IPC price')
        self.freshness[stream] = ts
        if not self.ready:
            if stream == 'depth': self.sides[payload['side']] = event
            elif stream in {'futures', 'spot'}: self.bootstrap[stream] = event
            if set(self.sides) != {'bid', 'ask'} or set(self.bootstrap) != {'futures', 'spot'}: return
            if abs(self.sides['bid']['received_ts_ms']-self.sides['ask']['received_ts_ms']) > 1500:
                return
            updates = list(self.sides.values()) + list(self.bootstrap.values())
            if any(now_ms-e['received_ts_ms'] > self.max_lag_ms for e in updates): return
            for update in sorted(updates, key=lambda e: e['sequence']):
                self._deliver(update, now_ms if now_ms is not None else None)
            self.ready = True; self.sides.clear(); self.bootstrap.clear()
            return
        if self.ready: self._deliver(event, now_ms)

    def _deliver(self, event, observed_now):
        started = time.monotonic()
        self.on_event(event)
        elapsed = int((time.monotonic()-started)*1000)
        if elapsed >= self.counters['max_callback_ms']:
            self.counters['max_callback_ms']=elapsed
            self.counters['max_callback_stream']=event['stream']
        if elapsed > self.max_lag_ms:
            self.counters['slow_callbacks'] += 1
            raise CallbackBudgetExceeded('Engine callback exceeded freshness budget; resync required')

    def run(self):
        failures = 0
        valid_since = None
        while not self.stop_event.is_set():
            self.on_status({'state': 'CONNECTING' if failures == 0 else 'RECONNECTING'})
            try:
                self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
                self.sock.settimeout(max(1, self.max_lag_ms/1000))
                self.sock.connect(self.path)
                self.sock.sendall(encode(dict(schema_version=VERSION, event_type='subscribe')))
                hello = receive(self.sock)
                if hello.get('event_type') != 'hello': raise ValueError('Missing IPC hello')
                self.consume(hello)
                while not self.stop_event.is_set():
                    self.consume(receive(self.sock))
                    if self.ready:
                        self.on_status({'state':'RECEIVING'})
                        if valid_since is None: valid_since = time.monotonic()
                        if time.monotonic()-valid_since >= 30: failures = 0
                    else: valid_since = None
            except (OSError, ValueError, KeyError, TypeError, EOFError):
                failures += 1
                valid_since = None
                self.counters['reconnects'] += 1
                self._reset('disconnect_or_gap')
                self.on_status({'state':'STALE'})
            finally:
                if self.sock: self.sock.close()
            self.stop_event.wait(min(30, 2 ** min(failures, 5)) * (1 + .2*random.random()))

    def stop(self):
        self.stop_event.set()
        if self.sock:
            try: self.sock.shutdown(socket.SHUT_RDWR)
            except OSError: pass
        if self.thread: self.thread.join(timeout=3)
        self.on_status({'state':'DISCONNECTED'})
