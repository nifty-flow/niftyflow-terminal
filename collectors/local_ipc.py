"""Version 1 local-only market transport. No broker imports or credentials.

4-byte network-order byte length followed by UTF-8 JSON, max 1 MiB.
Global sequences order data/control events within a publisher UUID. A connection
starts at a hello boundary and receives only subsequent observations, never a
cached snapshot. Sequence numbers describe transport, not exchange continuity.
"""
from __future__ import annotations

from collections import Counter, deque
import logging
from datetime import datetime, timezone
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


def receive(sock, metrics=None):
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
    started=time.monotonic()
    body=exact(size)
    decoded=time.monotonic()
    result = json.loads(body)
    if metrics is not None:
        metrics['received_wire_bytes']+=size+4
        metrics['max_frame_bytes']=max(metrics['max_frame_bytes'],size+4)
        metrics['max_frame_read_ms']=max(metrics['max_frame_read_ms'],(decoded-started)*1000)
        metrics['max_decode_ms']=max(metrics['max_decode_ms'],(time.monotonic()-decoded)*1000)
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
        self.client_records = {}
        self.closed_clients = deque(maxlen=32)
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

    def _disconnect(self, sock, reason='peer_closed'):
        record=self.client_records.pop(sock,None)
        if record is not None:
            record.update(reason=reason,closed_ts_ms=int(time.time()*1000),
                          pending=self.clients[sock].qsize() if sock in self.clients else 0)
            self.closed_clients.append(record)
            # No diagnostic I/O under this lock or on the distributor thread.
            # Health/control snapshots persist attribution without allowing a
            # slow observer's disconnect log to backpressure other consumers.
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
                if hello.get('event_type')=='inspect':
                    # Permission/startup probes need only a hello, not a market
                    # subscription which can overflow while their process exits.
                    with self.lock:
                        reply=encode(dict(schema_version=VERSION,event_type='hello',epoch=self.epoch,sequence=self.sequence))
                    sock.sendall(reply); sock.close()
                    self.counters['inspection_clients']+=1
                    continue
                if hello.get('event_type') != 'subscribe':
                    raise ValueError('Expected subscription negotiation')
                with self.lock:
                    if len(self.clients) >= self.max_clients:
                        raise ValueError('IPC subscriber limit')
                    if hello.get('consumer')=='validation_observer' and any(r['consumer']=='validation_observer' for r in self.client_records.values()):
                        raise ValueError('Only one validation observer may subscribe')
                    queue = Queue(maxsize=self.client_capacity)
                    queue.put_nowait((encode(dict(schema_version=VERSION, event_type='hello',
                                                epoch=self.epoch, sequence=self.sequence)),time.monotonic(),None))
                    self.clients[sock] = queue
                    peer=dict(pid=None,uid=None,gid=None)
                    if hasattr(socket,'SO_PEERCRED'):
                        pid,uid,gid=struct.unpack('3i',sock.getsockopt(socket.SOL_SOCKET,socket.SO_PEERCRED,12))
                        peer=dict(pid=pid,uid=uid,gid=gid)
                    role=hello.get('consumer','unidentified')
                    if role not in ('terminal','validation_observer'): role='unidentified'
                    self.client_records[sock]=dict(id=uuid.uuid4().hex,consumer=role,**peer,
                        connected_ts_ms=int(time.time()*1000),enqueued=0,sent=0,queue_high_water=1)
                threading.Thread(target=self._send, args=(sock, queue), daemon=True).start()
            except (OSError, ValueError, EOFError):
                sock.close(); self.counters['rejected_clients'] += 1

    def _send(self, sock, queue):
        reason='peer_closed'
        # Only this thread writes send metrics. Never reacquire the distributor
        # lock after every frame: a burst otherwise starves the draining sender.
        record=self.client_records.get(sock)
        try:
            while not self.stop_event.is_set():
                try:
                    item = queue.get(timeout=.25)
                except Empty:
                    with self.lock:
                        if sock not in self.clients: return
                    continue
                batch=[item]; size=len(item[0] if isinstance(item,tuple) else item)
                # Preserve framing/order while amortizing socket writes across a
                # bounded batch already queued. No additional pending queue.
                while len(batch)<32 and size<256*1024:
                    try: following=queue.get_nowait()
                    except Empty: break
                    batch.append(following); size+=len(following[0] if isinstance(following,tuple) else following)
                parts=[entry if isinstance(entry,tuple) else (entry,time.monotonic(),None) for entry in batch]
                started=time.monotonic()
                sock.sendall(b''.join(part[0] for part in parts))
                if record is not None:
                    record['sent']+=len(parts)
                    record['send_calls']=record.get('send_calls',0)+1
                    record['sent_bytes']=record.get('sent_bytes',0)+size
                    record['max_queue_residence_ms']=max(record.get('max_queue_residence_ms',0),max((started-part[1])*1000 for part in parts))
                    record['max_send_ms']=max(record.get('max_send_ms',0),(time.monotonic()-started)*1000)
                    stamps=[part[2] for part in parts if part[2] is not None]
                    if stamps:
                        record['max_age_at_send_ms']=max(record.get('max_age_at_send_ms',0),time.time()*1000-min(stamps))
        except socket.timeout:
            reason='send_timeout'
            with self.lock: self.counters['subscriber_send_timeouts']+=1
        except OSError:
            pass
        finally:
            with self.lock:
                self._disconnect(sock,reason)

    def _distribute(self):
        dropped = 0
        offered = 0
        while not self.stop_event.is_set():
            try:
                event = self.queue.get(timeout=.25)
            except Empty:
                continue
            # There is one sequencing thread. Encode outside the registration/
            # disconnect lock, then atomically commit sequence + fan-out below.
            event.update(epoch=self.epoch, sequence=self.sequence+1)
            started=time.monotonic()
            try: frame=encode(event)
            except (ValueError,TypeError): frame=None
            self.counters['max_encode_ms']=max(self.counters['max_encode_ms'],(time.monotonic()-started)*1000)
            with self.lock:
                if dropped != self.counters['publisher_drops']:
                    dropped = self.counters['publisher_drops']
                    for sock in list(self.clients): self._disconnect(sock,'publisher_loss')
                    # Discard backlog after loss. A new subscriber starts from
                    # future observations and must rebuild a complete pair.
                    while True:
                        try: self.queue.get_nowait()
                        except Empty: break
                    self.sequence += 1
                    continue
                self.sequence += 1
                if frame is None:
                    self.counters['invalid_events'] += 1
                    for sock in list(self.clients): self._disconnect(sock,'invalid_publish')
                    continue
                targets=list(self.clients.items())
            for sock, queue in targets:
                item=(frame,time.monotonic(),event['received_ts_ms'])
                try:
                    try: queue.put_nowait(item)
                    except Full:
                        # One bounded scheduling handoff, never under the shared
                        # lock. An instantaneous full queue is not proof that an
                        # otherwise draining sender has had a chance to run.
                        # Acquisition still uses put_nowait; a stalled consumer
                        # gets at most 5ms before explicit loss/disconnection.
                        self.counters['sender_handoffs']+=1
                        queue.put(item,timeout=.005)
                    with self.lock:
                        if sock in self.client_records:
                            record=self.client_records[sock]; record['enqueued']+=1
                            record['last_enqueued_sequence']=self.sequence
                            record['queue_high_water']=max(record['queue_high_water'],queue.qsize())
                except Full:
                    with self.lock:
                        if sock not in self.clients: continue
                        self.counters['subscriber_drops'] += 1
                        role=self.client_records.get(sock,{}).get('consumer','unidentified')
                        self.counters['subscriber_drops_'+role]+=1
                        self._disconnect(sock,'queue_full')
            self.counters['published'] += 1
            self.counters['published_'+str(event['stream'])]+=1
            self.counters['published_bytes']+=len(frame)
            # A hot Queue.get/JSON loop can retain the GIL for the entire 128
            # slot budget. Give senders a scheduling opportunity every bounded
            # fan-out quantum, outside all locks; no unbounded consumer waits.
            offered+=1
            if offered%8==0: time.sleep(0)

    def health(self):
        with self.lock:
            return dict(self.counters, backlog=self.queue.qsize(), consumers=len(self.clients), sequence=self.sequence,
                        consumer_details=[dict(r,pending=self.clients[s].qsize()) for s,r in self.client_records.items()],
                        recent_disconnects=list(self.closed_clients))

    def stop(self):
        self.stop_event.set()
        if self.server: self.server.close()
        with self.lock:
            for sock in list(self.clients): self._disconnect(sock,'publisher_stop')
        for thread in self.threads: thread.join(timeout=3)
        if self.server and self.path.exists() and self.path.stat().st_ino == self.socket_inode:
            self.path.unlink()


class CallbackBudgetExceeded(ValueError):
    """A slow engine callback is a consumer fault, not malformed wire data."""


class CallbackFailed(ValueError):
    """Engine callback failure, distinct from a wire/protocol rejection."""

    def __init__(self,callback='on_event',error_type='Exception'):
        self.callback=callback; self.error_type=error_type
        super().__init__(callback+': '+error_type)


class ProcessingOverflow(OSError):
    """The real consumer lost observations and must reset before resuming."""


class Subscriber:
    def __init__(self, path, on_event, on_reset, on_status, max_lag_ms=2500, processing_capacity=1024):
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
        self.pending_depth_bid = None
        self.ready = False
        self.freshness = {}
        self.bootstrap = {}
        self.identities = {}
        self.upstream_state = 'RECOVERING'
        self.upstream_ts = None
        self.processing_capacity=processing_capacity
        if processing_capacity<1: raise ValueError('IPC processing queue must be bounded and positive')
        self.reader=None

    def start(self):
        if not hasattr(socket, 'AF_UNIX'):
            raise RuntimeError('Local market transport requires an AF_UNIX-capable Python host')
        self.thread = threading.Thread(target=self.run, daemon=True); self.thread.start()

    def _reset(self, reason):
        self.ready = False; self.sides.clear(); self.freshness.clear(); self.bootstrap.clear(); self.identities.clear()
        self.pending_depth_bid = None
        if reason != 'stream_stale':
            self.upstream_state = 'RECOVERING'
            self.upstream_ts = None
        self._callback('on_reset',self.on_reset,reason)

    @staticmethod
    def _callback(name,callback,*args):
        try: return callback(*args)
        except Exception as exc: raise CallbackFailed(name,type(exc).__name__) from None

    def consume(self, event, now_ms=None):
        try:
            return self._consume(event, now_ms)
        except CallbackBudgetExceeded:
            self._issue('callback_budget',event,now_ms)
            self._reset('callback_budget')
            raise
        except CallbackFailed as exc:
            self.counters['callback_errors']+=1
            self._issue('callback_exception '+exc.callback+' '+exc.error_type,event,now_ms)
            self._reset('callback_exception')
            raise
        except (ValueError, KeyError, TypeError, OverflowError) as exc:
            self.counters['invalid_events'] += 1
            kind='control' if event.get('stream')=='control' else 'market'
            self.counters['invalid_'+kind+'_events']+=1
            self._issue(type(exc).__name__+': '+str(exc)[:160],event,now_ms)
            self._reset('invalid_or_gap')
            raise

    def _issue(self,reason,event,now_ms=None):
        now=int(time.time()*1000) if now_ms is None else now_ms
        # Metadata only. Never retain market rows or callback exception text.
        issue=dict(reason=reason,stream=event.get('stream'),event_type=event.get('event_type'),
                   sequence=event.get('sequence'),observed_ts_ms=now,max_lag_ms=self.max_lag_ms,
                   security_id=event.get('security_id'),exchange_segment=event.get('exchange_segment'))
        for key in ('dispatch_read_age_ms','dispatch_queue_residence_ms'):
            if key in self.counters: issue[key]=self.counters[key]
        ts=event.get('received_ts_ms')
        if isinstance(ts,(int,float)) and math.isfinite(ts): issue['age_ms']=now-ts
        self.counters['last_rejection']=issue
        logging.getLogger(__name__).warning('IPC consumer rejection: %s',issue)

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
        ages = {s: now_ms - self.freshness[s] if s in self.freshness else None
                for s in ('depth', 'futures', 'spot')}
        stale = [s for s, age in ages.items() if age is None or age > self.max_lag_ms]
        if self.ready and stale:
            diagnostic = dict(utc_timestamp=datetime.fromtimestamp(now_ms/1000, timezone.utc).isoformat(),
                              reason='stream_stale', stale_streams=stale,
                              depth_age_ms=ages['depth'], futures_age_ms=ages['futures'],
                              spot_age_ms=ages['spot'], threshold_ms=self.max_lag_ms,
                              trigger_stream=stream, trigger_sequence=event['sequence'],
                              trigger_age_ms=now_ms-ts)
            if 'dispatch_queue_residence_ms' in self.counters:
                diagnostic['dispatch_queue_residence_ms'] = self.counters['dispatch_queue_residence_ms']
            logging.getLogger(__name__).warning('IPC stream stale reset: %s',
                                                json.dumps(diagnostic, sort_keys=True, separators=(',', ':')))
            self._reset('stream_stale')
        if stream == 'control':
            if not isinstance(payload, dict): raise ValueError('Invalid upstream health payload')
            state = payload.get('state', 'DISCONNECTED')
            if state != 'RECEIVING' and (self.ready or self.freshness): self._reset('upstream')
            self.upstream_state, self.upstream_ts = state, ts
            if state == 'RECEIVING' and not self.ready: state = 'RECOVERING'
            self._callback('on_status',self.on_status,{**payload, 'state':state, 'received_ts_ms':ts})
            return
        if self.upstream_state != 'RECEIVING' or self.upstream_ts is None or not 0 <= now_ms-self.upstream_ts <= self.max_lag_ms:
            self.counters['upstream_gated_events'] += 1
            reason='not_receiving' if self.upstream_state!='RECEIVING' else 'heartbeat_stale'
            self.counters['upstream_gated_'+reason]+=1
            self.counters['upstream_gated_'+str(stream)]+=1
            if 'first_upstream_gate_ts_ms' not in self.counters: self.counters['first_upstream_gate_ts_ms']=now_ms
            self.counters['last_upstream_gate_ts_ms']=now_ms
            if self.ready or self.freshness: self._reset('upstream_timeout')
            return
        if stream not in {'depth', 'futures', 'spot', 'equity_quote', 'option_chain', 'option_quote'} or not isinstance(payload, dict):
            raise ValueError('Unknown IPC stream or payload')
        if ts < self.freshness.get(stream, 0):
            raise ValueError('Out-of-order IPC observation')
        expected_segment = {'depth': 2, 'futures': 2, 'spot': 0, 'equity_quote': 1, 'option_chain': 0, 'option_quote': 2}[stream]
        if str(event.get('exchange_segment')) != str(expected_segment) or not str(event.get('security_id', '')).isdigit():
            raise ValueError('Invalid IPC instrument identity')
        if stream not in ('equity_quote', 'option_chain', 'option_quote'):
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
            if any(round(r['price'], 2) == 0 and (r['quantity'] != 0 or r['orders'] != 0) for r in rows):
                raise ValueError('Invalid zero-price IPC depth row')
            if not any(r['price'] > 0 and r['quantity'] > 0 for r in rows):
                raise ValueError('Empty IPC book side')
            prices = [round(r['price'], 2) for r in rows if r['price'] > 0]
            if len(prices) != len(set(prices)):
                raise ValueError('Duplicate positive IPC depth price')
        elif stream in {'futures', 'spot'}:
            try: price = float(payload.get('LTP', payload.get('ltp')))
            except (ValueError, TypeError): raise ValueError('Invalid IPC price')
            if not math.isfinite(price) or price <= 0: raise ValueError('Invalid IPC price')
        elif stream == 'option_chain':
            rows = payload.get('rows')
            if payload.get('market') != 'NIFTY' or not isinstance(rows, list) or len(rows) > 16:
                raise ValueError('Invalid bounded option-chain IPC payload')
            if any(not isinstance(row, dict) or not str(row.get('security_id') or '').isdigit()
                   or row.get('type') not in ('CE','PE') for row in rows):
                raise ValueError('Invalid option-chain IPC row')
        elif stream == 'option_quote':
            if (payload.get('market') != 'NIFTY' or payload.get('quality') not in ('BOUNDARY','VALID','INVALID')
                    or not isinstance(payload.get('source_generation'), int)
                    or payload['source_generation'] < 1 or event.get('source_ts_ms') is not None
                    or payload.get('source_quote_ts_ms') is not None):
                raise ValueError('Invalid optional Full quote provenance')
            if payload['quality'] != 'BOUNDARY':
                if (str(payload.get('security_id')) != str(event['security_id'])
                        or not payload.get('metadata_ref')
                        or payload.get('quote_time_kind') != 'COLLECTOR_PACKET_RECEIVE'):
                    raise ValueError('Invalid option Full identity')
                if payload['quality'] == 'VALID':
                    try:
                        bid, ask = float(payload['bid']), float(payload['ask'])
                        bid_qty, ask_qty = int(payload['bid_qty']), int(payload['ask_qty'])
                    except (ValueError, TypeError, KeyError):
                        raise ValueError('Invalid option Full top-of-book') from None
                    if (not math.isfinite(bid) or not math.isfinite(ask) or
                            not 0 < bid < ask or min(bid_qty, ask_qty) <= 0 or
                            payload.get('quote_receive_ts_ms') != ts):
                        raise ValueError('Invalid option Full top-of-book')
        complete_pair = None
        if stream == 'depth':
            if payload['side'] == 'bid':
                if self.pending_depth_bid is not None:
                    raise ValueError('Duplicate BID before corresponding ASK')
                self.pending_depth_bid = event
            else:
                bid = self.pending_depth_bid
                self.pending_depth_bid = None
                if bid is None:
                    if not self.ready and not self.sides:
                        self.counters['startup_orphan_ask'] += 1
                        return
                    raise ValueError('Orphan ASK without BID')
                if not 0 <= ts-bid['received_ts_ms'] <= 1500:
                    raise ValueError('Depth counterpart outside pairing window')
                complete_pair = {'bid': bid, 'ask': event}
        self.freshness[stream] = ts
        if not self.ready:
            if stream == 'depth':
                if complete_pair is not None:
                    if self.sides: self.counters['startup_replaced_depth'] += 2
                    self.sides = complete_pair
            elif stream in {'futures', 'spot'}:
                if stream in self.bootstrap: self.counters['startup_replaced_'+stream]+=1
                self.bootstrap[stream] = event
            else: self.counters['startup_gated_equity' if stream=='equity_quote' else 'startup_gated_optional']+=1
            if (self.pending_depth_bid is not None or set(self.sides) != {'bid', 'ask'}
                    or set(self.bootstrap) != {'futures', 'spot'}): return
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
        self._callback('on_event',self.on_event,event)
        self.counters['delivered_'+event['stream']]+=1
        elapsed = int((time.monotonic()-started)*1000)
        if elapsed >= self.counters['max_callback_ms']:
            self.counters['max_callback_ms']=elapsed
            self.counters['max_callback_stream']=event['stream']
        if elapsed > self.max_lag_ms:
            self.counters['slow_callbacks'] += 1
            raise CallbackBudgetExceeded('Engine callback exceeded freshness budget; resync required')

    def _receive(self):
        try: return receive(self.sock)
        except (ValueError,TypeError,struct.error,OverflowError) as exc:
            self.counters['wire_decode_errors']+=1
            self.counters['invalid_events']+=1
            self._issue('wire_decode_'+type(exc).__name__,{})
            raise

    def _read_ahead(self,sock,queue,failed,errors):
        """Drain the socket independently of engines, never run a callback here.

        Overflow invalidates this entire connection. It is not coalescing or a
        licence to skip observations: the processor must reset every engine and
        bootstrap from a new connection before becoming ready again.
        """
        try:
            while not self.stop_event.is_set():
                event=receive(sock,self.counters)
                # Local-only timing metadata, removed before protocol/engine use.
                event['_ipc_read_monotonic']=time.monotonic()
                event['_ipc_read_wall_ms']=time.time()*1000
                stream=event.get('stream')
                if stream in ('control','depth','futures','spot','equity_quote','option_chain','option_quote'): self.counters['received_'+stream]+=1
                try: queue.put_nowait(event)
                except Full:
                    self.counters['processing_overflows']+=1
                    self.counters['last_processing_failure']=dict(stream=stream,sequence=event.get('sequence'),
                                                                  received_ts_ms=event.get('received_ts_ms'))
                    raise ProcessingOverflow('IPC processing queue overflow; resynchronization required')
                self.counters['processing_queue_high_water']=max(self.counters['processing_queue_high_water'],queue.qsize())
                self.counters['processing_backlog']=queue.qsize()
        except (OSError,ValueError,TypeError,OverflowError,EOFError,struct.error) as exc:
            self.ready=False
            if isinstance(exc,(ValueError,TypeError,OverflowError,struct.error)):
                self.counters['wire_decode_errors']+=1
                self.counters['invalid_events']+=1
                self.counters['last_wire_error']=type(exc).__name__
            errors.append(exc)
        finally:
            failed.set(); self.ready=False
            try: sock.shutdown(socket.SHUT_RDWR)
            except OSError: pass

    def run(self):
        failures = 0
        valid_since = None
        while not self.stop_event.is_set():
            self.on_status({'state': 'CONNECTING' if failures == 0 else 'RECONNECTING'})
            try:
                self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
                self.sock.settimeout(max(1, self.max_lag_ms/1000))
                self.sock.connect(self.path)
                self.sock.sendall(encode(dict(schema_version=VERSION, event_type='subscribe',consumer='terminal')))
                queue=Queue(maxsize=self.processing_capacity); failed=threading.Event(); errors=[]
                connection=self.sock
                self.reader=threading.Thread(target=self._read_ahead,args=(connection,queue,failed,errors),daemon=True)
                self.reader.start()
                hello_pending=True
                while not self.stop_event.is_set():
                    if failed.is_set():
                        self.ready=False
                        raise errors[0] if errors else EOFError('IPC reader ended')
                    try: event=queue.get(timeout=.25)
                    except Empty: continue
                    read_at=event.pop('_ipc_read_monotonic',time.monotonic())
                    read_wall=event.pop('_ipc_read_wall_ms',time.time()*1000)
                    residence=max(0,(time.monotonic()-read_at)*1000)
                    self.counters['dispatch_queue_residence_ms']=residence
                    self.counters['max_processing_queue_residence_ms']=max(self.counters['max_processing_queue_residence_ms'],residence)
                    if type(event.get('received_ts_ms')) in (int,float):
                        age=read_wall-event['received_ts_ms']
                        self.counters['dispatch_read_age_ms']=age
                        self.counters['max_age_at_read_ms']=max(self.counters['max_age_at_read_ms'],age)
                    self.counters['processing_backlog']=queue.qsize()
                    if hello_pending:
                        if event.get('event_type')!='hello': raise ValueError('Missing IPC hello')
                        hello_pending=False
                    self.consume(event)
                    if failed.is_set():
                        self.ready=False
                        raise errors[0] if errors else EOFError('IPC reader ended')
                    if self.ready:
                        self.on_status({'state':'RECEIVING'})
                        if valid_since is None: valid_since = time.monotonic()
                        if time.monotonic()-valid_since >= 30: failures = 0
                    else: valid_since = None
            except (OSError, ValueError, KeyError, TypeError, EOFError) as exc:
                failures += 1
                valid_since = None
                self.counters['reconnects'] += 1
                if isinstance(exc,ProcessingOverflow): reason='processing_overflow'
                else: reason='disconnect_or_gap'
                self._reset(reason)
                self.on_status({'state':'STALE'})
            finally:
                if self.reader:
                    # Closing an fd in another thread need not wake recv;
                    # shutdown the exact connection before joining its reader.
                    try: connection.shutdown(socket.SHUT_RDWR)
                    except OSError: pass
                    connection.close()
                    self.reader.join(timeout=3)
                    if self.reader.is_alive():
                        self.counters['unfinished_readers']+=1
                        self.ready=False; self.stop_event.set()  # Never create competing readers.
                    if not self.stop_event.is_set():
                        while True:
                            try: discarded=queue.get_nowait()
                            except Empty: break
                            stream=discarded.get('stream')
                            if stream in ('depth','futures','spot','equity_quote','option_chain','option_quote'):
                                self.counters['processing_discarded']+=1
                                self.counters['processing_discarded_'+stream]+=1
                            else: self.counters['processing_discarded_control']+=1
                    self.counters['processing_backlog']=0
                    if not self.reader.is_alive(): self.reader=None
                elif self.sock: self.sock.close()
            self.stop_event.wait(min(30, 2 ** min(failures, 5)) * (1 + .2*random.random()))

    def stop(self):
        self.stop_event.set()
        if self.sock:
            try: self.sock.shutdown(socket.SHUT_RDWR)
            except OSError: pass
        if self.thread:
            self.thread.join(timeout=3)
            if self.thread.is_alive(): self.counters['unfinished_processing']+=1
        self.ready=False
        self.on_status({'state':'DISCONNECTED'})
