"""Passive, one-shot application-WebSocket depth provenance. Never acquires data.

No environment/configuration is loaded. Construction is inert by default. All
encoding, hashing and diagnostic file writes belong to the bounded worker.
"""
from __future__ import annotations

from collections import deque
from dataclasses import dataclass
from datetime import datetime, timezone
import ast
import base64
import hashlib
import importlib.metadata
import inspect
import io
import json
import math
import os
from pathlib import Path
import struct
import threading
import time
import tokenize
import uuid

MIB = 1024 * 1024
RESERVATION = 128 * 1024
NORMALIZER_NAMES = {'safe_float', 'safe_int', 'json_safe', 'extract_dict', 'get_first', 'normalize_depth_response'}
FINGERPRINT_SOURCE_BYTES = 512 * 1024
FINGERPRINT_TEXT_CHARS = 16 * 1024
FINGERPRINT_TOKENS = 4096
STOP_REASONS = frozenset(('MANUAL_STOP', 'WINDOW_COMPLETE', 'CONTENTION', 'DIAGNOSTIC_QUEUE_FULL',
    'RECORD_CAP', 'RECONNECT', 'MESSAGE_SIZE_OR_TYPE', 'MESSAGE_BOUNDARY', 'MESSAGE_BOUNDARY_OR_IDENTITY',
    'MESSAGE_PACKET_CAP', 'BUFFER_ORIGIN_MISSING', 'UNRECONCILED_SIDE', 'SIDE_CAP', 'SDK_VECTOR_BOUNDARY',
    'COLLECTOR_IDENTITY', 'NORMALIZED_VECTOR_BOUNDARY', 'QUEUE_ASSOCIATION', 'HOOK_BUDGET', 'OUTPUT_CAP',
    'DIAGNOSTIC_WORKER_ERROR', 'DIAGNOSTIC_WORKER_START_ERROR', 'HOOK_ERROR', 'FEED_ERROR', 'DECODE_ERROR'))


@dataclass(frozen=True)
class Limits:
    seconds: float = 600
    sides: int = 6000
    records: int = 20000
    output_bytes: int = 128 * MIB
    slots: int = 32
    payload_bytes: int = 4 * MIB
    message_bytes: int = 64 * 1024
    record_bytes: int = RESERVATION
    hook_budget_ns: int = 2_000_000

    def __post_init__(self):
        ceilings = (600, 6000, 20000, 128*MIB, 32, 4*MIB, 64*1024, RESERVATION, 2_000_000)
        for value, ceiling in zip(vars(self).values(), ceilings):
            if isinstance(value, bool) or not isinstance(value, (int, float)) or not 0 < value <= ceiling:
                raise ValueError('Diagnostic limits must be positive and no larger than approved bounds')
        if any(type(getattr(self, k)) is not int for k in vars(self) if k != 'seconds'):
            raise ValueError('Integer diagnostic bounds required')
        if self.records < 2 or self.output_bytes < 4096 or self.record_bytes < 2048 or self.payload_bytes < RESERVATION:
            raise ValueError('Insufficient diagnostic header/footer/reservation capacity')


def normalizer_tree(source):
    tree = ast.parse(source)
    nodes = [n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name in NORMALIZER_NAMES]
    if len(nodes) != len(NORMALIZER_NAMES):
        raise ValueError('Normalizer source contract missing')
    return ast.Module(body=nodes, type_ignores=[])


def normalizer_digest(source):
    return hashlib.sha256(ast.dump(normalizer_tree(source), include_attributes=False).encode()).hexdigest()


def runtime_normalizer_digest(source):
    """Bounded startup extraction; full-module AST reference above stays independent.

    Only unconditional, undecorated top-level definitions are supported. Nested
    definitions with required names and module-level references/rebindings are
    ambiguous for this contract and fail closed. No source text is executed.
    """
    if type(source) is not str or len(source) > FINGERPRINT_SOURCE_BYTES:
        raise ValueError('Normalizer source exceeds fingerprint bound')
    nodes, seen = [], set()
    capture = None
    waiting = False
    depth = chars = token_count = 0
    statement_start, decorated, asynchronous = True, False, False
    declaration = None

    def finish():
        nonlocal capture, waiting
        fragment = tokenize.untokenize(capture)
        parsed = ast.parse(fragment)
        if (len(parsed.body) != 1 or not isinstance(parsed.body[0], ast.FunctionDef)
                or parsed.body[0].name not in seen or parsed.body[0].decorator_list):
            raise ValueError('Unsupported normalizer definition')
        nodes.append(parsed.body[0])
        capture, waiting = None, False

    try:
        for tok in tokenize.generate_tokens(io.StringIO(source).readline):
            kind, text = tok.type, tok.string
            if kind == tokenize.ERRORTOKEN:
                raise ValueError('Unsupported source token')
            if capture is not None and waiting:
                if kind not in (tokenize.COMMENT, tokenize.NL, tokenize.INDENT):
                    finish()  # one-line suite, or invalid missing suite
                elif kind == tokenize.INDENT:
                    waiting = False
            if kind == tokenize.DEDENT:
                depth -= 1
            if capture is not None:
                chars += len(text)
                token_count += 1
                if chars > FINGERPRINT_TEXT_CHARS or token_count > FINGERPRINT_TOKENS:
                    raise ValueError('Normalizer extraction exceeds fingerprint bound')
                capture.append((kind, text))
                if kind == tokenize.DEDENT and depth == 0:
                    finish()
                elif kind == tokenize.NEWLINE and depth == 0:
                    waiting = True
            if declaration is not None:
                decl, level, has_decorator, is_async = declaration
                declaration = None
                if kind != tokenize.NAME:
                    raise ValueError('Unsupported definition header')
                if text in NORMALIZER_NAMES:
                    if decl != 'def' or level or has_decorator or is_async or text in seen:
                        raise ValueError('Ambiguous or unsupported normalizer definition')
                    seen.add(text)
                    capture = [(tokenize.NAME, 'def'), (kind, text)]
                    chars += 3 + len(text)
                    token_count += 2
                if level == 0:
                    decorated = False
                continue
            if kind == tokenize.INDENT:
                depth += 1
                statement_start = True
            elif kind == tokenize.NEWLINE:
                statement_start, asynchronous = True, False
            elif kind not in (tokenize.NL, tokenize.COMMENT, tokenize.DEDENT, tokenize.ENDMARKER):
                if kind == tokenize.NAME and text in ('def', 'class') and (statement_start or asynchronous):
                    declaration = (text, depth, decorated if depth == 0 else False, asynchronous)
                elif kind == tokenize.NAME and text == 'async' and statement_start:
                    asynchronous = True
                elif depth == 0 and statement_start and text == '@':
                    decorated = True
                elif depth == 0 and statement_start:
                    decorated = False
                if depth == 0 and capture is None and kind == tokenize.NAME and text in NORMALIZER_NAMES:
                    raise ValueError('Unsupported module-level normalizer binding/reference')
                statement_start = False
        if capture is not None:
            finish()
        if declaration is not None or seen != NORMALIZER_NAMES or len(nodes) != len(NORMALIZER_NAMES):
            raise ValueError('Normalizer source contract missing')
    except (SyntaxError, tokenize.TokenError, ValueError):
        raise ValueError('Missing, ambiguous, unsupported or oversized normalizer source') from None
    tree = ast.Module(body=nodes, type_ignores=[])
    return hashlib.sha256(ast.dump(tree, include_attributes=False).encode()).hexdigest()


def restore(value):
    if isinstance(value, dict):
        if set(value) == {'f64_bits'}:
            return struct.unpack('<d', bytes.fromhex(value['f64_bits']))[0]
        return {k: restore(v) for k, v in value.items()}
    if isinstance(value, list):
        return [restore(v) for v in value]
    return value


def _json_value(value):
    if isinstance(value, datetime):
        return value.isoformat()
    if type(value) is float and not math.isfinite(value):
        return {'f64_bits': struct.pack('<d', value).hex()}
    if isinstance(value, (tuple, list)):
        return [_json_value(v) for v in value]
    if isinstance(value, dict):
        return {k: _json_value(v) for k, v in value.items()}
    return value


def _number(value):
    # No arbitrary repr/string/object copying; the actual SDK returns d/I/I.
    if value is None or type(value) in (float, bool):
        return value
    if type(value) is int and value.bit_length() <= 64:
        return value
    raise ValueError('Unsupported diagnostic numeric type')


def _vector(rows, normalized=False):
    result = []
    for row in rows:
        if type(row) is not dict:
            if normalized:
                raise ValueError('Unsupported normalized row')
            result.append(None)
            continue
        p, q, o = row.get('price'), row.get('quantity'), row.get('orders')
        native = (type(p) is float and type(q) is int and type(o) is int
                  and q.bit_length() <= 64 and o.bit_length() <= 64)
        if normalized:
            level = row.get('level')
            if native and type(level) is int and level.bit_length() <= 64:
                result.append((level, p, q, o))
            else:
                result.append((_number(level), _number(p), _number(q), _number(o)))
        else:
            result.append((p, q, o) if native else (_number(p), _number(q), _number(o)))
    return tuple(result)


class DepthProvenance:
    def __init__(self, output_dir=None, security_id=None, *, enabled=False, limits=None,
                 forbidden_roots=(), clock=time.monotonic_ns, wall_clock=time.time_ns):
        self.enabled = enabled
        self.output_dir = Path(output_dir) if output_dir is not None else None
        self.security_id = security_id
        self.limits = limits or Limits()
        self.forbidden_roots = tuple(Path(p).resolve() for p in forbidden_roots)
        self.clock, self.wall_clock = clock, wall_clock
        self.active = False
        self.used = False
        self.reason = None
        self.error = None
        self.sides = self.admitted = self.written = self.bytes_written = 0
        self.expected_sides = 0
        self.held = self.high_water = self.message_id = 0
        self.pending = None
        self.owner = None
        self.started = 0
        self.last_activity = 0
        self.queue = deque()
        self.lock = threading.Lock()
        self.thread = None
        self.done = threading.Event()
        self.run_id = uuid.uuid4().hex

    def start(self):
        if not self.enabled:
            return self
        if self.used:
            raise ValueError('Provenance is one-shot; no rearming')
        self.used = True
        if type(self.security_id) is not int or not 0 < self.security_id < 2**31 or self.output_dir is None:
            raise ValueError('Explicit target instrument and new private output directory required')
        target = self.output_dir.resolve()
        if any(target == p or p in target.parents for p in self.forbidden_roots):
            raise ValueError('Diagnostics must stay outside primary data/log roots')
        target.mkdir(mode=0o700, parents=True, exist_ok=False)
        os.chmod(target, 0o700)
        with Path(__file__).with_name('dhan_depth_collector.py').open('rb') as stream:
            source_bytes = stream.read(FINGERPRINT_SOURCE_BYTES + 1)
        if len(source_bytes) > FINGERPRINT_SOURCE_BYTES:
            raise ValueError('Collector source exceeds fingerprint bound')
        source = source_bytes.decode('utf-8')
        from dhanhq import FullDepth
        sdk = Path(inspect.getfile(FullDepth))
        self.header = dict(kind='header', schema=1, run_id=self.run_id, instrument=self.security_id,
                           market='NIFTY', segment=2, visibility='APPLICATION_WEBSOCKET_NOT_EXCHANGE_WIRE',
                           limits=vars(self.limits), started_wall_ns=self.wall_clock(),
                           normalizer_sha256=runtime_normalizer_digest(source),
                           diagnostic_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
                           collector_sha256=hashlib.sha256(source_bytes).hexdigest(), socket_epoch=1,
                           sdk_version=importlib.metadata.version('dhanhq'),
                           fulldepth_sha256=hashlib.sha256(sdk.read_bytes()).hexdigest())
        self.started = self.clock()
        self.active = True
        self.thread = threading.Thread(target=self._worker, name='depth-provenance', daemon=True)
        try:
            self.thread.start()
        except Exception:
            self.error = 'DIAGNOSTIC_WORKER_START_ERROR'
            self.stop(self.error)
            self.thread = None
            self.done.set()
        return self

    def stop(self, reason):
        if not isinstance(reason, str) or reason not in STOP_REASONS:
            reason = 'EXTERNAL_STOP'
        with self.lock:
            previous = self.reason.removeprefix('INFLIGHT_') if self.reason else None
            if self.reason is None or (previous in ('WINDOW_COMPLETE', 'MANUAL_STOP')
                                       and reason not in ('WINDOW_COMPLETE', 'MANUAL_STOP')):
                self.reason = reason
            self.active = False
            if self.pending is not None:
                self.pending = None
                self.held -= 1
                self.reason = 'INFLIGHT_' + self.reason if not self.reason.startswith('INFLIGHT_') else self.reason

    def close(self, timeout=5):
        self.stop('MANUAL_STOP')
        if self.thread:
            self.thread.join(timeout)
        return self.done.is_set()

    def _live(self):
        # Enforce time at producer boundaries too, even if diagnostic I/O stalls.
        now = self.clock()
        self.last_activity = now
        if self.active and now-self.started >= self.limits.seconds*1e9:
            self.stop('WINDOW_COMPLETE')
        return self.active

    def _reserve(self):
        if not self.active:
            return False
        if not self.lock.acquire(blocking=False):
            self.active = False
            self.reason = self.reason or 'CONTENTION'
            return False
        try:
            if not self.active:
                return False
            if self.held >= self.limits.slots or (self.held+1)*RESERVATION > self.limits.payload_bytes:
                self.active = False
                self.reason = 'DIAGNOSTIC_QUEUE_FULL'
                return False
            if self.admitted+2 >= self.limits.records:  # header and footer count too
                self.active = False
                self.reason = 'RECORD_CAP'
                return False
            self.held += 1
            self.high_water = max(self.high_water, self.held)
            return True
        finally:
            self.lock.release()

    def _offer(self, record):
        # Reservation includes records being encoded/written, not just the deque.
        self._live()
        with self.lock:
            if not self.active:
                self.held -= 1
                return False
            self.queue.append(record)
            self.admitted += 1
            return True

    def received(self, data, owner):
        if not self._live():
            return None
        if self.owner is not None and self.owner is not owner:
            self.stop('RECONNECT')
            return None
        self.owner = owner  # opaque token, never an SDK/DhanContext object
        received_mono, received_wall = self.clock(), self.wall_clock()
        if type(data) not in (bytes, bytearray) or not 12 <= len(data) <= self.limits.message_bytes:
            self.stop('MESSAGE_SIZE_OR_TYPE')
            return None
        offset, packets = 0, 0
        while offset < len(data):
            if len(data)-offset < 12:
                self.stop('MESSAGE_BOUNDARY')
                return None
            size, code, segment, sid, rows = struct.unpack_from('<hBBiI', data, offset)
            if (code not in (41, 51) or segment != 2 or sid != self.security_id
                    or not 1 <= rows <= 200 or size != 12+16*rows or offset+size > len(data)):
                self.stop('MESSAGE_BOUNDARY_OR_IDENTITY')
                return None
            offset += size
            packets += 1
            if packets > 32:
                self.stop('MESSAGE_PACKET_CAP')
                return None
        if not self._reserve():
            return None
        self.message_id += 1
        self.expected_sides += packets
        context = (self.message_id, len(data), received_mono, received_wall)
        self._offer(dict(kind='message', message_id=self.message_id, received_monotonic_ns=received_mono,
                         received_wall_ns=received_wall, payload=bytes(data)))
        return context

    def decode_start(self, context, suffix_length):
        if self._live() and context is None:
            self.stop('BUFFER_ORIGIN_MISSING')
        return self.clock() if self.active else None

    def decoded(self, context, suffix_length, update, remaining_length, began):
        if not self._live():
            return None
        ended = self.clock()
        if self.pending is not None or context is None or began is None:
            self.stop('UNRECONCILED_SIDE')
            return None
        if self.sides >= self.limits.sides:
            self.stop('SIDE_CAP')
            return None
        depth = update.get('depth')
        if not isinstance(depth, list) or len(depth) > 200:
            self.stop('SDK_VECTOR_BOUNDARY')
            return None
        if not self._reserve():
            return None
        try:
            vector = _vector(depth)
            sid, segment = update.get('security_id'), update.get('exchange_segment')
            if (sid is not None and (type(sid) is not int or sid.bit_length() > 64)
                    or segment is not None and (type(segment) is not int or segment.bit_length() > 64)):
                raise ValueError('Unsupported SDK identity type')
            side = update.get('type')
            if side not in ('Bid', 'Ask'):
                raise ValueError('Unsupported SDK side')
            self.sides += 1
            record = dict(kind='side', side_id=self.sides, message_id=context[0], offset=context[1]-suffix_length,
                          consumed_bytes=suffix_length-remaining_length, decode_start_ns=began, decode_end_ns=ended,
                          sdk_side=side, sdk_security_id=sid, sdk_segment=segment, sdk_vector=vector)
            self._live()
            with self.lock:
                if not self.active:
                    self.held -= 1
                    return None
                self.pending = record
            return self.sides
        except Exception:
            with self.lock:
                self.held -= 1
            raise

    def normalizing(self, token, received_at, market, configured_id):
        if not self._live() or self.pending is None or token != self.pending['side_id']:
            return
        if market != 'NIFTY' or configured_id != self.security_id or type(received_at) is not datetime or received_at.tzinfo is None:
            self.stop('COLLECTOR_IDENTITY')
            return
        self.pending.update(received_at=received_at, configured_id=configured_id, market=market,
                            normalize_start_ns=self.clock())

    def normalized(self, token, rows):
        if not self._live() or self.pending is None or token != self.pending['side_id']:
            return
        ended = self.clock()
        if len(rows) > 200:
            self.stop('NORMALIZED_VECTOR_BOUNDARY')
            return
        if rows:
            first = rows[0]
            common = ('market', 'snapshot_id', 'received_at', 'security_id', 'side')
            header = tuple(first[k] for k in common)
            if (header[0] != 'NIFTY' or type(header[1]) is not int or header[1].bit_length() > 64 or type(header[2]) is not datetime
                    or header[3] is not None and (type(header[3]) is not int or header[3].bit_length() > 64)
                    or header[4] not in ('Bid', 'Ask')):
                raise ValueError('Invalid normalized identity')
            if any(row['market'] != header[0] or row['snapshot_id'] != header[1]
                   or row['received_at'] != header[2] or row['security_id'] != header[3]
                   or row['side'] != header[4] for row in rows):
                raise ValueError('Mixed normalized packet')
            vector = _vector(rows, normalized=True)
        else:
            header, vector = None, ()
        self.pending.update(normalize_end_ns=ended, normalized_header=header, normalized_vector=vector,
                            _rows_id=id(rows))
        if not rows:
            self.queue_outcome('depth_nifty', rows, 'NOT_SUBMITTED')

    def queue_start(self, name, rows):
        if self._live() and name == 'depth_nifty' and self.pending is not None and self.pending.get('_rows_id') == id(rows):
            self.pending['queue_start_ns'] = self.clock()

    def queue_outcome(self, name, rows, outcome):
        if not self._live() or name != 'depth_nifty' or self.pending is None:
            return
        if outcome not in ('ACCEPTED', 'FULL', 'ERROR', 'NOT_SUBMITTED') or self.pending.get('_rows_id') != id(rows):
            self.stop('QUEUE_ASSOCIATION')
            return
        with self.lock:
            record, self.pending = self.pending, None
        record.pop('_rows_id', None)
        record.update(queue_outcome=outcome, queue_end_ns=self.clock())
        self._offer(record)
        if (record['sdk_security_id'] != self.security_id or record['sdk_segment'] != 2
                or record.get('normalized_header') and record['normalized_header'][3] != self.security_id):
            self.stop('COLLECTOR_IDENTITY')
        elif self.sides >= self.limits.sides:
            self.stop('SIDE_CAP')

    def hook_over_budget(self):
        self.stop('HOOK_BUDGET')

    def _write(self, stream, record, *, terminal=False):
        if record['kind'] == 'message':
            record = dict(record, payload_b64=base64.b64encode(record['payload']).decode('ascii'),
                          payload_sha256=hashlib.sha256(record['payload']).hexdigest())
            del record['payload']
        elif record['kind'] == 'side':
            record = dict(record)
            record['received_at'] = record['received_at'].isoformat()
            if record.get('normalized_header'):
                h = list(record['normalized_header'])
                h[2] = h[2].isoformat()
                record['normalized_header'] = h
        try:
            # The JSON encoder already checks finite doubles. Avoid scanning
            # both full vectors in Python while holding the writer thread's GIL.
            encoded = (json.dumps(record, allow_nan=False, separators=(',', ':'))+'\n').encode()
        except ValueError:
            # Rare nonfinite values retain their exact bits, including NaNs.
            encoded = (json.dumps(_json_value(record), allow_nan=False, separators=(',', ':'))+'\n').encode()
        reserve = 0 if terminal else 2048
        if len(encoded) > self.limits.record_bytes or self.bytes_written+len(encoded)+reserve > self.limits.output_bytes:
            self.stop('OUTPUT_CAP')
            return False
        stream.write(encoded)
        self.bytes_written += len(encoded)
        self.written += 1
        return True

    def _worker(self):
        try:
            file = self.output_dir/'capture.jsonl'
            fd = os.open(file, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            with os.fdopen(fd, 'wb') as stream:
                if not self._write(stream, self.header):
                    return
                while True:
                    if self.active and self.clock()-self.started >= self.limits.seconds*1e9:
                        self.stop('WINDOW_COMPLETE')
                    # Give a producer burst a short quiet grace before taking
                    # the GIL for encoding. Busy streams may fill the hard queue
                    # and disarm capture; primary processing never waits for us.
                    if self.active and self.clock()-self.last_activity < 2_000_000:
                        time.sleep(.001)
                        continue
                    with self.lock:
                        record = self.queue.popleft() if self.queue else None
                    if record is not None:
                        try:
                            self._write(stream, record)
                        finally:
                            with self.lock:
                                self.held -= 1
                    elif not self.active:
                        break
                    else:
                        time.sleep(.001)
                self._write(stream, dict(kind='footer', reason=self.reason, sides=self.sides,
                                         admitted=self.admitted, written_before_footer=self.written,
                                         high_water=self.high_water, reserved_peak_bytes=self.high_water*RESERVATION,
                                         complete=(self.reason == 'WINDOW_COMPLETE' and self.held == 0
                                                   and self.sides == self.expected_sides
                                                   and self.written == self.admitted+1),
                                         ended_wall_ns=self.wall_clock()), terminal=True)
                stream.flush()
        except Exception:
            # Never serialize arbitrary exceptions/paths/SDK context or raise into acquisition.
            self.error = 'DIAGNOSTIC_WORKER_ERROR'
            self.stop(self.error)
        finally:
            with self.lock:
                self.held -= len(self.queue)
                self.queue.clear()
            self.done.set()
