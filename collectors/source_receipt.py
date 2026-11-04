"""Bounded collector-observed source receipts; never market payload archives.

Startup pins public code; checkpoints/part commits persist on existing operations
or Parquet writer threads. Source callbacks only account metadata. Mapping is
not market-data qualification: row integrity, causal state and the existing
research policy remain independent requirements.
"""
from collections import Counter
from copy import deepcopy
from dataclasses import dataclass
from datetime import datetime, timezone, timedelta
import hashlib
import json
from pathlib import Path
import threading
import time
import uuid

if __package__:
    from .session_operations import write_durable_json
    from .instrument_provenance import review_provenance
else:
    from session_operations import write_durable_json
    from instrument_provenance import review_provenance

VERSION = 'NIFTYFlow-SourceReceipt-V1'
STREAMS = ('depth', 'futures', 'spot')
DIRECTORIES = {'depth': 'depth_200', 'futures': 'futures_full', 'spot': 'spot'}
SELECTION = {'depth': 'decoded depth observations', 'futures': 'Full Data', 'spot': 'Ticker Data'}
MAX_RECORDS = 512
MAX_BYTES = 2 * 1024 * 1024
MAX_PENDING = 16384
DAILY_POLICY = 'PHASE2_DAILY_0915_1030_V1'


def daily_plan(now, expected, collector_path, sdk_path, session):
    """Approved collector-owned plan, after daily resolution; no acquisition."""
    if now.tzinfo is None: raise ValueError('RECEIPT_TIME_UNKNOWN')
    now = now.astimezone(timezone(timedelta(hours=5, minutes=30)))
    start = now.replace(hour=9, minute=15, second=0, microsecond=0)
    end = start+timedelta(minutes=75)
    if (session.get('status') != 'TRADING' or session.get('date') != now.date().isoformat()
            or session['open'] > start or session['close'] < end):
        raise ValueError('UNSUPPORTED_RECEIPT_SESSION')
    if now >= end: raise ValueError('RECEIPT_WINDOW_ELAPSED')
    if (set(expected) != set(STREAMS) or any(
            not isinstance(expected[s][0], str) or not expected[s][0].isascii()
            or not expected[s][0].isdigit() or int(expected[s][0]) <= 0
            or expected[s][1] != (0 if s == 'spot' else 2) for s in STREAMS)
            or expected['depth'] != expected['futures']):
        raise ValueError('RECEIPT_IDENTITY_UNKNOWN')
    return dict(start=start.isoformat(), end=end.isoformat(), expected=deepcopy(expected),
                references=dict(collector_sha256=hashlib.sha256(Path(collector_path).read_bytes()).hexdigest(),
                    sdk_manifest_sha256=hashlib.sha256(Path(sdk_path).read_bytes()).hexdigest(),
                    instrument_mapping_sha256=hashlib.sha256(json.dumps(expected, sort_keys=True).encode()).hexdigest()))


def timestamp_ns(value):
    if isinstance(value, str): value = datetime.fromisoformat(value)
    if value.tzinfo is None: raise ValueError('Receipt requires original aware receive time')
    delta = value.astimezone(timezone.utc) - datetime(1970, 1, 1, tzinfo=timezone.utc)
    return ((delta.days * 86400 + delta.seconds) * 10**9 + delta.microseconds * 1000
            + getattr(value, 'nanosecond', 0))


@dataclass(slots=True)
class Ticket:
    run_id: str
    stream: str
    ordinal: int
    generation: int
    received_ns: int
    security_id: str | None
    segment: int | None
    identity_valid: bool
    rows: int
    side_id: int | None
    boundary: int
    admitted: bool = False
    written: int = 0


@dataclass(slots=True)
class TrackedBatch:
    value: object
    ticket: Ticket


class SourceReceipt:
    def __init__(self, root, plan, *, run_id=None):
        """An explicitly reviewed plan; creation does not activate acquisition."""
        self.root = Path(root).resolve()
        self.start = timestamp_ns(plan['start'])
        self.end = timestamp_ns(plan['end'])
        if not 0 < self.end-self.start <= 4500*10**9:
            raise ValueError('Receipt covers at most the approved 75 minutes')
        self.day = datetime.fromisoformat(plan['start']).date().isoformat()
        if datetime.fromisoformat(plan['end']).date().isoformat() != self.day:
            raise ValueError('Receipt cannot cross sessions')
        self.expected = {}
        for stream in STREAMS:
            sid, segment = plan['expected'][stream]
            if not str(sid).isdigit() or int(segment) != (0 if stream == 'spot' else 2):
                raise ValueError('Invalid reviewed receipt identity')
            self.expected[stream] = [str(sid), int(segment)]
        refs = plan['references']
        if set(refs) != {'collector_sha256', 'sdk_manifest_sha256', 'instrument_mapping_sha256'}:
            raise ValueError('Pinned collector, SDK and reviewed mapping references required')
        if any(len(v) != 64 or any(c not in '0123456789abcdef' for c in v) for v in refs.values()):
            raise ValueError('Receipt references must be SHA-256 values')
        self.run_id = run_id or uuid.uuid4().hex
        if not self.run_id.isalnum() or len(self.run_id) > 64: raise ValueError('Invalid run ID')
        self.path = self.root/'_source_receipts'/self.day/(self.run_id+'.json')
        if self.path.exists(): raise FileExistsError('Never replace an existing receipt run')
        self.lock = threading.RLock()
        self.persistence_lock = threading.Lock()
        self.last_checkpoint = None
        self.durable_state = None
        self.sealed_downstream = None
        self.local = threading.local()
        self.records = []
        self.encoded_bytes = 0
        self.failed = None
        self.sealed = False
        self.active = {}
        self.generations = dict.fromkeys(STREAMS, 0)
        self.barriers = dict.fromkeys(STREAMS, 0)
        self.ordinals = dict.fromkeys(STREAMS, 0)
        self.crossed_end = dict.fromkeys(STREAMS, False)
        self.done = {s: set() for s in STREAMS}
        self.watermarks = dict.fromkeys(STREAMS, 0)
        self.last_time = {}
        self.last_side_id = None
        self.counts = {s: Counter(observed=0, accepted=0, accepted_rows=0, rejected=0,
                                  persisted_rows=0, persisted_inputs=0) for s in STREAMS}
        self._append('START', start_ns=self.start, end_ns=self.end,
                     expected=self.expected, references=dict(refs), selection=SELECTION, implementation_sha256=hashlib.sha256(
                         Path(__file__).read_bytes()+Path(__file__).with_name('session_operations.py').read_bytes()
                         +Path(__file__).with_name('instrument_provenance.py').read_bytes()).hexdigest(),
                     instrument_provenance=deepcopy(plan.get('instrument_provenance',
                         dict(status='UNKNOWN', reason='LEGACY_PLAN_NO_MASTER_PROVENANCE'))))

    def _fail(self, reason):
        # Sticky: never recover a receipt by adopting a new baseline.
        self.failed = self.failed or reason
        self.active.clear()

    def fail(self, reason):
        with self.lock: self._fail(reason)

    def _done(self, stream, ordinal):
        self.done[stream].add(ordinal)
        while self.watermarks[stream]+1 in self.done[stream]:
            self.watermarks[stream] += 1
            self.done[stream].remove(self.watermarks[stream])
        if len(self.active)+sum(len(v) for v in self.done.values()) > MAX_PENDING:
            self._fail('PENDING_LIMIT')

    def _append(self, kind, **fields):
        if self.failed: return
        record = dict(type=kind, sequence=len(self.records)+1, **fields)
        size = len(json.dumps(record, sort_keys=True).encode()) + 2
        # Reserve one record/8KiB for final accounting and INCOMPLETE.
        if len(self.records) >= MAX_RECORDS-1 or self.encoded_bytes+size > MAX_BYTES-8192:
            self._fail('RECEIPT_LIMIT'); return
        self.records.append(record); self.encoded_bytes += size
        if kind == 'BOUNDARY': self.barriers[fields['stream']] = record['sequence']

    def boundary(self, streams, reason, at, *, generation=False):
        with self.lock:
            if self.failed or self.sealed: return
            t = timestamp_ns(at)
            for stream in streams:
                if generation: self.generations[stream] += 1
                if t < self.end:
                    self._append('BOUNDARY', stream=stream, generation=self.generations[stream],
                                 first_ordinal=self.ordinals[stream]+1, received_ns=t,
                                 monotonic_ns=time.monotonic_ns(), reason=reason,
                                 unobserved_loss='UNKNOWN' if reason == 'source_error' else None,
                                 generation_start=generation, loss_scope='source_boundary')

    def track(self, stream, value, at, security_id, segment, *, rejection_reason='normalization_rejected'):
        """Metadata only. Value is retained only in thread-local until queue.put."""
        with self.lock:
            if self.failed: return
            t = timestamp_ns(at)
            if t < self.last_time.get(stream, t): self._fail('SOURCE_TIME_REVERSAL'); return
            self.last_time[stream] = t
            if t >= self.end:
                self.crossed_end[stream] = True; return
            if t < self.start: return
            if self.sealed: self._fail('INPUT_AFTER_SEAL'); return
            if not self.generations[stream]: self._fail('MISSING_GENERATION'); return
            if getattr(self.local, 'pending', None) is not None:
                self._fail('UNRESOLVED_ADMISSION'); return
            if len(self.active)+sum(len(v) for v in self.done.values()) >= MAX_PENDING:
                self._fail('PENDING_LIMIT'); return
            if self.ordinals[stream] >= 200000:
                self._fail('INPUT_LIMIT'); return
            self.ordinals[stream] += 1
            rows = len(value) if isinstance(value, list) else int(isinstance(value, dict))
            sid = str(security_id) if security_id is not None else None
            seg = int(segment) if str(segment).isdigit() else None
            valid = [sid, seg] == self.expected[stream]
            side_id = value[0].get('snapshot_id') if stream == 'depth' and rows else None
            if stream == 'depth' and rows:
                if not isinstance(side_id, int) or (self.last_side_id is not None and side_id <= self.last_side_id):
                    self._fail('SIDE_ID_REUSE_OR_UNKNOWN'); return
                self.last_side_id = side_id
            token = Ticket(self.run_id, stream, self.ordinals[stream], self.generations[stream], t,
                           sid, seg, valid, rows, side_id, self.barriers[stream])
            self.counts[stream]['observed'] += 1
            self.active[stream, token.ordinal] = token
            if not valid:
                self._append('BOUNDARY', stream=stream, generation=token.generation,
                             first_ordinal=token.ordinal, received_ns=t, reason='identity_mismatch',
                             expected=self.expected[stream], observed=[sid, seg], loss_scope='identity')
                token.boundary = self.barriers[stream]
            if not rows:
                self.reject(token, rejection_reason)
            else:
                self.local.pending = (value, token)

    def wrap(self, value, queue_name):
        with self.lock:
            pending = getattr(self.local, 'pending', None)
            self.local.pending = None
            if self.failed or pending is None: return value
            original, token = pending
            if original is not value or queue_name != ('depth_nifty' if token.stream == 'depth' else token.stream):
                self._fail('ADMISSION_ASSOCIATION'); return value
            return TrackedBatch(value, token)

    def admitted(self, item):
        if not isinstance(item, TrackedBatch): return
        with self.lock:
            if self.failed: return
            if item.ticket.run_id != self.run_id: self._fail('FOREIGN_RUN'); return
            if not item.ticket.admitted:
                item.ticket.admitted = True
                self.counts[item.ticket.stream]['accepted'] += 1
                self.counts[item.ticket.stream]['accepted_rows'] += item.ticket.rows

    def reject(self, token, reason):
        with self.lock:
            if isinstance(token, TrackedBatch): token = token.ticket
            if not isinstance(token, Ticket) or self.failed: return
            if token.run_id != self.run_id or token.admitted:
                self._fail('REJECTION_ASSOCIATION'); return
            self.active.pop((token.stream, token.ordinal), None)
            self.counts[token.stream]['rejected'] += 1
            self._done(token.stream, token.ordinal)
            self._append('BOUNDARY', stream=token.stream, generation=token.generation,
                         first_ordinal=token.ordinal, received_ns=token.received_ns,
                         reason=reason, loss_scope='acquisition', rejected_ordinal=token.ordinal,
                         rejected_rows=token.rows)

    def unwrap(self, item):
        if isinstance(item, TrackedBatch):
            # Dequeue is itself proof of successful admission, even if the
            # producer has not resumed after queue.put yet.
            self.admitted(item)
            return item.value, item.ticket
        return item, None

    @staticmethod
    def append_span(spans, row_index, token, input_offset):
        if token is None: return
        if spans and spans[-1][2] is token and spans[-1][1] == row_index:
            spans[-1][1] += 1
        else: spans.append([row_index, row_index+1, token, input_offset])

    def part_commit(self, path, rows, spans, offset):
        """After primary file+directory durability; hashing/persistence off callback."""
        try:
            with self.lock:
                if self.failed or self.sealed: return
            relative = Path(path).resolve().relative_to(self.root).as_posix()
            digest = hashlib.sha256(Path(path).read_bytes()).hexdigest()
            mapped = []
            updates = []
            for a, z, token, input_offset in spans:
                lo, hi = max(a, offset), min(z, offset+len(rows))
                if hi <= lo: continue
                begin = input_offset+lo-a
                if token.run_id != self.run_id: raise ValueError('FOREIGN_RUN')
                # Validate every mapped row against immutable source metadata;
                # never infer ties or normalize an identity from configuration.
                for row in rows[lo-offset:hi-offset]:
                    if (timestamp_ns(row['received_at']) != token.received_ns or
                            str(row['security_id']) != token.security_id or
                            (token.stream == 'depth' and row['snapshot_id'] != token.side_id) or
                            (token.stream != 'depth' and int(row['exchange_segment']) != token.segment)):
                        raise ValueError('ROW_METADATA_MISMATCH')
                item = dict(start=lo-offset, stop=hi-offset, stream=token.stream,
                            generation=token.generation, first=token.ordinal, last=token.ordinal,
                            boundary=token.boundary,
                            input_offset=begin, rows_per_input=token.rows,
                            security_id=token.security_id, segment=token.segment,
                            identity_valid=token.identity_valid, side_id=token.side_id)
                # Compact adjacent same-identity/generation runs. The affine
                # row/ordinal mapping preserves timestamp ties and file splits.
                if mapped and self._mergeable(mapped[-1], item):
                    mapped[-1]['stop'] = item['stop']; mapped[-1]['last'] = item['last']
                else: mapped.append(item)
                updates.append((token, hi-lo))
            if not mapped: return
            if len(mapped) > 512: raise ValueError('PART_MAPPING_LIMIT')
            with self.lock:
                if self.failed: return
                for token, count in updates:
                    if not token.admitted or token.written+count > token.rows:
                        raise ValueError('PART_ADMISSION_MISMATCH')
                    token.written += count
                    self.counts[token.stream]['persisted_rows'] += count
                    if token.written == token.rows:
                        self.active.pop((token.stream, token.ordinal), None)
                        self.counts[token.stream]['persisted_inputs'] += 1
                        self._done(token.stream, token.ordinal)
                self._append('PART_COMMIT', path=relative, sha256=digest, rows=len(rows), spans=mapped,
                             first_received_ns=timestamp_ns(rows[0]['received_at']),
                             last_received_ns=timestamp_ns(rows[-1]['received_at']),
                             accounted_through=dict(self.watermarks))
            self.checkpoint()
        except Exception:
            self.fail('PART_COMMIT_FAILED')

    @staticmethod
    def _mergeable(a, b):
        keys = ('stream', 'generation', 'boundary', 'rows_per_input', 'security_id', 'segment', 'identity_valid')
        total = a['input_offset']+a['stop']-a['start']
        return (all(a[k] == b[k] for k in keys) and a['stop'] == b['start'] and
                total % a['rows_per_input'] == 0 and b['input_offset'] == 0 and
                b['first'] == a['last']+1 and
                (a['side_id'] is None and b['side_id'] is None or
                 a['side_id'] is not None and b['side_id'] == a['side_id']+b['first']-a['first']))

    def checkpoint(self, *, producers_stopped=False, at=None, downstream=None):
        """Existing monitor/writer only. Failed receipts never stop primary writes."""
        try:
            with self.persistence_lock:
                with self.lock:
                    if producers_stopped:
                        if timestamp_ns(at or datetime.now(timezone.utc)) < self.end:
                            self._fail('EARLY_SOURCE_STOP')
                        elif self.active: self._fail('UNCOMMITTED_TAIL')
                        else: self.crossed_end = dict.fromkeys(STREAMS, True)
                    if not self.failed and not self.active and all(self.crossed_end.values()):
                        if self.watermarks != self.ordinals: self._fail('UNACCOUNTED_INPUT_TAIL')
                    if not self.failed and not self.active and all(self.crossed_end.values()):
                        self.sealed = True
                        if self.sealed_downstream is None:
                            self.sealed_downstream = dict(downstream or {})
                    records = deepcopy(self.records)
                    counts = {s: dict(c) for s, c in self.counts.items()}
                    end_type = 'INCOMPLETE' if self.failed else 'SEAL' if self.sealed else None
                    if end_type:
                        records.append(dict(type=end_type, sequence=len(records)+1,
                                            reason=self.failed, counts=counts,
                                            observed_through=dict(self.ordinals),
                                            accounted_through=dict(self.ordinals) if self.sealed and not self.failed else None,
                                            unknown_tail=self.failed is not None,
                                            uncommitted={s: dict(inputs=c['accepted']-c['persisted_inputs'],
                                                rows=c['accepted_rows']-c['persisted_rows'],
                                                unresolved_admissions=c['observed']-c['accepted']-c['rejected'])
                                                for s,c in counts.items()}))
                    doc = dict(version=VERSION, run_id=self.run_id, session_date=self.day,
                               records=records, state=end_type or 'OPEN', source_qualified=False)
                    doc['downstream_ipc_cumulative'] = {k: (self.sealed_downstream if self.sealed_downstream is not None else downstream or {}).get(k) for k in
                        ('publisher_drops', 'subscriber_drops', 'subscriber_drops_terminal')}
                # Filesystem I/O never holds the lock needed by market callbacks.
                encoded = json.dumps(doc, sort_keys=True).encode()
                if len(encoded) > MAX_BYTES:
                    self.fail('BYTE_LIMIT'); return
                digest = hashlib.sha256(encoded).digest()
                if digest == self.last_checkpoint: return
                write_durable_json(self.path, doc)
                self.last_checkpoint = digest
                with self.lock: self.durable_state = doc['state']
        except Exception:
            self.fail('RECEIPT_PERSISTENCE_FAILED')

    def status(self):
        """Operational state only; a seal is reported only after durable save."""
        with self.lock:
            return dict(state='UNKNOWN' if self.failed else self.durable_state or 'UNKNOWN',
                        reason=self.failed, run_id=self.run_id, date=self.day, path=str(self.path))


def review_receipt(path, root):
    """Reconcile a sealed receipt against ALL parts intersecting its window.

    MAPPED means locally reconciled source evidence, never source qualification.
    No replay is started and no primary file is written, repaired or sorted.
    Incomplete evidence returns UNKNOWN; it never supplies a replay assertion.
    """
    try:
        import numpy as np
        import pyarrow as pa
        import pyarrow.parquet as pq
        path, root = Path(path), Path(root).resolve()
        if not 0 < path.stat().st_size <= MAX_BYTES: raise ValueError('RECEIPT_SIZE')
        doc = json.loads(path.read_text(encoding='utf-8'))
        records = doc['records']
        if (doc['version'] != VERSION or doc['state'] != 'SEAL' or doc['source_qualified'] is not False
                or not 2 <= len(records) <= MAX_RECORDS or records[0]['type'] != 'START'
                or records[-1]['type'] != 'SEAL' or records[-1]['unknown_tail']):
            raise ValueError('UNSEALED_OR_INCOMPLETE')
        if [r['sequence'] for r in records] != list(range(1, len(records)+1)):
            raise ValueError('RECEIPT_SEQUENCE')
        header, seal = records[0], records[-1]
        if header['selection'] != SELECTION: raise ValueError('SOURCE_SELECTION')
        if (set(header['expected']) != set(STREAMS) or
                any(not str(header['expected'][s][0]).isdigit() or
                    header['expected'][s][1] != (0 if s == 'spot' else 2) for s in STREAMS) or
                set(header['references']) != {'collector_sha256','sdk_manifest_sha256','instrument_mapping_sha256'} or
                any(len(v) != 64 or any(c not in '0123456789abcdef' for c in v) for v in header['references'].values())):
            raise ValueError('START_REFERENCES_OR_IDENTITY')
        if len(header['implementation_sha256']) != 64 or any(c not in '0123456789abcdef' for c in header['implementation_sha256']):
            raise ValueError('IMPLEMENTATION_REFERENCE')
        if hashlib.sha256(json.dumps(header['expected'],sort_keys=True).encode()).hexdigest() != header['references']['instrument_mapping_sha256']:
            raise ValueError('REVIEWED_MAPPING_REFERENCE')
        if not 0 < header['end_ns']-header['start_ns'] <= 4500*10**9:
            raise ValueError('WINDOW')
        limits = seal['accounted_through']
        if limits != seal['observed_through']: raise ValueError('SEAL_WATERMARK')
        if set(limits) != set(STREAMS) or any(type(v) is not int or not 0 <= v <= 200000 for v in limits.values()):
            raise ValueError('INPUT_LIMIT')
        boundaries = {s: [] for s in STREAMS}
        rejected = {s: set() for s in STREAMS}
        rejection_sequences = {s: {} for s in STREAMS}
        generations = dict.fromkeys(STREAMS, 0)
        commits = {}
        for r in records[1:-1]:
            if r['type'] == 'BOUNDARY':
                s = r['stream']
                if s not in STREAMS or not 1 <= r['first_ordinal'] <= limits[s]+1:
                    raise ValueError('BOUNDARY_POSITION')
                if r.get('generation_start'):
                    generations[s] += 1
                if r['generation'] != generations[s] or generations[s] == 0:
                    raise ValueError('GENERATION_SEQUENCE')
                if boundaries[s] and r['first_ordinal'] < boundaries[s][-1]['first_ordinal']:
                    raise ValueError('BOUNDARY_ORDER')
                boundaries[s].append(r)
                if 'rejected_ordinal' in r:
                    n = r['rejected_ordinal']
                    if n != r['first_ordinal'] or n in rejected[s]: raise ValueError('REJECTION_ID')
                    rejected[s].add(n)
                    rejection_sequences[s][n] = r['sequence']
            elif r['type'] == 'PART_COMMIT':
                p = Path(r['path'])
                if p.is_absolute() or '..' in p.parts or p.suffix != '.parquet' or r['path'] in commits:
                    raise ValueError('PART_PATH')
                commits[r['path']] = r
            else: raise ValueError('RECORD_TYPE')
        inputs = {s: {} for s in STREAMS}
        seen_parts = set()
        rows_by_stream = Counter()
        side_ids = {}
        for s in STREAMS:
            files = list((root/DIRECTORIES[s]/doc['session_date'].replace('-', '/')).glob('*.parquet'))
            if len(files) > 512: raise ValueError('PART_LIMIT')
            for p in files:
                if p.is_symlink() or p.resolve() != p: raise ValueError('NONCANONICAL_PART')
                with pq.ParquetFile(p) as pf:
                    # Footer pruning does not hide extra primary rows in the
                    # declared window, including parts created after a seal.
                    column = pf.schema_arrow.get_field_index('received_at')
                    if column < 0: raise ValueError('PART_TIME_UNKNOWN')
                    stats = [pf.metadata.row_group(i).column(column).statistics for i in range(pf.metadata.num_row_groups)]
                    if not stats or any(x is None or not x.has_min_max or x.null_count for x in stats):
                        raise ValueError('PART_TIME_UNKNOWN')
                    overlaps = any(timestamp_ns(x.min) < header['end_ns'] and timestamp_ns(x.max) >= header['start_ns'] for x in stats)
                    relative = p.relative_to(root).as_posix()
                    if not overlaps and relative not in commits: continue
                    r = commits.get(relative)
                    if r is None: raise ValueError('UNMAPPED_PART')
                    if r['rows'] != pf.metadata.num_rows or hashlib.sha256(p.read_bytes()).hexdigest() != r['sha256']:
                        raise ValueError('PART_HASH_OR_ROWS')
                    cols = ['received_at', 'security_id'] + (['snapshot_id'] if s == 'depth' else ['exchange_segment'])
                    table = pf.read(columns=cols)
                times = table['received_at'].cast(pa.int64()).to_numpy()
                if int(times[0]) != r['first_received_ns'] or int(times[-1]) != r['last_received_ns']:
                    raise ValueError('PART_RECEIVE_BOUNDS')
                ids = np.asarray([str(x) for x in table['security_id'].to_pylist()])
                covered = np.zeros(len(times), dtype=bool)
                for span in r['spans']:
                    a, z, first, last, width, off = (span[k] for k in ('start', 'stop', 'first', 'last', 'rows_per_input', 'input_offset'))
                    if (span['stream'] != s or not 0 <= a < z <= len(times) or covered[a:z].any()
                            or not 1 <= first <= last <= limits[s] or not 1 <= width <= (200 if s == 'depth' else 1)
                            or not 0 <= off < width or last != first+(off+z-a-1)//width):
                        raise ValueError('SPAN_ACCOUNTING')
                    expected = header['expected'][s]
                    if span['identity_valid'] != ([span['security_id'], span['segment']] == expected):
                        raise ValueError('IDENTITY_ASSERTION')
                    if not (ids[a:z] == span['security_id']).all(): raise ValueError('PART_IDENTITY')
                    if s != 'depth' and not (table['exchange_segment'].slice(a,z-a).to_numpy() == span['segment']).all():
                        raise ValueError('PART_SEGMENT')
                    covered[a:z] = True; rows_by_stream[s] += z-a
                    for ordinal in range(first, last+1):
                        barriers = [b for b in boundaries[s] if b['first_ordinal'] <= ordinal]
                        if not barriers or (barriers[-1]['sequence'] != span['boundary'] or barriers[-1]['generation'] != span['generation']):
                            raise ValueError('UNBOUND_GENERATION_OR_BARRIER')
                        lo = off if ordinal == first else 0
                        hi = min(width, off+z-a-(ordinal-first)*width)
                        item = inputs[s].setdefault(ordinal, {'width':width,'ranges':[],'generation':span['generation'], 'boundary':span['boundary']})
                        if item['width'] != width or item['generation'] != span['generation'] or item['boundary'] != span['boundary']:
                            raise ValueError('INPUT_MAPPING')
                        item['ranges'].append((lo,hi))
                        item['last_commit_sequence'] = max(item.get('last_commit_sequence',0),r['sequence'])
                    if s == 'depth':
                        ordinals = first+(off+np.arange(z-a))//width
                        expected_ids = span['side_id']+ordinals-first
                        actual = table['snapshot_id'].slice(a,z-a).to_numpy()
                        if not (actual == expected_ids).all(): raise ValueError('SIDE_ID_MAPPING')
                        for ordinal in range(first,last+1):
                            side_id = span['side_id']+ordinal-first
                            if side_id in side_ids and side_ids[side_id] != ordinal: raise ValueError('SIDE_ID_REUSE')
                            side_ids[side_id] = ordinal
                if not np.array_equal(covered, (times >= header['start_ns']) & (times < header['end_ns'])):
                    raise ValueError('UNMAPPED_OR_OUTSIDE_ROWS')
                seen_parts.add(relative)
        if seen_parts != set(commits): raise ValueError('MISSING_COMMITTED_PART')
        for s in STREAMS:
            for n, item in inputs[s].items():
                cursor = 0
                for a,z in sorted(item['ranges']):
                    if a != cursor or z <= a: raise ValueError('INPUT_ROW_GAP_OR_DUPLICATE')
                    cursor = z
                if cursor != item['width']: raise ValueError('UNCOMMITTED_INPUT_TAIL')
            if set(inputs[s]) & rejected[s] or set(inputs[s]) | rejected[s] != set(range(1, limits[s]+1)):
                raise ValueError('INPUT_ACCOUNTING')
            c = seal['counts'][s]
            if (c['observed'] != limits[s] or c['accepted'] != len(inputs[s]) or c['rejected'] != len(rejected[s])
                    or c['persisted_inputs'] != len(inputs[s]) or c['accepted_rows'] != rows_by_stream[s]
                    or c['persisted_rows'] != rows_by_stream[s]): raise ValueError('COUNT_ACCOUNTING')
        for r in commits.values():
            if set(r['accounted_through']) != set(STREAMS): raise ValueError('PART_WATERMARK')
            for s,n in r['accounted_through'].items():
                if s not in STREAMS or not 0 <= n <= limits[s]: raise ValueError('PART_WATERMARK')
        for s in STREAMS:
            completion = [inputs[s][n]['last_commit_sequence'] if n in inputs[s] else rejection_sequences[s][n]
                          for n in range(1,limits[s]+1)]
            prefix = np.maximum.accumulate(completion) if completion else []
            for r in commits.values():
                n = r['accounted_through'][s]
                if n and prefix[n-1] > r['sequence']: raise ValueError('PREMATURE_DURABILITY_WATERMARK')
            if any(v != 0 for v in seal['uncommitted'][s].values()): raise ValueError('UNCOMMITTED_SEAL')
        return dict(status='MAPPED', qualification='UNKNOWN', source_qualified=False, run_id=doc['run_id'],
                    parts=list(commits.values()), boundaries=boundaries, counts=seal['counts'],
                    references=header['references'], implementation_sha256=header['implementation_sha256'],
                    futures_instrument_provenance=review_provenance(root, header.get('instrument_provenance'),
                        doc['session_date'], str(header['expected']['futures'][0])),
                    downstream_ipc_cumulative=doc.get('downstream_ipc_cumulative'))
    except Exception as exc:
        # Never expose arbitrary paths/exception payloads as a qualification.
        return dict(status='UNKNOWN', qualification='UNKNOWN', source_qualified=False, reason=type(exc).__name__+': '+str(exc)[:160])
