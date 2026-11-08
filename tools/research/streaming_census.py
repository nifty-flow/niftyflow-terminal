"""Opt-in offline retention. SQLite is a durable append-only census, not a cache.

No sealed response magnitudes are stored. No automatic resume or retry.
"""
import hashlib
import json
from pathlib import Path
import sqlite3
import sys
import shutil

from .census_sealing import validate, atomic_dump
from .displayed_liquidity_rejection import DisplayedLiquidityLedger

PROFILE = 'DISPLAYED_LIQUIDITY_CENSUS_V1'
OUTPUT_BYTES = 256 * 1024 * 1024
RESERVE = 65536

def resident_bytes(value):
    """Actual Python object sizes, deduplicated; excludes engine-owned state."""
    seen=set()
    def size(x):
        if id(x) in seen:return 0
        seen.add(id(x));n=sys.getsizeof(x)
        if isinstance(x,dict):n+=sum(size(k)+size(v) for k,v in x.items())
        elif isinstance(x,(list,tuple,set)):n+=sum(map(size,x))
        return n
    return size(value)


def digest(path):
    h = hashlib.sha256()
    with path.open('rb') as f:
        for block in iter(lambda: f.read(1024*1024), b''): h.update(block)
    return h.hexdigest()


def sealed_attempt(a):
    keys = ('id','epoch','identity','generations','start_ns','birth_ns','end_ns',
            'side','direction','decision','qualification','reasons','tests',
            'second_order','confirmation_ns','confirmation_order')
    row = {k:a[k] for k in keys}
    row['responses'] = {h:{k:v for k,v in r.items() if k in
                          ('status','reason','observed_ns')} for h,r in a['responses'].items()}
    row['stages'] = a.get('_stages', {})
    if '_creation_order' in a:row['creation_order']=a['_creation_order']
    validate({'attempts':[row]})
    return row


class Census:
    def __init__(self, directory, *, output_bytes=OUTPUT_BYTES):
        if not RESERVE < output_bytes <= OUTPUT_BYTES: raise ValueError('OUTPUT_BUDGET')
        self.root = Path(directory)
        self.root.mkdir(parents=True, exist_ok=False)
        if shutil.disk_usage(self.root).free < 1024**3:raise ValueError('DISK_RESERVE')
        self.path = self.root/'census.sqlite'
        self.budget = output_bytes
        self.closed = False
        self.poisoned = False
        self.seq = 0
        self.db = sqlite3.connect(self.path)
        self.db.execute('PRAGMA synchronous=FULL')
        self.db.execute('PRAGMA journal_mode=DELETE')
        self.db.execute('PRAGMA cache_size=-4096')
        self.db.execute('PRAGMA temp_store=FILE')
        self.db.execute('CREATE TABLE records(seq INTEGER PRIMARY KEY, kind TEXT, uid TEXT, start INTEGER, end INTEGER, payload TEXT, UNIQUE(kind,uid))')
        self.db.execute('CREATE INDEX timeline ON records(kind,start,uid)')
        self.db.execute('CREATE TABLE clusters(uid TEXT PRIMARY KEY, cluster INTEGER)')
        self.db.commit()

    def append(self, kind, rows):
        if self.closed: raise RuntimeError('CENSUS_CLOSED')
        if self.poisoned: raise RuntimeError('CENSUS_POISONED')
        # Single bounded transaction; callers must not evict until commit returns.
        size = 0
        try:
            for row in rows:
                validate({'attempts':[row]} if kind=='attempt' else row)
                payload = json.dumps(row, separators=(',', ':'), allow_nan=False)
                length = len(payload.encode())
                if length > 8192: raise ValueError('RECORD_BYTES')
                size += length
                if size > 1024*1024: raise ValueError('TRANSACTION_BYTES')
                self.seq += 1
                uid = row['id'] if kind=='attempt' else str(self.seq)
                self.db.execute('INSERT INTO records VALUES(?,?,?,?,?,?)',
                    (self.seq,kind,uid,row.get('start_ns',0),row.get('end_ns',0),payload))
            self._budget()
            self.db.commit()
        except Exception:
            self.db.rollback()
            self.poisoned=True
            raise

    def _budget(self):
        size = self.db.execute('PRAGMA page_count').fetchone()[0] * self.db.execute('PRAGMA page_size').fetchone()[0]
        if size + RESERVE > self.budget: raise ValueError('OUTPUT_BYTES')

    def finish(self, complete=True, reason=None):
        if self.closed: raise RuntimeError('CENSUS_CLOSED')
        if self.poisoned:complete=False;reason='WRITE_FAILURE'
        try:
            if complete:
                # Indexed traversal preserves the legacy (start_ns, string id) order.
                end, cluster = -1, 0
                for uid,start,stop in self.db.execute("SELECT uid,start,end FROM records WHERE kind='attempt' ORDER BY start,uid"):
                    if start > end: cluster += 1
                    end = max(end, stop)
                    self.db.execute('INSERT INTO clusters VALUES(?,?)',(uid,cluster))
                self._budget()
                self.db.commit()
            counts = dict(self.db.execute('SELECT kind,COUNT(*) FROM records GROUP BY kind'))
        except Exception:
            self.db.rollback()
            complete=False;reason='FINALIZATION_FAILURE';counts={}
        finally:
            self.db.close();self.closed=True
        manifest = dict(profile=PROFILE,status='SEAL' if complete else 'INCOMPLETE',
            reason=reason,counts=counts,sha256=digest(self.path),bytes=self.path.stat().st_size,
            source_qualified=False,response_magnitudes='SEALED_NOT_SERIALIZED')
        atomic_dump(self.root/'manifest.json',manifest)
        return manifest

    @staticmethod
    def read(directory):
        root=Path(directory);m=json.loads((root/'manifest.json').read_text())
        if m['profile']!=PROFILE or m['status']!='SEAL' or m.get('source_qualified') is not False or digest(root/'census.sqlite')!=m['sha256']:
            raise ValueError('UNSEALED_OR_CORRUPT')
        db=sqlite3.connect((root/'census.sqlite').resolve().as_uri()+'?mode=ro',uri=True)
        try:
            db.execute('PRAGMA cache_size=-4096')
            db.execute('PRAGMA temp_store=FILE')
            if dict(db.execute('SELECT kind,COUNT(*) FROM records GROUP BY kind'))!=m['counts']:
                raise ValueError('COUNT_MISMATCH')
            if db.execute('SELECT COUNT(*) FROM clusters').fetchone()[0]!=m['counts'].get('attempt',0):
                raise ValueError('CLUSTER_MISSING')
            for payload,cluster in db.execute("SELECT payload,cluster FROM records JOIN clusters USING(uid) WHERE kind='attempt' ORDER BY json_extract(payload,'$.creation_order'),seq"):
                row=json.loads(payload);row['dependence_cluster']=cluster
                validate({'attempts':[row]});yield row
        finally:db.close()


class StreamingDisplayedLiquidityLedger(DisplayedLiquidityLedger):
    """Explicit profile: 10k resident records, unchanged 100k call limit.

    Legacy constructor, cap, snapshot and tests remain unchanged.
    """
    _streaming_retention=True

    def __init__(self, identity, *, directory, tick_size=.05):
        super().__init__(identity,tick_size=tick_size)
        self.census=Census(directory)
        self.frontier=-1
        self.failure=None
        self.created=0
        self.manifest=None
        self.seen=set()

    def _interrupt(self, ns, reason, status='UNKNOWN', begin=None):
        earliest=min(ns if begin is None else begin,self.pending_bid_ns or ns)
        if earliest < self.frontier: raise ValueError('FINALITY_VIOLATION')
        super()._interrupt(ns,reason,status,begin)

    def _drain(self, final=False):
        if self.active:
            candidate=min(self.last.get('book',self.origin),self.last.get('price',self.origin))-30_000_000_000
            if self.pending_bid_ns is not None: candidate=min(candidate,self.pending_bid_ns)
            if candidate < self.frontier: raise ValueError('FRONTIER_REVERSED')
            self.frontier=candidate
        eligible=[]
        for a in self.attempts:
            terminal=not self._live(a) and not (a['decision']=='CONFIRMED' and
                (a['reference'] is None or any(r['status']=='OBSERVED' for r in a['responses'].values())))
            if final or terminal and a['end_ns'] < self.frontier: eligible.append(a)
        # Bound serialized transaction size; acknowledgement precedes eviction.
        for pos in range(0,len(eligible),64):
            batch=eligible[pos:pos+64]
            self.census.append('attempt',[sealed_attempt(a) for a in batch])
            ids={a['id'] for a in batch}
            self.attempts[:]=[a for a in self.attempts if a['id'] not in ids]
        if hasattr(self,'zones'):
            visible={(self.epoch,z.zone_id) for z in self.zones.zones.values()}
            self.seen.intersection_update(visible)
        for pos in range(0,len(self.evidence),64):self.census.append('evidence',self.evidence[pos:pos+64])
        self.evidence.clear()

    def observe(self,*args,**kwargs):
        if self.failure: raise RuntimeError('STREAM_INCOMPLETE')
        try:
            super().observe(*args,**kwargs)
            for a in self.attempts:
                if '_creation_order' not in a:
                    self.created+=1;a['_creation_order']=self.created
                stages=a.setdefault('_stages',{})
                for k,v in dict(persistence_and_books=a['persistence_ms']>=30000 and a['books']>=20,
                                strong_eligible=a['eligible'],two_tests=a['second_order'] is not None,
                                observed_confirmed=a['decision']=='CONFIRMED',observed_failed=a['decision']=='FAILED').items():
                    stages[k]=stages.get(k,False) or v
            if resident_bytes((self.attempts,self.seen,self.evidence))>64*1024*1024:
                raise ValueError('RESIDENT_BYTES')
            if self.finalized: raise ValueError('LEDGER_RESOURCE_LIMIT')
            self._drain()
        except Exception:
            self.failure='STREAM_PROCESSING_FAILURE';self.finalized=True
            self.census.finish(False,self.failure)
            raise

    def snapshot(self):
        if self.manifest is not None:return self.manifest
        return dict(profile=PROFILE,resident_records=len(self.attempts),frontier=self.frontier,
                    status='INCOMPLETE' if self.failure else 'OPEN')

    def finish(self):
        if self.manifest is not None:return self.manifest
        if self.failure:return self.snapshot()
        try:
            super().finish()
            self._drain(final=True)
            self.manifest=self.census.finish()
            return self.manifest
        except Exception:
            self.failure='STREAM_FINALIZATION_FAILURE'
            if not self.census.closed:self.census.finish(False,self.failure)
            return self.snapshot()
