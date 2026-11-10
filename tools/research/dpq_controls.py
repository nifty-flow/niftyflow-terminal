"""Synthetic-only DPQ V2 observer/matcher. No enrollment or production integration."""
from collections import Counter, deque
from copy import deepcopy
from datetime import date, datetime, time
import json
import math
from pathlib import Path
import sqlite3

from backend.engine import IST
from .absorption_reclaim import first_close_decision
from .census_sealing import atomic_dump
from .displayed_liquidity_rejection import HORIZONS
from .source_qualification_adapter import SourceQualificationAdapter
from .streaming_census import (StreamingDisplayedLiquidityLedger, Census, OUTPUT_BYTES,
                               RESERVE, digest, resident_bytes, sealed_attempt)

PROFILE = 'DPQ_V2_SYNTHETIC_ONLY'
SECOND = 1_000_000_000


class _ObservedLedger(StreamingDisplayedLiquidityLedger):
    """Observe existing research boundaries before their evidence is drained."""
    def __init__(self, owner, *args, **kwargs):
        self.owner = owner
        super().__init__(*args, **kwargs)

    def _interrupt(self, ns, reason, status='UNKNOWN', begin=None):
        start = min(ns if begin is None else begin,
                    self.pending_bid_ns if self.pending_bid_ns is not None else ns)
        super()._interrupt(ns, reason, status, begin)
        self.owner._taint(ns, start, reason)

    def _drain(self, final=False):
        if not final:
            self.owner._step()
            self.owner._budget()
        super()._drain(final)

    def _close(self, order, bar):
        self.owner.publication = (tuple(order), deepcopy(bar))
        super()._close(order, bar)


class DPQSession:
    """One isolated source-qualified synthetic session; one zone engine.

    Uses the adapter's independently backed row/receipt/mask contract, not a new
    source certificate. Callers must establish original cross-stream ordering.
    Output is sealed metadata; no response values are computed by this observer.
    The inherited case ledger's internal values are never exported.
    """
    def __init__(self, day, role, identity, *, directory, tick_size,
                 mask_intervals, mask_reference, contract_reference):
        if role not in ('CASE', 'CONTROL'):
            raise ValueError('ROLE')
        if not isinstance(mask_reference, str) or not mask_reference.strip():
            raise ValueError('MASK_REFERENCE_REQUIRED')
        mask_intervals = tuple(mask_intervals)
        if any(len(x)!=2 or any(type(v) is not int for v in x) or x[0]>=x[1]
               for x in mask_intervals):
            raise ValueError('MASK_INTERVAL')
        self.day = date.fromisoformat(day)
        self.role = role
        self.open_ns = int(datetime.combine(self.day, time(9, 15), IST).timestamp()) * SECOND
        self.close_ns = self.open_ns + 4500 * SECOND
        self.root = Path(directory)
        self.root.mkdir(parents=True, exist_ok=False)
        self.controls = []
        self.prices = deque()
        self.selected = None
        self.selection = None
        self.current = None
        self.processed = None
        self.bar_key = None
        self.publication = None
        self.epoch = None
        self.history_start = None
        self.previous_order = None
        self.ordinals = {}
        self.calls = 0
        self.failed = False
        self.finished = False
        self.result = None
        self.adapter = SourceQualificationAdapter(identity, mask_intervals=mask_intervals,
            mask_reference=mask_reference, contract_reference=contract_reference, tick_size=tick_size)
        self.adapter.ledger = _ObservedLedger(self, identity, directory=self.root/'census',
                                              tick_size=tick_size)
        self.ledger = self.adapter.ledger

    def _abort(self, reason):
        self.failed = True
        self.ledger.finalized = True
        self.ledger.failure = reason
        if not self.ledger.census.closed:
            try:
                self.ledger.census.finish(False, reason)
            except Exception:
                pass  # Missing SEAL also fails closed; never retry the run.
        if not (self.root/'manifest.json').exists():
            try:
                atomic_dump(self.root/'manifest.json', dict(profile=PROFILE, status='INCOMPLETE', reason=reason))
            except OSError:
                pass

    def observe(self, event, *, ordering_known=True):
        if self.failed or self.finished:
            raise RuntimeError('SESSION_TERMINATED')
        self.calls += 1  # Includes malformed/rejected calls.
        try:
            if self.calls > 100_000:
                raise ValueError('OBSERVATION_LIMIT')
            ns, ordinal, kind = event['ns'], event['ordinal'], event['kind']
            if type(ns) is not int or type(ordinal) is not int or ordinal < 0:
                raise ValueError('ORDER_TYPE')
            if not self.open_ns <= ns < self.close_ns or kind not in ('bid', 'ask', 'price'):
                raise ValueError('SCOPE_OR_KIND')
            stream = 'depth' if kind in ('bid', 'ask') else kind
            if ordinal <= self.ordinals.get(stream, -1) or not ordering_known:
                raise ValueError('ORIGINAL_ORDER_UNKNOWN')
            if self.previous_order is not None and ns < self.previous_order[0]:
                raise ValueError('REVERSED_ORDER')
            self.ordinals[stream] = ordinal
            self.previous_order = (ns, self.calls)
            self.current = event
            self.adapter.observe(event, ordering_known=ordering_known)
            self._budget()
        except Exception:
            self._abort('OBSERVATION_OR_RESOURCE_FAILURE')
            raise

    def _budget(self):
        # Share reviewed budgets, rather than grant a second per-arm allowance.
        retained_selection = self.selected is not None and not any(
            a is self.selected for records in (self.controls,self.ledger.attempts) for a in records)
        if len(self.controls) + len(self.ledger.attempts) + int(retained_selection) > 10_000:
            raise ValueError('RESIDENT_RECORD_LIMIT')
        if resident_bytes((self.controls, tuple(self.prices), self.selected, self.selection,
                           self.ledger.attempts, self.ledger.seen, self.ledger.evidence)) > 64*1024*1024:
            raise ValueError('RESIDENT_BYTES')
        used = sum(p.stat().st_size for p in self.root.rglob('*') if p.is_file())
        if used + RESERVE > OUTPUT_BYTES:
            raise ValueError('OUTPUT_BYTES')

    def _taint(self, ns, begin, reason):
        self.prices.clear()
        self.history_start = None
        for a in self.controls:
            if a['decision'] in ('TESTING', 'PENDING'):
                a.update(decision='CANCELLED', qualification='UNKNOWN', end_ns=ns)
                a['reasons'].append(reason)
            for r in a['responses'].values():
                if r['status'] == 'OBSERVED' or r.get('observed_ns', -1) >= begin:
                    r.update(status='UNKNOWN', reason=reason)
            if a['confirmation_ns'] is not None and a['confirmation_ns'] >= begin:
                a['qualification'] = 'UNKNOWN'
                a['reasons'].append(reason)
        if self.selection is not None:
            # Even a missing-range selection stays locked. Keep causal and final
            # eligibility separate; do not reselect from final qualified rows.
            if begin <= self.selection['decision_order'][0]:
                self.selection['final_past_status'] = 'UNKNOWN'
                self.selection['taints'].append(dict(at_ns=ns, start_ns=begin, reason=reason))

    def _step(self):
        e = self.current
        if e is None or self.processed == self.calls:
            return
        self.processed = self.calls
        l = self.ledger
        if not l.active:
            return
        if self.epoch != l.epoch:
            self.epoch, self.bar_key = l.epoch, None
            self.prices.clear()
            self.history_start = l.origin
        if e['kind'] != 'price':
            return
        order = (e['ns'], self.adapter.sequence)
        value = e['payload']['price']
        self.prices.append((order, value, e['reference']))
        # Keep one predecessor solely for coverage; it cannot enter extrema.
        lower = order[0] - 120*SECOND
        while len(self.prices) > 1 and self.prices[1][0][0] <= lower:
            self.prices.popleft()
        bar = self.publication[1] if self.publication and self.publication[0] == order else None
        key = (l.epoch, bar['start_ts_ms']) if bar else None
        if self.role == 'CONTROL' and bar and key != self.bar_key:
            self._publication(order, bar)
            self.bar_key = key
        if self.role == 'CONTROL':
            for a in self.controls:
                if a['epoch'] != l.epoch:
                    continue
                if a['decision'] == 'TESTING' and order > tuple(a['published_order']):
                    inside = abs(value-a['boundary']) <= 1.5*l.tick_size + 1e-10
                    if inside and not a['inside']:
                        a['tests'].append(list(order))
                        if len(a['tests']) == 2:
                            a['second_order'] = list(order)
                            absence = self._absence(a)
                            a['_absence'] = absence
                            if absence != 'PASS':
                                a.update(decision='REJECTED' if absence == 'FAIL' else 'CANCELLED',
                                         qualification='REJECTED' if absence == 'FAIL' else 'UNKNOWN')
                                a['reasons'].append('ZONE_PRESENT' if absence == 'FAIL' else 'ZONE_ABSENCE_UNKNOWN')
                            else:
                                a['decision'] = 'PENDING'
                    a['inside'] = inside
                if a['decision'] in ('TESTING', 'PENDING'):
                    a['end_ns'] = order[0]
                if a['decision'] == 'PENDING' and order[0]-a['second_order'][0] > 600*SECOND:
                    a.update(decision='EXPIRED', qualification='REJECTED')
                    a['reasons'].append('CONFIRMATION_EXPIRED')
                self._response(a, order)
            choices = [a for a in self.controls if a['second_order'] == list(order)
                       and a['decision'] == 'PENDING']
        else:
            choices = [a for a in l.attempts if a['second_order'] == list(order)
                       and a['decision'] == 'PENDING']
        if self.selected is None and choices:
            a = min(choices, key=lambda x:(x['side'], x['boundary'], x['id']))
            self._select(a, order, e)
        if self.selected is not None and self.selected['decision']=='CONFIRMED' and self.selected['qualification']=='QUALIFIED':
            self.selection['confirmed_before_taint'] = True
            if self.selected['reference'] is not None:
                self.selection['reference_before_taint'] = True
    def _absence(self, a):
        l = self.ledger
        if not l.active or l.pending_bid_ns is not None or self.history_start is None:
            return 'UNKNOWN'
        for z in l.zones.zones.values():
            if (z.side == a['side'] and z.state == 'STRONG' and z.persistence_ms >= 30000
                    and z.observed_books >= 20 and abs(z.price-a['boundary']) <= 1.5*l.tick_size+1e-10):
                return 'FAIL'
        return 'PASS'

    def _publication(self, order, bar):
        ns = order[0]
        for a in self.controls:
            if a['epoch'] != self.ledger.epoch:
                continue
            if a['decision'] == 'PENDING':
                expected = a['second_order'][0]//(60*SECOND)*60000
                if bar['start_ts_ms'] != expected or bar['start_ts_ms']*1_000_000 < a['start_ns']:
                    a.update(decision='CANCELLED', qualification='UNKNOWN')
                    a['reasons'].append('FIRST_BAR_INCOMPLETE_OR_MISSING')
                else:
                    ok = first_close_decision(1 if a['side']=='BID' else -1, a['boundary'],
                        bar['close'], a['second_order'], bar['end_ts_ms']*1_000_000)
                    a.update(decision='CONFIRMED' if ok else 'FAILED', qualification='QUALIFIED',
                             confirmation_ns=ns, confirmation_order=list(order))
                    if ok:
                        a['responses'] = {str(h):dict(status='OBSERVED') for h in HORIZONS}
                a['end_ns'] = ns
            elif a['decision'] == 'TESTING':
                a.update(decision='EXPIRED', qualification='REJECTED', end_ns=ns)
                a['reasons'].append('EXPIRED_NO_SECOND_TEST')
        if (bar['start_ts_ms']*1_000_000 < self.ledger.origin or
                bar['high'] == bar['low']):
            return
        for side, field in [('ASK', 'high'), ('BID', 'low')]:
            uid = f"control:{self.ledger.epoch}:{bar['start_ts_ms']}:{side}"
            self.controls.append(dict(id=uid, epoch=self.ledger.epoch,
                identity=list(self.ledger.identity), generations=list(self.ledger.generation),
                start_ns=self.ledger.origin, birth_ns=ns, end_ns=ns, side=side,
                direction='SHORT' if side=='ASK' else 'LONG', boundary=bar[field],
                decision='TESTING', qualification='OBSERVED', reasons=[], tests=[],
                second_order=None, confirmation_ns=None, confirmation_order=None,
                published_order=list(order), publication_reference=self.current['reference'],
                publication_ordinal=self.current['ordinal'],
                bar_start_ns=bar['start_ts_ms']*1_000_000,
                bar_end_ns=bar['end_ts_ms']*1_000_000,
                inside=False, reference=None, responses={}))

    @staticmethod
    def _response(a, order):
        if a['decision'] != 'CONFIRMED':
            return
        if a['reference'] is None:
            if order <= tuple(a['confirmation_order']):
                return
            a['reference'] = {'order':list(order)}
        elapsed = order[0]-a['reference']['order'][0]
        if any(r['status']=='OBSERVED' for r in a['responses'].values()):
            a['end_ns'] = order[0]
        for h in HORIZONS:
            r = a['responses'][str(h)]
            if r['status'] == 'OBSERVED' and elapsed >= h*SECOND:
                r.update(status='QUALIFIED', observed_ns=order[0]) if elapsed <= (h+10)*SECOND else r.update(status='UNKNOWN',reason='ENDPOINT_MISSING')

    def _select(self, a, order, event):
        self.selected = a  # Retain this one object even after case census drainage.
        lower = order[0]-120*SECOND
        qualified = (self.history_start is not None and self.history_start <= lower and
                     self.prices and self.prices[0][0][0] <= lower)
        values = [v for o,v,_ in self.prices if lower < o[0] and o <= order]
        span = max(values)-min(values) if qualified and values else None
        if span is not None and (not math.isfinite(span) or span <= 0):
            span = None
        self.selection = dict(id=a['id'], decision_order=list(order),
            original_ordinal=event['ordinal'], original_reference=event['reference'],
            source_origin_ns=a['start_ns'], epoch=a['epoch'], identity=list(a['identity']),
            generations=list(a['generations']), direction=a['direction'],
            clock_ns=order[0]-self.open_ns, bin=(order[0]-self.open_ns)//(900*SECOND),
            range_status='QUALIFIED' if span is not None else 'UNKNOWN',
            range_value=span, range_start_ns=lower,
            range_references=[self.prices[0][2],event['reference']] if self.prices else [],
            masks=self.adapter.mask_reference, contract=self.adapter.contract_reference,
            final_past_status='QUALIFIED', taints=[], zone_absence=a.get('_absence','NOT_APPLICABLE'))
        self.selection.update(confirmed_before_taint=False, reference_before_taint=False)

    def finish(self):
        if self.finished:
            return self.result
        if self.failed:
            raise RuntimeError('SESSION_INCOMPLETE')
        try:
            # Apply pending BID taint before sealing controls or selection.
            if self.ledger.pending_bid_ns is not None:
                self.ledger._interrupt(self.previous_order[0], 'MISSING_ASK_AT_END',
                                       begin=self.ledger.pending_bid_ns)
            for a in self.controls:
                if a['decision'] in ('TESTING','PENDING'):
                    a.update(decision='INCOMPLETE', qualification='UNKNOWN')
                    a['reasons'].append('END_OF_INPUT')
                for r in a['responses'].values():
                    if r['status']=='OBSERVED':
                        r.update(status='UNKNOWN',reason='END_OF_INPUT')
            cluster, end = 0, -1
            for a in sorted(self.controls,key=lambda a:(a['start_ns'],a['id'])):
                if a['start_ns'] > end:
                    cluster += 1
                end = max(end,a['end_ns'])
                row = sealed_attempt(a)
                row['locations'] = [dict(kind='bar_publication', ns=a['published_order'][0],
                    original_order=a['published_order'], ordinal=a['publication_ordinal'],
                    reference=a['publication_reference'], start_ns=a['bar_start_ns'],
                    end_ns=a['bar_end_ns'])]
                row['dependence_cluster'] = cluster
                a['_cluster'] = cluster
                self.ledger.census.append('control',[row])
            manifest = self.adapter.finish()
            if manifest.get('status') != 'SEAL':
                raise ValueError('CENSUS_INCOMPLETE')
            selection = deepcopy(self.selection)
            if selection is not None:
                a = self.selected
                if self.role=='CASE':
                    db=sqlite3.connect(self.ledger.census.path.resolve().as_uri()+'?mode=ro',uri=True)
                    try:cluster=db.execute('SELECT cluster FROM clusters WHERE uid=?',(a['id'],)).fetchone()[0]
                    finally:db.close()
                else:cluster=a['_cluster']
                selection.update(decision=a['decision'], qualification=a['qualification'],
                    dependence_cluster=cluster,
                    reasons=list(a['reasons']), confirmation_order=a['confirmation_order'],
                    reference_order=a['reference']['order'] if a['reference'] else None,
                    responses={h:{k:v for k,v in r.items() if k in ('status','reason','observed_ns')}
                               for h,r in a['responses'].items()})
            summary = dict(profile=PROFILE,day=str(self.day),role=self.role,
                status='COMPLETE',source_qualified=False,observations=self.calls,
                selection=selection,control_count=len(self.controls),
                control_decisions=dict(Counter(a['decision'] for a in self.controls)),
                census_sha256=manifest['sha256'],response_magnitudes='SEALED_NOT_SERIALIZED')
            _validate_summary(summary)
            data=(json.dumps(summary,indent=2,allow_nan=False)+'\n').encode()
            self._budget()
            if sum(p.stat().st_size for p in self.root.rglob('*') if p.is_file())+len(data)+RESERVE>OUTPUT_BYTES:
                raise ValueError('OUTPUT_BYTES')
            atomic_dump(self.root/'selection.json',summary)
            atomic_dump(self.root/'manifest.json',dict(profile=PROFILE,status='SEAL',
                selection_sha256=digest(self.root/'selection.json'),census_sha256=manifest['sha256']))
            self.result=summary;self.finished=True
            return summary
        except Exception:
            self._abort('FINALIZATION_FAILURE')
            raise

    @staticmethod
    def read(directory):
        root=Path(directory)
        m=json.loads((root/'manifest.json').read_text())
        if m.get('profile')!=PROFILE or m.get('status')!='SEAL' or m['selection_sha256']!=digest(root/'selection.json'):
            raise ValueError('UNSEALED_OR_CORRUPT')
        for _ in Census.read(root/'census'):
            pass
        s=json.loads((root/'selection.json').read_text());_validate_summary(s)
        if s['census_sha256']!=m['census_sha256'] or m['census_sha256']!=digest(root/'census/census.sqlite'):
            raise ValueError('CENSUS_BINDING')
        return s


def _validate_summary(s):
    """Only explicitly constructed metadata can leave this module."""
    top={'profile','day','role','status','source_qualified','observations','selection',
         'control_count','control_decisions','census_sha256','response_magnitudes'}
    keys=set('id decision_order original_ordinal original_reference source_origin_ns epoch identity generations direction clock_ns bin range_status range_value range_start_ns range_references masks contract final_past_status taints zone_absence decision qualification reasons confirmation_order reference_order responses confirmed_before_taint reference_before_taint dependence_cluster'.split())
    if set(s)!=top or s['profile']!=PROFILE or s['status']!='COMPLETE' or s['source_qualified'] is not False:
        raise ValueError('SUMMARY_SCHEMA')
    if s['role'] not in ('CASE','CONTROL') or s['response_magnitudes']!='SEALED_NOT_SERIALIZED':
        raise ValueError('SUMMARY_ROLE')
    day=date.fromisoformat(s['day'])
    if type(s['observations']) is not int or not 0<=s['observations']<=100_000:
        raise ValueError('OBSERVATION_COUNT')
    if (type(s['control_count']) is not int or s['control_count']<0 or
            not isinstance(s['control_decisions'],dict) or
            any(not isinstance(k,str) or type(v) is not int or v<0 for k,v in s['control_decisions'].items()) or
            sum(s['control_decisions'].values())!=s['control_count'] or
            not isinstance(s['census_sha256'],str) or len(s['census_sha256'])!=64 or
            any(c not in '0123456789abcdef' for c in s['census_sha256'])):
        raise ValueError('CENSUS_SUMMARY')
    a=s['selection']
    if a is not None:
        if set(a)!=keys or a['direction'] not in ('LONG','SHORT') or type(a['bin']) is not int or not 0<=a['bin']<5:
            raise ValueError('SELECTION_SCHEMA')
        o=a['decision_order']
        opening=int(datetime.combine(day,time(9,15),IST).timestamp())*SECOND
        if (not isinstance(o,list) or len(o)!=2 or any(type(v) is not int for v in o)
                or not 0<=o[0]-opening<4500*SECOND or a['clock_ns']!=o[0]-opening
                or a['bin']!=a['clock_ns']//(900*SECOND)
                or a['range_start_ns']!=o[0]-120*SECOND):
            raise ValueError('DECISION_CLOCK')
        if any(type(a[k]) is not bool for k in ('confirmed_before_taint','reference_before_taint')):
            raise ValueError('CAUSAL_STATUS_TYPE')
        if a['final_past_status'] not in ('QUALIFIED','UNKNOWN'):
            raise ValueError('PAST_STATUS')
        def strings(x):return isinstance(x,list) and all(isinstance(v,str) for v in x)
        def order(x):return isinstance(x,list) and len(x)==2 and all(type(v) is int for v in x)
        if (any(not isinstance(a[k],str) or not a[k] for k in ('id','original_reference','masks','contract')) or
                any(type(a[k]) is not int for k in ('original_ordinal','source_origin_ns','epoch','dependence_cluster')) or
                not isinstance(a['identity'],list) or len(a['identity'])!=2 or
                not isinstance(a['identity'][0],str) or not a['identity'][0].isdigit() or a['identity'][1]!=2 or
                not strings(a['generations']) or len(a['generations'])!=2 or
                not strings(a['range_references']) or not strings(a['reasons']) or
                any(a[k] is not None and not order(a[k]) for k in ('confirmation_order','reference_order')) or
                a['zone_absence'] not in ('PASS','NOT_APPLICABLE') or
                a['qualification'] not in ('QUALIFIED','REJECTED','UNKNOWN') or
                a['decision'] not in ('CONFIRMED','FAILED','CANCELLED','EXPIRED','INCOMPLETE')):
            raise ValueError('SELECTION_TYPES')
        if not isinstance(a['taints'],list) or any(not isinstance(t,dict) or
                set(t)!={'at_ns','start_ns','reason'} or type(t['at_ns']) is not int or
                type(t['start_ns']) is not int or not isinstance(t['reason'],str) for t in a['taints']):
            raise ValueError('TAINT_TYPES')
        if not isinstance(a['responses'],dict) or not set(a['responses'])<= {'30','120','300'}:
            raise ValueError('HORIZONS')
        v=a['range_value']
        if a['range_status']=='QUALIFIED' and (type(v) not in (int,float) or not math.isfinite(v) or v<=0):
            raise ValueError('RANGE_INVALID')
        if a['range_status'] not in ('QUALIFIED','UNKNOWN') or (a['range_status']=='UNKNOWN' and v is not None):
            raise ValueError('RANGE_STATUS')
        for r in a['responses'].values():
            if (not isinstance(r,dict) or not set(r)<= {'status','reason','observed_ns'} or
                    r.get('status') not in ('QUALIFIED','UNKNOWN') or
                    ('reason' in r and not isinstance(r['reason'],str)) or
                    ('observed_ns' in r and type(r['observed_ns']) is not int)):
                raise ValueError('RESPONSE_PAYLOAD')
    # Catch forbidden payloads nested in reference/status containers as well.
    def walk(x):
        if isinstance(x,dict):
            if any(k.lower() in {'price','ltp','payload','bar','open','high','low','close','mfe','mae','signed_change','returns','pnl'} for k in x):
                raise ValueError('PROHIBITED_FIELD')
            for v in x.values():walk(v)
        elif isinstance(x,list):
            for v in x:walk(v)
    walk(s)
    if len((json.dumps(s,indent=2,allow_nan=False)+'\n').encode())>8192:
        raise ValueError('SUMMARY_BYTES')


def match_sessions(sessions):
    """At most60 sealed session summaries; no confirmation/outcome matching."""
    if len(sessions)>60:
        raise ValueError('ROSTER_LIMIT')
    for s in sessions:_validate_summary(s)
    if len({s['day'] for s in sessions})!=len(sessions):
        raise ValueError('DUPLICATE_SESSION')
    def usable(s):
        a=s['selection']
        return a and a['range_status']=='QUALIFIED' and a['final_past_status']=='QUALIFIED'
    controls=[s for s in sessions if s['role']=='CONTROL' and usable(s)]
    used=set();pairs=[];unmatched=[]
    for case in sorted((s for s in sessions if s['role']=='CASE'),key=lambda s:s['day']):
        a=case['selection'];eligible=[]
        if usable(case):
            for control in controls:
                b=control['selection']
                if control['day'] in used or a['direction']!=b['direction'] or a['bin']!=b['bin']:
                    continue
                ratio=a['range_value']/b['range_value']
                if .5<=ratio<=2:
                    eligible.append((abs(a['clock_ns']-b['clock_ns']),abs(math.log(ratio)),control['day'],control))
        if not eligible:
            unmatched.append(dict(day=case['day'],role='CASE',reason='NO_SELECTION' if not a else 'PAST_OR_RANGE_UNKNOWN' if not usable(case) else 'NO_COMMON_SUPPORT'))
            continue
        control=min(eligible,key=lambda x:x[:3])[3];used.add(control['day']);b=control['selection']
        confirmed=all(x['confirmed_before_taint'] and x['reference_before_taint'] for x in (a,b))
        horizons={str(h):dict(denominator=int(confirmed),complete=int(confirmed and all(x['qualification']=='QUALIFIED' and x['responses'].get(str(h),{}).get('status')=='QUALIFIED' for x in (a,b)))) for h in HORIZONS}
        pairs.append(dict(case_day=case['day'],control_day=control['day'],case_id=a['id'],control_id=b['id'],direction=a['direction'],horizons=horizons))
    for s in sessions:
        if s['role']=='CONTROL' and s['day'] not in used:
            unmatched.append(dict(day=s['day'],role='CONTROL',reason='NO_SELECTION' if not s['selection'] else 'PAST_OR_RANGE_UNKNOWN' if not usable(s) else 'UNUSED_CONTROL'))
    totals={str(h):dict(denominator=sum(p['horizons'][str(h)]['denominator'] for p in pairs),complete=sum(p['horizons'][str(h)]['complete'] for p in pairs)) for h in HORIZONS}
    for t in totals.values():t['censored']=t['denominator']-t['complete']
    members={str(h):dict(denominator=0,complete=0,censored=0) for h in HORIZONS}
    paired_dates={p[k] for p in pairs for k in ('case_day','control_day')}
    for s in sessions:
        if s['day'] not in paired_dates:continue
        a=s['selection']
        if not (a['confirmed_before_taint'] and a['reference_before_taint']):continue
        for h,t in members.items():
            t['denominator']+=1
            t['complete']+=int(a['qualification']=='QUALIFIED' and a['responses'].get(h,{}).get('status')=='QUALIFIED')
            t['censored']=t['denominator']-t['complete']
    return dict(profile=PROFILE,source_qualified=False,pairs=pairs,unmatched=unmatched,
                horizons=totals,member_horizons=members,sessions=deepcopy(sessions),response_magnitudes='SEALED_NOT_SERIALIZED')


def publish_matches(session_directories, directory):
    """Read verified sealed sessions; publish a new bounded synthetic match artifact."""
    if len(session_directories)>60:
        raise ValueError('ROSTER_LIMIT')
    root=Path(directory)
    root.mkdir(parents=True,exist_ok=False)
    try:
        sessions=[DPQSession.read(p) for p in session_directories]
        result=match_sessions(sessions)
        if len((json.dumps(result,indent=2,allow_nan=False)+'\n').encode())>1024*1024:
            raise ValueError('MATCH_OUTPUT_BYTES')
        atomic_dump(root/'matches.json',result)
        atomic_dump(root/'manifest.json',dict(profile=PROFILE,status='SEAL',
            sha256=digest(root/'matches.json'),sessions=len(sessions),source_qualified=False))
        return result
    except Exception:
        if not (root/'manifest.json').exists():
            try:atomic_dump(root/'manifest.json',dict(profile=PROFILE,status='INCOMPLETE'))
            except OSError:pass
        raise
