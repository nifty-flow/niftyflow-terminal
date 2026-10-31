"""Detached Issue #35 confirmation ledger. No replay, I/O, signals or fills.

Inputs are existing engine snapshots/publications in original (ns, priority,
sequence) order. Qualification is a caller-reviewed interval trust input, NOT a
claim inferred from packet adjacency or a receipt's MAPPED flag. This component
does not implement the protocol's controls, forward outcomes or study decision.
"""
from copy import deepcopy
from decimal import Decimal, localcontext
import hashlib
import json

from backend.feature_engine import FeatureEngineConfig
from backend.paper_contract import _contract, _day
from backend.paper_plan import _round, _text, _net
from .absorption_reclaim import (NS, MS, stamp, number, fresh,
                                 first_close_decision, research_geometry)

PROTOCOL = 'ISSUE35_DUAL_ABSORPTION_RECLAIM_PROSPECTIVE_V1'


def _order(value):
    if (not isinstance(value, (list, tuple)) or len(value) != 3 or
            any(type(n) is not int for n in value) or value[0] <= 0):
        raise ValueError('Original integer (ns, priority, sequence) order required')
    return tuple(value)


def _identity(value):
    if (not isinstance(value, (list, tuple)) or len(value) != 2 or
            not str(value[0]).isdigit() or int(value[0]) <= 0 or
            type(value[1]) is not int or value[1] != 2):
        return None
    return [str(value[0]), value[1]]


def _evidence(evidence, begin, now, opening, identity=None, generation=None):
    e = evidence or {}
    if e.get('status') == 'FAIL':
        return ['SOURCE_QUALITY_FAIL'] + list(e.get('reasons') or [])
    if (e.get('status') != 'PASS' or not isinstance(e.get('reference'),str) or not e['reference'].strip() or
            type(e.get('start_ns')) is not int or e['start_ns'] > begin or
            type(e.get('end_ns')) is not int or e['end_ns'] <= now or
            e.get('session_open_ns') != opening or
            e.get('cumulative_state') != 'PASS' or e.get('state_lineage') != 'PASS' or
            _identity(e.get('identity')) is None or
            not isinstance(e.get('generation'), (str, int)) or
            isinstance(e.get('generation'), bool) or not str(e['generation']).strip() or
            isinstance(e.get('generation'),int) and e['generation'] <= 0):
        return ['SOURCE_OR_CUMULATIVE_EVIDENCE_UNKNOWN']
    if identity is not None and identity != _identity(e['identity']):
        return ['INSTRUMENT_CHANGED']
    if generation is not None and generation != e['generation']:
        return ['GENERATION_CHANGED']
    return []


def _bar_valid(bar, minutes, now):
    start, end = bar.get('start_ts_ms'), bar.get('end_ts_ms')
    gap = bar.get('largest_gap_ms', bar.get('largest_packet_gap_ms'))
    vals = [number(bar.get(k)) for k in ('open', 'high', 'low', 'close')]
    return (type(start) is int and type(end) is int and
            start % (minutes*60000) == 0 and end-start == minutes*60000 and
            end*MS <= now and bar.get('closed') is True and
            number(gap) is not None and 0 <= number(gap) <= 15000 and
            all(v is not None and v > 0 for v in vals) and
            vals[2] <= min(vals[0], vals[3]) <= max(vals[0], vals[3]) <= vals[1])


def _reviewed_contract(bundle, identity, day, now):
    """Validate supplied dated source metadata; never construct VERIFIED/signal bindings."""
    try:
        b = bundle or {}; raw = b['metadata']
        if not b.get('review_reference') or hashlib.sha256(
                json.dumps(raw, sort_keys=True).encode()).hexdigest() != b['sha256']:
            return None
        c = _contract(raw)
        if ([c['security_id'], c['exchange_segment']] != identity or
                not _day(c['effective_from']) <= _day(day) <= _day(c['effective_to']) or
                not _day(day) < _day(c['expiry']) or c['provenance']['available_at_ms'] > now//MS):
            return None
        return c
    except (KeyError, TypeError, ValueError):
        return None


def _geometry(attempt, state, order, day, contract, costs):
    out = dict(status='UNKNOWN', execution='UNKNOWN', contract='UNKNOWN', costs='UNKNOWN',
               research_only=True, is_paperplan=False, fill=None, targets=[], reasons=[])
    ms = order[0]//MS; cfg = FeatureEngineConfig()
    quality = state.get('data_quality') or {}; stamps = state.get('source_timestamps_ms') or {}
    for kind, age in (('book', cfg.max_book_age_ms), ('flow', cfg.max_flow_age_ms),
                      ('liquidity', cfg.max_liquidity_age_ms)):
        ts = stamps.get(kind)
        if ((quality.get('source_status') or {}).get(kind) != 'FRESH' or
                type(ts) is not int or not 0 <= ms-ts <= age):
            out['reasons'].append('EXECUTION_SOURCE_UNKNOWN:'+kind)
    bid, ask = number(state.get('best_bid')), number(state.get('best_ask'))
    if (state.get('spread_status') != 'NORMAL' or quality.get('spread_status') != 'NORMAL' or
            quality.get('book_crossed') is not False or bid is None or ask is None or not 0 < bid < ask):
        out['reasons'].append('EXECUTION_QUOTE_INVALID')
    if out['reasons']:
        return out
    out['execution'] = 'AVAILABLE'
    amt = state.get('amt_5m') or {}
    if amt.get('session_date') != day or amt.get('session_coverage') != 'OPEN_ANCHORED':
        out['reasons'].append('CAUSAL_AMT_OBJECTIVES_UNKNOWN'); return out
    if attempt.get('structural_extreme') is None:
        out['reasons'].append('COMPLETED_1M_STRUCTURE_UNKNOWN'); return out
    # The existing helper's clock parameter is the geometry snapshot, E here.
    # Actual C remains immutable in the attempt; no PaperPlan observation supplied.
    ep = dict(sign=attempt['sign'], structural_extreme=attempt['structural_extreme'],
              confirmation_order=list(order))
    raw = research_geometry(ep, state, full_objective_pool=True)
    out['unrounded_references'] = raw
    if (raw.get('objective_pool') != 'COMPLETE_CURRENT_SESSION' or len(raw.get('targets', [])) < 2 or
            raw.get('reasons') or 'entry_reference' not in raw):
        out['reasons'] = raw.get('reasons') or ['TARGETS_OR_STRUCTURE_UNKNOWN']; return out
    c = _reviewed_contract(contract, attempt['identity'], day, order[0])
    if c is None:
        out['reasons'].append('REVIEWED_CONTRACT_UNKNOWN'); return out
    out['contract'] = 'SUPPLIED_REVIEWED_METADATA'
    sign = attempt['sign']
    with localcontext() as ctx:
        ctx.prec = 50
        tick = Decimal(c['exchange_tick_size'])
        entry = _round(Decimal(raw['entry_reference']), tick, sign == 1)
        stop = _round(Decimal(raw['structural_sl']), tick, sign == -1)
        grouped = {}
        for objective in raw['targets']:
            target = _round(Decimal(objective['price']), tick, sign == -1)-sign*tick
            grouped.setdefault(target, []).extend(deepcopy(objective['sources']))
        prices = sorted(grouped, reverse=sign == -1)
        # A too-close nearest objective is terminal; never rescue it with a farther one.
        if (stop <= 0 or sign*(entry-stop) <= 0 or len(prices) < 2 or
                any(t <= 0 or sign*(t-entry) <= 0 for t in prices)):
            out['reasons'].append('ROUNDING_OR_OBJECTIVE_TOO_CLOSE'); return out
        targets = prices[:2]
        out.update(status='DETACHED_REFERENCES', entry_reference=_text(entry),
                   structural_sl=_text(stop), targets=[dict(label='TP'+str(i+1), price=_text(t),
                   sources=grouped[t]) for i,t in enumerate(targets)],
                   tranche_lots=[1,1], contract_reference=contract['review_reference'])
        try:
            scenarios = {}
            for label, floor in (('base', 2), ('stress', 4)):
                policy = deepcopy(costs)
                if not isinstance(policy, dict):raise ValueError('COST_POLICY_UNKNOWN')
                for key in ('entry_slippage_ticks', 'exit_slippage_ticks'):
                    if type(policy.get(key)) is not int or policy[key] < 0:raise ValueError('COST_POLICY_UNKNOWN')
                    policy[key] = max(policy[key], floor)
                scenarios[label] = _net(policy, entry, stop, targets, sign, tick,
                                       [c['lot_size'], c['lot_size']], ms, _day(day))
            out.update(costs='SUPPLIED_REVIEWED_SCENARIOS', cost_scenarios=scenarios)
        except (ValueError, TypeError, KeyError):
            out['reasons'].append('REVIEWED_COSTS_UNKNOWN')
    return out


class ConfirmationLedger:
    """One session, supplied observations only; no implicit history or data loader.

    evidence is an independently reviewed source/state interval record with a
    reference, [start_ns,end_ns), session_open_ns, identity, generation and
    PASS cumulative_state/state_lineage. Its authenticity is the caller's trust
    boundary. Bar envelopes are {minutes, bar, available_order} from the actual
    publishing callback. Repeated unchanged bar snapshots are allowed.
    """
    def __init__(self, day, *, contract=None, reviewed_costs=None):
        self.day = day; self.open = stamp(day, '09:15:00')
        self.start, self.end, self.close = (stamp(day,t) for t in ('09:45:00','10:15:00','10:30:00'))
        self.contract, self.costs = deepcopy(contract), deepcopy(reviewed_costs)
        self.events, self.groups, self.attempts = [], [], []
        self.last_order = self.quote = None
        self.seen_events, self.bars, self.last_stream = set(), {}, {}
        self.quarantine_until = 0; self.finished = False
        self.epoch = 0

    def _end(self, a, status, reason, order):
        a.update(status=status, reasons=[reason] if isinstance(reason,str) else list(reason),
                 finished_order=list(order))

    def _excursion(self, a, order):
        q = self.quote
        if (not a.get('excursion_order') and q and 0 <= order[0]-q['order'][0] <= 2500*MS and
                q['identity'] == a['identity'] and a['sign']*(q['price']-a['boundary']) < 0):
            a['excursion_order'] = list(max(tuple(a['available_order']),q['order']))
            a['excursion_quote_order'] = list(q['order'])

    def observe(self, order, kind, state, *, events=(), quote=None, bars=(), evidence=None, barrier=None):
        order = _order(order); ns = order[0]
        if self.finished or self.last_order is not None and order <= self.last_order:
            raise ValueError('Ledger closed or original order not strictly increasing')
        # Copy inputs: later engine mutation cannot alter recorded evidence.
        state, evidence, events, bars = deepcopy(state), deepcopy(evidence), deepcopy(events), deepcopy(bars)
        self.last_order = order
        failures = [str(barrier)] if barrier else []
        if barrier:
            # An explicit analytical/loss reset may restart Event Engine IDs
            # without changing the upstream collector generation. Preserve IDs
            # as annotations; namespace internal accounting by this barrier epoch.
            self.epoch += 1
            self.quote = None
            self.bars = {}
        previous = self.last_stream.get(kind); self.last_stream[kind] = ns
        limits = {'depth':1500, 'futures':2500, 'spot':5000}
        if kind in limits and previous is not None and ns-previous > limits[kind]*MS:
            failures.append('OBSERVED_FRESHNESS_GAP:'+kind)
            if ns-previous > 5*NS:self.quarantine_until = ns+30*NS
        if ns < self.quarantine_until:failures.append('GAP_QUARANTINE')
        quality = state.get('data_quality') or {}
        if quality.get('book_crossed') is True:failures.append('BOOK_INTEGRITY')
        for k, age in (('book',1500),('flow',2500)):
            at=(state.get('source_timestamps_ms') or {}).get(k)
            if ((quality.get('source_status') or {}).get(k) != 'FRESH' or
                    type(at) is not int or not 0 <= ns//MS-at <= age):
                failures.append('SOURCE_NOT_FRESH:'+k)
        amt = state.get('amt_5m') or {}
        if (not fresh(amt,ns//MS,15000) or amt.get('session_coverage')!='OPEN_ANCHORED' or
                amt.get('session_date') != self.day):
            failures.append('CAUSAL_AMT_STATE_UNKNOWN')
        if failures or _evidence(evidence,ns,ns,self.open):
            for group in self.groups:group['closed_by_barrier']=True
        if quote is not None:
            ident = _identity([quote.get('security_id'),quote.get('exchange_segment')])
            if ident is None or number(quote.get('ltp')) is None or number(quote['ltp']) <= 0:
                failures.append('OBSERVED_QUOTE_INVALID')
            elif ident != _identity((evidence or {}).get('identity')):
                failures.append('OBSERVED_QUOTE_IDENTITY_CHANGED')
        publications = []; bar_failures = {1:[],5:[]}
        for envelope in bars:
            minutes, bar = envelope.get('minutes'), envelope.get('bar') or {}
            if type(minutes) is not int or minutes not in (1,5):raise ValueError('Only existing 1m/5m bars supported')
            key = (minutes, bar.get('start_ts_ms'))
            prior = self.bars.get(key)
            if prior is not None and prior == envelope:continue
            try:
                published = _order(envelope.get('available_order')) == order
            except ValueError:
                published = False
            if prior is not None or not published or not _bar_valid(bar,minutes,ns):
                for arm in ((1,5) if minutes == 1 else (5,)):
                    bar_failures[arm].append('BAR_MISSING_NONCAUSAL_OR_INCONSISTENT')
            else:
                self.bars[key] = envelope; publications.append(envelope)
        # Completed bars are processed before the current opening quote/events.
        for a in self.attempts:
            if a['status'] != 'PENDING':continue
            reasons = failures + bar_failures[a['minutes']] + _evidence(evidence,a['evidence_start_ns'],ns,self.open,a['identity'],a['generation'])
            if ns >= self.close or reasons:
                self._end(a,'CANCELLED',reasons or ['QUALIFIED_WINDOW_ENDED'],order);continue
            if ns > a['deadline_ns']:
                self._end(a,'EXPIRED','NO_EXCURSION' if not a.get('excursion_order') else 'NO_CLOSE_BY_DEADLINE',order);continue
            # Existing engines publish completed bars on the first quote in the
            # next interval. An omitted publication is missing evidence, not an
            # invitation to accept a later clean bar/snapshot as that first close.
            if kind == 'futures' and quote is not None:
                required=[(1,a['next_1m_start'])]
                if a['minutes']==5:required.append((5,a['next_bar_start']))
                missing=next((m for m,start in required if ns >= (start+m*60000)*MS and
                              not any(e['minutes']==m and e['bar']['start_ts_ms']==start for e in publications)),None)
                if missing is not None:
                    self._end(a,'UNKNOWN','COMPLETED_1M_STRUCTURE_GAP' if missing==1 else 'CONFIRMATION_PUBLICATION_MISSING',order)
                    continue
            for envelope in sorted(publications,key=lambda e:e['minutes']):
                m, b = envelope['minutes'], envelope['bar']; start,end = b['start_ts_ms'],b['end_ts_ms']
                if end*MS <= a['available_order'][0]:continue
                if m == 1:
                    if start != a['next_1m_start']:
                        self._end(a,'UNKNOWN','COMPLETED_1M_STRUCTURE_GAP',order);break
                    a['next_1m_start'] = end
                    low, high = number(b['low']),number(b['high']);old=a.get('structural_extreme')
                    a['structural_extreme'] = (min(old,low) if old is not None else low) if a['sign']==1 else (max(old,high) if old is not None else high)
                if m != a['minutes']:continue
                if start != a['next_bar_start']:
                    self._end(a,'UNKNOWN','CONFIRMATION_BAR_GAP',order);break
                a['next_bar_start'] = end
                decision = first_close_decision(a['sign'],a['boundary'],b['close'],a.get('excursion_order'),end*MS)
                if decision is None:continue
                a['first_close'] = deepcopy(envelope)
                if not decision:self._end(a,'REJECTED','FIRST_CLOSE_FAILED_RECLAIM',order);break
                # Structure through C must include every completed 1m bar, even in 5m arm.
                if a['next_1m_start'] != (ns//(60*NS))*60000:
                    self._end(a,'UNKNOWN','COMPLETED_1M_STRUCTURE_GAP',order);break
                a.update(confirmation_order=list(order),geometry=dict(status='PENDING_ENTRY',costs='UNKNOWN'),
                         original_decisions={k:deepcopy(state.get(k)) for k in ('setup_v1','signal_v1')},
                         qualification_reference=evidence['reference'],eligibility='PAST_EVIDENCE_PASS')
                self._end(a,'CONFIRMED',[],order)
                break
        # First eligible E is terminal, including invalid/missing BBO or metadata.
        for a in self.attempts:
            if a['status'] != 'CONFIRMED' or a['geometry']['status'] != 'PENDING_ENTRY':continue
            c = a['confirmation_order'][0]
            reasons = failures + _evidence(evidence,a['evidence_start_ns'],ns,self.open,a['identity'],a['generation'])
            if reasons or ns >= self.close or ns > c+2500*MS:
                a['geometry'] = dict(status='UNKNOWN',costs='UNKNOWN',reasons=reasons or ['ENTRY_DEADLINE_OR_WINDOW_ENDED']);continue
            if kind == 'futures' and quote is not None and ns >= c+250*MS:
                a['entry_order'] = list(order)
                ident = _identity([quote.get('security_id'),quote.get('exchange_segment')])
                if ident != a['identity']:
                    a['geometry'] = dict(status='UNKNOWN',costs='UNKNOWN',reasons=['ENTRY_IDENTITY_UNKNOWN']);continue
                a['geometry'] = _geometry(a,state,order,self.day,self.contract,self.costs)
        if quote is not None:
            if kind != 'futures':raise ValueError('Quote must be an original futures observation')
            price = number(quote.get('ltp'));ident=_identity([quote.get('security_id'),quote.get('exchange_segment')])
            self.quote = dict(price=price,identity=ident,order=order) if price is not None and price>0 and ident else None
        for a in self.attempts:
            if a['status']=='PENDING':self._excursion(a,order)
        for ev in events:
            if ev.get('classification') != 'ABSORPTION_CANDIDATE':continue
            eid = ev.get('engine_event_id')
            if eid is None or (self.epoch,str(eid)) in self.seen_events:
                raise ValueError('Missing/duplicate original event ID in epoch')
            original_id=str(eid);self.seen_events.add((self.epoch,original_id))
            eid=f'{self.epoch}:{original_id}'
            row=dict(id=eid,original_event_id=original_id,epoch=self.epoch,
                     available_order=list(order),event=ev,status='UNKNOWN',reasons=[])
            self.events.append(row)
            if not self.start <= ns < self.end:
                row.update(status='REJECTED',reasons=['OUTSIDE_ADMISSION_WINDOW']);continue
            sign = 1 if ev.get('direction')=='SELL' else -1 if ev.get('direction')=='BUY' else None
            anchor=ev.get('anchor_timestamp_ms')
            if sign is None or ev.get('causal_window_complete') is not True or type(anchor) is not int or anchor*MS>ns:
                row['reasons']=['EVENT_EVIDENCE_UNKNOWN'];continue
            begin=min(anchor*MS-32*NS,(ns//(60*NS))*60*NS,(ns//(300*NS))*300*NS)
            dependency=(evidence or {}).get('dependency_start_ns')
            if dependency is not None:
                if type(dependency) is not int or dependency > ns:
                    row['reasons']=['STATE_DEPENDENCY_UNKNOWN'];continue
                begin=min(begin,dependency)
            reasons=failures+_evidence(evidence,begin,ns,self.open)
            amt=state.get('amt_5m') or {};q=self.quote
            if (not fresh(amt,ns//MS,15000) or amt.get('session_coverage')!='OPEN_ANCHORED' or amt.get('session_date')!=self.day or
                    not q or ns-q['order'][0]>2500*MS or q['identity']!=_identity((evidence or {}).get('identity'))):
                reasons.append('CAUSAL_AMT_OR_REFERENCE_QUOTE_UNKNOWN')
            boundary=number(amt.get('val' if sign==1 else 'vah'))
            if boundary is None or boundary<=0:reasons.append('BOUNDARY_UNKNOWN')
            if reasons:row['reasons']=reasons;continue
            if abs(q['price']-boundary)>5:
                row.update(status='REJECTED',reasons=['OUTSIDE_5_POINT_BOUNDARY']);continue
            group=next((g for g in reversed(self.groups) if g['sign']==sign and
                        g['epoch']==self.epoch and
                        not g.get('closed_by_barrier') and g['identity']==q['identity'] and
                        g['generation']==evidence['generation'] and
                        ns<g['available_order'][0]+120*NS),None)
            if group is not None:
                group['event_ids'].append(eid);group['evidence_start_ns']=min(group['evidence_start_ns'],begin)
                row.update(status='GROUP_MEMBER',group_id=group['id']);continue
            group=dict(id=eid,sign=sign,available_order=list(order),event_ids=[eid],
                       epoch=self.epoch,evidence_start_ns=begin,identity=q['identity'],generation=evidence['generation']);self.groups.append(group)
            row.update(status='GROUP',group_id=eid)
            for minutes in (1,5):
                a=dict(id=f'{eid}:{minutes}',group_id=eid,original_event_id=original_id,
                       epoch=self.epoch,minutes=minutes,sign=sign,
                       available_order=list(order),deadline_ns=ns+600*NS,boundary=boundary,
                       identity=q['identity'],generation=evidence['generation'],evidence_start_ns=begin,
                       next_bar_start=(ns//(minutes*60*NS))*minutes*60000,
                       next_1m_start=(ns//(60*NS))*60000,structural_extreme=None,
                       status='PENDING',reasons=[],source_qualified=False,
                       original_decisions_at_A={k:deepcopy(state.get(k)) for k in ('setup_v1','signal_v1')})
                self.attempts.append(a);self._excursion(a,order)

    def finish(self):
        """No missing suffix becomes an expiry/success inferred from wall time."""
        self.finished=True
        for a in self.attempts:
            if a['status']=='PENDING':self._end(a,'UNKNOWN','END_BEFORE_CONFIRMATION',self.last_order)
            elif a['status']=='CONFIRMED' and a['geometry']['status']=='PENDING_ENTRY':
                a['geometry']=dict(status='UNKNOWN',costs='UNKNOWN',reasons=['END_BEFORE_ENTRY'])
        return self.snapshot()

    def snapshot(self):
        """Deduplicate C and select disjoint episodes before any outcome filtering."""
        attempts=deepcopy(self.attempts);episodes=[];bykey={}
        for a in sorted((x for x in attempts if x['status']=='CONFIRMED'),key=lambda x:(x['confirmation_order'],x['available_order'],x['id'])):
            # Later membership changes accounting/lookback, never original A/C or
            # its decision. Full source qualification remains a separate review.
            group=next(g for g in self.groups if g['id']==a['group_id'])
            a['evidence_start_ns']=min(a['evidence_start_ns'],group['evidence_start_ns'])
            key=(a['epoch'],a['minutes'],a['sign'],tuple(a['confirmation_order']),tuple(a['identity']))
            if key in bykey:
                bykey[key]['linked_attempt_ids'].append(a['id'])
                bykey[key]['evidence_start_ns']=min(bykey[key]['evidence_start_ns'],a['evidence_start_ns'])
                continue
            ep=deepcopy(a);ep['linked_attempt_ids']=[a['id']];ep['disjoint']=False;bykey[key]=ep;episodes.append(ep)
        last={}
        for ep in episodes:
            arm=ep['minutes']
            if ep['evidence_start_ns']>last.get(arm,-1):
                ep['disjoint']=True;last[arm]=ep['confirmation_order'][0]+610*NS
        return dict(protocol=PROTOCOL,events=deepcopy(self.events),groups=deepcopy(self.groups),
                    attempts=attempts,episodes=episodes,source_qualification='CALLER_REVIEW_REQUIRED',
                    outcomes='NOT_EVALUATED',is_paperplan=False)
