"""Offline Absorption Reclaim V1; production engines and decisions are unchanged.

First completed close after an excursion is decisive, including a failed close.
Original receive-order decisions never consume retrospective quality masks.
"""
from __future__ import annotations

import argparse
from bisect import bisect_left
from collections import Counter
from copy import deepcopy
from datetime import datetime, time
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR, localcontext
import hashlib
import json
import math
from pathlib import Path
import time as wall_time
from zoneinfo import ZoneInfo

VERSION = 'Absorption-Reclaim-Offline-V1'
NS, MS = 1_000_000_000, 1_000_000
IST = ZoneInfo('Asia/Kolkata')
DAY = '2026-09-29'


def number(value):
    try:
        n = float(value)
        return n if not isinstance(value, bool) and math.isfinite(n) else None
    except (ValueError, TypeError, OverflowError):
        return None


def stamp(day, clock):
    return int(datetime.fromisoformat(day+'T'+clock+'+05:30').timestamp())*NS


def fresh(context, ms, limit):
    ts = context.get('timestamp_ms')
    return (context.get('available') is True and context.get('status') == 'AVAILABLE'
            and type(ts) is int and 0 <= ms-ts <= limit)


def first_close_decision(sign, boundary, close, excursion_order, end_ns):
    """Shared strict reclaim predicate; caller validates bar/publication order.

    An opening quote at the bar end cannot retrospectively supply its excursion.
    None means no decisive close yet; False is terminal, including equality.
    """
    if excursion_order is None or excursion_order[0] >= end_ns:
        return None
    return sign*(close-boundary) > 0


def safety(state, ns):
    """Current-source safety; major proximity/flow direction are not gates."""
    reasons, ms = [], ns//MS
    quality = state.get('data_quality') or {}
    stamps = state.get('source_timestamps_ms') or {}
    for name, age in (('book',1500), ('flow',2500)):
        ts = stamps.get(name)
        if ((quality.get('source_status') or {}).get(name) != 'FRESH' or
                type(ts) is not int or not 0 <= ms-ts <= age):
            reasons.append('SOURCE_NOT_FRESH:'+name)
    if quality.get('book_crossed') is not False or quality.get('spread_status') != 'NORMAL':
        reasons.append('QUOTE_QUALITY')
    bid, ask = number(state.get('best_bid')), number(state.get('best_ask'))
    if bid is None or ask is None or not 0 < bid < ask:
        reasons.append('BOOK_LOCKED_CROSSED_OR_MISSING')
    amt = state.get('amt_5m') or {}
    if not fresh(amt,ms,15000) or amt.get('session_coverage') != 'OPEN_ANCHORED':
        reasons.append('AMT_UNAVAILABLE_OR_UNANCHORED')
    return reasons


def supporting(state, sign, price, ms):
    major = state.get('major_liquidity') or {}
    complete = (fresh(major,ms,2500) and
                (major.get('data_quality') or {}).get('source_complete') is True and
                major.get('setup_candidates_complete') is True and
                isinstance(major.get('setup_candidate_regions'),list) and
                len(major['setup_candidate_regions']) <= 64 and not
                {'INCOMPLETE_LIQUIDITY_SOURCE','SETUP_CANDIDATES_TRUNCATED'}.intersection((major.get('data_quality') or {}).get('flags') or []))
    distances = []
    for region in major.get('setup_candidate_regions') or []:
        if not isinstance(region,dict):
            complete = False
            continue
        lo, hi = number(region.get('lower_price')), number(region.get('upper_price'))
        if lo is None or hi is None or not 0 < lo <= hi or region.get('side') not in ('BID','ASK'):
            complete = False
        if (region.get('major_candidate') is True and
                region.get('side') == ('BID' if sign == 1 else 'ASK') and
                lo is not None and hi is not None and 0 < lo <= hi):
            distances.append((max(lo-price,0,price-hi),region.get('region_id')))
    nearest = min(distances,key=lambda x:(x[0],str(x[1]))) if distances else None
    flow = (state.get('execution_1m') or {}).get('flow_window') or {}
    imbalance = number(flow.get('imbalance'))
    return dict(major_context='COMPLETE' if complete else 'UNKNOWN',
        major_proximity=('UNKNOWN' if not complete else 'PRESENT' if nearest and nearest[0] <= 4
                         else 'ABSENT_WITH_COMPLETE_CONTEXT'), nearest_returned_region=nearest,
        flow=deepcopy(flow), flow_relation=('UNKNOWN' if not flow.get('ready') or imbalance is None else
        'SUPPORTING' if sign*imbalance > 0 else 'CONTRADICTING' if sign*imbalance < 0 else 'NEUTRAL'))


def research_geometry(ep,state,assumed_tick=None,paper_observation=None,*,full_objective_pool=False):
    """Detached prices; the old observer keeps its nearest-two default.

    The dual ledger requests the full unrounded pool so it can apply its reviewed
    exchange tick before deduplication/selection. No old caller opts into this.
    """
    sign = ep['sign']
    out = dict(research_only=True,is_paperplan=False,fill=None,costs='NOT_MODELED',
               status='UNAVAILABLE',tick_basis='UNKNOWN',reasons=[],targets=[])
    tick = Decimal(str(assumed_tick)) if assumed_tick is not None else None
    if tick is not None:
        out['tick_basis'] = 'EXPLICIT_RESEARCH_ASSUMPTION'
    observation = paper_observation or {}
    original = observation.get('paper_plan') or {}
    signal_context = observation.get('signal_context') or {}
    signal = signal_context.get('paper_signal') or {}
    contract = (original.get('plan') or {}).get('contract') or {}
    if (observation.get('type') == 'paper_observation' and original.get('status') == 'PROVISIONAL_PLAN'
            and original.get('timestamp_ms') == ep['confirmation_order'][0]//MS
            and signal.get('hypothetical_side') == ('BUY' if sign == 1 else 'SELL')
            and signal_context.get('status') == 'PAPER_SIGNAL'
            and isinstance(signal.get('signal_id'),str) and bool(signal['signal_id'])
            and signal['signal_id'] == original.get('signal_id')
            and [str(contract.get(k)) for k in ('security_id','exchange_segment')] == ep['identity']):
        supplied = number(((original.get('plan') or {}).get('contract') or {}).get('exchange_tick_size'))
        if supplied is not None and supplied > 0:
            tick = Decimal(str(supplied))
            out.update(tick_basis='EXISTING_PAPERPLAN_VERIFIED_CONTRACT',original_signal_id=original['signal_id'])
    entry, extreme = number(state.get('best_ask' if sign == 1 else 'best_bid')), number(ep.get('structural_extreme'))
    if entry is None or extreme is None:
        out['reasons'].append('ENTRY_OR_STRUCTURAL_EXTREME_MISSING')
        return out
    with localcontext() as ctx:
        ctx.prec = 50
        def rounded(value,upward):
            return value if tick is None else (value/tick).to_integral_value(
                rounding=ROUND_CEILING if upward else ROUND_FLOOR)*tick
        entry = rounded(Decimal(str(entry)),sign == 1)
        stop = rounded(Decimal(str(extreme))-sign*Decimal('.10'),sign == -1)
        risk = sign*(entry-stop)
        out.update(entry_reference=str(entry),structural_sl=str(stop),risk_points=str(risk),
                   tick=str(tick) if tick is not None else None)
        if stop <= 0 or risk <= 0:
            out['reasons'].append('INVALID_STOP_GEOMETRY')
            return out
        amt, pool = state.get('amt_5m') or {}, []
        def add(value,source,context):
            n = number(value)
            if n is not None and n > 0:
                pool.append((Decimal(str(value)),source,context))
        vals = [number(amt.get(k)) for k in ('val','vpoc','vah')]
        if (fresh(amt,ep['confirmation_order'][0]//MS,15000) and
                all(v is not None for v in vals) and 0 < vals[0] <= vals[1] <= vals[2]):
            for key in ('val','vpoc','vah'):
                add(amt[key],key,amt.get('timestamp_ms'))
            lo, hi = number(amt.get('ib_low')), number(amt.get('ib_high'))
            if amt.get('ib_available') is True and lo is not None and hi is not None and 0 < lo <= hi:
                for key in ('ib_low','ib_high'):
                    add(amt[key],key,amt.get('timestamp_ms'))
        else:
            out['reasons'].append('AMT_OBJECTIVES_INVALID_OR_STALE')
        major = state.get('major_liquidity') or {}
        complete = supporting(state,sign,float(entry),ep['confirmation_order'][0]//MS)['major_context'] == 'COMPLETE'
        if complete:
            for region in major['setup_candidate_regions']:
                lo, hi = number(region.get('lower_price')), number(region.get('upper_price'))
                if lo is None or hi is None or not 0 < lo <= hi:
                    complete = False
                    continue
                if region.get('major_candidate') is True and region.get('side') == ('ASK' if sign == 1 else 'BID'):
                    if lo <= entry <= hi:
                        out['reasons'].append('OPPOSING_REGION_OVERLAPS_ENTRY')
                    add(lo if sign == 1 else hi,'opposing_major:'+str(region.get('region_id')),major.get('timestamp_ms'))
        out['objective_pool'] = 'COMPLETE_CURRENT_SESSION' if complete else 'INCOMPLETE'
        out['omissions'] = ['PRIOR_SESSION_CONTRACT_ATTRIBUTION_NOT_SUPPLIED']
        if not complete:
            out['reasons'].append('OBJECTIVE_POOL_INCOMPLETE')
        grouped = {}
        for value,source,context in pool:
            if sign*(value-entry) <= 0:
                continue
            target = rounded(value,sign == -1)-sign*tick if tick is not None else value
            if target <= 0 or sign*(target-entry) <= 0:
                out['reasons'].append('OBJECTIVE_TOO_CLOSE_AFTER_ROUNDING')
                continue
            grouped.setdefault(target,[]).append(dict(source=source,raw_price=str(value),context_timestamp_ms=context))
        objectives = sorted(grouped,reverse=sign == -1)
        for target in (objectives if full_objective_pool else objectives[:2]):
            reward = sign*(target-entry)
            out['targets'].append(dict(label='TP'+str(len(out['targets'])+1),price=str(target),
                rounded=tick is not None,reward_points=str(reward),gross_rr=str(reward/risk),sources=grouped[target]))
        if len(out['targets']) < 2:
            out['reasons'].append('INSUFFICIENT_STRUCTURAL_OBJECTIVES')
        if tick is None:
            out['status'] = 'UNROUNDED_REFERENCES_ONLY'
        elif len(out['targets']) < 2 or any(r in out['reasons'] for r in ('OPPOSING_REGION_OVERLAPS_ENTRY','OBJECTIVE_TOO_CLOSE_AFTER_ROUNDING','AMT_OBJECTIVES_INVALID_OR_STALE')) or not complete:
            out['status'] = 'INCOMPLETE'
        else:
            out['status'] = ('CONTRACT_QUALIFIED_RESEARCH_GEOMETRY' if out['tick_basis'] ==
                'EXISTING_PAPERPLAN_VERIFIED_CONTRACT' else 'ASSUMPTION_QUALIFIED')
        return out


class Observer:
    def __init__(self,day=DAY,*,assumed_tick=None,assumption_reference=None):
        if assumed_tick is not None and (number(assumed_tick) is None or number(assumed_tick) <= 0 or not assumption_reference):
            raise ValueError('Explicit positive research tick requires an assumption reference')
        self.day, self.tick, self.assumption_reference = day, assumed_tick, assumption_reference
        self.events, self.episodes, self.active, self.tape = [], [], {}, []
        self.seen, self.seen_bars = set(), set()
        self.last_order, self.quote, self.identity = None, None, None
        self.current_v1 = {}
        self.last_stream, self.identity_conflict = {}, False
        self.event_offset = 0
        self.quarantine_until_ns = 0
        self.start, self.end = stamp(day,'09:20:00'), stamp(day,'10:00:00')

    def terminate(self,ep,status,reasons,order):
        ep.update(status=status,reasons=sorted(set(reasons)),finished_order=list(order),v1_at_termination=deepcopy(self.current_v1))
        self.active.pop(ep['sign'],None)

    def _excursion(self,ep):
        if self.quote is not None:
            order = self.quote['order']
            if (order <= self.last_order and 0 <= self.last_order[0]-order[0] <= 2500*MS and
                    ep['sign']*(self.quote['price']-ep['boundary']) < 0 and not ep.get('excursion_order')):
                ep['excursion_order'] = list(max(tuple(ep['available_order']),order))
                ep['excursion_quote_order'] = list(order)

    def observe(self,order,kind,state,*,events=(),quote=None,paper_observation=None):
        order = tuple(order)
        if len(order) != 3 or self.last_order is not None and order <= self.last_order:
            raise ValueError('Strict original receive order required')
        ns = order[0]
        self.last_order = order
        self.current_v1 = {k:deepcopy(state.get(k)) for k in ('setup_v1','signal_v1')}
        previous = self.last_stream.get(kind)
        self.last_stream[kind] = ns
        continuity = []
        if kind in ('depth','futures') and previous is not None and ns-previous > {'depth':1500,'futures':2500}[kind]*MS:
            continuity.append('OBSERVED_SOURCE_GAP:'+kind)
            self.quarantine_until_ns = max(self.quarantine_until_ns,ns+32*NS)
        if kind == 'futures' and quote is not None:
            identity = (str(quote.get('security_id')),str(quote.get('exchange_segment')))
            if any(v in ('None','') for v in identity):
                continuity.append('INSTRUMENT_IDENTITY_MISSING')
            elif self.identity is None:
                self.identity = identity
            elif identity != self.identity:
                self.identity_conflict = True
            p = number(quote.get('ltp'))
            if p is not None and p > 0:
                self.quote = dict(price=p,order=order)
                self.tape.append((order,p))
            else:
                continuity.append('INVALID_FUTURES_PRICE')
        if self.identity_conflict:
            continuity.append('INSTRUMENT_CHANGED')
        if ns < self.quarantine_until_ns:
            continuity.append('OBSERVED_GAP_IN_EVIDENCE_LOOKBACK')
        execution = state.get('execution_1m') or {}
        bar = execution.get('last_completed_bar') or {}
        key = (bar.get('start_ts_ms'),bar.get('end_ts_ms'))
        new_bar = kind == 'futures' and bar.get('closed') is True and key not in self.seen_bars
        if new_bar:
            self.seen_bars.add(key)
        for ep in list(self.active.values()):
            if ns > ep['expiry_ns']:
                self.terminate(ep,'EXPIRED',['NO_FIRST_CLOSE_BY_EXPIRY'],order)
                continue
            failures = continuity+safety(state,ns)
            if failures:
                self.terminate(ep,'CANCELLED',failures,order)
                continue
            if new_bar and bar.get('end_ts_ms',0)*MS > ep['available_order'][0]:
                end_ns = bar['end_ts_ms']*MS
                low, high, close = [number(bar.get(k)) for k in ('low','high','close')]
                if (bar.get('start_ts_ms') != ep['next_bar_start_ms'] or end_ns > ns or
                        any(v is None or v <= 0 for v in (low,high,close)) or
                        number(bar.get('largest_gap_ms')) is None or bar['largest_gap_ms'] > 15000):
                    self.terminate(ep,'CANCELLED',['BAR_MISSING_NONCAUSAL_OR_DISCONTINUOUS'],order)
                    continue
                ep['next_bar_start_ms'] = bar['end_ts_ms']
                old = ep.get('structural_extreme')
                ep['structural_extreme'] = (low if old is None else min(old,low)) if ep['sign'] == 1 else (high if old is None else max(old,high))
                # The boundary-opening quote cannot supply an excursion to a bar
                # that has already ended. Close processing precedes _excursion.
                excursion = ep.get('excursion_order')
                decision = first_close_decision(ep['sign'],ep['boundary'],close,excursion,end_ns)
                if decision is not None:
                    ep['first_close'] = dict(bar=deepcopy(bar),available_order=list(order))
                    if not decision:
                        self.terminate(ep,'REJECTED',['FIRST_CLOSE_FAILED_RECLAIM'],order)
                    else:
                        ep['confirmation_order'] = list(order)
                        ep['confirmation_bar_end_ns'] = end_ns
                        ep['support_at_confirmation'] = supporting(state,ep['sign'],close,ns//MS)
                        ep['v1'] = {k:deepcopy(state.get(k)) for k in ('setup_v1','signal_v1')}
                        ep['genuine_paper_observation'] = deepcopy(paper_observation)
                        ep['geometry'] = research_geometry(ep,state,self.tick,paper_observation)
                        self.terminate(ep,'CONFIRMED',[],order)
                    continue
            self._excursion(ep)
        for event in events:
            if event.get('classification') != 'ABSORPTION_CANDIDATE':
                continue
            eid = str(event.get('engine_event_id'))
            if eid in self.seen:
                raise ValueError('Duplicate absorption event ID')
            self.seen.add(eid)
            row = dict(id=eid,available_order=list(order),event=deepcopy(event),disposition='REJECTED',reasons=[])
            self.events.append(row)
            reasons = []
            if not self.start <= ns < self.end:
                reasons.append('OUTSIDE_ADMISSION_WINDOW')
            if event.get('direction') not in ('BUY','SELL') or event.get('causal_window_complete') is not True:
                reasons.append('INCOMPLETE_EVENT_EVIDENCE')
            if event.get('finalized_timestamp_ms') != ns//MS:
                reasons.append('ACTUAL_AVAILABILITY_MISMATCH')
            amt = state.get('amt_5m') or {}
            sign = 1 if event.get('direction') == 'SELL' else -1
            boundary, price = number(amt.get('val' if sign == 1 else 'vah')), number(event.get('event_price'))
            if boundary is None or price is None or min(boundary,price) <= 0 or abs(price-boundary) > 5:
                reasons.append('LOCATION_UNKNOWN_OR_OUTSIDE_5_POINTS')
            reasons += continuity+safety(state,ns)
            if self.identity is None:
                reasons.append('INSTRUMENT_IDENTITY_MISSING')
            if reasons:
                row['reasons'] = sorted(set(reasons))
                continue
            row['located'] = True
            if sign in self.active:
                ep = self.active[sign]
                ep['member_event_ids'].append(eid)
                row.update(disposition='CLUSTER_MEMBER',episode_id=ep['id'])
                continue
            current = execution.get('current_bar') or {}
            start_ms = current.get('start_ts_ms')
            if type(start_ms) is not int or not start_ms*MS <= ns < (start_ms+60000)*MS:
                row['reasons'] = ['CURRENT_BAR_UNAVAILABLE_OR_NONCAUSAL']
                continue
            ep = dict(id=eid,sign=sign,member_event_ids=[eid],status='PENDING',reasons=[],
                available_order=list(order),expiry_ns=ns+120*NS,boundary=boundary,
                amt_at_availability=deepcopy(amt),identity=list(self.identity),next_bar_start_ms=start_ms,
                v1_at_availability=deepcopy(self.current_v1),
                structural_extreme=None,support_at_availability=supporting(state,sign,price,ns//MS),
                cumulative_amt_quality='UNKNOWN',contract_status='UNVERIFIED')
            self.episodes.append(ep)
            self.active[sign] = ep
            row.update(disposition='EPISODE',episode_id=eid)
            self._excursion(ep)

    def finish(self):
        for ep in list(self.active.values()):
            self.terminate(ep,'CANCELLED',['END_OF_STREAM_BEFORE_CONFIRMATION'],self.last_order)

    def on_record(self,record,replay):
        events = replay._event_records[self.event_offset:]
        self.event_offset = len(replay._event_records)
        state = replay.feature_engine.snapshot(record.timestamp_ms,record=False) if self.active or events or record.kind == 'futures' else {}
        self.observe(record.sort_key(),record.kind,state,events=events,
            quote=record.payload if record.kind == 'futures' else None,
            paper_observation=replay.latest_paper_observation if record.kind == 'futures' else None)


def intersects(spans,start,end):
    return any(a <= end and b > start for a,b in spans)


def results(observer,quality=None):
    """Retrospective quality/outcomes cannot change episode decisions."""
    episodes = deepcopy(observer.episodes)
    spans = quality.get('common_union') if quality else None
    tape, outcomes = observer.tape, []
    times = [order[0] for order,price in tape]
    confirmed = [e for e in episodes if e['status'] == 'CONFIRMED']
    for ep in episodes:
        a, end = ep['available_order'][0], ep['finished_order'][0]
        begin = min(a-32*NS,(a//(60*NS))*(60*NS))
        ep['local_source_quality'] = ('UNKNOWN' if spans is None else 'EXCLUDED' if intersects(spans,begin,end) else 'QUALIFIED')
        ep['qualified_opportunity'] = False
        ep['qualification'] = 'EXCLUDED' if ep['local_source_quality'] == 'EXCLUDED' else 'UNKNOWN'
        if ep['status'] != 'CONFIRMED':
            continue
        c = ep['confirmation_order'][0]
        for h in (30,120):
            target = c+h*NS
            i = bisect_left(times,target)
            reasons = []
            endpoint = times[i] if i < len(times) else None
            if endpoint is None or endpoint > target+10*NS:
                reasons.append('HORIZON_MISSING_OR_LATE')
            if spans is None:
                reasons.append('SOURCE_QUALITY_UNKNOWN')
            elif intersects(spans,begin,endpoint if endpoint is not None else target):
                reasons.append('SOURCE_EXCLUSION')
            rows = [(o,p) for o,p in tape if tuple(ep['confirmation_order']) < o and o[0] <= target]
            entry = number((ep.get('geometry') or {}).get('entry_reference'))
            if entry is None or not rows:
                reasons.append('REFERENCE_OR_EXCURSIONS_UNAVAILABLE')
            risk = number((ep.get('geometry') or {}).get('risk_points'))
            signed = [ep['sign']*(p-entry) for o,p in rows] if entry is not None else []
            geometry = ep.get('geometry') or {}
            stop = number(geometry.get('structural_sl'))
            stop_touch = next((list(o) for o,p in rows if stop is not None and ep['sign']*(p-stop) <= 0),None)
            target_touches = []
            for objective in geometry.get('targets') or []:
                value = number(objective.get('price'))
                touch = next((list(o) for o,p in rows if value is not None and ep['sign']*(p-value) >= 0),None)
                target_touches.append(dict(label=objective['label'],first_observed_order=None if reasons else touch))
            outcomes.append(dict(id=ep['id'],horizon_s=h,confirmation_order=ep['confirmation_order'],
                first_observed_stop_touch_order=None if reasons else stop_touch,
                target_touches=target_touches,touch_semantics='OBSERVED_LTP_ONLY_NOT_FILLS; unobserved crossings unknown',
                endpoint_ns=endpoint,censor_reasons=reasons,cumulative_amt_quality='UNKNOWN',is_pnl=False,
                signed_ltp_points=None if reasons else ep['sign']*(tape[i][1]-entry),
                mfe_points=None if reasons else max(0,max(signed)),mae_points=None if reasons else max(0,-min(signed)),
                mfe_r=None if reasons or risk is None or risk <= 0 else max(0,max(signed))/risk,
                mae_r=None if reasons or risk is None or risk <= 0 else max(0,-min(signed))/risk))
    cluster, last_end = 0, None
    for ep in sorted(confirmed,key=lambda e:e['confirmation_order']):
        c = ep['confirmation_order'][0]
        if last_end is None or c > last_end:
            cluster += 1
        ep['response_cluster'] = cluster
        last_end = max(last_end or 0,c+120*NS)
    funnel = dict(absorption_events=len(observer.events),located_events=sum(bool(e.get('located')) for e in observer.events),
        episodes=len(episodes),excursions=sum(bool(e.get('excursion_order')) for e in episodes),confirmed=len(confirmed),qualified_confirmed=0,
        geometry=dict(Counter(e['geometry']['status'] for e in confirmed)),
        v1_setup=dict(Counter(((e.get('v1') or {}).get('setup_v1') or {}).get('status','UNKNOWN') for e in confirmed)),
        v1_signal=dict(Counter(((e.get('v1') or {}).get('signal_v1') or {}).get('status','UNKNOWN') for e in confirmed)),
        local_quality=dict(Counter(e['local_source_quality'] for e in episodes)),terminal_status=dict(Counter(e['status'] for e in episodes)))
    assert sum(e['disposition'] in ('EPISODE','CLUSTER_MEMBER','REJECTED') for e in observer.events) == len(observer.events)
    return dict(version=VERSION,assumptions=dict(location_points=5,expiry_s=120,stop_buffer_points='.10',
        assumed_tick=observer.tick,assumption_reference=observer.assumption_reference),funnel=funnel,
        events=deepcopy(observer.events),episodes=episodes,outcomes=outcomes,qualification='PARTIAL_DESCRIPTIVE_ONLY',
        qualified_observation_hours=None,frequency_reason='CUMULATIVE_AMT_CERTIFICATION_UNAVAILABLE')


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--data-root',type=Path,required=True)
    parser.add_argument('--quality-report',type=Path,required=True)
    parser.add_argument('--quality-manifest',type=Path,required=True)
    parser.add_argument('--output-dir',type=Path,required=True)
    parser.add_argument('--assumed-exchange-tick')
    parser.add_argument('--assumption-reference')
    args = parser.parse_args(argv)
    from backend.replay_engine import ReplayConfig, ReplayEngineV1, merge_records
    root, out = args.data_root.resolve(), args.output_dir.resolve()
    if out.exists() or root == out or root in out.parents:
        raise ValueError('Use a new private output directory outside source history')
    quality = json.loads(args.quality_report.read_text(encoding='utf-8-sig'))
    retained = json.loads(args.quality_manifest.read_text(encoding='utf-8-sig'))
    if not isinstance(quality.get('common_union'),list) or not quality.get('source_metrics'):
        raise ValueError('Retained Issue #5/#8 common_union and source_metrics required')
    if any(datetime.fromtimestamp(v['first_ns']/NS,IST).date().isoformat() != DAY or
           v['last_ns'] < stamp(DAY,'10:04:00') for v in quality['source_metrics'].values()):
        raise ValueError('Quality evidence must cover fixed pilot date and endpoint')
    observer = Observer(assumed_tick=args.assumed_exchange_tick,assumption_reference=args.assumption_reference)
    cfg = ReplayConfig(date=DAY,depth_dir=root/'depth_200/2026/09/29',futures_dir=root/'futures_full/2026/09/29',
        spot_dir=root/'spot/2026/09/29',start_time=time(9,15),end_time=time(10,4),warmup_minutes=0,
        write_zone_updates=False,prune_time_partition_files=True)
    stats = Counter()
    records, manifest = merge_records(cfg,stats)
    if not all(manifest.get(k) for k in ('depth_files','futures_files','spot_files')):
        raise ValueError('All three recorded streams required for this pilot')
    paths = [Path(p) for k in ('depth_files','futures_files','spot_files') for p in manifest[k]]
    inventory = {str(p):[p.stat().st_size,p.stat().st_mtime_ns] for p in paths}
    expected = retained.get('source_inventory',retained.get('inventory',{}))
    if not inventory or any(expected.get(p) != value for p,value in inventory.items()):
        raise ValueError('Quality manifest must bind every selected source file')
    out.mkdir(parents=True)
    start = wall_time.monotonic()
    manifest_out = dict(version=VERSION,date=DAY,windows_ist=['09:15','09:20','10:00','10:02','10:04'],
        observer_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),source_manifest=manifest,
        source_inventory=inventory,prior_session='NOT_SEEDED',
        quality_sha256=hashlib.sha256(args.quality_report.read_bytes()).hexdigest(),
        quality_manifest_sha256=hashlib.sha256(args.quality_manifest.read_bytes()).hexdigest())
    (out/'manifest.json').write_text(json.dumps(manifest_out,indent=2),encoding='utf-8')
    replay = ReplayEngineV1(retain_zone_update_records=False,fast_zone_archive=True)
    last = start
    def bounded():
        for record in records:
            if record.sort_key()[0] > stamp(DAY,'10:04:00'):
                break
            yield record
    def callback(record,engine):
        nonlocal last
        observer.on_record(record,engine)
        if wall_time.monotonic()-last >= 30:
            last = wall_time.monotonic()
            print(json.dumps(dict(at_ms=record.timestamp_ms,elapsed_s=round(last-start,1),
                absorptions=len(observer.events),episodes=len(observer.episodes))),flush=True)
    replay_summary = replay.run(bounded(),write_zone_updates=False,on_record=callback)
    observer.finish()
    if any([p.stat().st_size,p.stat().st_mtime_ns] != inventory[str(p)] for p in paths):
        raise ValueError('Source inventory changed during pilot')
    result = results(observer,quality)
    for key in ('events','episodes','outcomes'):
        with (out/(key+'.jsonl')).open('x',encoding='utf-8') as stream:
            for row in result.pop(key):
                stream.write(json.dumps(row,default=str)+'\n')
    result.update(runtime_s=round(wall_time.monotonic()-start,3),source_stats=dict(stats),replay_summary=replay_summary,
        source_inventory_unchanged=True,end_cleanup_events_not_observed=len(replay._event_records)-observer.event_offset)
    (out/'summary.json').write_text(json.dumps(result,indent=2,default=str),encoding='utf-8')
    print(json.dumps(result,default=str),flush=True)


if __name__ == '__main__':
    main()
