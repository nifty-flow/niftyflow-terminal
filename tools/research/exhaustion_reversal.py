"""Exhaustion / Structural Reversal V1.0: standalone offline feasibility observer.

No production imports this module. No Signal/PaperPlan payloads are fabricated.
Original replay callbacks supply actual availability/order; quality reports are
retrospective qualification labels, never future-informed decision predicates.
"""
from __future__ import annotations

import argparse
import bisect
from collections import Counter
from copy import deepcopy
from datetime import datetime, time
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR, localcontext
import gzip
import hashlib
import json
import math
from pathlib import Path
import time as wall_time
from zoneinfo import ZoneInfo

VERSION = 'Exhaustion-Structural-Reversal-V1.0'
IST = ZoneInfo('Asia/Kolkata')
NS = 1_000_000_000
MINUTE = 60 * NS
STAGES = ('total', 'location', 'c1', 'c2', 'flow', 'quote', 'risk', 'objectives', 'final')


def number(value):
    try:
        result = float(value)
        return result if not isinstance(value, bool) and math.isfinite(result) else None
    except (TypeError, ValueError, OverflowError):
        return None


def minute_after(ns):
    """Strictly subsequent boundary, including events exactly on the boundary."""
    return (ns // MINUTE + 1) * MINUTE


def rounded(value, tick, upward):
    with localcontext() as context:
        context.prec = 50
        return (value / tick).to_integral_value(rounding=ROUND_CEILING if upward else ROUND_FLOOR) * tick


def price_plan(episode, state, quote, tick):
    """Research quote geometry only; no verified-contract claim, fill or costs."""
    with localcontext() as context:
        context.prec = 50
        q = Decimal(str(tick)); sign = episode['sign']
        entry = rounded(Decimal(str(quote['ask' if sign == 1 else 'bid'])), q, sign == 1)
        stop = rounded(Decimal(str(episode['stop_unrounded'])), q, sign == -1)
        risk = sign * (entry - stop)
        if stop <= 0 or not Decimal('.10') <= risk <= Decimal('15'):
            return None, 'RISK_GEOMETRY'
        amt, major = state['amt_5m'], state['major_liquidity']
        values = [number(amt.get(k)) for k in ('val', 'vpoc', 'vah')]
        if any(v is None or v <= 0 for v in values) or not values[0] <= values[1] <= values[2]:
            return dict(entry_reference=str(entry), structural_invalidation=str(stop), risk_points=str(risk)), 'AMT_OBJECTIVES_INVALID'
        pool = [(k, amt[k], {'context_timestamp_ms': amt['timestamp_ms']}) for k in ('val', 'vpoc', 'vah')]
        if amt.get('ib_available') is True:
            lo, hi = number(amt.get('ib_low')), number(amt.get('ib_high'))
            if lo is None or hi is None or not 0 < lo <= hi:
                return None, 'IB_OBJECTIVES_INVALID'
            pool.extend((k, amt[k], {'context_timestamp_ms': amt['timestamp_ms']}) for k in ('ib_low', 'ib_high'))
        # Unattributed prior-session levels are deliberately never used.
        for region in major['setup_candidate_regions']:
            lo, hi = number(region.get('lower_price')), number(region.get('upper_price'))
            if lo is None or hi is None or not 0 < lo <= hi or region.get('major_candidate') is not True or region.get('side') not in ('BID','ASK') or type(region.get('region_id')) is not int:
                return None, 'MAJOR_OBJECTIVE_INVALID'
            if region.get('side') == ('ASK' if sign == 1 else 'BID'):
                if lo <= entry <= hi:
                    return None, 'OPPOSING_REGION_OVERLAPS_REFERENCE'
                pool.append(('opposing_major', lo if sign == 1 else hi, dict(context_timestamp_ms=major['timestamp_ms'],region=deepcopy(region))))
        grouped = {}
        for label, value, provenance in pool:
            objective = Decimal(str(value))
            if sign * (objective - entry) <= 0:
                continue
            target = rounded(objective, q, sign == -1) - sign * q
            if target <= 0 or sign * (target - entry) <= 0:
                return None, 'OBJECTIVE_TOO_CLOSE_AFTER_ROUNDING'
            grouped.setdefault(target, []).append(dict(source=label, original_price=str(objective), provenance=provenance))
        levels = sorted(grouped, reverse=sign == -1)
        plan = dict(entry_reference=str(entry), structural_invalidation=str(stop), risk_points=str(risk),
                    exchange_tick_assumption=str(q), is_fill=False, prior_objectives='OMITTED_UNVERIFIED_ATTRIBUTION')
        if len(levels) < 2:
            return plan, 'INSUFFICIENT_OBJECTIVES'
        plan['targets'] = [dict(price=str(p), gross_rr=str(sign * (p-entry) / risk), sources=grouped[p]) for p in levels[:2]]
        return plan, None


def source_reasons(state, now_ns):
    """Only causal snapshot fields, never the retrospective exclusion mask."""
    ms = now_ns // 1_000_000
    stamps = state.get('source_timestamps_ms') or {}
    reasons = []
    for name, limit in [('book', 1500), ('flow', 2500), ('spot', 5000), ('liquidity', 2000), ('amt_5m', 15000), ('major_liquidity', 2500)]:
        stamp = stamps.get(name)
        if type(stamp) is not int or not 0 <= ms-stamp <= limit:
            reasons.append('SOURCE_NOT_CAUSAL_OR_FRESH:' + name)
    quality = state.get('data_quality') or {}
    for name in ('book','flow','spot','liquidity'):
        if (quality.get('source_status') or {}).get(name) != 'FRESH':
            reasons.append('SOURCE_STATUS_NOT_FRESH:'+name)
    if quality.get('book_crossed') is not False:
        reasons.append('BOOK_INTEGRITY')
    amt, major = state.get('amt_5m') or {}, state.get('major_liquidity') or {}
    if not (amt.get('available') is True and amt.get('status') == 'AVAILABLE' and amt.get('session_coverage') == 'OPEN_ANCHORED'):
        reasons.append('AMT_UNAVAILABLE')
    if not (major.get('available') is True and major.get('status') == 'AVAILABLE' and
            (major.get('data_quality') or {}).get('source_complete') is True and major.get('setup_candidates_complete') is True and
            isinstance(major.get('setup_candidate_regions'), list) and len(major['setup_candidate_regions']) <= 64):
        reasons.append('MAJOR_SOURCE_INCOMPLETE')
    return reasons


class Observer:
    def __init__(self, day, *, assumed_tick=None, assumption_reference=None):
        if assumed_tick is not None and (number(assumed_tick) is None or number(assumed_tick) <= 0 or not assumption_reference):
            raise ValueError('Positive explicit tick and assumption reference required')
        self.day = day
        self.tick = Decimal(str(assumed_tick)) if assumed_tick is not None else None
        self.assumption_reference = assumption_reference
        self.episodes = []
        self.active = []
        self.seen = set()
        self.clusters = set()
        self.bars = []
        self.last_bar = None
        self.last_order = None
        self.last_stream = {}
        self.quote = None
        self.tape = []
        self.pending_anchor_orders = {}
        self.event_offset = 0
        self.identity = None
        self.identity_conflict = False
        self.quarantine_until_ns = 0

    def reject(self, ep, reasons, order):
        ep.update(status='REJECTED', reasons=list(reasons), finished_order=list(order))

    def arm(self, event, anchor_order, order, state):
        eid = str(event['engine_event_id'])
        if eid in self.seen:
            return
        self.seen.add(eid)
        exhaustion = event.get('classification') == 'EXHAUSTION_CANDIDATE'
        ep = dict(id=eid, cohort='exhaustion' if exhaustion else 'control', event=deepcopy(event),
                  available_order=list(order), stages=['total'], status='PENDING', reasons=[],
                  contract_confidence='UNVERIFIED', paperplan_eligible=False,
                  cumulative_state_confidence='UNRESOLVED', assumption_reference=self.assumption_reference)
        self.episodes.append(ep)
        reasons = []
        if datetime.fromtimestamp(order[0]/NS, IST).date().isoformat() != self.day:
            reasons.append('SESSION_IDENTITY')
        clock = datetime.fromtimestamp(order[0]/NS, IST).time()
        if not time(9,20) <= clock < time(15,15):
            reasons.append('ARM_SESSION_WINDOW')
        if event.get('direction') not in ('BUY', 'SELL') or event.get('quantity_confidence') not in ('HIGH', 'MEDIUM') or event.get('causal_window_complete') is not True:
            reasons.append('EVENT_EVIDENCE_INCOMPLETE')
        if not exhaustion and 'EXHAUSTION' in event.get('active_candidate_families', ''):
            reasons.append('CONTROL_EXHAUSTION_CONTAMINATION')
        emitted = number(event.get('finalized_timestamp_ms'))
        if emitted is None or not 0 <= order[0]//1_000_000-emitted <= 10000:
            reasons.append('EVENT_AVAILABILITY')
        if anchor_order is None or tuple(anchor_order) > order:
            reasons.append('ANCHOR_ORDER_UNAVAILABLE')
        elif anchor_order[0]//1_000_000 != event.get('anchor_timestamp_ms'):
            reasons.append('ANCHOR_METADATA_MISMATCH')
        if self.identity is None:
            reasons.append('OBSERVED_IDENTITY_UNAVAILABLE')
        if self.identity_conflict:
            reasons.append('SESSION_INSTRUMENT_CHANGED')
        if order[0] < self.quarantine_until_ns:
            reasons.append('OBSERVED_GAP_POST_QUARANTINE')
        reasons += source_reasons(state, order[0])
        sign = 1 if event.get('direction') == 'SELL' else -1
        amt, major = state.get('amt_5m') or {}, state.get('major_liquidity') or {}
        extreme = number(amt.get('session_low' if sign == 1 else 'session_high'))
        price = number(event.get('event_price'))
        if extreme is None or price is None or abs(price-extreme) > 4:
            reasons.append('EXTREME_LOCATION')
        regions = []
        for r in major.get('setup_candidate_regions') or []:
            lo, hi = number(r.get('lower_price')), number(r.get('upper_price'))
            if r.get('side') != ('BID' if sign == 1 else 'ASK') or r.get('major_candidate') is not True or lo is None or hi is None or not 0 < lo <= hi or price is None:
                continue
            distance = max(lo-price, 0, price-hi)
            if distance <= 4:
                regions.append((distance, int(r['region_id']), r))
        if not regions:
            reasons.append('MAJOR_LOCATION')
        prior = [b for b in self.bars if anchor_order is not None and tuple(b['available_order']) < tuple(anchor_order) and b['bar']['end_ts_ms']*1_000_000 <= anchor_order[0]]
        if not prior:
            reasons.append('B0_UNAVAILABLE_BEFORE_ANCHOR')
        if reasons:
            self.reject(ep, reasons, order)
            return
        region = min(regions, key=lambda r: (r[0], r[1]))[2]
        b0 = prior[-1]
        if b0['bar'].get('largest_gap_ms', float('inf')) > 15000 or b0['bar'].get('closed') is not True:
            self.reject(ep, ['B0_INCOMPLETE'], order)
            return
        start = minute_after(order[0])
        cluster = (ep['cohort'], sign, region['region_id'], start)
        if cluster in self.clusters:
            self.reject(ep, ['EPISODE_CLUSTER_MEMBER'], order)
            return
        self.clusters.add(cluster)
        ep.update(sign=sign, identity=self.identity, b0=deepcopy(b0), region=deepcopy(region),
                  extreme=extreme, stop_unrounded=str(Decimal(str(extreme))-sign*Decimal('.10')),
                  boundary=b0['bar']['high' if sign == 1 else 'low'], c1_start_ns=start,
                  extreme_distance=abs(price-extreme), armed_amt=deepcopy(amt))
        ep['stop_reference'] = str(rounded(Decimal(ep['stop_unrounded']), self.tick, sign == -1)) if self.tick is not None else None
        ep['match_key'] = self.match_key(ep, state)
        ep['stages'].append('location')
        self.active.append(ep)

    def match_key(self, ep, state):
        amt = state['amt_5m']; bars = amt.get('recent_completed_bars') or []
        if len(bars) < 2:
            return None
        previous, last = bars[-2:]
        vals = [number(last.get(k)) for k in ('high','low','close')] + [number(previous.get('close'))]
        if any(v is None for v in vals):
            return None
        direction = 1 if vals[2] > vals[3] else -1 if vals[2] < vals[3] else 0
        local = datetime.fromtimestamp(ep['available_order'][0]/NS,IST)
        return [self.day, *self.identity, ep['event']['direction'],
                (local.hour*60+local.minute)//15,
                amt.get('auction_state'), direction, int((vals[0]-vals[1])//5),
                ep['event']['quantity_confidence'], min(3, int(ep['extreme_distance']))]

    def observe(self, order, kind, state, *, events=(), anchor_orders=None, quote=None):
        order = tuple(order)
        if self.last_order is not None and order <= self.last_order:
            raise ValueError('Observer requires strictly increasing original receive order')
        self.last_order = order
        ns = order[0]
        previous = self.last_stream.get(kind)
        self.last_stream[kind] = ns
        gap = previous is not None and ns-previous > 5*NS
        if gap:
            self.quarantine_until_ns = max(self.quarantine_until_ns,ns+30*NS)
        identity_changed = False
        if kind == 'futures' and quote is not None:
            identity = (str(quote.get('security_id')), str(quote.get('exchange_segment')))
            if any(v in ('None','') for v in identity):
                identity_changed = True
            else:
                identity_changed = self.identity is not None and identity != self.identity
                self.identity = identity
            self.identity_conflict = self.identity_conflict or identity_changed
            self.quote = dict(quote, source_ns=ns)
            if number(quote.get('ltp')) is not None and quote['ltp'] > 0:
                self.tape.append((ns, quote['ltp']))
        execution = state.get('execution_1m') or {}
        bar = execution.get('last_completed_bar') or {}
        new_bar = bool(kind == 'futures' and bar and bar.get('end_ts_ms') != self.last_bar)
        if new_bar:
            if bar.get('closed') is not True or bar['end_ts_ms']*1_000_000 > ns:
                raise ValueError('Future/incomplete execution bar')
            self.last_bar = bar['end_ts_ms']
            self.bars.append(dict(bar=deepcopy(bar), available_order=list(order)))
        for ep in list(self.active):
            if ep['status'] != 'PENDING':
                continue
            reasons = source_reasons(state, ns)
            if gap: reasons.append('OBSERVED_SOURCE_GAP:'+kind)
            if identity_changed: reasons.append('INSTRUMENT_IDENTITY_CHANGED')
            if kind == 'futures' and ep.get('stop_reference') is not None and self.quote and number(self.quote.get('ltp')) is not None:
                if ep['sign']*(Decimal(str(self.quote['ltp']))-Decimal(ep['stop_reference'])) <= 0:
                    reasons.append('OBSERVED_INVALIDATION_BREACH')
            if reasons:
                self.reject(ep, reasons, order)
                continue
            c1end = ep['c1_start_ns']+MINUTE
            expected_end = c1end if 'c1' not in ep['stages'] else c1end+MINUTE
            if ns > expected_end+15*NS:
                self.reject(ep, ['BAR_AVAILABILITY_DEADLINE'], order)
                continue
            if not new_bar or bar['end_ts_ms']*1_000_000 < expected_end:
                continue
            stage = 'c1' if 'c1' not in ep['stages'] else 'c2'
            if bar['end_ts_ms']*1_000_000 != expected_end or bar['start_ts_ms']*1_000_000 != expected_end-MINUTE or bar.get('largest_gap_ms', float('inf')) > 15000:
                self.reject(ep, ['CONFIRMATION_BAR_MISSING_OR_GAPPED'], order)
                continue
            if self.tick is None:
                self.reject(ep, ['EXCHANGE_TICK_UNAVAILABLE'], order)
                continue
            boundary = Decimal(str(ep['boundary']))+ep['sign']*self.tick
            if number(bar.get('close')) is None or ep['sign']*(Decimal(str(bar['close']))-boundary) < 0:
                self.reject(ep, [stage.upper()+'_STRUCTURE_NOT_CONFIRMED'], order)
                continue
            ep[stage] = dict(bar=deepcopy(bar), available_order=list(order))
            ep['stages'].append(stage)
            if stage == 'c2':
                self.decide(ep, state, order)
        self.active = [ep for ep in self.active if ep['status']=='PENDING']
        for event in events:
            self.arm(event, (anchor_orders or {}).get(str(event['engine_event_id'])), order, state)

    def decide(self, ep, state, order):
        ns = order[0]; execution = state['execution_1m']; flow = execution.get('flow_window') or {}
        ep['decision_order'] = list(order)
        if datetime.fromtimestamp(ns/NS, IST).time() >= time(15,15):
            self.reject(ep, ['DECISION_SESSION_WINDOW'], order); return
        if not (execution.get('available') is True and execution.get('status') == 'AVAILABLE' and
                type(execution.get('timestamp_ms')) is int and 0 <= ns//1_000_000-execution['timestamp_ms'] <= 5000 and
                flow.get('ready') is True and number(flow.get('directional_observations')) is not None and flow['directional_observations'] >= 5 and
                number(flow.get('imbalance')) is not None and ep['sign']*flow['imbalance'] >= .20):
            self.reject(ep, ['OPPOSING_FLOW_NOT_CONFIRMED'], order); return
        ep['stages'].append('flow')
        quote = self.quote or {}; bid, ask = number(quote.get('bid')), number(quote.get('ask'))
        if not (state.get('spread_status') == 'NORMAL' and not (execution.get('data_quality') or {}).get('flags') and
                bid is not None and ask is not None and 0 < bid < ask and Decimal(str(ask))-Decimal(str(bid)) < Decimal('.50') and
                0 <= ns-quote.get('source_ns', -10*NS) <= 2.5*NS and self.identity == ep['identity']):
            self.reject(ep, ['QUOTE_OR_EXECUTION_QUALITY'], order); return
        ep['stages'].append('quote')
        plan, reason = price_plan(ep, state, quote, self.tick)
        if reason == 'RISK_GEOMETRY':
            self.reject(ep, [reason], order); return
        ep['stages'].append('risk')
        if reason:
            self.reject(ep, [reason], order); return
        ep['stages'] += ['objectives','final']
        ep.update(status='EXPLORATORY_RESEARCH_CANDIDATE', plan=plan, reference_ltp=state.get('futures'),
                  finished_order=list(order), decision_sources=deepcopy(state.get('source_timestamps_ms')))

    def finish(self):
        for ep in self.active:
            self.reject(ep, ['END_OF_STREAM_BEFORE_CONFIRMATION'], self.last_order)
        self.active.clear()

    def on_record(self, record, replay):
        order = record.sort_key()
        for pending in replay.event_engine.pending:
            self.pending_anchor_orders[str(pending.engine_event_id)] = pending._replay_anchor_order
        emitted = replay._event_records[self.event_offset:]
        self.event_offset = len(replay._event_records)
        anchors = {str(e['engine_event_id']): self.pending_anchor_orders.pop(str(e['engine_event_id']), None) for e in emitted}
        packet = record.payload
        quote = {k:packet.get(v) for k,v in [('security_id','security_id'),('exchange_segment','exchange_segment'),('ltp','ltp'),('bid','best_bid_price'),('ask','best_ask_price')]}
        # Non-futures callbacks with no arm or emission need only advance clocks.
        # Do not repeatedly materialize large analytical snapshots while idle.
        state = replay.feature_engine.snapshot(record.timestamp_ms, record=False) if self.active or emitted or record.kind=='futures' else {}
        self.observe(order, record.kind, state, events=emitted, anchor_orders=anchors,
                     quote=quote if record.kind == 'futures' else None)


def intersects(spans, start, end):
    return any(a <= end and b > start for a,b in spans)


def results(observer, quality):
    """Posthoc qualification, deterministic controls/outcomes; never feed back."""
    spans = quality['common_union']; episodes = deepcopy(observer.episodes)
    byid = {ep['id']:ep for ep in episodes}
    for ep in episodes:
        end = ep.get('decision_order', ep['finished_order'])[0]
        start = min(ep['available_order'][0]-32*NS, ep.get('b0',{}).get('bar',{}).get('start_ts_ms', ep['available_order'][0]//1_000_000)*1_000_000)
        ep['local_source_qualified'] = not intersects(spans, start, end)
        ep['stateful_qualified'] = False  # No independent cumulative-state certification supplied.
    cases = sorted((ep for ep in episodes if ep['cohort']=='exhaustion' and 'location' in ep['stages']), key=lambda e:(e['available_order'],e['id']))
    controls = [ep for ep in episodes if ep['cohort']=='control' and 'location' in ep['stages']]
    used = set(); matches=[]
    for case in cases:
        eligible = [ep for ep in controls if ep['id'] not in used and case['match_key'] is not None and ep['match_key']==case['match_key']]
        eligible.sort(key=lambda ep:(abs(ep['available_order'][0]-case['available_order'][0]), ep['available_order'],ep['id']))
        selected = eligible[:3];used.update(ep['id'] for ep in selected)
        matches.append(dict(case_id=case['id'], control_ids=[ep['id'] for ep in selected], status='MATCHED' if selected else 'UNMATCHED', basis='ARM_TIME_ONLY_NOT_CONFIRMATION_OR_OUTCOME'))
    tape = observer.tape; times=[t for t,p in tape]; outcomes=[]
    close = int(datetime.fromisoformat(observer.day+'T15:30:00+05:30').timestamp()*NS)
    for ep in episodes:
        if ep['status'] != 'EXPLORATORY_RESEARCH_CANDIDATE':continue
        d=ep['decision_order'][0]
        for horizon in (30,120,300):
            target=d+horizon*NS;i=bisect.bisect_left(times,target);reasons=[]
            if i==len(tape):reasons.append('HORIZON_MISSING')
            elif tape[i][0]>target+10*NS:reasons.append('ENDPOINT_LAG_GT_10S')
            end=tape[i][0] if i<len(tape) else target
            if end>=close:reasons.append('OUTSIDE_AMT_SESSION')
            if intersects(spans,d-32*NS,end):reasons.append('SOURCE_EXCLUSION')
            if not ep['local_source_qualified']:reasons.append('DECISION_HISTORY_EXCLUDED')
            if number(ep.get('reference_ltp')) is None:reasons.append('REFERENCE_UNAVAILABLE')
            outcomes.append(dict(id=ep['id'], horizon_s=horizon, decision_order=ep['decision_order'], endpoint_ns=end if i<len(tape) else None,
                                 censor_reasons=reasons, signed_ltp_points=None if reasons else ep['sign']*(tape[i][1]-ep['reference_ltp']),
                                 stateful_qualified=False, contract_confidence='UNVERIFIED', is_pnl=False))
    overlap_pairs = {}
    for horizon in (30,120,300):
        rows=[row for row in outcomes if row['horizon_s']==horizon]
        pairs=0
        for row in rows:
            start=row['decision_order'][0];end=start+horizon*NS
            row['overlap_ids']=[other['id'] for other in rows if other is not row and other['decision_order'][0]<end and other['decision_order'][0]+horizon*NS>start]
            row['subsequent_exhaustion_ids']=[ep['id'] for ep in episodes if ep['cohort']=='exhaustion' and start<ep['available_order'][0]<=end]
            pairs+=len(row['overlap_ids'])
        overlap_pairs[str(horizon)]=pairs//2
    funnels={};rejections={}
    for cohort in ('exhaustion','control'):
        rows=[ep for ep in episodes if ep['cohort']==cohort]
        funnels[cohort]={stage:sum(stage in ep['stages'] for ep in rows) for stage in STAGES}
        rejections[cohort]=dict(Counter(reason for ep in rows for reason in ep['reasons']))
        assert sum(ep['status']=='REJECTED' for ep in rows)+funnels[cohort]['final']==len(rows)
    return dict(version=VERSION, funnels=funnels, rejection_reasons=rejections, episodes=episodes, matches=matches, outcomes=outcomes,
                qualified_research_candidates=0, paperplan_eligible=0, qualification='PARTIAL_EXPLORATORY_ONLY',overlap_pairs_by_horizon=overlap_pairs,
                assumptions=dict(exchange_tick=str(observer.tick) if observer.tick else None, reference=observer.assumption_reference,
                                 contract_status='UNVERIFIED', expiry_lot_provenance='UNVERIFIED', costs='NOT_MODELED'),
                controls='Up to3 without replacement; exact predeclared strata; no fallback; overlaps retained, not independent trials')


def main(argv=None):
    from backend.replay_engine import ReplayConfig, ReplayEngineV1, merge_records
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--date', required=True)
    parser.add_argument('--data-root', type=Path, required=True)
    parser.add_argument('--quality-report', type=Path, required=True)
    parser.add_argument('--quality-manifest', type=Path, required=True)
    parser.add_argument('--output-dir', type=Path, required=True)
    parser.add_argument('--assumed-exchange-tick')
    parser.add_argument('--assumption-reference')
    args=parser.parse_args(argv)
    day=datetime.fromisoformat(args.date).date();root=args.data_root;out=args.output_dir
    quality=json.loads(args.quality_report.read_text(encoding='utf-8'))
    if not isinstance(quality.get('common_union'),list) or not quality.get('source_metrics'):
        raise ValueError('Retained Issue #5/#8 quality report with common_union/source_metrics required')
    for stream in quality['source_metrics'].values():
        if datetime.fromtimestamp(stream['first_ns']/NS,IST).date()!=day or datetime.fromtimestamp(stream['last_ns']/NS,IST).date()!=day:
            raise ValueError('Quality evidence date mismatch')
    if out.exists():raise ValueError('Use a new private output directory; retained evidence is never overwritten')
    # Guard against choosing any source directory as an output destination.
    if root.resolve()==out.resolve() or root.resolve() in out.resolve().parents:
        raise ValueError('Output must be outside the historical data root')
    observer=Observer(args.date,assumed_tick=args.assumed_exchange_tick,assumption_reference=args.assumption_reference)
    cfg=ReplayConfig(date=args.date,depth_dir=root/'depth_200'/day.strftime('%Y/%m/%d'),futures_dir=root/'futures_full'/day.strftime('%Y/%m/%d'),
                     spot_dir=root/'spot'/day.strftime('%Y/%m/%d'),start_time=time(9,15),end_time=time(15,40),warmup_minutes=0,write_zone_updates=False,prune_time_partition_files=True)
    stats=Counter();records,manifest=merge_records(cfg,stats)
    if not all(manifest.get(k) for k in ('depth_files','futures_files','spot_files')):raise ValueError('All three streams are required')
    paths=[Path(p) for k in ('depth_files','futures_files','spot_files') for p in manifest[k]]
    inventory={str(p):[p.stat().st_size,p.stat().st_mtime_ns] for p in paths}
    retained=json.loads(args.quality_manifest.read_text(encoding='utf-8'))
    expected=retained.get('inventory',retained.get('source_inventory',{}))
    if not expected or inventory != expected:
        raise ValueError('Quality manifest does not bind the exact replay source inventory')
    out.mkdir(parents=True);started=wall_time.monotonic();last=started
    source=Path(__file__).read_bytes();source_hash=hashlib.sha256(source).hexdigest()
    (out/'observer_source.py').write_bytes(source)
    replay=ReplayEngineV1(retain_zone_update_records=False,fast_zone_archive=True)
    def callback(record,engine):
        nonlocal last
        observer.on_record(record,engine)
        if wall_time.monotonic()-last>=30:
            last=wall_time.monotonic();progress=dict(at_ist=datetime.fromtimestamp(record.sort_key()[0]/NS,IST).isoformat(),elapsed_s=round(last-started,1),events=len(observer.episodes),armed=len(observer.active))
            (out/'progress.json').write_text(json.dumps(progress),encoding='utf-8');print(json.dumps(progress),flush=True)
    summary=replay.run(records,write_zone_updates=False,on_record=callback)
    observer.finish()
    if any([p.stat().st_size,p.stat().st_mtime_ns]!=inventory[str(p)] for p in paths):raise ValueError('Source inventory changed during replay')
    result=results(observer,quality)
    for name in ('episodes','matches','outcomes'):
        with gzip.open(out/(name+'.jsonl.gz'),'wt',encoding='utf-8') as f:
            for row in result.pop(name):f.write(json.dumps(row,default=str)+'\n')
    result.update(runtime_s=round(wall_time.monotonic()-started,3),source_stats=dict(stats),replay_summary=summary,
                  end_finalized_events_not_evaluated=len(replay._event_records)-observer.event_offset,prior_session='NOT_SEEDED',source_inventory_unchanged=True)
    (out/'summary.json').write_text(json.dumps(result,indent=2,default=str),encoding='utf-8')
    (out/'manifest.json').write_text(json.dumps(dict(source_manifest=manifest,source_inventory=inventory,
        observer_sha256=source_hash,quality_report=str(args.quality_report),
        quality_sha256=hashlib.sha256(args.quality_report.read_bytes()).hexdigest(),quality_manifest_sha256=hashlib.sha256(args.quality_manifest.read_bytes()).hexdigest()),indent=2),encoding='utf-8')
    print(json.dumps(dict(completed=True,funnels=result['funnels'],runtime_s=result['runtime_s'])),flush=True)


if __name__=='__main__':main()
