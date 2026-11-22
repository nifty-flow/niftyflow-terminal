"""Detached five-session research audit of frozen AMT plans.

Read-only source and V1.13 cache inspection. Outputs live under outputs/ and
never become paper fills, live decisions, or replacement replay caches.
"""
from __future__ import annotations

import argparse
import csv
import json
import math
from bisect import bisect_right
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from statistics import mean, median

from backend.replay_engine import (iter_depth_books, iter_futures_packets,
                                   list_parquet_files)
from backend.replay_trade_quality import (EntryScreen, OpportunityLedger,
                                          evaluate_entry, first_entry_quote,
                                          quote_integrity)
from backend.replay_timeline import ReplayCache, _json_unpack

IST = timezone(timedelta(hours=5, minutes=30))
DAYS = [f'2026-11-{d:02d}' for d in range(16, 21)]
WINDOWS = (15, 30, 45)
GAPS = (2_500, 5_000, 10_000)
SCREENS = {
    'STRUCTURAL': EntryScreen(),
    'DETERIORATION_10': EntryScreen(max_deterioration_fraction=.10),
    'DETERIORATION_25': EntryScreen(max_deterioration_fraction=.25),
    'DETERIORATION_50': EntryScreen(max_deterioration_fraction=.50),
    'SPREAD_10': EntryScreen(max_spread_risk_fraction=.10),
    'SPREAD_25': EntryScreen(max_spread_risk_fraction=.25),
    'SPREAD_50': EntryScreen(max_spread_risk_fraction=.50),
    'REWARD_50': EntryScreen(min_reward_remaining_fraction=.50),
    'REWARD_75': EntryScreen(min_reward_remaining_fraction=.75),
    # Predefined illustrative combination, not a selected production default.
    'COMBINED_25_25_75': EntryScreen(.25, .25, .75),
}


def number(value):
    try:
        value = float(value)
        return value if math.isfinite(value) else None
    except (TypeError, ValueError):
        return None


def local(ms):
    return datetime.fromtimestamp(ms / 1_000, IST).strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]


def percentile(values, p):
    if not values:
        return None
    ordered = sorted(values)
    index = (len(ordered) - 1) * p
    lower, upper = math.floor(index), math.ceil(index)
    return round(ordered[lower] + (ordered[upper] - ordered[lower]) * (index - lower), 4)


def save_csv(path, rows):
    rows = list(rows)
    if not rows:
        return
    headers = list(dict.fromkeys(key for row in rows for key in row))
    with path.open('w', encoding='utf-8-sig', newline='') as handle:
        writer = csv.DictWriter(handle, fieldnames=headers, extrasaction='ignore')
        writer.writeheader()
        for row in rows:
            writer.writerow({key: json.dumps(value, sort_keys=True) if isinstance(value, (list, dict))
                             else value for key, value in row.items()})


def time_band(ts):
    t = datetime.fromtimestamp(ts / 1_000, IST).time()
    if t.hour < 10 or (t.hour == 10 and t.minute < 15): return '09:15-10:15'
    if t.hour < 11 or (t.hour == 11 and t.minute < 30): return '10:15-11:30'
    if t.hour < 13: return '11:30-13:00'
    if t.hour < 14 or (t.hour == 14 and t.minute < 30): return '13:00-14:30'
    if t.hour < 15 or (t.hour == 15 and t.minute < 25): return '14:30-15:25'
    return '15:25-15:40'


def spread_stats(date, cohort, name, spreads, tick, total, valid, missing, locked, crossed, outside,
                 depth_mismatch=0, tick_mismatch=0):
    return dict(date=date, cohort=cohort, band=name, observations=total, valid_bbo=valid,
                missing_or_partial=missing, locked_bbo=locked, crossed_bbo=crossed,
                ltp_outside_bbo=outside, depth_top_mismatch=depth_mismatch,
                off_tick_bbo=tick_mismatch, min_points=min(spreads) if spreads else None,
                median_points=round(median(spreads), 4) if spreads else None,
                mean_points=round(mean(spreads), 4) if spreads else None,
                p90_points=percentile(spreads, .90), p95_points=percentile(spreads, .95),
                p99_points=percentile(spreads, .99), max_points=max(spreads) if spreads else None,
                median_ticks=round(median(spreads) / tick, 4) if spreads else None,
                p95_ticks=round(percentile(spreads, .95) / tick, 4) if spreads else None,
                max_ticks=round(max(spreads) / tick, 4) if spreads else None,
                exchange_tick=tick)


def _depth_extrema(depth):
    if depth is None:
        return None, None, None, None
    bids, asks = [], []
    try:
        for row in depth:
            if not isinstance(row, dict):
                continue
            bid, ask = number(row.get('bid_price')), number(row.get('ask_price'))
            if bid is not None and bid > 0: bids.append(bid)
            if ask is not None and ask > 0: asks.append(ask)
        first = depth[0] if len(depth) and isinstance(depth[0], dict) else {}
        return max(bids) if bids else None, min(asks) if asks else None, number(first.get('bid_price')), number(first.get('ask_price'))
    except (TypeError, IndexError):
        return None, None, None, None


def _input_files(folder, prefix):
    files = list_parquet_files(folder, prefix)
    if not files:
        raise ValueError(f'RECORDED_INPUT_MISSING:{folder}')
    return files


def load_quotes(day, data_root, contract):
    year, month, date = day.split('-')
    files = _input_files(data_root / 'futures_full' / year / month / date, 'futures_')
    import pyarrow.parquet as pq
    file_spans = []
    ordinal = 0
    for path in files:
        count = pq.ParquetFile(path).metadata.num_rows
        file_spans.append((ordinal + 1, ordinal + count, path))
        ordinal += count
    quotes = []
    stats = Counter()
    previous_volume = None
    for rec in iter_futures_packets(files, stats):
        payload = rec.payload
        if datetime.fromtimestamp(rec.timestamp_ms/1000, IST).date().isoformat() != day:
            continue
        bid, ask = number(payload.get('best_bid_price')), number(payload.get('best_ask_price'))
        ltp = number(payload.get('ltp'))
        row = dict(ts=rec.timestamp_ms, ns=rec.source_timestamp_ns,
                   ordinal=rec.sequence, bid=bid, ask=ask, ltp=ltp,
                   security_id=str(payload.get('security_id')),
                   exchange_segment=payload.get('exchange_segment'),
                   volume=number(payload.get('volume')),
                   ltq=payload.get('ltq'), ltt=payload.get('ltt'))
        row['counter_decrease'] = (previous_volume is not None and row['volume'] is not None
                                   and row['volume'] < previous_volume)
        if row['volume'] is not None:
            previous_volume = row['volume']
        row['quote_status'] = quote_integrity(row, contract)
        depth_bid, depth_ask, first_bid, first_ask = _depth_extrema(payload.get('depth'))
        row.update(depth_bid=depth_bid, depth_ask=depth_ask,
                   first_bid=first_bid, first_ask=first_ask,
                   depth_top_mismatch=bool(depth_bid is not None and bid is not None and abs(depth_bid-bid)>1e-6 or
                                           depth_ask is not None and ask is not None and abs(depth_ask-ask)>1e-6),
                   first_row_mismatch=bool(first_bid is not None and depth_bid is not None and abs(first_bid-depth_bid)>1e-6 or
                                           first_ask is not None and depth_ask is not None and abs(first_ask-depth_ask)>1e-6))
        raw = payload.get('raw_payload')
        raw_bid, raw_ask, _, _ = _depth_extrema(raw.get('depth') if isinstance(raw,dict) else None)
        row['raw_depth_mismatch'] = bool(raw_bid is not None and depth_bid is not None and abs(raw_bid-depth_bid)>1e-6 or
                                         raw_ask is not None and depth_ask is not None and abs(raw_ask-depth_ask)>1e-6)
        tick = contract['tick']
        row['off_tick'] = any(v is not None and abs(v/tick-round(v/tick)) > 1e-5 for v in (bid, ask))
        row['ltp_outside'] = (bid is not None and ask is not None and ltp is not None and
                              (ltp < bid-1e-6 or ltp > ask+1e-6))
        row['spread'] = round(ask-bid, 4) if row['quote_status']=='VALID_RECORDED_BBO' else None
        file = next((p for first,last,p in file_spans if first <= rec.sequence <= last), None)
        row['source_file'] = str(file.resolve()) if file else None
        row['source_file_row'] = rec.sequence - next((first for first,last,p in file_spans if first<=rec.sequence<=last), rec.sequence)
        quotes.append(row)
    if any(b['ns'] < a['ns'] for a,b in zip(quotes,quotes[1:])):
        raise ValueError(f'RECEIVE_ORDER_REVERSED:{day}')
    if set((q['security_id'],q['exchange_segment']) for q in quotes) != {(str(contract['security_id']),contract['exchange_segment'])}:
        raise ValueError(f'CONTRACT_IDENTITY_MISMATCH:{day}')
    return quotes, files, stats


def align_dom(day, data_root, quotes, entry_ordinals):
    """Legacy latest-side DOM is diagnostic only, never substituted for Full BBO."""
    year, month, date = day.split('-')
    files = _input_files(data_root / 'depth_200' / year / month / date, 'depth200_')
    stats = Counter()
    books = iter(iter_depth_books(files, stats, mode='legacy'))
    nxt = next(books, None)
    latest = None
    aligned = 0; same = 0; diffs = []
    for q in quotes:
        while nxt is not None and nxt.source_timestamp_ns <= q['ns']:
            latest = nxt
            nxt = next(books, None)
        if latest is None:
            continue
        book = latest.payload
        age = (q['ns'] - latest.source_timestamp_ns) / 1_000_000
        pair_skew = abs(book['bid_packet_ts'] - book['ask_packet_ts'])
        if q['ordinal'] in entry_ordinals:
            q.update(dom_bid=book['best_bid'], dom_ask=book['best_ask'],
                     dom_age_ms=round(age, 3), dom_pair_skew_ms=pair_skew,
                     dom_snapshot_id=book['snapshot_id'])
        if 0 <= age <= 1_000 and pair_skew <= 1_500 and q['spread'] is not None:
            aligned += 1
            dom_spread = book['best_ask'] - book['best_bid']
            diffs.append(round(q['spread']-dom_spread, 4))
            if abs(q['bid']-book['best_bid'])<1e-6 and abs(q['ask']-book['best_ask'])<1e-6:
                same += 1
    return dict(legacy_dom_books=stats['depth_snapshots'], aligned_within_1s=aligned,
                exact_bbo_matches=same, median_spread_difference=round(median(diffs),4) if diffs else None,
                p95_abs_spread_difference=percentile([abs(x) for x in diffs],.95))


def _session_clock(day, hour, minute, second=0, ms=0):
    return int(datetime.fromisoformat(f'{day}T{hour:02d}:{minute:02d}:{second:02d}.{ms:03d}')
               .replace(tzinfo=IST).timestamp() * 1000)


def _gap_bar_status(start, end, stop, tp1, side, bars):
    overlapping = sorted((b for b in bars if b['start_ts_ms'] < end and b['end_ts_ms'] > start),
                         key=lambda b:b['start_ts_ms'])
    if not overlapping:
        return 'BAR_EVIDENCE_UNAVAILABLE'
    covered=start
    for bar in overlapping:
        if bar['start_ts_ms']>covered:
            return 'BAR_EVIDENCE_UNAVAILABLE'
        covered=max(covered,bar['end_ts_ms'])
    if covered<end:
        return 'BAR_EVIDENCE_UNAVAILABLE'
    # Completed candle ranges identify possible touches, never their sequence.
    if any((b['low'] <= stop or b['high'] >= tp1) if side == 1 else
           (b['high'] >= stop or b['low'] <= tp1) for b in overlapping):
        return 'POSSIBLE_BARRIER_INSIDE_GAP'
    return 'NO_OBSERVED_LTP_BARRIER_IN_COMPLETED_BAR'


def _sensitivity(plan, quotes, times, contract, bars, minutes, gap_ms):
    signal = plan['timestamp_ms']; day = plan['session_date']
    side = 1 if plan['direction'] == 'LONG' else -1
    stop, tp1 = plan['stop_loss'], plan['target_1']
    tick = contract['tick']; cutoff = _session_clock(day,15,25)
    preclose = _session_clock(day,15,24,57,500)
    result = dict(plan_id=plan['plan_id'],date=day,holding_minutes=minutes,
                  gap_ms=gap_ms,outcome='NOT_ENTERED',reason=None,
                  gap_assumption_count=0,first_relaxed_gap_ms=None,
                  entry_ts=None,exit_ts=None,entry_price=None,exit_price=None,
                  gross_r=None,tp2_status='TP2_NOT_DEFINED' if plan.get('target_2') is None else 'TP2_OUTCOME_UNKNOWN')
    if signal >= preclose:
        result['reason']='ENTRY_AFTER_PRECLOSE'; return result
    idx = bisect_right(times, signal)
    if idx >= len(quotes) or quotes[idx]['ts'] > min(signal+2_500,preclose-1):
        result['reason']='ENTRY_QUOTE_MISSING'; return result
    first=quotes[idx]
    status=quote_integrity(first,contract)
    if status!='VALID_RECORDED_BBO':
        result['reason']=status; return result
    entry=(first['ask'] if side==1 else first['bid'])+side*tick
    if side*(entry-stop)<=0 or side*(tp1-entry)<=0:
        result['reason']='ENTRY_GEOMETRY_INVALID'; return result
    result.update(outcome='UNKNOWN_EXIT',reason='RESPONSE_INCOMPLETE',
                  entry_ts=first['ts'],entry_price=round(entry,4))
    denominator=side*(entry-(stop-side*2*tick))
    deadline=min(first['ts']+minutes*60_000,preclose)
    last=first['ts']; recent_barrier=''
    for j in range(idx+1,len(quotes)):
        q=quotes[j]; ts=q['ts']; elapsed=ts-last
        if elapsed>gap_ms:
            result['reason']='QUOTE_GAP_GT_ASSUMPTION'; break
        if elapsed>2_500:
            bar_status=_gap_bar_status(last,ts,stop,tp1,side,bars)
            if bar_status=='POSSIBLE_BARRIER_INSIDE_GAP':
                result.update(outcome='AMBIGUOUS_OUTCOME',reason=bar_status,exit_ts=ts);break
            if bar_status=='BAR_EVIDENCE_UNAVAILABLE':
                result.update(reason=bar_status,exit_ts=ts);break
            result['gap_assumption_count']+=1
            if result['first_relaxed_gap_ms'] is None:result['first_relaxed_gap_ms']=elapsed
        if ts>=cutoff:
            result.update(reason='HARD_CUTOFF_QUOTE_MISSING',exit_ts=cutoff);break
        status=quote_integrity(q,contract)
        if status!='VALID_RECORDED_BBO':
            result.update(reason=status,exit_ts=ts);break
        if q['counter_decrease']:
            result.update(reason='COUNTER_ANOMALY_BASELINE',exit_ts=ts);break
        executable=q['bid'] if side==1 else q['ask']
        if side*(executable-stop)<=0:
            kind='SL_FIRST';level=stop
        elif side*(executable-tp1)>=0:
            kind='TP1_FIRST';level=tp1
        elif ts>=deadline:
            kind='SESSION_CUTOFF' if deadline==preclose else 'TIME_EXIT';level=None
        else:
            last=ts;continue
        observed=(min(level,executable) if side==1 else max(level,executable)) if level is not None else executable
        fill=observed-side*2*tick
        result.update(outcome=kind,reason=None,exit_ts=ts,exit_price=round(fill,4),
                      gross_r=round(side*(fill-entry)/denominator,4))
        if kind=='TP1_FIRST' and plan.get('target_2') is not None:
            # Informational objective only; a one-lot policy has exited at TP1.
            end=ts; target2=plan['target_2']
            for later in quotes[j:]:
                if later['ts']-end>gap_ms or later['ts']>=cutoff or quote_integrity(later,contract)!='VALID_RECORDED_BBO':
                    break
                px=later['bid'] if side==1 else later['ask']
                if side*(px-stop)<=0:
                    result['tp2_status']='SL_AFTER_TP1';break
                if side*(px-target2)>=0:
                    result['tp2_status']='TP2_REACHED';break
                if later['ts']>=deadline:
                    result['tp2_status']='TP2_NOT_REACHED';break
                end=later['ts']
        elif kind=='SL_FIRST' and plan.get('target_2') is not None:
            result['tp2_status']='TP2_NOT_REACHED'
        break
    return result


def _summary(rows):
    rows=list(rows)
    counts=Counter(r['outcome'] for r in rows)
    resolved=[r['gross_r'] for r in rows if r.get('gross_r') is not None]
    return dict(plans=len(rows),conditional_entries=sum(r.get('entry_ts') is not None for r in rows),
                tp1_first=counts['TP1_FIRST'],sl_first=counts['SL_FIRST'],
                tp2_reached=sum(r.get('tp2_status')=='TP2_REACHED' for r in rows),
                time_exit=counts['TIME_EXIT'],session_cutoff=counts['SESSION_CUTOFF'],
                unknown=counts['UNKNOWN_EXIT']+counts['AMBIGUOUS_OUTCOME'],
                ambiguous=counts['AMBIGUOUS_OUTCOME'],not_entered=counts['NOT_ENTERED'],
                resolved=len(resolved),mean_resolved_gross_r=round(mean(resolved),4) if resolved else None,
                median_resolved_gross_r=round(median(resolved),4) if resolved else None,
                resolved_coverage=round(len(resolved)/sum(r.get('entry_ts') is not None for r in rows),4)
                if any(r.get('entry_ts') is not None for r in rows) else 0)


def _scenario(label, included, old_rows, decisions, opportunities, *, unique=False):
    retained=[p for p in included]
    if unique:
        chosen={}
        for p in sorted(retained,key=lambda x:(x['timestamp_ms'],x['plan_id'])):
            oid=opportunities[p['plan_id']]['opportunity_id']
            if oid not in chosen:
                chosen[oid]=p
        retained=list(chosen.values())
    ids={p['plan_id'] for p in retained}
    selected=[old_rows[p['plan_id']] for p in retained]
    baseline_tp={p for p,r in old_rows.items() if r['outcome']=='TP1_FIRST'}
    baseline_sl={p for p,r in old_rows.items() if r['outcome']=='SL_FIRST'}
    baseline_unknown={p for p,r in old_rows.items() if r['outcome']=='UNKNOWN_EXIT'}
    reasons=Counter(reason for pid,d in decisions.items() if pid in old_rows and pid not in ids
                    for reason in d.get('reasons',[]))
    row=dict(scenario=label,original_plans=len(old_rows),retained_candidates=len(retained),
             rejected_candidates=len(old_rows)-len(retained),rejection_reasons=dict(reasons),
             unique_opportunities=len({opportunities[p['plan_id']]['opportunity_id'] for p in retained}),
             favorable_removed=len(baseline_tp-ids),unfavorable_removed=len(baseline_sl-ids),
             unknown_removed=len(baseline_unknown-ids),**_summary(selected))
    return row,retained


def _one_active(plans, old_rows):
    selected=[];blocked_day=None;busy_until=-1
    for p in sorted(plans,key=lambda x:(x['timestamp_ms'],x['plan_id'])):
        r=old_rows[p['plan_id']]
        if p['session_date']==blocked_day or p['timestamp_ms']<busy_until:
            continue
        if r['outcome']=='NOT_ENTERED':continue
        selected.append(p['plan_id'])
        if r['outcome']=='UNKNOWN_EXIT':blocked_day=p['session_date']
        elif r.get('exit_ts'):busy_until=r['exit_ts']
    known=[old_rows[pid]['gross_r'] for pid in selected if old_rows[pid].get('gross_r') is not None]
    return dict(selected=len(selected),unknown_selected=sum(old_rows[p]['outcome']=='UNKNOWN_EXIT' for p in selected),
                known_resolved_gross_r_sum=round(sum(known),4),complete_portfolio_r=None)


def _read_bars(cache_path):
    cache=ReplayCache.open(Path(cache_path))
    try:
        return [_json_unpack(blob) for (blob,) in cache.conn.execute(
            'SELECT payload FROM chart_bars WHERE interval_ms=60000 ORDER BY start_ts')]
    finally:
        cache.close()


def _cohort_stats(day, name, band, rows, contract):
    statuses=Counter(q['quote_status'] for q in rows)
    spreads=[q['spread'] for q in rows if q['spread'] is not None]
    return spread_stats(day,name,band,spreads,contract['tick'],len(rows),
                        statuses['VALID_RECORDED_BBO'],
                        statuses['QUOTE_EVIDENCE_UNAVAILABLE'],statuses['LOCKED_BOOK'],
                        statuses['CROSSED_BOOK'],sum(q['ltp_outside'] for q in rows),
                        sum(q['depth_top_mismatch'] for q in rows),sum(q['off_tick'] for q in rows))


def _raw_entry(row):
    """Read the exact recorded row again, independently of normalized quote data."""
    import pandas as pd
    raw=pd.read_parquet(row['source_file']).iloc[int(row['source_file_row'])]
    depth_bid,depth_ask,first_bid,first_ask=_depth_extrema(raw.get('depth'))
    payload=raw.get('raw_payload')
    wire_bid,wire_ask,wire_first_bid,wire_first_ask=_depth_extrema(
        payload.get('depth') if isinstance(payload,dict) else None)
    return dict(raw_received_at=str(raw.get('received_at')),
                raw_packet_type=raw.get('packet_type'),
                raw_security_id=str(raw.get('security_id')),
                raw_exchange_segment=raw.get('exchange_segment'),
                raw_ltp=number(raw.get('ltp')),
                raw_stored_bid=number(raw.get('best_bid_price')),
                raw_stored_ask=number(raw.get('best_ask_price')),
                raw_depth_best_bid=depth_bid,raw_depth_best_ask=depth_ask,
                raw_depth_first_bid=first_bid,raw_depth_first_ask=first_ask,
                raw_wire_depth_best_bid=wire_bid,raw_wire_depth_best_ask=wire_ask,
                raw_wire_depth_first_bid=wire_first_bid,raw_wire_depth_first_ask=wire_first_ask)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--data-root',type=Path,required=True)
    parser.add_argument('--frozen-json',type=Path,default=Path('niftyflow_2026-11-16_to_20_research_plans.json'))
    parser.add_argument('--baseline-audit',type=Path,default=Path('outputs/niftyflow_trade_outcome_audit/audit_intermediate.json'))
    parser.add_argument('--output',type=Path,default=Path('outputs/niftyflow_trade_quality_v1'))
    args=parser.parse_args()
    args.output.mkdir(parents=True,exist_ok=True)
    frozen=json.loads(args.frozen_json.read_text(encoding='utf-8'))
    plans=[json.loads(item['raw_plan_json']) for item in frozen]
    baseline=json.loads(args.baseline_audit.read_text(encoding='utf-8'))
    if len(plans)!=136 or len({p['plan_id'] for p in plans})!=136:
        raise ValueError('FROZEN_PLAN_IDENTITY_MISMATCH')
    old30={r['plan_id']:r for r in baseline['outcomes'] if r['holding_minutes']==30}
    if set(old30)!={p['plan_id'] for p in plans}:
        raise ValueError('BASELINE_AUDIT_PLAN_MISMATCH')
    provenance=[];spreads=[];gap_rows=[];quality_rows=[];opportunity_rows=[]
    quote_by_day={};bars_by_day={};verification={};ld=OpportunityLedger()
    for day in DAYS:
        print('READING',day,flush=True)
        contract=baseline['day_metadata'][day]['contract']
        if contract['security_id']!='61471' or contract['tick']<=0:
            raise ValueError(f'CONTRACT_PROVENANCE_MISMATCH:{day}')
        day_plans=sorted((p for p in plans if p['session_date']==day),key=lambda p:(p['timestamp_ms'],p['plan_id']))
        quotes,files,stats=load_quotes(day,args.data_root,contract)
        times=[q['ts'] for q in quotes]
        index={q['ordinal']:q for q in quotes}
        entry_ordinals={old30[p['plan_id']]['entry_quote_ordinal'] for p in day_plans
                        if old30[p['plan_id']]['entry_quote_ordinal'] is not None}
        dom=align_dom(day,args.data_root,quotes,entry_ordinals)
        print('  FUTURES',len(quotes),'DOM',dom['legacy_dom_books'],flush=True)
        quote_by_day[day]=(quotes,times,contract)
        bars=_read_bars(baseline['day_metadata'][day]['cache_path'])
        bars_by_day[day]=bars
        verification[day]=dict(futures_files=[str(f.resolve()) for f in files],
                               contract=contract,receipt_source_qualified=baseline['day_metadata'][day]['receipt_source_qualified'],
                               raw_depth_mismatch=sum(q['raw_depth_mismatch'] for q in quotes),
                               first_row_mismatch=sum(q['first_row_mismatch'] for q in quotes),
                               off_tick=sum(q['off_tick'] for q in quotes),
                               dom=dom)
        spreads.append(_cohort_stats(day,'ALL_PACKETS','ALL',quotes,contract))
        for band in ('09:15-10:15','10:15-11:30','11:30-13:00','13:00-14:30','14:30-15:25','15:25-15:40'):
            spreads.append(_cohort_stats(day,'ALL_PACKETS_BY_TIME',band,
                                         [q for q in quotes if time_band(q['ts'])==band],contract))
        signals=[];events=[];entries=[]
        pointer=0
        for plan in day_plans:
            while pointer<len(quotes) and quotes[pointer]['ts']<plan['timestamp_ms']:
                ld.advance(quotes[pointer]);pointer+=1
            prev_idx=bisect_right(times,plan['timestamp_ms'])-1
            if prev_idx>=0:signals.append(quotes[prev_idx])
            event_ts=plan['absorption_evidence'].get('available_at_ms')
            if isinstance(event_ts,int):
                event_idx=bisect_right(times,event_ts)-1
                if event_idx>=0:events.append(quotes[event_idx])
            old=old30[plan['plan_id']]
            first, first_status=first_entry_quote(plan,quotes[bisect_right(times,plan['timestamp_ms']):],contract)
            if old['entry_quote_ordinal'] is not None:
                entry=index[old['entry_quote_ordinal']]
                if first is None or first['ordinal']!=entry['ordinal']:
                    raise ValueError(f'BASELINE_ENTRY_PACKET_MISMATCH:{plan["plan_id"]}')
                entries.append(entry)
                raw=_raw_entry(entry)
                if (raw['raw_stored_bid']!=entry['bid'] or raw['raw_stored_ask']!=entry['ask'] or
                        raw['raw_depth_best_bid']!=entry['depth_bid'] or
                        raw['raw_depth_best_ask']!=entry['depth_ask']):
                    raise ValueError(f'RAW_NORMALIZED_BBO_MISMATCH:{plan["plan_id"]}')
                provenance.append(dict(plan_id=plan['plan_id'],date=day,signal_ist=local(plan['timestamp_ms']),
                                       original_entry=plan['entry_reference_price'],stop=plan['stop_loss'],
                                       tp1=plan['target_1'],quote_receive_ist=local(entry['ts']),
                                       source_receive_ns=entry['ns'],source_ordinal=entry['ordinal'],
                                       source_file=entry['source_file'],source_file_row=entry['source_file_row'],
                                       normalized_bid=entry['bid'],normalized_ask=entry['ask'],
                                       normalized_ltp=entry['ltp'],modeled_entry=old['entry_fill'],
                                       entry_deterioration=old['entry_minus_reference_points'],
                                       spread_points=entry['spread'],spread_ticks=round(entry['spread']/contract['tick'],4),
                                       quote_integrity=entry['quote_status'],
                                       dom_bid=entry.get('dom_bid'),dom_ask=entry.get('dom_ask'),
                                       dom_age_ms=entry.get('dom_age_ms'),
                                       dom_pair_skew_ms=entry.get('dom_pair_skew_ms'),
                                       dom_reconstruction='LEGACY_LATEST_SIDES_DIAGNOSTIC',
                                       **raw))
            first_idx=bisect_right(times,plan['timestamp_ms'])
            pre_prices=[]
            if first is not None:
                for q in quotes[first_idx:first['ordinal']-quotes[0]['ordinal']+1]:
                    if q['ts']<=first['ts'] and q['ltp'] is not None:pre_prices.append(q['ltp'])
            decisions={name:evaluate_entry(plan,first,contract,screen=screen,
                                           pre_entry_prices=pre_prices)
                       for name,screen in SCREENS.items()}
            base=decisions['STRUCTURAL']
            opp=ld.add(plan,base,contract)
            row=dict(plan_id=plan['plan_id'],date=day,signal_ist=local(plan['timestamp_ms']),
                     signal_ts_ms=plan['timestamp_ms'],
                     entry_quality_available_at_ms=(first['ts'] if first is not None else
                                                    plan['timestamp_ms']+2_500),
                     setup=plan['setup_type'],direction=plan['direction'],
                     original_entry=plan['entry_reference_price'],original_stop=plan['stop_loss'],
                     original_tp1=plan['target_1'],original_tp2=plan.get('target_2'),
                     original_rr=plan['gross_reward_risk_1'],baseline_outcome=old['outcome'],
                     baseline_entry=old['entry_fill'],baseline_gross_r=old['gross_r'],
                     original_plan_status=plan['status'],original_profile_quality=plan['evidence_quality'],
                     first_quote_status=first_status,first_quote_ist=local(first['ts']) if first else None,
                     first_quote_ordinal=first['ordinal'] if first else None,
                     candidate_entry=base['candidate_entry'],revised_rr=base.get('revised_rr'),
                     modeled_revised_rr=base.get('modeled_revised_rr'),
                     original_risk=base.get('original_risk'),original_reward=base.get('original_reward'),
                     revised_risk=base.get('revised_risk'),remaining_reward=base.get('remaining_reward'),
                     spread=base.get('spread'),deterioration_points=base.get('deterioration_points'),
                     deterioration_risk_fraction=base.get('deterioration_risk_fraction'),
                     spread_risk_fraction=base.get('spread_risk_fraction'),
                     spread_reward_fraction=base.get('spread_reward_fraction'),
                     reward_remaining_fraction=base.get('reward_remaining_fraction'),
                     **opp)
            for name,decision in decisions.items():
                row[f'{name}_status']=decision['status']
                row[f'{name}_reasons']=';'.join(decision['reasons'])
            quality_rows.append(row)
            for minutes in WINDOWS:
                for gap in GAPS:
                    result=_sensitivity(plan,quotes,times,contract,bars,minutes,gap)
                    comparison_row=next(r for r in baseline['outcomes'] if r['plan_id']==plan['plan_id']
                                        and r['holding_minutes']==minutes)
                    if gap==2_500:
                        # Preserve the published baseline exactly; corrected/sensitivity estimates are separate.
                        result.update(outcome=comparison_row['outcome'],reason=comparison_row['reason'],
                                      entry_ts=comparison_row['entry_ts'],exit_ts=comparison_row['exit_ts'],
                                      entry_price=comparison_row['entry_fill'],exit_price=comparison_row['exit_fill'],
                                      gross_r=comparison_row['gross_r'],tp2_status=comparison_row['tp2_status'])
                    result['assumption']='ORIGINAL_2500MS' if gap==2_500 else f'EXPERIMENTAL_{gap}MS_WITH_BAR_AMBIGUITY'
                    result['baseline_outcome']=comparison_row['outcome']
                    result['changed_vs_baseline']=result['outcome']!=comparison_row['outcome']
                    gap_rows.append(result)
        spreads.extend([_cohort_stats(day,'SIGNAL_ASOF','ALL',signals,contract),
                        _cohort_stats(day,'ENTRY_FIRST_QUOTE','ALL',entries,contract),
                        _cohort_stats(day,'ABSORPTION_ASOF','ALL',events,contract)])
        ld.expire_session(day)
    combined_first={}
    for row in sorted(quality_rows,key=lambda r:(r['signal_ts_ms'],r['plan_id'])):
        oid=row['opportunity_id']
        if row['COMBINED_25_25_75_status']=='PASS' and oid not in combined_first:
            combined_first[oid]=row['plan_id']
        row['combined_first_eligible']=(combined_first.get(oid)==row['plan_id'])
    for item in ld.opportunities:
        opportunity_rows.append({key:value for key,value in item.items() if key!='plan_ids'} |
                                {'plan_count':len(item['plan_ids']),'plan_ids':item['plan_ids'],
                                 'combined_selected_plan_id':combined_first.get(item['opportunity_id'])})
    save_csv(args.output/'bbo_session_spread_statistics.csv',spreads)
    save_csv(args.output/'entry_quote_provenance.csv',provenance)
    save_csv(args.output/'quote_gap_sensitivity.csv',gap_rows)
    save_csv(args.output/'all_136_plan_quality_decisions.csv',
             [{k:v for k,v in row.items() if k!='entry_quality_available_at_ms'} for row in quality_rows])
    save_csv(args.output/'all_136_plan_quality_decisions_v1_1.csv',quality_rows)
    save_csv(args.output/'structural_opportunities.csv',opportunity_rows)
    if len(provenance)!=126 or len(quality_rows)!=136:
        raise ValueError('ENTRY_OR_PLAN_COUNT_MISMATCH')

    decisions_by_id={row['plan_id']:row for row in quality_rows}
    opp_by_id={row['plan_id']:row for row in quality_rows}
    rows=[]
    scenarios=[('A_ORIGINAL',None,False),('B_BBO_AS_RECORDED',None,False),
               ('C_STRUCTURAL','STRUCTURAL',False)]
    scenarios += [(f'D_{n}','DETERIORATION_'+n,False) for n in ('10','25','50')]
    scenarios += [(f'E_{n}','SPREAD_'+n,False) for n in ('10','25','50')]
    scenarios += [(f'F_{n}','REWARD_'+n,False) for n in ('50','75')]
    scenarios += [('C_COMBINED_SCREEN_ONLY','COMBINED_25_25_75',False),
                  ('G_DEDUP',None,True),('H_COMBINED','COMBINED_25_25_75',True)]
    for label,screen,unique in scenarios:
        eligible=[p for p in plans if screen is None or decisions_by_id[p['plan_id']][f'{screen}_status']=='PASS']
        if label=='G_DEDUP':
            eligible=[p for p in eligible if old30[p['plan_id']]['outcome']!='NOT_ENTERED']
        total,retained=_scenario(label,eligible,old30,{},opp_by_id,unique=unique)
        retained_ids={p['plan_id'] for p in retained}
        reasons={}
        for p in plans:
            pid=p['plan_id']
            if pid in retained_ids:continue
            if screen and decisions_by_id[pid][f'{screen}_status']!='PASS':
                why=decisions_by_id[pid][f'{screen}_reasons'].split(';')
            elif unique and p in eligible:
                why=['REPEATED_OPPORTUNITY']
            elif label=='G_DEDUP' and old30[pid]['outcome']=='NOT_ENTERED':
                why=['NO_CONDITIONAL_ENTRY']
            else:
                why=['NOT_ELIGIBLE']
            reasons[pid]={'reasons':why}
        total['rejection_reasons']=dict(Counter(x for d in reasons.values() for x in d['reasons']))
        total.update(dimension='ALL',group='ALL',one_active=_one_active(retained,old30))
        rows.append(total)
        for day in DAYS:
            subset=[p for p in retained if p['session_date']==day]
            sub_old={p['plan_id']:old30[p['plan_id']] for p in plans if p['session_date']==day}
            part,_=_scenario(label,subset,sub_old,reasons,opp_by_id)
            part.update(dimension='SESSION',group=day,one_active=_one_active(subset,old30))
            rows.append(part)
        for setup in ('BREAKOUT_ACCEPTANCE_RETEST','VALUE_EDGE_REJECTION','TREND_PULLBACK_ABSORPTION','FAILED_AUCTION'):
            subset=[p for p in retained if p['setup_type']==setup]
            sub_old={p['plan_id']:old30[p['plan_id']] for p in plans if p['setup_type']==setup}
            part,_=_scenario(label,subset,sub_old,reasons,opp_by_id)
            part.update(dimension='SETUP',group=setup,one_active=_one_active(subset,old30))
            rows.append(part)
    save_csv(args.output/'trade_quality_comparison.csv',rows)
    full_checks=dict(
        total_packets=sum(r['observations'] for r in spreads if r['cohort']=='ALL_PACKETS'),
        normalized_depth_top_mismatches=sum(v['first_row_mismatch'] for v in verification.values()),
        raw_depth_mismatches=sum(v['raw_depth_mismatch'] for v in verification.values()),
        entry_count=len(provenance),spread_rows=len(spreads),opportunity_count=len(opportunity_rows))
    (args.output/'audit_metadata.json').write_text(json.dumps(dict(schema='NIFTYFLOW_TRADE_QUALITY_V1_OFFLINE',
        source_plan_sha256=baseline['source_plan_sha256'],verification=verification,
        checks=full_checks),indent=2),encoding='utf-8')
    print('DONE',json.dumps(full_checks),flush=True)


if __name__=='__main__':
    main()
