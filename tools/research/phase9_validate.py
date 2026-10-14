#!/usr/bin/env python3
"""Bounded Phase9 single-day FULL replay + causal observation research.

Reuses backend.replay_engine and its Phase8 processors. Outputs evidence metrics,
NOT P&L. Requires depth + futures source; do not run full replay before inventory.
"""
from __future__ import annotations
import argparse, bisect, csv, json, math
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path

IST = timezone(timedelta(hours=5, minutes=30))
HORIZONS_MIN = (1,5,15,30)


def finite(x):
    try:
        v=float(x); return v if math.isfinite(v) else None
    except (ValueError,TypeError,OverflowError):return None


def response_at(tape, t_ms, price, horizon_min, max_lag_ms=10000):
    """First real future quote on/after target, up to max_lag; no interpolation."""
    target = t_ms + horizon_min*60000
    i = bisect.bisect_left(tape, (target, -float('inf')))
    if i >= len(tape) or tape[i][0] > target+max_lag_ms: return None
    return {'points': round(tape[i][1]-price,4), 'actual_lag_ms':tape[i][0]-target, 'actual_at_ms':tape[i][0]}


def summarize(rows, horizon=5):
    values = [r[f'forward_{horizon}m_points'] for r in rows if r.get(f'forward_{horizon}m_points') is not None]
    values.sort()
    return {'count':len(values), 'mean_points':round(sum(values)/len(values),5) if values else None,
            'median_points':values[len(values)//2] if values else None,
            'positive_fraction':round(sum(v>0 for v in values)/len(values),4) if values else None}


def main(argv=None):
    from backend.replay_engine import (ReplayConfig, ReplayEngineV1, merge_records)
    from backend.replay_timeline import _seed_previous_session_amt
    from collections import Counter
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--date',required=True)
    p.add_argument('--data-root',default='~/trading-bot/dhan-pipeline/data/nifty')
    p.add_argument('--output-dir',default='phase9_research')
    p.add_argument('--max-depth-files', type=int)
    p.add_argument('--max-futures-files', type=int)
    p.add_argument('--no-spot',action='store_true')
    args=p.parse_args(argv)
    day=datetime.strptime(args.date,'%Y-%m-%d').date(); yyyy,mm,dd=day.strftime('%Y/%m/%d').split('/')
    root=Path(args.data_root).expanduser(); output=Path(args.output_dir).expanduser()/args.date
    output.mkdir(parents=True,exist_ok=True)
    cfg=ReplayConfig(date=args.date, depth_dir=root/'depth_200'/yyyy/mm/dd,
        futures_dir=root/'futures_full'/yyyy/mm/dd,
        spot_dir=root/'spot'/yyyy/mm/dd if not args.no_spot else None,
        output_dir=output, include_spot=not args.no_spot,
        max_depth_files=args.max_depth_files, max_futures_files=args.max_futures_files,
        write_zone_updates=False, warmup_minutes=0)
    sources=Counter(); records, manifest=merge_records(cfg, sources)
    replay=ReplayEngineV1()
    prior_seed = _seed_previous_session_amt(cfg, replay=replay)
    # Full source replay, lightweight research output. No UI depth cache and no zone update journal.
    tape=[]; decisions=[]; minute_states={}; seen_candidate=set(); seen_signals=set(); counters=Counter(); reasons=Counter()
    earliest=None; latest=None; last_setup=None; last_signal=None
    def observe(record, engine):
        nonlocal earliest,latest,last_setup,last_signal
        if record.kind!='futures': return
        ts=record.timestamp_ms
        trade=engine.latest_trade_payload or {}
        px=finite(trade.get('ltp'))
        if px is None or px<=0:return
        if earliest is None:earliest=ts
        latest=ts
        if not tape or ts>tape[-1][0]:tape.append((ts,px))
        state=engine.feature_engine.snapshot(ts,record=False)
        setup=state.get('setup_v1') or {};signal=state.get('signal_v1') or {}
        ss=setup.get('status','UNKNOWN');sg=signal.get('status','UNKNOWN')
        minute=ts//60000
        # 'last observed' state per minute, not a claim about continuous state occupancy.
        minute_states[minute]={'setup':ss,'signal':sg,'blocking_reasons':setup.get('blocking_reasons') or [],
                                'signal_blocking_reasons':signal.get('blocking_reasons') or []}
        if setup.get('candidate_id') and setup.get('candidate_id') not in seen_candidate:
            seen_candidate.add(setup['candidate_id']); decisions.append({'type':'SETUP_CANDIDATE','id':setup['candidate_id'],
                'time_ms':ts,'price':px,'bias':setup.get('directional_bias'),'family':setup.get('setup_family')})
        if signal.get('status')=='PAPER_SIGNAL' and signal.get('signal_id') and signal['signal_id'] not in seen_signals:
            seen_signals.add(signal['signal_id']);decisions.append({'type':'PAPER_SIGNAL','id':signal['signal_id'],
                'time_ms':ts,'price':px,'bias':setup.get('directional_bias'),'family':setup.get('setup_family')})
    summary=replay.run(records,output_dir=output,source_manifest=manifest,write_zone_updates=False,on_record=observe)
    states=Counter(v['setup'] for v in minute_states.values()); signals=Counter(v['signal'] for v in minute_states.values())
    for v in minute_states.values():
        reasons.update(v['blocking_reasons']);reasons.update('SIGNAL:'+r for r in v['signal_blocking_reasons'])
    # Futures closing responses; the last 30 minutes are deliberately censored if no later packet.
    tape.sort()
    observations=[]
    for d in decisions:
        r=dict(d); bias=d.get('bias'); sign=1 if bias=='BUY_BIAS' else -1 if bias=='SELL_BIAS' else None
        for h in HORIZONS_MIN:
            response=response_at(tape,d['time_ms'],d['price'],h)
            r[f'forward_{h}m_points']=response['points'] if response else None
            r[f'directional_{h}m_points']=round(response['points']*sign,4) if response and sign else None
            r[f'observed_{h}m_lag_ms']=response['actual_lag_ms'] if response else None
        observations.append(r)
    cols=['type','id','time_ms','price','bias','family']+[col for h in HORIZONS_MIN for col in (f'forward_{h}m_points',f'directional_{h}m_points',f'observed_{h}m_lag_ms')]
    with (output/'phase9_observations.csv').open('w',newline='') as f:
        writer=csv.DictWriter(f,fieldnames=cols);writer.writeheader();writer.writerows(observations)
    # Descriptive only. Zero events is meaningful, not an error or proof of no edge.
    report={'date':args.date,'prior_session_seed':prior_seed,'source_manifest':manifest,'reader_stats':dict(sources),'replay_stats':summary.get('stats',{}),
        'data_first_futures_ms':earliest,'data_last_futures_ms':latest,
        'unique_minutes_with_futures':len(minute_states),'setup_status_last_per_minute':dict(states),
        'signal_status_last_per_minute':dict(signals),'blocking_reasons_last_per_minute':dict(reasons),
        'setup_candidates':len(seen_candidate),'paper_observations':len(seen_signals),
        'forward_response_by_type':{typ:{str(h):summarize([r for r in observations if r['type']==typ],h) for h in HORIZONS_MIN} for typ in ('SETUP_CANDIDATE','PAPER_SIGNAL')},
        'caveats':['Replay can be expensive; inventory first.','These are futures mid/last references, not hypothetical fills.',
        'Response horizons use first actual packet on/after target within 10 seconds, no interpolation.',
        'Within-session overlapping forward horizons create dependent outcomes; do not treat as independent trades.',
        'Packet quote classification and DOM are proxies; not verified aggressor executions.',
        'Nearest prior-session AMT is seeded via the same replay helper; partial reference is not silently replaced.',
        'No fees, slippage, P&L or claims of edge.']}
    (output/'phase9_summary.json').write_text(json.dumps(report,indent=2))
    print('Phase 9 day:',args.date,'minutes:',len(minute_states),'setup candidates:',len(seen_candidate),'paper observations:',len(seen_signals))
    print('Wrote',output/'phase9_summary.json',output/'phase9_observations.csv')

if __name__=='__main__':main()
