"""Observed LTP barrier chronology for frozen plans; no executable fill model."""
from __future__ import annotations

import argparse
import json
from bisect import bisect_right
from datetime import datetime, timedelta, timezone
from pathlib import Path

from .trade_quality_v1_audit import DAYS, load_quotes, save_csv

IST=timezone(timedelta(hours=5,minutes=30))
WINDOWS=(15,30,45,None)


def _cutoff(day):
    return int(datetime.fromisoformat(day+'T15:25:00').replace(tzinfo=IST).timestamp()*1000)


def observe(plan,quotes,times,minutes):
    side=1 if plan['direction']=='LONG' else -1
    start=plan['timestamp_ms'];stop=plan['stop_loss'];tp1=plan['target_1'];tp2=plan.get('target_2')
    end=min(_cutoff(plan['session_date']),start+minutes*60_000) if minutes else _cutoff(plan['session_date'])
    out=dict(plan_id=plan['plan_id'],date=plan['session_date'],window_minutes=minutes or 'REMAINING_SESSION',
             first_observed_barrier='NO_OBSERVED_BARRIER',first_observed_ts=None,
             gap_before_first=False,ambiguous_due_to_gap=False,
             tp2_status='TP2_NOT_DEFINED' if tp2 is None else 'TP2_NOT_REACHED',
             tp2_observed_ts=None,gap_before_tp2=False,mfe_points=0,mae_points=0,
             interpretation='LTP_OBSERVATION_ONLY_NOT_EXECUTABLE')
    previous=start;gap=False;first_index=None
    for idx in range(bisect_right(times,start),len(quotes)):
        q=quotes[idx];ts=q['ts']
        if ts>=end:break
        if ts-previous>2_500:gap=True
        previous=ts
        price=q['ltp']
        if price is None:continue
        movement=side*(price-plan['entry_reference_price'])
        out['mfe_points']=round(max(out['mfe_points'],movement),4)
        out['mae_points']=round(min(out['mae_points'],movement),4)
        if side*(price-stop)<=0:
            out.update(first_observed_barrier='OBSERVED_SL_FIRST',first_observed_ts=ts,
                       gap_before_first=gap,ambiguous_due_to_gap=gap)
            first_index=idx;break
        if side*(price-tp1)>=0:
            out.update(first_observed_barrier='OBSERVED_TP1_FIRST',first_observed_ts=ts,
                       gap_before_first=gap,ambiguous_due_to_gap=gap)
            first_index=idx;break
    if tp2 is None:return out
    if out['first_observed_barrier']=='OBSERVED_SL_FIRST':
        out['tp2_status']='TP2_NOT_REACHED_BEFORE_SL';return out
    if out['first_observed_barrier']!='OBSERVED_TP1_FIRST':
        out['tp2_status']='TP2_OUTCOME_UNKNOWN' if gap else 'TP2_NOT_REACHED'
        return out
    previous=out['first_observed_ts'];gap_tp2=gap
    for q in quotes[first_index+1:]:
        ts=q['ts']
        if ts>=end:break
        if ts-previous>2_500:gap_tp2=True
        previous=ts;price=q['ltp']
        if price is None:continue
        if side*(price-stop)<=0:
            out['tp2_status']='SL_AFTER_TP1_OBSERVED';out['gap_before_tp2']=gap_tp2;return out
        if side*(price-tp2)>=0:
            out['tp2_status']='TP2_OBSERVED';out['tp2_observed_ts']=ts
            out['gap_before_tp2']=gap_tp2;return out
    out['tp2_status']='TP2_OUTCOME_UNKNOWN' if gap_tp2 else 'TP2_NOT_REACHED'
    return out


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--data-root',required=True,type=Path)
    parser.add_argument('--output',type=Path,default=Path('outputs/niftyflow_trade_quality_v1/directional_ltp_path.csv'))
    args=parser.parse_args()
    frozen=json.loads(Path('niftyflow_2026-11-16_to_20_research_plans.json').read_text(encoding='utf-8'))
    plans=[json.loads(item['raw_plan_json']) for item in frozen]
    old=json.loads(Path('outputs/niftyflow_trade_outcome_audit/audit_intermediate.json').read_text(encoding='utf-8'))
    rows=[]
    for day in DAYS:
        contract=old['day_metadata'][day]['contract']
        quotes,_,_=load_quotes(day,args.data_root,contract)
        times=[q['ts'] for q in quotes]
        for plan in (p for p in plans if p['session_date']==day):
            for minutes in WINDOWS:
                rows.append(observe(plan,quotes,times,minutes))
    args.output.parent.mkdir(parents=True,exist_ok=True)
    save_csv(args.output,rows)
    print('DIRECTIONAL_ROWS',len(rows))


if __name__=='__main__':main()
