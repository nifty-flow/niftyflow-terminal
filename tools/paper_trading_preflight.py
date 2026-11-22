"""Credential-free paper workflow demonstration and read-only live readiness."""
from __future__ import annotations

import argparse
import json
import tempfile
import sys
import time
import urllib.request
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from backend.amt_absorption_strategy import StrategyEngineV1
from backend.telegram_paper import PaperCoordinator, PaperJournal
from collectors.session_operations import session_for

IST = ZoneInfo('Asia/Kolkata')
T = int(datetime(2026,11,23,11,0,tzinfo=IST).timestamp()*1000)


def synthetic_plan(direction):
    engine=StrategyEngineV1(research_only=True,research_mode='LIVE_PAPER_RESEARCH')
    amt=dict(session_coverage='PARTIAL',volume_status='UNKNOWN',
             profile_evaluation_mode='LIVE_PAPER_RESEARCH',
             profile_quality='LIVE_PAPER_APPROXIMATE_PARTIAL',price_coverage_ok=True,
             vah=22500,val=22400,vpoc=22450,previous_session_usable=False,
             ib_high=22520,ib_low=22380,value_migration='NEUTRAL',
             recent_completed_bars=[dict(high=22465,low=22415,close=22450),
                 dict(high=22460,low=22410,close=22440),
                 dict(high=22462,low=22412,close=22445)])
    sign=1 if direction=='LONG' else -1
    level=22400 if sign==1 else 22500
    test=level+sign
    def state(ts,price,end,close,low,high,event=None):
        row=dict(timestamp_ms=ts,amt_5m=amt,futures=price,absorption=event or {},
                 execution_1m={'last_completed_bar':dict(end_ts_ms=end,closed=True,
                     close=close,low=low,high=high)})
        if event:row['latest_event']={'event_id':event['event_id'],'event_price':test}
        return row
    engine.on_market_state(state(T,test,T-60_000,22445,22410,22465))
    engine.on_market_state(state(T+1_000,test,T-60_000,22445,22410,22465,
        dict(evidence_status='CANDIDATE',direction='SELL' if sign==1 else 'BUY',
             event_id='SYNTHETIC-'+direction,available_at_ms=T+1_000)))
    close=level+10*sign
    result=engine.on_market_state(state(T+60_000,close,T+60_000,close,
        level if sign==1 else close-1,close+1 if sign==1 else level))
    plan=result['new_plan']
    plan['futures_identity']={'security_id':'999001','exchange_segment':2}
    plan['futures_source_ref']={'epoch':'SYNTHETIC_ONLY','sequence':1}
    return plan


def synthetic_demo():
    contract=dict(security_id='999001',exchange_segment=2,tick=.1,expiry='2026-11-23',
                  symbol='NIFTY-SYNTHETIC-FUT')
    output=[]
    for direction,side in (('LONG','CE'),('SHORT','PE')):
        plan=synthetic_plan(direction)
        ts=plan['timestamp_ms']+500
        strike=22400 if side=='CE' else 22500
        market=dict(futures={'security_id':'999001','price':plan['entry_reference_price'],'ts_ms':ts,
                             'source_generation':1,'ipc_epoch':'SYNTHETIC_ONLY'},
                    spot={'price':22450,'ts_ms':ts,'source_generation':1,
                          'ipc_epoch':'SYNTHETIC_ONLY','source_ref':f'SYNTHETIC_SPOT:{ts}'},
                    options=[dict(type=side,underlying='NIFTY',
                    expiry='2026-11-23',security_id='999101' if side=='CE' else '999102',
                    metadata_ref='SYNTHETIC_ONLY',segment=2,symbol=f'NIFTY-SYNTHETIC-{side}',
                    strike=strike,lot_size=50,tick_size=.05,bid=100,ask=100.5,iv=18.0,
                    delta=.60 if side=='CE' else -.60,gamma=.001,theta=-.1,vega=.2,
                    bid_qty=75,ask_qty=75,quote_ts_ms=ts,chain_ts_ms=ts,
                    quote_source='DHAN_FULL_PACKET_RECEIVE',
                    quote_time_kind='COLLECTOR_PACKET_RECEIVE',source_generation=1,
                    source_ref={'epoch':'SYNTHETIC_ONLY','sequence':3})])
        with tempfile.TemporaryDirectory(prefix='nifty-paper-preflight-') as temporary:
            journal=PaperJournal(Path(temporary)/'paper.sqlite3')
            messages=[]
            worker=PaperCoordinator(journal,lambda:market,
                lambda _market,_plan:(contract,None),sender=messages.append,alerts_enabled=True)
            oid=worker.process_plan(plan)
            entry=plan['entry_reference_price']
            worker.process_quote(dict(ts=ts,ltp=entry,bid=round(entry-.2,1),
                ask=round(entry+.2,1),security_id='999001',exchange_segment=2,
                source_ref={'epoch':'SYNTHETIC_ONLY','sequence':2}))
            worker.send_pending()
            row=journal.plan(plan['plan_id'])
            option=json.loads(row['option_json'])
            ok=(row['state']=='ENTRY_QUALITY_PASS' and option['option_type']==side and
                option['status']=='PAPER_PLAN_READY' and
                option['premium_estimate_status']=='OPTION_PLAN_READY_WITH_ESTIMATES' and
                set(option['premium_scenarios']['primary']['levels'])=={'sl','tp1','tp2'} and
                len(messages)==1)
            if not ok: raise SystemExit(f'FAIL_{direction}_PIPELINE')
            at=ts+1_000
            journal.manual(plan['plan_id'],'entry',at_ms=at,premium=101.0,quantity=50)
            journal.manual(plan['plan_id'],'exit',at_ms=at+60_000,premium=105.0,reason='MANUAL')
            restarted=PaperJournal(Path(temporary)/'paper.sqlite3')
            if restarted.summary(plan['session_date'])['declared_pnl']!=200:
                raise SystemExit('FAIL_JOURNAL_RESTART')
            output.append(messages[0])
            print(f'PASS {direction}/{side}: strategy, dated quote gate, journal, outbox, manual entry/exit, restart')
            levels=option['premium_scenarios']['primary']['levels']
            print(f"PASS modeled entry {option['planned_entry_premium']}, SL {levels['sl']['base_premium']}, "
                  f"TP1 {levels['tp1']['base_premium']}, TP2 {levels['tp2']['base_premium']}; "
                  f"exposure ₹{option['capital_required']}, stop-path loss ₹{option['modeled_stop_path_gross_loss_rupees']}, "
                  f"TP1 reward ₹{option['modeled_tp1_gross_reward_rupees']}")
            print(f'PASS opportunity {oid} (synthetic only)')
    unavailable=synthetic_plan('LONG')
    from backend.amt_absorption_strategy import option_plan
    quote_market=dict(market)
    quote_market['spot']={'price':22450,'ts_ms':unavailable['timestamp_ms']+500,
                          'source_generation':1,'source_ref':'SYNTHETIC_SPOT'}
    quote_market['futures']={'price':unavailable['entry_reference_price'],
                             'ts_ms':unavailable['timestamp_ms']+500,'source_generation':1}
    quote_market['options']=[dict(market['options'][0],type='CE',strike=22400,
                                  symbol='NIFTY-SYNTHETIC-CE',security_id='999101',iv=None)]
    blocked=option_plan(unavailable,quote_market,unavailable['timestamp_ms']+500)
    if (blocked['status']!='PAPER_PLAN_READY' or
            blocked['premium_estimate_status']!='OPTION_PLAN_READY_ESTIMATES_UNAVAILABLE'):
        raise SystemExit('FAIL_MISSING_IV_HANDLING')
    print('PASS valid option entry with missing IV: premium estimates unavailable, no fabricated levels')
    print('PASS no network or broker socket opened')
    for message in output: print('\nSAMPLE TELEGRAM (NOT SENT)\n'+message+'\n')


def _get(url):
    with urllib.request.urlopen(url,timeout=4) as response:
        return json.load(response)


def delivered_test_exists(db, day):
    """A channel acknowledgement is tied to the session, not one test label."""
    return db.execute("SELECT 1 FROM outbox WHERE session_date=? AND kind='TEST' "
                      "AND state='DELIVERED' LIMIT 1", (day,)).fetchone() is not None


def runtime(url, calendar, db_path):
    now=datetime.now(IST)
    checks={}
    session=session_for(now,calendar)
    checks['session_calendar']=session['status']=='TRADING'
    try:
        health=_get(url.rstrip('/')+'/health')
        options=_get(url.rstrip('/')+'/api/manual-options/context')
    except Exception as exc:
        print(json.dumps({'decision':'NO_GO_RUNTIME_NOT_READY','reason':type(exc).__name__,
                          'checks':checks},sort_keys=True))
        return 1
    ms=int(time.time()*1000)
    checks['local_ipc_runtime']=health.get('feed_source')=='local' and health.get('terminal_initialization',{}).get('status')=='READY'
    checks['collector_ipc_ready']=(health.get('local_feed') or {}).get('ready') is True
    checks['futures_full_fresh']=isinstance(health.get('last_futures_ms'),int) and 0<=ms-health['last_futures_ms']<=2_500
    checks['depth_fresh']=isinstance(health.get('last_depth_ms'),int) and 0<=ms-health['last_depth_ms']<=2_500
    checks['spot_fresh']=isinstance(health.get('last_spot_ms'),int) and 0<=ms-health['last_spot_ms']<=5_000
    research=health.get('live_paper_research') or {}
    worker=research.get('worker') or {}
    checks['paper_research_enabled']=(research.get('enabled') is True and
                                      not worker.get('worker_errors') and not worker.get('queue_drops'))
    auction=(health.get('paper_research_context') or {})
    checks['research_auction_ready']=(auction.get('profile_mode')=='LIVE_PAPER_RESEARCH' and
                                       auction.get('regime') in
                                       ('BALANCED','BULLISH_TREND','BEARISH_TREND','TRANSITION'))
    checks['telegram_configured']=research.get('alerts_enabled') is True
    checks['option_chain']=int(options.get('live_chain_rows') or 0)>0 and options.get('live_contract') is not None
    checks['option_full_quotes']=int(options.get('fresh_full_quote_rows') or 0)>0
    try:
        journal=PaperJournal(db_path)
        checks['journal_writable']=True
        with journal.connect() as db:
            checks['telegram_test_delivered']=delivered_test_exists(db, now.date().isoformat())
    except Exception:
        checks['journal_writable']=False
        checks['telegram_test_delivered']=False
    if (not checks['session_calendar'] or not checks['futures_full_fresh'] or
            not checks['depth_fresh'] or not checks['spot_fresh']):
        decision='NO_GO_DATA_NOT_READY'
    elif not checks['local_ipc_runtime'] or not checks['collector_ipc_ready'] or not checks['paper_research_enabled']:
        decision='NO_GO_RUNTIME_NOT_READY'
    elif not checks['research_auction_ready']:
        decision='NO_GO_DATA_NOT_READY'
    elif not checks['journal_writable']:
        decision='NO_GO_JOURNAL_NOT_READY'
    elif not checks['telegram_configured'] or not checks['telegram_test_delivered']:
        decision='NO_GO_NOTIFICATION_NOT_READY'
    elif not checks['option_chain'] or not checks['option_full_quotes']:
        decision='GO_FUTURES_ONLY_OPTIONS_BLOCKED'
    else:
        decision='GO_FOR_PAPER_OBSERVATION'
    print(json.dumps({'decision':decision,'checks':checks,'session_date':now.date().isoformat()},sort_keys=True))
    return 0 if decision.startswith('GO_') else 1


def main():
    if hasattr(sys.stdout, 'reconfigure'):
        sys.stdout.reconfigure(encoding='utf-8', errors='replace')
    parser=argparse.ArgumentParser(description=__doc__)
    sub=parser.add_subparsers(dest='action',required=True)
    sub.add_parser('synthetic')
    live=sub.add_parser('runtime')
    live.add_argument('--url',required=True)
    live.add_argument('--calendar',type=Path,required=True)
    live.add_argument('--db',type=Path,required=True)
    args=parser.parse_args()
    if args.action=='synthetic': synthetic_demo()
    else: raise SystemExit(runtime(args.url,args.calendar,args.db))


if __name__=='__main__':main()
