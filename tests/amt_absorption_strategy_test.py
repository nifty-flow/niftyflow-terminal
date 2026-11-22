"""Decision-time strategy tests: complete state sequences, never direct _plan calls."""
from datetime import datetime
from zoneinfo import ZoneInfo

import pytest

from backend.amt_absorption_strategy import StrategyEngineV1, StrategyPlanJournal, classify_regime, option_plan

TS = int(datetime(2026,10,12,11,0,tzinfo=ZoneInfo('Asia/Kolkata')).timestamp()*1000)
DAY = '2026-10-12'


def amt(kind='balanced'):
    bars=[dict(high=22465,low=22415,close=22450),dict(high=22460,low=22410,close=22440),
          dict(high=22462,low=22412,close=22445)]
    a=dict(session_coverage='OPEN_ANCHORED',volume_status='CONSISTENT',vah=22500,val=22400,vpoc=22450,
           previous_vpoc=22440,previous_high=22580,previous_low=22320,
           previous_vah=22500,previous_val=22400,previous_session_usable=True,
           ib_high=22520,ib_low=22380,value_migration='NEUTRAL',recent_completed_bars=bars)
    if kind=='bull':
        a.update(vah=22515,vpoc=22510,value_migration='UP',recent_completed_bars=[
            dict(high=22520,low=22480,close=22510),dict(high=22530,low=22490,close=22520),
            dict(high=22540,low=22500,close=22530)])
    if kind=='bear':
        a.update(val=22390,vpoc=22380,value_migration='DOWN',recent_completed_bars=[
            dict(high=22410,low=22360,close=22390),dict(high=22400,low=22350,close=22380),
            dict(high=22390,low=22340,close=22370)])
    return a


def state(ts, a, price, bar_end, close, low, high, event=None, event_price=None, sample=None):
    row=dict(timestamp_ms=ts,amt_5m=a,futures=price,absorption=event or {},
             execution_1m={'last_completed_bar':dict(end_ts_ms=bar_end,closed=True,close=close,
                 low=low,high=high)})
    if event:
        row['latest_event']=dict(event_id=event['event_id'],event_price=event_price or price,
                                  price_2s_ltp=sample)
    return row


def event(direction, at=TS, id='E1'):
    return dict(evidence_status='CANDIDATE',direction=direction,event_id=id,available_at_ms=at)


def rejection(sign=1, *, wick=False, persist=None):
    e=StrategyEngineV1(); a=amt()
    level=22400 if sign==1 else 22500
    test=level+1 if sign==1 else level-1
    e.on_market_state(state(TS,a,test,TS-60000,22445,22410,22465))
    first=e.on_market_state(state(TS+1000,a,test,TS-60000,22445,22410,22465,
                                  event('SELL' if sign==1 else 'BUY',TS+1000),test))
    assert first['absorption_status']=='ABSORPTION_CANDIDATE'
    if wick:
        return e,first
    close=level+10 if sign==1 else level-10
    result=e.on_market_state(state(TS+60000,a,close,TS+60000,close,
                                   level if sign==1 else close-1,
                                   close+1 if sign==1 else level),persist=persist)
    return e,result


def breakout(sign=1):
    e=StrategyEngineV1(); a=amt(); name='ib_high' if sign==1 else 'ib_low'
    level=a[name]
    for index,close in enumerate((level+3*sign,level+5*sign)):
        t=TS-120000+index*60000
        e.on_market_state(state(t,a,close,t,close,close-1,close+1))
    test=level+sign
    candidate=e.on_market_state(state(TS,a,test,TS-60000,level+5*sign,
         level+4*sign,level+6*sign,event('SELL' if sign==1 else 'BUY'),test,
         level-5 if sign==1 else level+5))
    assert candidate['absorption_status']=='ABSORPTION_CANDIDATE'
    close=level+10*sign
    result=e.on_market_state(state(TS+60000,a,close,TS+60000,close,
         level-3 if sign==1 else close-1,close+1 if sign==1 else level+3))
    return e,result


def failed(sign=1, *, wick_only=False):
    e=StrategyEngineV1(); a=amt()
    level=a['val' if sign==1 else 'vah']
    outside=level-3 if sign==1 else level+3
    preclose=level+1 if wick_only and sign==1 else level-1 if wick_only else outside
    prelow=level-10 if sign==1 else level-2
    prehigh=level+2 if sign==1 else level+10
    e.on_market_state(state(TS-60000,a,preclose,TS-60000,preclose,prelow,prehigh))
    test=level-1 if sign==1 else level+1
    e.on_market_state(state(TS,a,test,TS-60000,preclose,prelow,prehigh,
                            event('SELL' if sign==1 else 'BUY'),test))
    inside=level+2 if sign==1 else level-2
    returned=e.on_market_state(state(TS+60000,a,inside,TS+60000,inside,
                                     level-1 if sign==1 else inside-1,
                                     inside+1 if sign==1 else level+1))
    close=level+10 if sign==1 else level-10
    confirmed=e.on_market_state(state(TS+120000,a,close,TS+120000,close,
                                      inside-1,close+1))
    return e,returned,confirmed


def trend(sign=1):
    e=StrategyEngineV1(); a=amt('bull' if sign==1 else 'bear')
    level=a['vpoc']; test=level+sign
    e.on_market_state(state(TS,a,test,TS-60000,test,test-1,test+1))
    e.on_market_state(state(TS+1000,a,test,TS-60000,test,test-1,test+1,
                            event('SELL' if sign==1 else 'BUY',TS+1000),test))
    close=level+5*sign
    return e,e.on_market_state(state(TS+60000,a,close,TS+60000,close,
                                      min(close,test)-2,max(close,test)+2))


def test_regimes_and_unknown():
    assert classify_regime({})['regime']=='UNKNOWN'
    assert classify_regime(amt())['regime']=='BALANCED'
    assert classify_regime(amt('bull'))['regime']=='BULLISH_TREND'
    assert classify_regime(amt('bear'))['regime']=='BEARISH_TREND'


@pytest.mark.parametrize('sign', [1,-1])
def test_breakout_retest_direction_and_defended_extreme(sign):
    e,result=breakout(sign)
    p=result['new_plan']
    assert p['setup_type']=='BREAKOUT_ACCEPTANCE_RETEST'
    assert p['direction']==('LONG' if sign==1 else 'SHORT')
    assert p['auction_references']['accepted_at_ms'] < p['absorption_evidence']['available_at_ms']
    assert (p['stop_loss'] < p['auction_references']['defended_swing_extreme'] if sign==1 else
            p['stop_loss'] > p['auction_references']['defended_swing_extreme'])
    assert p['stop_loss']==(22514 if sign==1 else 22386)
    assert sign*(p['target_1']-p['entry_reference_price'])>0
    assert p['options_plan']['status']=='NOT_EXECUTABLE'


@pytest.mark.parametrize('sign', [1,-1])
def test_balanced_edge_rejection(sign):
    _,result=rejection(sign)
    p=result['new_plan']
    assert p['setup_type']=='VALUE_EDGE_REJECTION' and p['target_1']==22450
    assert p['auction_references']['defended_swing_extreme'] is not None


def test_replay_approximate_plan_is_research_only_and_never_persisted():
    a=amt()
    a.update(session_coverage='PARTIAL',volume_status='UNKNOWN',
             profile_evaluation_mode='REPLAY_ONLY',profile_quality='REPLAY_APPROXIMATE_PARTIAL',
             price_coverage_ok=True,previous_session_usable=False,
             previous_vah=None,previous_val=None,previous_vpoc=None)
    assert classify_regime(a)['regime']=='UNKNOWN'
    engine=StrategyEngineV1(research_only=True)
    persisted=[]
    level=a['val']; test=level+1
    engine.on_market_state(state(TS,a,test,TS-60000,22445,22410,22465))
    candidate=engine.on_market_state(state(TS+1000,a,test,TS-60000,22445,22410,22465,
                                           event('SELL',TS+1000),test))
    assert candidate['absorption_status']=='ABSORPTION_CANDIDATE'
    result=engine.on_market_state(state(TS+60000,a,level+10,TS+60000,level+10,level,level+11),
                                  persist=lambda plan:persisted.append(plan))
    plan=result['new_plan']
    assert plan['status']=='RESEARCH_ONLY'
    assert plan['evidence_quality']=='PROFILE_INCOMPLETE'
    assert plan['options_plan']['status']=='NOT_EXECUTABLE'
    assert persisted==[]


@pytest.mark.parametrize('sign', [1,-1])
def test_trend_pullback(sign):
    _,result=trend(sign)
    assert result['new_plan']['setup_type']=='TREND_PULLBACK_ABSORPTION'


@pytest.mark.parametrize('sign', [1,-1])
def test_failed_auction_needs_breach_return_then_response(sign):
    _,returned,confirmed=failed(sign)
    assert 'new_plan' not in returned
    p=confirmed['new_plan']
    assert p['setup_type']=='FAILED_AUCTION'
    assert p['auction_references']['breach_bar_end_ms'] < p['auction_references']['return_bar_end_ms'] < p['timestamp_ms']
    assert p['target_1']==22450


def test_wick_only_not_failed_auction():
    _,_,result=failed(-1,wick_only=True)
    assert result.get('new_plan',{}).get('setup_type')!='FAILED_AUCTION'


def test_duplicate_timestamp_invalid_event_and_no_lookahead():
    e=StrategyEngineV1(); a=amt()
    first=e.on_market_state(state(TS,a,22401,TS-60000,22445,22410,22465,event('SELL',TS+1000)))
    assert first['reason']=='INVALID_OR_STALE_ABSORPTION_TIMESTAMP'
    invalid=event('SELL',None,id='MISSING')
    assert e.on_market_state(state(TS+1,a,22401,TS-60000,22445,22410,22465,invalid))['reason']=='INVALID_OR_STALE_ABSORPTION_TIMESTAMP'
    assert e.on_market_state(state(TS,a,22401,TS-60000,22445,22410,22465))['plans']==[]
    e=StrategyEngineV1()
    e.on_market_state(state(TS,a,22401,TS-60000,22445,22410,22465,event('SELL')))
    future=e.on_market_state(state(TS+1000,a,22410,TS+60000,22410,22400,22411))
    assert 'new_plan' not in future
    p=e.on_market_state(state(TS+60000,a,22410,TS+60000,22410,22400,22411))['new_plan']
    duplicate=e.on_market_state(state(TS+60000,a,22410,TS+60000,22410,22400,22411))
    assert duplicate['plans']==[p] and 'new_plan' not in duplicate
    assert e.on_market_state(state(TS+2000,a,22410,TS+60000,22410,22400,22411))['plans']==[p]


def test_journal_commit_failure_and_restart(tmp_path):
    def fail(_): raise OSError('disk unavailable')
    e,result=rejection(1,persist=fail)
    assert result['reason']=='PLAN_JOURNAL_WRITE_FAILED' and not e.plans and 'new_plan' not in result
    journal=StrategyPlanJournal(tmp_path)
    e,result=rejection(1,persist=journal.append)
    plan=result['new_plan']; assert journal.load(DAY)==[plan]
    restored=StrategyEngineV1(); restored.restore(DAY,journal.load(DAY))
    assert restored.plans==[plan]
    assert restored.on_market_state(state(TS+180000,amt(),22420,TS+120000,22420,22410,22421))['plans']==[plan]


def test_replay_deterministic_and_option_quotes():
    assert breakout(1)[1]['new_plan']==breakout(1)[1]['new_plan']
    plan={'plan_id':'P','direction':'LONG','stop_loss':22400,'target_1':22500,'target_2':None}
    market={'spot':{'price':22450,'ts_ms':TS},'options':[dict(type='CE',underlying='NIFTY',expiry='2026-10-15',
        security_id='123',metadata_ref='reviewed',segment='2',symbol='NIFTYCE',strike=22450,lot_size=50,
        tick_size=.05,bid=100,ask=101,bid_qty=50,ask_qty=50,quote_ts_ms=TS,chain_ts_ms=TS,
        quote_source='DHAN_FULL_PACKET_RECEIVE',quote_time_kind='COLLECTOR_PACKET_RECEIVE',
        source_generation=1,source_ref={'epoch':'e','sequence':1},delta=.5)]}
    ready=option_plan(plan,market,TS)
    assert ready['status']=='PAPER_PLAN_READY' and ready['option_type']=='CE' and ready['quantity']==50
    assert ready['risk_limit_kind']=='CONSERVATIVE_FULL_PREMIUM_EXPOSURE_LIMIT' and ready['realized_pnl'] is None
    market['options'][0].update(type='PE',symbol='NIFTYPE')
    assert option_plan({**plan,'direction':'SHORT'},market,TS)['option_type']=='PE'
    market['spot']['ts_ms']=TS+4000
    assert 'QUOTE_STALE_OR_UNTIMED' in option_plan({**plan,'direction':'SHORT'},market,TS+4000)['reasons']
    assert option_plan(plan,None,TS)['reasons']==['OPTION_CHAIN_UNAVAILABLE_AT_SIGNAL_TIME']
    market['options'][0]['source_ref']={'epoch':'e'}
    assert 'QUOTE_LINEAGE_UNVERIFIED' in option_plan({**plan,'direction':'SHORT'},market,TS+4000)['reasons']
