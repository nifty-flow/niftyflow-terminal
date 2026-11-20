from datetime import datetime
from zoneinfo import ZoneInfo

from backend.amt_absorption_strategy import (StrategyEngineV1, StrategyPlanJournal,
    classify_regime, option_plan)


TS = int(datetime(2026, 10, 12, 11, 0, tzinfo=ZoneInfo('Asia/Kolkata')).timestamp()*1000)


def amt():
    return dict(session_coverage='OPEN_ANCHORED', volume_status='CONSISTENT',
        vah=22500, val=22400, vpoc=22450, previous_vpoc=22440,
        previous_high=22580, previous_low=22320, ib_high=22520, ib_low=22380,
        value_migration='NEUTRAL', recent_completed_bars=[
            dict(high=22465, low=22415, close=22450),
            dict(high=22460, low=22410, close=22440),
            dict(high=22462, low=22412, close=22445)])


def pending(sign, name, level, price):
    return dict(sign=sign, level=(name, level), test_price=price,
        event_ts=TS-1000, event_id='E1', event=dict(direction='SELL' if sign==1 else 'BUY'))


def test_regime_unknown_and_balanced():
    assert classify_regime({})['regime'] == 'UNKNOWN'
    assert classify_regime(amt())['regime'] == 'BALANCED'
    up=amt(); up.update(value_migration='UP')
    up['recent_completed_bars']=[dict(high=22510+i*10,low=22450+i*10,close=22500+i*10) for i in range(3)]
    assert classify_regime(up)['regime']=='BULLISH_TREND'
    down=amt(); down.update(value_migration='DOWN')
    down['recent_completed_bars']=[dict(high=22430-i*10,low=22390-i*10,close=22400-i*10) for i in range(3)]
    assert classify_regime(down)['regime']=='BEARISH_TREND'


def test_four_setup_geometry():
    engine=StrategyEngineV1()
    bar=dict(close=22410,low=22400,high=22412)
    plan,reason=engine._plan(amt(),pending(1,'val',22400,22401),'BALANCED',bar,TS,'2026-10-12',{})
    assert plan['setup_type']=='VALUE_EDGE_REJECTION' and plan['stop_loss']<plan['entry_reference_price']<plan['target_1']
    bar=dict(close=22412,low=22395,high=22415)
    plan,_=engine._plan(amt(),pending(1,'val',22400,22398),'TRANSITION',bar,TS,'2026-10-12',{})
    assert plan['setup_type']=='FAILED_AUCTION' and plan['target_1']==22450
    a=amt(); a['vah']=22490; a['ib_high']=22500; a['ib_low']=22400
    bar=dict(close=22510,low=22498,high=22512)
    state={'execution_1m':{'acceptance':{'type':'TWO_1M_CLOSES_ABOVE_DEVELOPING_VAH'}}}
    plan,_=engine._plan(a,pending(1,'ib_high',22500,22501),'TRANSITION',bar,TS,'2026-10-12',state)
    assert plan['setup_type']=='BREAKOUT_ACCEPTANCE_RETEST' and plan['target_1']>22510
    a=amt(); a['recent_completed_bars']=[dict(high=22560,low=22490),dict(high=22550,low=22500)]
    bar=dict(close=22520,low=22508,high=22522)
    plan,_=engine._plan(a,pending(1,'vpoc',22510,22511),'BULLISH_TREND',bar,TS,'2026-10-12',{})
    assert plan['setup_type']=='TREND_PULLBACK_ABSORPTION' and plan['target_1']>22520


def test_absorption_needs_later_closed_bar_and_journal(tmp_path):
    e=StrategyEngineV1(); a=amt()
    state=dict(timestamp_ms=TS,amt_5m=a,futures=22401,
        absorption=dict(evidence_status='CANDIDATE',direction='SELL',event_id='E1',available_at_ms=TS),
        execution_1m={'last_completed_bar':dict(end_ts_ms=TS-60000,closed=True,close=22401,low=22399,high=22402)})
    first=e.on_market_state(state)
    assert first['absorption_status']=='ABSORPTION_CANDIDATE' and not first['plans']
    state['timestamp_ms']=TS+60000; state['futures']=22410
    state['absorption']={}
    state['execution_1m']['last_completed_bar']=dict(end_ts_ms=TS+60000,closed=True,close=22410,low=22401,high=22411)
    second=e.on_market_state(state)
    assert second['absorption_status']=='ABSORPTION_CONFIRMED'
    assert second['new_plan']['options_plan']['status']=='NOT_EXECUTABLE'
    j=StrategyPlanJournal(tmp_path); assert j.append(second['new_plan'])
    assert not j.append(second['new_plan'])
    restored=StrategyEngineV1(); restored.restore('2026-10-12',j.load('2026-10-12'))
    assert restored.plans==e.plans
    assert e.on_market_state(state)['reason']=='OUT_OF_ORDER'
    state['timestamp_ms']=TS+61000
    state['absorption']=dict(evidence_status='CANDIDATE',direction='SELL',event_id='E1',available_at_ms=TS)
    assert len(e.on_market_state(state)['plans'])==1


def test_future_bar_suppressed_and_replay_deterministic():
    base=dict(timestamp_ms=TS,amt_5m=amt(),futures=22401,
        absorption=dict(evidence_status='CANDIDATE',direction='SELL',event_id='E2',available_at_ms=TS),
        execution_1m={'last_completed_bar':dict(end_ts_ms=TS-60000,closed=True,close=22401,low=22400,high=22402)})
    def run():
        e=StrategyEngineV1(); e.on_market_state(base)
        later={**base,'timestamp_ms':TS+1000,'futures':22410,'absorption':{},
               'execution_1m':{'last_completed_bar':dict(end_ts_ms=TS+60000,closed=True,close=22410,low=22401,high=22411)}}
        assert 'new_plan' not in e.on_market_state(later)
        later['timestamp_ms']=TS+60000
        return e.on_market_state(later)['new_plan']
    assert run()==run()


def test_option_mapping_and_stale_quote():
    plan={'plan_id':'P','direction':'LONG','stop_loss':22400,'target_1':22500,'target_2':None}
    market={'spot':{'price':22450,'ts_ms':TS},'options':[dict(type='CE',underlying='NIFTY',expiry='2026-10-15',
        security_id='123',metadata_ref='reviewed',segment='2',symbol='NIFTYCE',strike=22450,lot_size=50,
        tick_size=.05,bid=100,ask=101,bid_qty=50,ask_qty=50,quote_ts_ms=TS,chain_ts_ms=TS,
        quote_source='DHAN_FULL_PACKET_RECEIVE',quote_time_kind='COLLECTOR_PACKET_RECEIVE',source_ref={'epoch':'e'},delta=.5)]}
    ready=option_plan(plan,market,TS)
    assert ready['status']=='PAPER_PLAN_READY' and ready['option_type']=='CE' and ready['quantity']==50
    assert ready['realized_pnl'] is None
    assert option_plan({**plan,'direction':'SHORT'},market,TS)['status']=='NOT_EXECUTABLE'
    market['spot']['ts_ms']=TS+4000
    assert 'QUOTE_STALE_OR_UNTIMED' in option_plan(plan,market,TS+4000)['reasons']
