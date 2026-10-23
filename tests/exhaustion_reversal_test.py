"""Synthetic observer fixtures: no historical metadata is represented as verified."""
from copy import deepcopy
from datetime import datetime
from decimal import Decimal

import pytest

from tools.research.exhaustion_reversal import Observer, NS, MINUTE, minute_after, price_plan, results

DAY='2026-09-28'
BASE=int(datetime.fromisoformat(DAY+'T10:00:00+05:30').timestamp()*NS)


def snapshot(t, *, bar=None, sign=1):
    ms=t//1_000_000
    return dict(timestamp_ms=ms, futures=22992 if sign==1 else 23008, spread_status='NORMAL',
        source_timestamps_ms={k:ms for k in ['book','flow','spot','liquidity','amt_5m','major_liquidity']},
        data_quality=dict(book_crossed=False,source_status={k:'FRESH' for k in ['book','flow','spot','liquidity']}),
        amt_5m=dict(available=True,status='AVAILABLE',session_coverage='OPEN_ANCHORED',timestamp_ms=ms,session_low=22985,session_high=23015,
                    val=22980,vpoc=23000,vah=23020,auction_state='ROTATION',ib_available=False,
                    recent_completed_bars=[dict(high=23005,low=22990,close=23000),dict(high=23005,low=22990,close=23001)]),
        major_liquidity=dict(available=True,status='AVAILABLE',timestamp_ms=ms,setup_candidates_complete=True,data_quality=dict(source_complete=True),
            setup_candidate_regions=[dict(region_id=1,major_candidate=True,side='BID',lower_price=22985,upper_price=22986),
                                     dict(region_id=2,major_candidate=True,side='ASK',lower_price=23014,upper_price=23015)]),
        execution_1m=dict(available=True,status='AVAILABLE',timestamp_ms=ms,last_completed_bar=bar,
                         flow_window=dict(ready=True,directional_observations=5,imbalance=.25*sign),data_quality=dict(flags=[])))


def bar(start,close, *, high=22990,low=22985):
    return dict(start_ts_ms=start//1_000_000,end_ts_ms=(start+MINUTE)//1_000_000,high=high,low=low,close=close,closed=True,largest_gap_ms=1000)


def quote(sign=1, **overrides):
    q=dict(security_id='TEST_ONLY',exchange_segment=2,ltp=22992 if sign==1 else 23008,bid=22991.9 if sign==1 else 23008,ask=22992 if sign==1 else 23008.1)
    q.update(overrides);return q


def event(eid=1,sign=1,classification='EXHAUSTION_CANDIDATE',available=BASE+20*NS):
    return dict(engine_event_id=eid,direction='SELL' if sign==1 else 'BUY',classification=classification,
                quantity_confidence='MEDIUM',causal_window_complete=True,event_price=22986 if sign==1 else 23014,
                finalized_timestamp_ms=available//1_000_000,anchor_timestamp_ms=(available-2*NS)//1_000_000,active_candidate_families='EXHAUSTION' if classification=='EXHAUSTION_CANDIDATE' else 'NONE')


def armed(sign=1,tick='.10'):
    o=Observer(DAY,assumed_tick=tick,assumption_reference='SYNTHETIC_NOT_HISTORICAL')
    b=bar(BASE-MINUTE,23010 if sign==-1 else 22990,high=23015 if sign==-1 else 22990,low=23010 if sign==-1 else 22985)
    o.observe((BASE,1,1),'futures',snapshot(BASE,bar=b,sign=sign),quote=quote(sign))
    # Keep observed source clock continuous, without generating a new bar.
    for i in range(1,21):
        t=BASE+i*NS
        es=[event(sign=sign)] if i==20 else []
        o.observe((t,1,i+1),'futures',snapshot(t,bar=b,sign=sign),events=es,anchor_orders={'1':(BASE+18*NS,1,19)},quote=quote(sign))
    assert o.episodes[0]['stages']==['total','location']
    return o,b


def advance(o,b,until,*,sign=1,changes=None):
    t=o.last_order[0]+NS
    while t<=until:
        elapsed=(t-BASE)//MINUTE
        if elapsed>=2:
            start=BASE+(elapsed-1)*MINUTE
            b=bar(start,22992 if sign==1 else 23008,high=22993 if sign==1 else 23015,low=22985 if sign==1 else 23007)
        state=snapshot(t,bar=b,sign=sign);q=quote(sign)
        if changes:changes(t,state,q)
        o.observe((t,1,int(t//NS)),'futures',state,quote=q)
        t+=NS
    return b


def test_first_strictly_subsequent_minute():
    assert minute_after(BASE)==BASE+MINUTE
    assert minute_after(BASE+1)==BASE+MINUTE
    assert minute_after(BASE+MINUTE-1)==BASE+MINUTE


@pytest.mark.parametrize('sign',[1,-1])
def test_complete_causal_lifecycle_and_frozen_structure(sign):
    o,b=armed(sign)
    advance(o,b,BASE+3*MINUTE,sign=sign)
    ep=o.episodes[0]
    assert ep['status']=='EXPLORATORY_RESEARCH_CANDIDATE'
    assert ep['decision_order'][0]==BASE+3*MINUTE
    assert ep['stages']==['total','location','c1','c2','flow','quote','risk','objectives','final']
    assert ep['paperplan_eligible'] is False and ep['contract_confidence']=='UNVERIFIED'
    assert ep['plan']['is_fill'] is False


def test_b0_must_have_been_available_before_anchor():
    o,b=armed();o2=Observer(DAY,assumed_tick='.1',assumption_reference='TEST')
    t=BASE+20*NS
    o2.observe((t,1,1),'futures',snapshot(t,bar=b),events=[event()],anchor_orders={'1':(t-2*NS,1,0)},quote=quote())
    assert 'B0_UNAVAILABLE_BEFORE_ANCHOR' in o2.episodes[0]['reasons']


def test_future_anchor_and_event_rejected():
    o,b=armed();t=BASE+21*NS;e=event(2,available=t+NS)
    o.observe((t,1,100),'futures',snapshot(t,bar=b),events=[e],anchor_orders={'2':(t+NS,1,0)},quote=quote())
    assert 'EVENT_AVAILABILITY' in o.episodes[1]['reasons']
    assert 'ANCHOR_ORDER_UNAVAILABLE' in o.episodes[1]['reasons']


def test_c1_failure_cannot_retry_later_bar():
    o,b=armed()
    advance(o,b,BASE+2*MINUTE,changes=lambda t,s,q:s['execution_1m']['last_completed_bar'].update(close=22989) if t==BASE+2*MINUTE else None)
    advance(o,b,BASE+4*MINUTE)
    assert o.episodes[0]['reasons']==['C1_STRUCTURE_NOT_CONFIRMED']
    assert 'c2' not in o.episodes[0]['stages']


def test_c2_bounce_failure():
    o,b=armed()
    advance(o,b,BASE+3*MINUTE,changes=lambda t,s,q:s['execution_1m']['last_completed_bar'].update(close=22989) if t==BASE+3*MINUTE else None)
    assert o.episodes[0]['reasons']==['C2_STRUCTURE_NOT_CONFIRMED']


@pytest.mark.parametrize('cause',['breach','gap','identity','source'])
def test_armed_invalidation(cause):
    o,b=armed();t=BASE+21*NS;s=snapshot(t,bar=b);q=quote()
    if cause=='breach':q['ltp']=22984.9
    if cause=='gap':t+=6*NS;s=snapshot(t,bar=b)
    if cause=='identity':q['security_id']='OTHER'
    if cause=='source':s['source_timestamps_ms']['book']=0
    o.observe((t,1,100),'futures',s,quote=q)
    assert o.episodes[0]['status']=='REJECTED'
    assert any(cause_key in ' '.join(o.episodes[0]['reasons']) for cause_key in {'breach':['BREACH'],'gap':['GAP'],'identity':['IDENTITY'],'source':['SOURCE_NOT']}[cause])


def test_stop_breach_uses_outward_rounded_tick():
    o,b=armed(tick='.25');t=BASE+21*NS
    o.observe((t,1,100),'futures',snapshot(t,bar=b),quote=quote(ltp=22984.8))
    assert o.episodes[0]['status']=='PENDING' # stop22984.75, not raw22984.9


@pytest.mark.parametrize('gate',['flow','quote','risk','objectives'])
def test_late_gates_record_explicit_rejections(gate):
    o,b=armed()
    def alter(t,s,q):
        if t!=BASE+3*MINUTE:return
        if gate=='flow':s['execution_1m']['flow_window']['imbalance']=.19
        if gate=='quote':q['ask']=q['bid']+.50
        if gate=='risk':q.update(bid=23010,ask=23010.1)
        if gate=='objectives':s['amt_5m'].update(val=22900,vpoc=22910,vah=22920);s['major_liquidity']['setup_candidate_regions']=[]
    advance(o,b,BASE+3*MINUTE,changes=alter)
    assert o.episodes[0]['status']=='REJECTED' and o.episodes[0]['reasons']
    assert gate not in o.episodes[0]['stages']


def test_duplicate_event_and_same_minute_cluster():
    o,b=armed();t=BASE+21*NS
    o.observe((t,1,100),'futures',snapshot(t,bar=b),quote=quote(),events=[event(),event(2,available=t)],anchor_orders={'1':(BASE+18*NS,1,19),'2':(t-2*NS,1,99)})
    assert len(o.episodes)==2
    assert o.episodes[1]['reasons']==['EPISODE_CLUSTER_MEMBER']


def test_frozen_inputs_and_deterministic_results():
    def run():
        o,b=armed();saved=deepcopy(o.episodes[0]['b0']);b['high']=99999
        assert o.episodes[0]['b0']==saved
        advance(o,b,BASE+3*MINUTE);o.finish()
        return results(o,dict(common_union=[]))
    assert run()==run()


def test_retroactive_masks_do_not_change_causal_decisions():
    o,b=armed();advance(o,b,BASE+3*MINUTE)
    saved=deepcopy(o.episodes)
    result=results(o,dict(common_union=[[BASE,BASE+10*MINUTE]]))
    assert o.episodes==saved
    assert result['episodes'][0]['status']=='EXPLORATORY_RESEARCH_CANDIDATE'
    assert result['episodes'][0]['local_source_qualified'] is False
    assert result['qualified_research_candidates']==0


def test_responses_nanosecond_boundary_and_censoring():
    o,b=armed();advance(o,b,BASE+3*MINUTE);d=o.episodes[0]['decision_order'][0]
    o.tape.extend([(d+30*NS-1,23000),(d+30*NS,23001),(d+120*NS+10*NS+1,23002)])
    rows=results(o,dict(common_union=[]))['outcomes']
    assert rows[0]['endpoint_ns']==d+30*NS
    assert rows[0]['signed_ltp_points']==9
    assert rows[1]['censor_reasons']==['ENDPOINT_LAG_GT_10S']
    assert rows[2]['censor_reasons']==['HORIZON_MISSING']


def test_original_order_enforced():
    o,b=armed()
    with pytest.raises(ValueError,match='receive order'):
        o.observe(o.last_order,'futures',snapshot(o.last_order[0],bar=b),quote=quote())


def test_missing_tick_never_invents_verified_metadata():
    o,b=armed(tick=None);advance(o,b,BASE+2*MINUTE)
    assert o.episodes[0]['reasons']==['EXCHANGE_TICK_UNAVAILABLE']
    assert o.episodes[0]['paperplan_eligible'] is False


def test_explicit_assumption_provenance_required():
    with pytest.raises(ValueError):Observer(DAY,assumed_tick='.1')


def test_exact_matched_controls_ignore_later_confirmation_and_outcome():
    o,b=armed();t=BASE+21*NS
    e=event(2,classification='NO_CLEAR_EVIDENCE',available=t)
    o.observe((t,1,100),'futures',snapshot(t,bar=b),events=[e],anchor_orders={'2':(t-2*NS,1,99)},quote=quote())
    o.finish();result=results(o,dict(common_union=[]))
    assert result['matches']==[dict(case_id='1',control_ids=['2'],status='MATCHED',basis='ARM_TIME_ONLY_NOT_CONFIRMATION_OR_OUTCOME')]
    assert all(ep['status']=='REJECTED' for ep in result['episodes'])
    assert result['outcomes']==[]


def test_unmatched_controls_no_stratum_relaxation():
    o,b=armed();t=BASE+21*NS;s=snapshot(t,bar=b)
    s['amt_5m']['auction_state']='DIFFERENT_REGIME'
    e=event(2,classification='ABSORPTION_CANDIDATE',available=t)
    o.observe((t,1,100),'futures',s,events=[e],anchor_orders={'2':(t-2*NS,1,99)},quote=quote())
    o.finish()
    assert results(o,dict(common_union=[]))['matches'][0]['status']=='UNMATCHED'


def test_two_bar_wait_does_not_extend_feature_event_freshness():
    o,b=armed()
    def absent_event(t,s,q):s['latest_event']=None
    advance(o,b,BASE+3*MINUTE,changes=absent_event)
    assert o.episodes[0]['status']=='EXPLORATORY_RESEARCH_CANDIDATE'
    assert o.episodes[0]['event']['finalized_timestamp_ms'] < (BASE+3*MINUTE)//1_000_000-10000


def test_missing_c2_and_end_of_stream_preserved():
    o,b=armed();advance(o,b,BASE+2*MINUTE);o.finish()
    assert o.episodes[0]['reasons']==['END_OF_STREAM_BEFORE_CONFIRMATION']
    assert o.episodes[0]['stages']==['total','location','c1']
    assert results(o,dict(common_union=[]))['funnels']['exhaustion']['total']==1


def test_actual_bar_availability_deadline():
    o,b=armed()
    # Continue observed prices so deadline failure is not a manufactured receive gap.
    t=o.last_order[0]+NS
    while t<=BASE+2*MINUTE+16*NS:
        o.observe((t,1,t//NS),'futures',snapshot(t,bar=b),quote=quote());t+=NS
    assert o.episodes[0]['reasons']==['BAR_AVAILABILITY_DEADLINE']


def test_crossed_book_during_arming_invalidates():
    o,b=armed();t=BASE+21*NS;s=snapshot(t,bar=b);s['data_quality']['book_crossed']=True
    o.observe((t,1,100),'futures',s,quote=quote())
    assert o.episodes[0]['reasons']==['BOOK_INTEGRITY']


def test_read_only_callback_adapter_preserves_production_results():
    from backend.replay_engine import ReplayEngineV1, ReplayRecord
    # Existing processors and their outputs are identical with/without observer.
    ms=BASE//1_000_000
    records=[ReplayRecord(ms+i*1000,1,i,'futures',dict(timestamp_ms=ms+i*1000,ltp=23000+i,volume=100+i*10,security_id='TEST',exchange_segment=2,best_bid_price=22999+i,best_ask_price=23000+i),source_timestamp_ns=BASE+i*NS) for i in range(4)]
    baseline=ReplayEngineV1();watched=ReplayEngineV1();observer=Observer(DAY)
    baseline.run(records,write_zone_updates=False)
    watched.run(records,write_zone_updates=False,on_record=observer.on_record)
    assert watched.setup_engine.health()==baseline.setup_engine.health()
    assert watched.signal_engine.health()==baseline.signal_engine.health()
    assert watched.feature_engine.snapshot(ms+3000,record=False)==baseline.feature_engine.snapshot(ms+3000,record=False)


def test_event_on_gap_packet_cannot_rearm_immediately():
    o,b=armed();t=BASE+27*NS;e=event(2,available=t)
    o.observe((t,1,100),'futures',snapshot(t,bar=b),events=[e],anchor_orders={'2':(t-2*NS,1,90)},quote=quote())
    assert o.episodes[0]['status']=='REJECTED'
    assert 'OBSERVED_GAP_POST_QUARANTINE' in o.episodes[1]['reasons']
    assert o.quarantine_until_ns==t+30*NS


def test_contract_roll_cannot_reuse_prior_contract_analytical_state():
    o,b=armed();t=BASE+21*NS
    o.observe((t,1,100),'futures',snapshot(t,bar=b),quote=quote(security_id='OTHER'))
    t+=NS;e=event(2,available=t)
    o.observe((t,1,101),'futures',snapshot(t,bar=b),events=[e],anchor_orders={'2':(t-2*NS,1,98)},quote=quote(security_id='OTHER'))
    assert 'SESSION_INSTRUMENT_CHANGED' in o.episodes[1]['reasons']


def test_overlap_and_subsequent_events_are_not_silently_removed():
    o,b=armed();t=BASE+21*NS;e=event(2,classification='NO_CLEAR_EVIDENCE',available=t)
    o.observe((t,1,100),'futures',snapshot(t,bar=b),events=[e],anchor_orders={'2':(t-2*NS,1,90)},quote=quote())
    advance(o,b,BASE+3*MINUTE)
    r=results(o,dict(common_union=[]))
    assert r['overlap_pairs_by_horizon']=={'30':1,'120':1,'300':1}
    assert all(row['overlap_ids']==['2' if row['id']=='1' else '1'] for row in r['outcomes'])


def test_funnel_is_conserved_and_stages_not_assessed_are_not_passes():
    o,b=armed();o.finish();r=results(o,dict(common_union=[]))
    f=r['funnels']['exhaustion']
    assert list(f.values())==[1,1,0,0,0,0,0,0,0]
    assert sum(ep['status']=='REJECTED' for ep in r['episodes'])+f['final']==f['total']


@pytest.mark.parametrize('sign,targets',[(1,['22999.90','23013.90']),(-1,['23000.10','22986.10'])])
def test_nearest_objectives_and_provenance_are_frozen(sign,targets):
    o,b=armed(sign);s=snapshot(BASE+3*MINUTE,sign=sign)
    plan,reason=price_plan(o.episodes[0],s,quote(sign),Decimal('.10'))
    assert reason is None
    assert [Decimal(t['price']) for t in plan['targets']]==list(map(Decimal,targets))
    assert Decimal(plan['risk_points'])==Decimal('7.1')
    saved=deepcopy(plan)
    s['amt_5m']['vpoc']=99999;s['major_liquidity']['setup_candidate_regions'][-1]['lower_price']=99999
    assert plan==saved


def test_too_close_objective_is_not_skipped_for_farther_target():
    o,b=armed();s=snapshot(BASE+3*MINUTE);s['amt_5m']['val']=22992.05
    assert price_plan(o.episodes[0],s,quote(),Decimal('.1'))[1]=='OBJECTIVE_TOO_CLOSE_AFTER_ROUNDING'
