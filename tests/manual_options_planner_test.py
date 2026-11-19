"""Credential-free, fictional manual-options paper workflow."""
from copy import deepcopy
from datetime import datetime
import json

import pytest

from backend.manual_options_planner import IST, ManualPlanner, SaveRefreshRequired, preview, validate_save_time, synthetic_demo_market, reviewed_options_cost_policy, planner_policy_file

T = int(datetime(2026, 11, 19, 10, 0, tzinfo=IST).timestamp()*1000)


def setup(direction='LONG'):
    contract=synthetic_demo_market(T)['futures_contract']
    return dict(futures_contract=contract,
        external_contract={'underlying':'NIFTY','instrument':'FUTIDX','symbol':'NIFTY-DEMO-FUT','expiry':contract['expiry']},
        direction=direction,
        entry=24520 if direction=='LONG' else 24500,
        sl=24480 if direction=='LONG' else 24540,
        tp1=24580 if direction=='LONG' else 24440,
        tp2=24620 if direction=='LONG' else 24400,
        setup_at='2026-11-19T09:58:00+05:30',valid_until='2026-11-19T10:45:00+05:30',
        max_hold_minutes=15,max_rupee_risk=10000,max_premium_allocation=15000,
        max_lots=1,expiry_policy='NEAREST',setup_name='Synthetic setup')


def test_long_short_candidates_and_scenarios():
    market=synthetic_demo_market(T)
    long=preview(setup(),market,T)
    assert long['status']=='PREVIEW_READY'
    assert long['selected']['type']=='CE' and long['selected']['lots']==1
    assert long['selected']['entry_premium']==148.55
    assert long['selected']['premium_per_lot'] > 0
    assert long['selected']['tp1_reward_per_lot_net'] is None
    assert set(long['selected']['scenarios'])=={'sl','tp1','tp2','hold'}
    short_market=deepcopy(market);short_market['futures']['price']=24510
    short=preview(setup('SHORT'),short_market,T)
    assert short['status']=='PREVIEW_READY' and short['selected']['type']=='PE'


@pytest.mark.parametrize('field,value', [('sl',24530),('tp1',24500),('tp2',24560),
    ('entry',float('nan')),('max_lots',0),('max_rupee_risk',-1)])
def test_invalid_geometry_and_limits(field,value):
    raw=setup();raw[field]=value
    with pytest.raises(ValueError): preview(raw,synthetic_demo_market(T),T)


def test_contract_expiry_and_missed_entry():
    market=synthetic_demo_market(T); raw=setup()
    raw['futures_contract']['security_id']='61472'
    assert preview(raw,market,T)['reasons']==['EXACT_FUTURES_CONTRACT_NOT_AUTHENTICATED']
    raw=setup();raw['futures_contract']['expiry']='2026-11-27'
    with pytest.raises(ValueError,match='identical expiry'): preview(raw,market,T)
    raw=setup();raw['external_contract']['symbol']=''
    with pytest.raises(ValueError,match='FYERS'): preview(raw,market,T)
    market['futures']['price']=24520
    assert preview(setup(),market,T)['status']=='MISSED_ENTRY_REVIEW'


def test_quote_and_metadata_fail_closed():
    for change in ({'quote_ts_ms':None},{'quote_source':None},{'chain_ts_ms':None},
                   {'bid':150,'ask':149},{'delta':None},
                   {'metadata_ref':None},{'lot_size':None}):
        market=synthetic_demo_market(T)
        for option in market['options']:
            if option['type']=='CE': option.update(change)
        assert preview(setup(),market,T)['status'] in ('BLOCKED_DATA','NO_SUITABLE_CONTRACT')


def test_save_time_rechecks_market_and_preserves_preview():
    market=synthetic_demo_market(T)
    offered=preview(setup(),market,T)
    original=deepcopy(offered)
    checked=validate_save_time(offered,deepcopy(market),T)
    assert checked['status']=='PREVIEW_READY' and offered==original
    renewed=synthetic_demo_market(T+1000)
    accepted=validate_save_time(offered,renewed,T+1000)
    assert accepted['checked_at_ms']==T+1000
    assert accepted['selected']['quote_ts_ms']==T+1000
    assert offered==original  # The original preview is never rewritten.
    moved=deepcopy(market);moved['futures']['price']=24511
    with pytest.raises(SaveRefreshRequired,match='PREVIEW_READY') as changed:
        validate_save_time(offered,moved,T)
    assert changed.value.refreshed_preview['market_refs']['futures']['price']==24511
    requoted=deepcopy(market)
    for option in requoted['options']:
        if option['security_id']==offered['selected']['security_id']:
            option['ask']+=option['tick_size']
    with pytest.raises(SaveRefreshRequired,match='PREVIEW_READY'):
        validate_save_time(offered,requoted,T)
    reranked=deepcopy(market)
    for option in reranked['options']:
        if option['security_id']==offered['selected']['security_id']:
            option['delta']=.69
        elif option['type']=='CE' and option['strike']==24450:
            option['delta']=.59
    with pytest.raises(SaveRefreshRequired) as selection:
        validate_save_time(offered,reranked,T)
    assert selection.value.refreshed_preview['selected']['security_id']!=offered['selected']['security_id']
    resized=deepcopy(market)
    for option in resized['options']:
        if option['type']=='CE':
            option['bid']*=2;option['ask']*=2
    with pytest.raises(SaveRefreshRequired) as budget:
        validate_save_time(offered,resized,T)
    assert budget.value.refreshed_preview['status'] in ('RISK_BUDGET_EXCEEDED','NO_SUITABLE_CONTRACT')
    crossed=deepcopy(market)
    for option in crossed['options']:
        if option['type']=='CE': option['bid']=option['ask']
    with pytest.raises(SaveRefreshRequired,match='NO_SUITABLE_CONTRACT'):
        validate_save_time(offered,crossed,T)
    aged=deepcopy(market)
    aged['futures']['ts_ms']=aged['spot']['ts_ms']=T+3001
    with pytest.raises(ValueError,match='QUOTE_STALE_OR_UNTIMED'):
        validate_save_time(offered,aged,T+3001)
    past_entry=deepcopy(market);past_entry['futures']['price']=24520
    with pytest.raises(SaveRefreshRequired,match='MISSED_ENTRY_REVIEW'):
        validate_save_time(offered,past_entry,T)
    wrong_contract=deepcopy(market);wrong_contract['futures_contract']['security_id']='00000'
    with pytest.raises(SaveRefreshRequired,match='EXACT_FUTURES_CONTRACT_NOT_AUTHENTICATED'):
        validate_save_time(offered,wrong_contract,T)
    wrong_price=deepcopy(market);wrong_price['futures']['security_id']='00000'
    with pytest.raises(SaveRefreshRequired,match='FUTURES_PRICE_CONTRACT_IDENTITY_UNKNOWN_OR_MISMATCHED'):
        validate_save_time(offered,wrong_price,T)
    generation=deepcopy(market)
    generation['futures']['source_generation']=2
    with pytest.raises(ValueError,match='futures source generation changed'):
        validate_save_time(offered,generation,T)
    old_order=deepcopy(market)
    old_order['spot']['ts_ms']=T-1
    with pytest.raises(ValueError,match='spot observation order reversed'):
        validate_save_time(offered,old_order,T)


def test_spot_basis_costs_and_budget():
    market=synthetic_demo_market(T)
    baseline=preview(setup(),market,T)
    moved=deepcopy(market);moved['spot']['price']+=5
    other=preview(setup(),moved,T)
    assert baseline['selected']['scenarios'] != other['selected']['scenarios']
    paid=preview(setup(),market,T,{'cost_per_lot_roundtrip':100})
    assert paid['selected']['tp1_reward_per_lot_net']==paid['selected']['tp1_reward_per_lot_gross']-100
    raw=setup();raw['max_rupee_risk']=10
    assert preview(raw,market,T)['status']=='RISK_BUDGET_EXCEEDED'


def test_reviewed_cost_policy_and_config_hashes(tmp_path):
    costs=tmp_path/'costs.json';costs.write_text(json.dumps(dict(version='OPTIONS_COST_V1',status='REVIEWED',
        review_ref='fictional-review',roundtrip_per_lot_inr=100)),encoding='utf-8')
    policy=tmp_path/'policy.json';policy.write_text(json.dumps(dict(version='MANUAL_OPTIONS_V1',max_spread_pct=.04)),encoding='utf-8')
    loaded={**planner_policy_file(policy),**reviewed_options_cost_policy(costs)}
    assert len(loaded['options_cost_policy_sha256'])==64 and len(loaded['planner_policy_sha256'])==64
    result=preview(setup(),synthetic_demo_market(T),T,loaded)
    assert result['selected']['tp1_reward_per_lot_net']==result['selected']['tp1_reward_per_lot_gross']-100
    costs.write_text('{"version":"OPTIONS_COST_V1","status":"UNKNOWN"}',encoding='utf-8')
    with pytest.raises(ValueError): reviewed_options_cost_policy(costs)


def test_immutable_original_restart_events_and_gap(tmp_path):
    planner=ManualPlanner(tmp_path)
    row=preview(setup(),synthetic_demo_market(T),T)
    saved=planner.save({**row,'armed_ts_ms':T,'saved_at_ms':T,'demo':True})
    plan_id=saved['plan_id']
    original=(tmp_path/plan_id/'original.json').read_bytes()
    planner.observe_future('61471',24520,T+500)  # Live data cannot advance demo.
    assert planner.store.get(plan_id)['state']=='SAVED_PENDING'
    planner.observe_future('61471',24520,T+1000,demo_only=True)
    assert planner.store.get(plan_id)['state']=='ENTRY_TRIGGER_OBSERVED'
    planner.observe_future('61471',24580,T+2000,demo_only=True)
    assert planner.store.get(plan_id)['state']=='FUTURES_TP1_OBSERVED'
    assert (tmp_path/plan_id/'original.json').read_bytes()==original
    restored=ManualPlanner(tmp_path)
    assert restored.store.get(plan_id)['original']['selected']==row['selected']
    assert plan_id not in restored.active
    assert all('pnl' not in json.dumps(e).lower() for e in restored.store.get(plan_id)['events'])
    second=planner.save({**row,'armed_ts_ms':T,'saved_at_ms':T,'demo':True})
    planner.observe_future('61471',24550,T-1,demo_only=True)
    assert planner.store.get(second['plan_id'])['state']=='SAVED_PENDING'
    planner.observe_future('61471',0,T+3000,False,demo_only=True)
    assert planner.store.get(second['plan_id'])['state']=='UNKNOWN'


def test_monitor_gap_and_time_expiry_fail_closed(tmp_path):
    planner=ManualPlanner(tmp_path)
    row=preview(setup(),synthetic_demo_market(T),T)
    one=planner.save({**row,'armed_ts_ms':T,'saved_at_ms':T,'demo':True})
    planner.observe_future('61471',24520,T+3000,demo_only=True)
    assert planner.store.get(one['plan_id'])['state']=='UNKNOWN'
    two=planner.save({**row,'armed_ts_ms':T,'saved_at_ms':T})
    planner.expire_due(T+46*60000)
    assert planner.store.get(two['plan_id'])['state']=='EXPIRED'


def test_duplicate_event_cancel_and_no_native_signal(tmp_path):
    planner=ManualPlanner(tmp_path)
    row=preview(setup(),synthetic_demo_market(T),T)
    saved=planner.save({**row,'armed_ts_ms':T,'saved_at_ms':T,'demo':True})
    sid=saved['plan_id']
    assert planner.store.event(sid,'ENTRY_TRIGGER_OBSERVED',{'ts_ms':T+1},'same')
    assert not planner.store.event(sid,'ENTRY_TRIGGER_OBSERVED',{'ts_ms':T+1},'same')
    planner.cancel(sid,T+2)
    assert planner.store.get(sid)['state']=='CANCELLED'
    assert saved['record_type']=='EXTERNAL_MANUAL_OPTIONS_PLAN'
    assert not list(tmp_path.glob('*.jsonl'))


def test_explicit_revision_preserves_original(tmp_path):
    planner=ManualPlanner(tmp_path)
    row=preview(setup(),synthetic_demo_market(T),T)
    first=planner.save({**row,'armed_ts_ms':T,'saved_at_ms':T})
    immutable=(tmp_path/first['plan_id']/'original.json').read_bytes()
    revised_setup=setup();revised_setup['parent_plan_id']=first['plan_id'];revised_setup['tp1']=24600
    revised=preview(revised_setup,synthetic_demo_market(T),T)
    with pytest.raises(ValueError,match='Cancel'): planner.save({**revised,'armed_ts_ms':T})
    planner.cancel(first['plan_id'],T+1)
    second=planner.save({**revised,'armed_ts_ms':T,'saved_at_ms':T})
    assert second['revision']==2 and second['revises']==first['plan_id']
    assert (tmp_path/first['plan_id']/'original.json').read_bytes()==immutable
