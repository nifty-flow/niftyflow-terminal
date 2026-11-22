"""Replay-only quality checks over frozen plans; no live strategy dependency."""
from copy import deepcopy

from backend.replay_trade_quality import (EntryScreen, OpportunityLedger,
                                          evaluate_entry, first_entry_quote,
                                          quote_integrity)
from tools.research.trade_quality_v1_audit import _one_active, _sensitivity

CONTRACT = {'security_id': '61471', 'exchange_segment': 2, 'tick': .1}


def plan(*, side='LONG', at=1_000, accepted=900, level=99.0, event='E1'):
    return dict(plan_id=event, session_date='2026-11-20', timestamp_ms=at,
                instrument='NIFTY futures', direction=side,
                setup_type='BREAKOUT_ACCEPTANCE_RETEST',
                entry_reference_price=100.0, stop_loss=95.0 if side=='LONG' else 105.0,
                target_1=105.0 if side=='LONG' else 95.0, target_2=None,
                gross_reward_risk_1=1.0,
                auction_references={'defended': {'LIQUIDITY_ZONE': level},'accepted_at_ms':accepted},
                absorption_evidence={'event_id': event})


def quote(*, at=1_100, bid=100.0, ask=100.2, ltp=100.1, security='61471', segment=2):
    return dict(ts=at,ordinal=1,bid=bid,ask=ask,ltp=ltp,counter_decrease=False,
                security_id=security,exchange_segment=segment)


def test_same_packet_quote_integrity_and_identity():
    assert quote_integrity(quote(),CONTRACT)=='VALID_RECORDED_BBO'
    assert quote_integrity(quote(bid=0),CONTRACT)=='QUOTE_EVIDENCE_UNAVAILABLE'
    assert quote_integrity(quote(ask=None),CONTRACT)=='QUOTE_EVIDENCE_UNAVAILABLE'
    assert quote_integrity(quote(bid=101,ask=100),CONTRACT)=='CROSSED_BOOK'
    assert quote_integrity(quote(bid=100,ask=100),CONTRACT)=='LOCKED_BOOK'
    assert quote_integrity(quote(security='wrong'),CONTRACT)=='CONTRACT_IDENTITY_MISMATCH'
    assert quote_integrity(quote(segment=1),CONTRACT)=='CONTRACT_IDENTITY_MISMATCH'
    assert quote_integrity(quote(),{**CONTRACT,'tick':None})=='CONTRACT_TICK_UNAVAILABLE'
    assert quote_integrity(quote(bid=100.03),CONTRACT)=='OFF_TICK_BBO'
    assert quote_integrity(quote(bid=100.05),{**CONTRACT,'tick':.05})=='VALID_RECORDED_BBO'


def test_first_later_quote_does_not_skip_invalid_or_use_future():
    p=plan()
    q=[quote(at=1_000),quote(at=1_001,bid=101,ask=100),quote(at=1_002)]
    first,status=first_entry_quote(p,q,CONTRACT)
    assert first is q[1] and status=='CROSSED_BOOK'
    assert first_entry_quote(p,[quote(at=3_501)],CONTRACT)==(None,'QUOTE_EVIDENCE_UNAVAILABLE')


def test_long_short_geometry_and_immutable_plan():
    for direction,bid,ask,entry in [('LONG',100,100.2,100.3),('SHORT',99.8,100,99.7)]:
        p=plan(side=direction)
        frozen=deepcopy(p)
        r=evaluate_entry(p,quote(bid=bid,ask=ask),CONTRACT)
        assert r['status']=='PASS'
        assert abs(r['candidate_entry']-entry)<1e-8
        assert r['revised_risk']>5 and r['remaining_reward']<5
        assert r['modeled_remaining_reward']<r['remaining_reward']
        assert p==frozen
    alternate=evaluate_entry(plan(),quote(),{**CONTRACT,'tick':.05})
    assert alternate['candidate_entry']==100.25,'Tick must come from dated contract metadata'


def test_structural_rejections_and_data_blocking():
    p=plan()
    assert evaluate_entry(p,None,CONTRACT)['status']=='BLOCKED_DATA'
    assert evaluate_entry(p,quote(security='wrong'),CONTRACT)['reasons']==['CONTRACT_IDENTITY_MISMATCH']
    assert 'TARGET_OR_INVALIDATION_ALREADY_REACHED' in evaluate_entry(
        p,quote(),CONTRACT,pre_entry_prices=[105.0])['reasons']
    assert 'TARGET_OR_INVALIDATION_ALREADY_REACHED' in evaluate_entry(
        p,quote(),CONTRACT,pre_entry_prices=[95.0])['reasons']
    assert 'INVALID_ENTRY_GEOMETRY' in evaluate_entry(
        p,quote(ask=105.1),CONTRACT)['reasons']
    assert 'SLIPPAGE_ELIMINATES_REWARD' in evaluate_entry(
        p,quote(ask=104.8),CONTRACT)['reasons']
    assert evaluate_entry(p,quote(at=1_000),CONTRACT)['reasons']==['QUOTE_CHRONOLOGY_INVALID']
    assert evaluate_entry(p,quote(),CONTRACT,replay_only=False)['status']=='NOT_EVALUATED'


def test_predefined_screen_reasons_without_minimum_rr():
    p=plan()
    q=quote(bid=100,ask=102)
    assert 'ENTRY_PRICE_DETERIORATED' in evaluate_entry(p,q,CONTRACT,
        screen=EntryScreen(max_deterioration_fraction=.1))['reasons']
    assert 'SPREAD_TOO_LARGE_RELATIVE_TO_RISK' in evaluate_entry(p,q,CONTRACT,
        screen=EntryScreen(max_spread_risk_fraction=.1))['reasons']
    assert 'INSUFFICIENT_REMAINING_REWARD' in evaluate_entry(p,q,CONTRACT,
        screen=EntryScreen(min_reward_remaining_fraction=.75))['reasons']


def test_acceptance_episode_and_first_eligible_selection():
    ledger=OpportunityLedger()
    first=plan(event='A')
    denied={'status':'REJECTED'}
    accepted={'status':'PASS'}
    a=ledger.add(first,denied,CONTRACT)
    assert a['first_opportunity'] and not a['first_eligible']
    assert a['lifecycle_event']=='NEW' and a['lifecycle']=='ACTIVE'
    b=ledger.add(plan(at=2_000,level=101.0,event='B'),accepted,CONTRACT)
    assert b['opportunity_id']==a['opportunity_id'] and b['first_eligible']
    c=ledger.add(plan(at=3_000,level=100.0,event='C'),accepted,CONTRACT)
    assert c['repeated_opportunity'] and not c['first_eligible']
    d=ledger.add(plan(at=4_000,accepted=3_900,event='D'),accepted,CONTRACT)
    assert d['first_opportunity'] and d['opportunity_id']!=a['opportunity_id']


def test_structural_change_invalidation_and_gap_uncertainty():
    ledger=OpportunityLedger()
    a=ledger.add(plan(event='A'),{'status':'PASS'},CONTRACT)
    b=ledger.add(plan(at=2_000,level=106,event='B'),{'status':'PASS'},CONTRACT)
    assert a['opportunity_id']!=b['opportunity_id']
    ledger.advance(quote(at=2_100,bid=94,ask=94.2,ltp=94.1))
    # With a 1.1-second continuous path the original idea can invalidate.
    assert ledger.opportunities[0]['lifecycle']=='INVALIDATED'
    c=ledger.add(plan(at=2_200,event='C'),{'status':'PASS'},CONTRACT)
    assert c['first_opportunity']
    uncertain=OpportunityLedger()
    u=uncertain.add(plan(event='U'),{'status':'PASS'},CONTRACT)
    uncertain.advance(quote(at=4_000,bid=94,ask=94.2,ltp=94.1))
    assert uncertain.opportunities[0]['path_uncertain']
    assert uncertain.opportunities[0]['lifecycle']=='ACTIVE'
    v=uncertain.add(plan(at=4_100,event='V'),{'status':'PASS'},CONTRACT)
    assert v['opportunity_id']==u['opportunity_id']
    uncertain.expire_session('2026-11-20')
    assert uncertain.opportunities[0]['lifecycle']=='EXPIRED'


def test_unknown_position_blocks_later_same_session_and_ledger_is_deterministic():
    ideas=[plan(at=1_000,event='A'),plan(at=2_000,event='B'),
           {**plan(at=86_401_000,event='C'), 'session_date':'2026-11-21'}]
    outcomes={'A':{'outcome':'UNKNOWN_EXIT','gross_r':None,'exit_ts':None},
              'B':{'outcome':'TP1_FIRST','gross_r':1.0,'exit_ts':3_000},
              'C':{'outcome':'SL_FIRST','gross_r':-1.0,'exit_ts':86_403_000}}
    active=_one_active(ideas,outcomes)
    assert active['selected']==2 and active['unknown_selected']==1
    assert active['complete_portfolio_r'] is None
    def ids():
        ledger=OpportunityLedger()
        return [ledger.add(p,{'status':'PASS'},CONTRACT)['opportunity_id'] for p in ideas]
    assert ids()==ids()


def test_replay_sidecar_is_opt_in_and_as_of(tmp_path, monkeypatch):
    import csv
    from fastapi import FastAPI
    from fastapi.testclient import TestClient
    from backend.replay_api import register_replay_routes
    monkeypatch.setenv('NIFTY_DATA_ROOT',str(tmp_path))
    folder=tmp_path/'outputs'/'niftyflow_trade_quality_v1'
    folder.mkdir(parents=True)
    with (folder/'all_136_plan_quality_decisions_v1_1.csv').open('w',newline='',encoding='utf-8') as handle:
        writer=csv.DictWriter(handle,fieldnames=['date','plan_id','signal_ts_ms',
            'entry_quality_available_at_ms','COMBINED_25_25_75_status','baseline_outcome'])
        writer.writeheader()
        writer.writerows([
            dict(date='2026-11-20',plan_id='EARLY',signal_ts_ms=1_000,
                 entry_quality_available_at_ms=1_100,COMBINED_25_25_75_status='PASS',baseline_outcome='TP1_FIRST'),
            dict(date='2026-11-20',plan_id='FUTURE',signal_ts_ms=1_200,
                 entry_quality_available_at_ms=2_000,COMBINED_25_25_75_status='REJECTED',baseline_outcome='SL_FIRST')])
    app=FastAPI()
    register_replay_routes(app,tmp_path)
    client=TestClient(app)
    route='/api/replay/trade-quality-v1?date=2026-11-20&as_of_ms=1500'
    assert client.get(route).json()['status']=='disabled'
    assert client.get('/api/replay/trade-quality-v1?date=2026-11-20&as_of_ms=1000&mode=approximate').json()['decisions']==[]
    result=client.get(route+'&mode=approximate').json()
    assert result['status']=='ready'
    assert [r['plan_id'] for r in result['decisions']]==['EARLY']
    assert 'baseline_outcome' not in result['decisions'][0]
    later=client.get('/api/replay/trade-quality-v1?date=2026-11-20&as_of_ms=2000&mode=approximate').json()
    assert [r['plan_id'] for r in later['decisions']]==['EARLY','FUTURE']


def test_relaxed_quote_gap_never_infers_barrier_order():
    p=plan()
    q=[quote(at=1_100),quote(at=4_100,bid=100.4,ask=100.6)]
    times=[x['ts'] for x in q]
    bar=[dict(start_ts_ms=0,end_ts_ms=60_000,low=94.0,high=106.0)]
    baseline=_sensitivity(p,q,times,CONTRACT,bar,15,2_500)
    relaxed=_sensitivity(p,q,times,CONTRACT,bar,15,5_000)
    assert baseline['outcome']=='UNKNOWN_EXIT'
    assert relaxed['outcome']=='AMBIGUOUS_OUTCOME'
    assert relaxed['gross_r'] is None
    missing=_sensitivity(p,q,times,CONTRACT,[],15,5_000)
    assert missing['outcome']=='UNKNOWN_EXIT'
    assert missing['reason']=='BAR_EVIDENCE_UNAVAILABLE'
    beyond=[dict(start_ts_ms=0,end_ts_ms=60_000,low=92.0,high=94.0)]
    beyond_result=_sensitivity(p,q,times,CONTRACT,beyond,15,5_000)
    assert beyond_result['outcome']=='AMBIGUOUS_OUTCOME'
