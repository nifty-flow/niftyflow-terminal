"""PaperPlan arithmetic against fictional verified metadata; no live data."""
from copy import deepcopy
from decimal import Decimal

import pytest

from backend.paper_contract import validate_paper_contract, BINDING_SCHEMA
from backend.paper_plan import calculate_paper_plan, COST_SCHEMA
from backend.signal_engine import SignalEngineV1
from tests.paper_contract_test import inputs
from tests.phase8_signal_engine_test import fixture


def case(side='BUY', tick='0.10'):
    market = fixture(bias='BUY_BIAS' if side=='BUY' else 'SELL_BIAS')
    ts = market['timestamp_ms']; day = market['setup_v1']['session_date']
    entry = 22680 if side=='BUY' else 22700
    invalidation = entry-10 if side=='BUY' else entry+10
    market['futures'] = entry
    market['setup_v1']['setup']['risk_context'].update(reference_price=entry,invalidation_level=invalidation)
    market.update(type='market_state',schema_version='NIFTYFlow-MarketState-V1.5',best_bid=entry-.1 if side=='BUY' else entry,
                  best_ask=entry if side=='BUY' else entry+.1,
                  source_timestamps_ms={k:ts for k in ('book','flow','liquidity')})
    market['data_quality']['book_crossed']=False
    market['amt_5m'].update(timestamp_ms=ts,session_date=day,previous_session_usable=False,
        vpoc=22620 if side=='BUY' else 22740, val=22600 if side=='BUY' else 22649.9,
        vah=22730.1 if side=='BUY' else 22750, ib_available=True,
        ib_high=22755.1 if side=='BUY' else 22780, ib_low=22590 if side=='BUY' else 22624.9)
    market['major_liquidity'].update(timestamp_ms=ts,setup_candidates_complete=True,
        setup_candidate_regions=[dict(region_id=1,side='ASK' if side=='BUY' else 'BID',major_candidate=True,
            lower_price=22780.1 if side=='BUY' else 22600,
            upper_price=22781.1 if side=='BUY' else 22600.9)])
    signal = SignalEngineV1().on_market_state(market)
    assert signal['status']=='PAPER_SIGNAL'
    metadata, _, _, references = inputs()
    metadata['exchange_tick_size']=references[0]['exchange_tick_size']=tick
    binding = dict(schema_version=BINDING_SCHEMA,signal_id=signal['signal_id'],observed_at_ms=ts,session_date=day,
        **{k:metadata[k] for k in ('security_id','exchange_segment','underlying','instrument_type','expiry')})
    verified = validate_paper_contract(metadata,signal_context=signal,observed_instrument=binding,authoritative_records=references)
    assert verified['status']=='VERIFIED'
    return verified,signal,market


def policy(ts):
    # Fictional reviewed fixture: these rates are NOT a verified broker tariff.
    return dict(schema_version=COST_SCHEMA,status='REVIEWED',policy_id='synthetic-costs-v1',
        review_reference='synthetic-math-review',effective_from='2026-10-01',effective_to='2026-10-31',
        sources=[dict(reference='synthetic-cost-fixture',sha256='c'*64,source_date='2026-09-30',available_at_ms=ts-10*86400000)],
        brokerage_per_order='20',exchange_rate='0.000018299',ipft_rate='0.000000001',sebi_rate='0.000001',
        stt_sell_rate='0.0005',stamp_buy_rate='0.00002',gst_rate='0.18',entry_slippage_ticks=0,exit_slippage_ticks=2)


@pytest.mark.parametrize('side,entry,stop,targets',[
    ('BUY','22680','22670',['22730','22755']), ('SELL','22700','22710',['22650','22625'])])
def test_directional_geometry_is_provisional_and_inputs_unchanged(side,entry,stop,targets):
    args=case(side); saved=deepcopy(args)
    out=calculate_paper_plan(*args)
    assert out['status']=='PROVISIONAL_PLAN' and out['reasons']==[]
    plan=out['plan']
    assert plan['entry_reference']['price']==entry and plan['stop']['price']==stop
    assert [t['price'] for t in plan['targets']]==targets
    assert plan['gross_risk_points']=='10'
    assert [t['reward_to_risk'] for t in plan['targets']]==['5','7.5']
    assert plan['tranche_units']==[65,65] and plan['cost_model']['status']=='COST_MODEL_UNAVAILABLE'
    assert plan['cost_model']['tranches'] is None and out['fill'] is None
    assert plan['entry_reference']['kind']=='PROVISIONAL_QUOTE_REFERENCE'
    assert plan['entry_reference']['fill'] is None and out['execution_enabled'] is False
    assert args==saved and calculate_paper_plan(*args)==out
    out['plan']['contract']['provenance']['reference']='modified result'
    out['plan']['targets'][0]['sources'][0]['price']='modified result'
    assert args==saved


def test_nearest_opposing_major_is_not_skipped_for_more_attractive_rr():
    verified,signal,market=case()
    region=market['major_liquidity']['setup_candidate_regions'][0]
    region.update(lower_price=22685.1,upper_price=22687)
    out=calculate_paper_plan(verified,signal,market)
    assert [t['price'] for t in out['plan']['targets']]==['22685','22730']
    assert out['plan']['targets'][0]['reward_to_risk']=='0.5'
    assert out['plan']['targets'][0]['sources'][0]['region_id']==1


def test_objectives_coalesce_by_rounded_price_with_all_provenance_and_deterministic_order():
    verified,signal,market=case()
    regions=market['major_liquidity']['setup_candidate_regions']
    regions.extend([dict(region_id=3,side='ASK',major_candidate=True,lower_price=22730.1,upper_price=22731),
                    dict(region_id=2,side='ASK',major_candidate=True,lower_price=22720.1,upper_price=22721)])
    out=calculate_paper_plan(verified,signal,market)
    assert [t['price'] for t in out['plan']['targets']]==['22720','22730']
    assert len(out['plan']['targets'][1]['sources'])==2
    regions.reverse()
    assert calculate_paper_plan(verified,signal,market)==out


@pytest.mark.parametrize('side,entry,stop,target',[
    ('BUY','22680.1','22670','22730'), ('SELL','22700','22710.1','22650')])
def test_adverse_exchange_tick_rounding_does_not_change_analytical_ticks(side,entry,stop,target):
    verified,signal,market=case(side)
    market['best_ask' if side=='BUY' else 'best_bid']=22680.04 if side=='BUY' else 22700.06
    signal['paper_signal']['structural_invalidation_reference']=22670.09 if side=='BUY' else 22710.01
    market['amt_5m']['vah' if side=='BUY' else 'val']=22730.19 if side=='BUY' else 22649.81
    out=calculate_paper_plan(verified,signal,market)
    assert out['status']=='PROVISIONAL_PLAN'
    assert out['plan']['entry_reference']['price']==entry
    assert out['plan']['stop']['price']==stop and out['plan']['targets'][0]['price']==target


@pytest.mark.parametrize('mutation,reason',[
    ('contract','VERIFIED_CONTRACT_REQUIRED'), ('other_signal','VERIFIED_CONTRACT_REQUIRED'),
    ('snapshot_time','SIGNAL_TIME_SNAPSHOT_REQUIRED'), ('candidate','SNAPSHOT_CANDIDATE_MISMATCH'),
    ('missing_bid','BID_UNAVAILABLE'), ('locked','BOOK_LOCKED_OR_CROSSED'),
    ('stop','INVALID_STOP_GEOMETRY'), ('missing_stop','STRUCTURAL_STOP_UNAVAILABLE'),
    ('source_stale','SOURCE_NOT_FRESH:book'), ('future_book','SOURCE_TIMESTAMP_INVALID:book'),
    ('old_book','SOURCE_TIMESTAMP_INVALID:book'), ('future_amt','AMT_CONTEXT_NOT_CAUSAL_OR_FRESH'),
    ('stale_amt','AMT_CONTEXT_NOT_CAUSAL_OR_FRESH'), ('wrong_amt_day','AMT_CONTEXT_UNAVAILABLE'),
    ('truncated','MAJOR_OBJECTIVES_INCOMPLETE'), ('future_major','MAJOR_CONTEXT_NOT_CAUSAL_OR_FRESH'),
    ('invalid_major','MAJOR_REGION_INVALID'), ('overlap','OPPOSING_REGION_OVERLAPS_ENTRY'),
    ('missing_level','OBJECTIVE_PRICE_INVALID:developing_amt:vpoc'),
    ('too_close','OBJECTIVE_TOO_CLOSE_AFTER_ROUNDING'), ('one_target','INSUFFICIENT_STRUCTURAL_OBJECTIVES'),
])
def test_explainable_no_plan_preserves_paper_signal(mutation,reason):
    verified,signal,market=case()
    if mutation=='contract': verified['status']='REJECTED'
    elif mutation=='other_signal': verified['signal_id']='other'
    elif mutation=='snapshot_time': market['timestamp_ms']+=1
    elif mutation=='candidate': market['setup_v1']['candidate_id']='other'
    elif mutation=='missing_bid': del market['best_bid']
    elif mutation=='locked': market['best_bid']=market['best_ask']
    elif mutation=='stop': signal['paper_signal']['structural_invalidation_reference']=22700
    elif mutation=='missing_stop': del signal['paper_signal']['structural_invalidation_reference']
    elif mutation=='source_stale': market['data_quality']['source_status']['book']='STALE'
    elif mutation=='future_book': market['source_timestamps_ms']['book']+=1
    elif mutation=='old_book': market['source_timestamps_ms']['book']-=1501
    elif mutation=='future_amt': market['amt_5m']['timestamp_ms']+=1
    elif mutation=='stale_amt': market['amt_5m']['timestamp_ms']-=15001
    elif mutation=='wrong_amt_day': market['amt_5m']['session_date']='2026-10-13'
    elif mutation=='truncated': market['major_liquidity']['setup_candidates_complete']=False
    elif mutation=='future_major': market['major_liquidity']['timestamp_ms']+=1
    elif mutation=='invalid_major': market['major_liquidity']['setup_candidate_regions'][0]['lower_price']=None
    elif mutation=='overlap': market['major_liquidity']['setup_candidate_regions'][0].update(lower_price=22679,upper_price=22681)
    elif mutation=='missing_level': market['amt_5m']['vpoc']=None
    elif mutation=='too_close': market['amt_5m']['vah']=22680.01
    elif mutation=='one_target':
        market['amt_5m']['ib_available']=False
        market['major_liquidity']['setup_candidate_regions']=[]
    before=deepcopy(signal)
    out=calculate_paper_plan(verified,signal,market)
    assert out['status']=='NO_PLAN' and out['plan'] is None and reason in out['reasons']
    assert signal==before and signal['status']=='PAPER_SIGNAL'


def test_prior_levels_require_complete_earlier_same_contract_summary():
    verified,signal,market=case()
    previous=dict(session_date='2026-10-09',coverage_status='COMPLETE',vpoc=22700.1,vah=22710.1,
        val=22600,session_high=22800,session_low=22500,session_close=22690,
        contract_identity={k:verified['contract'][k] for k in ('security_id','exchange_segment','underlying','instrument_type','expiry')})
    market['amt_5m'].update(previous_session_usable=True,previous_session=previous)
    out=calculate_paper_plan(verified,signal,market)
    assert [t['price'] for t in out['plan']['targets']]==['22689.9','22700']
    assert out['plan']['targets'][0]['sources'][0]['session_date']=='2026-10-09'
    previous['contract_identity']['security_id']='unverified'
    out=calculate_paper_plan(verified,signal,market)
    assert out['status']=='PROVISIONAL_PLAN' and 'PREVIOUS_CONTRACT_UNVERIFIED' in out['plan']['omissions']
    assert [t['price'] for t in out['plan']['targets']]==['22730','22755']
    previous['session_date']='2026-10-13'
    assert calculate_paper_plan(verified,signal,market)['status']=='NO_PLAN'


@pytest.mark.parametrize('side,rr',[('BUY','1.5433979746306528'),('SELL','1.5430117693084815')])
def test_supplied_reviewed_cost_policy_matches_hand_checked_rounding(side,rr):
    args=case(side); costs=policy(args[1]['timestamp_ms']); before=deepcopy(costs)
    out=calculate_paper_plan(*args,reviewed_cost_policy=costs)
    net=out['plan']['cost_model']
    assert net['status']=='INDICATIVE'
    assert abs(Decimal(net['tranches'][0]['reward_to_risk'])-Decimal(rr))<Decimal('.000000001')
    assert costs==before and out['fill'] is None
    costs['policy_id']='modified-input'
    assert net['policy']['policy_id']=='synthetic-costs-v1'


@pytest.mark.parametrize('mutation',['missing','unreviewed','future','expired','missing_rate','negative_rate','missing_slippage'])
def test_unavailable_cost_policy_never_becomes_zero_costs(mutation):
    args=case(); costs=policy(args[1]['timestamp_ms'])
    if mutation=='missing': costs=None
    elif mutation=='unreviewed': costs['status']='PROPOSED'
    elif mutation=='future': costs['sources'][0]['available_at_ms']=args[1]['timestamp_ms']+1
    elif mutation=='expired': costs['effective_to']='2026-10-11'
    elif mutation=='missing_rate': del costs['stt_sell_rate']
    elif mutation=='negative_rate': costs['exchange_rate']='-1'
    elif mutation=='missing_slippage': del costs['entry_slippage_ticks']
    out=calculate_paper_plan(*args,reviewed_cost_policy=costs)
    assert out['status']=='PROVISIONAL_PLAN'
    assert out['plan']['cost_model']['status']=='COST_MODEL_UNAVAILABLE'
    assert out['plan']['cost_model']['tranches'] is None


def test_allocation_is_configurable_without_a_position_or_journal():
    args=case()
    out=calculate_paper_plan(*args,tranche_lots=(1,2),reviewed_cost_policy=policy(args[1]['timestamp_ms']))
    assert out['plan']['tranche_units']==[65,130]
    assert [r['units'] for r in out['plan']['cost_model']['tranches']]==[65,130]
    for bad in ((0,1),(1,),('1',1)):
        assert calculate_paper_plan(*args,tranche_lots=bad)['reasons']==['TRANCHE_ALLOCATION_INVALID']


@pytest.mark.parametrize('mutation,reason',[
    ('schema','SIGNAL_TIME_SNAPSHOT_REQUIRED'), ('reference','SIGNAL_REFERENCE_MISMATCH'),
    ('stale_major','MAJOR_CONTEXT_NOT_CAUSAL_OR_FRESH'), ('major_flags','MAJOR_OBJECTIVES_INCOMPLETE'),
    ('ib','IB_GEOMETRY_INVALID'), ('value','AMT_VALUE_GEOMETRY_INVALID')])
def test_snapshot_consistency_and_incomplete_sources_are_not_bypassed(mutation,reason):
    args=case(); market=args[2]
    if mutation=='schema': market['schema_version']='unknown'
    elif mutation=='reference': market['futures']+=1
    elif mutation=='stale_major': market['major_liquidity']['timestamp_ms']-=2501
    elif mutation=='major_flags': market['major_liquidity']['data_quality']['flags']=['INCOMPLETE_LIQUIDITY_SOURCE']
    elif mutation=='ib': market['amt_5m']['ib_low']=99999
    elif mutation=='value': market['amt_5m']['vpoc']=99999
    assert calculate_paper_plan(*args)['reasons']==[reason]


def test_different_verified_exchange_tick_controls_rounding():
    args=case(tick='0.25')
    args[2]['best_ask']=22680.04
    args[1]['paper_signal']['structural_invalidation_reference']=22670.13
    plan=calculate_paper_plan(*args)['plan']
    assert plan['contract']['exchange_tick_size']=='0.25'
    assert plan['entry_reference']['price']=='22680.25'
    assert plan['stop']['price']=='22670'
    assert plan['targets'][0]['price']=='22729.75'


def test_expiry_day_metadata_can_be_verified_but_plan_is_excluded():
    verified,signal,market=case()
    metadata=deepcopy(verified['contract'])
    metadata['expiry']=metadata['effective_to']=signal['session_date']
    binding=dict(schema_version=BINDING_SCHEMA,signal_id=signal['signal_id'],
        observed_at_ms=signal['timestamp_ms'],session_date=signal['session_date'],
        **{k:metadata[k] for k in ('security_id','exchange_segment','underlying','instrument_type','expiry')})
    verified=validate_paper_contract(metadata,signal_context=signal,observed_instrument=binding,authoritative_records=[deepcopy(metadata)])
    assert verified['status']=='VERIFIED'
    assert calculate_paper_plan(verified,signal,market)['reasons']==['CONTRACT_NOT_APPLICABLE']


def test_absent_optional_prior_identity_never_fabricates_targets():
    verified,signal,market=case()
    market['amt_5m'].update(previous_session_usable=True,previous_session=dict(
        session_date='2026-10-09',coverage_status='COMPLETE',vpoc=22681))
    plan=calculate_paper_plan(verified,signal,market)['plan']
    assert 'PREVIOUS_CONTRACT_UNVERIFIED' in plan['omissions']
    assert all(s['source']!='previous_amt' for t in plan['targets'] for s in t['sources'])


def test_zero_explicit_rates_are_distinct_from_missing_cost_policy():
    args=case(); costs=policy(args[1]['timestamp_ms'])
    for name in ('brokerage_per_order','exchange_rate','ipft_rate','sebi_rate','stt_sell_rate','stamp_buy_rate','gst_rate'):
        costs[name]='0'
    costs['entry_slippage_ticks']=costs['exit_slippage_ticks']=0
    model=calculate_paper_plan(*args,reviewed_cost_policy=costs)['plan']['cost_model']
    assert model['status']=='INDICATIVE'
    assert [t['reward_to_risk'] for t in model['tranches']]==['5','7.5']


def test_entry_slippage_is_a_reviewed_scenario_not_a_fill():
    args=case(); costs=policy(args[1]['timestamp_ms'])
    costs['entry_slippage_ticks']=5
    out=calculate_paper_plan(*args,reviewed_cost_policy=costs)
    assert out['plan']['entry_reference']['price']=='22680'
    assert out['plan']['cost_model']['entry_assumption']=='22680.5'
    assert out['fill'] is None and args[1]['paper_signal']['estimated_fill_price'] is None


def test_decimal_context_cannot_change_plan_or_raise_ambient_rounding_traps():
    from decimal import localcontext, Inexact, Rounded, ROUND_DOWN
    import json
    args=case(); costs=policy(args[1]['timestamp_ms'])
    costs['brokerage_per_order']=Decimal('20')
    expected=calculate_paper_plan(*args,reviewed_cost_policy=costs)
    with localcontext() as context:
        context.prec=4; context.rounding=ROUND_DOWN
        context.traps[Inexact]=context.traps[Rounded]=True
        assert calculate_paper_plan(*args,reviewed_cost_policy=costs)==expected
    json.dumps(expected,allow_nan=False)


@pytest.mark.parametrize('mutation,reason',[
    ('units','COST_POLICY_RATE_UNIT_INVALID'), ('dates','COST_POLICY_DATES_INVALID'),
    ('source_date','COST_POLICY_SOURCE_DATE_INVALID')])
def test_invalid_cost_schedule_is_explicit_and_not_echoed(mutation,reason):
    args=case(); costs=policy(args[1]['timestamp_ms'])
    if mutation=='units': costs['gst_rate']='18'
    elif mutation=='dates': costs['effective_to']='bad-input'
    else: costs['sources'][0]['source_date']='bad-input'
    cost=calculate_paper_plan(*args,reviewed_cost_policy=costs)['plan']['cost_model']
    assert cost['status']=='COST_MODEL_UNAVAILABLE' and cost['reason']==reason
