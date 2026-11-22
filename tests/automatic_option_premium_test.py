"""Deterministic paper option premium scenarios; no broker or Telegram network."""
from copy import deepcopy
from datetime import datetime
import math
from statistics import NormalDist
from zoneinfo import ZoneInfo

import pytest

from backend.amt_absorption_strategy import option_plan
from backend.manual_options_planner import DEFAULT_POLICY, quote_anchored_scenario
from backend.telegram_paper import format_plan

IST = ZoneInfo('Asia/Kolkata')
T = int(datetime(2026, 11, 23, 11, 0, tzinfo=IST).timestamp() * 1000)


def fixture(direction='LONG', *, ts=T):
    side = 'CE' if direction == 'LONG' else 'PE'
    plan = {'plan_id':'SYNTHETIC-PLAN', 'direction':direction,
            'session_date':'2026-11-23', 'timestamp_ms':ts,
            'setup_type':'VALUE_EDGE_REJECTION', 'auction_regime':'BALANCED',
            'entry_reference_price':22410 if direction == 'LONG' else 22490,
            'stop_loss':22399 if direction == 'LONG' else 22501,
            'target_1':22450, 'target_2':22500 if direction == 'LONG' else 22400,
            'initial_risk_points':11, 'gross_reward_risk_1':3.636}
    market = {'spot':{'price':22450,'ts_ms':ts,'source_generation':7,
                      'source_ref':f'IPC:SPOT:{ts}'},
              'futures':{'price':plan['entry_reference_price'],'ts_ms':ts,
                         'security_id':'999001','source_generation':7},
              'options':[{'type':side,'underlying':'NIFTY','expiry':'2026-11-23',
                          'security_id':'999101' if side == 'CE' else '999102',
                          'metadata_ref':'SYNTHETIC_DATED','segment':2,
                          'symbol':f'NIFTY-SYNTHETIC-{side}',
                          'strike':22400 if side == 'CE' else 22500,
                          'lot_size':50,'tick_size':.05,'bid':100,'ask':100.5,
                          'bid_qty':75,'ask_qty':75,'iv':18.0,'delta':.6,
                          'gamma':.001,'theta':-.1,'vega':.2,
                          'quote_ts_ms':ts,'chain_ts_ms':ts,
                          'quote_source':'DHAN_FULL_PACKET_RECEIVE',
                          'quote_time_kind':'COLLECTOR_PACKET_RECEIVE',
                          'source_generation':7,
                          'source_ref':{'epoch':'SYNTHETIC','sequence':3}}]}
    return plan, market


@pytest.mark.parametrize('direction,side', [('LONG','CE'),('SHORT','PE')])
def test_dated_call_put_have_all_frozen_structural_levels(direction, side):
    plan, market = fixture(direction)
    original = deepcopy(plan)
    option = option_plan(plan, market, T)
    assert option['status'] == 'PAPER_PLAN_READY'
    assert option['premium_estimate_status'] == 'OPTION_PLAN_READY_WITH_ESTIMATES'
    assert option['option_type'] == side and option['quantity'] == 50
    assert option['quote_source'] == 'DHAN_FULL_PACKET_RECEIVE'
    assert option['option_source_generation'] == 7 and option['chain_model_ts_ms'] == T
    assert option['vega'] == .2 and option['option_tick_size'] == .05
    assert option['planned_entry_premium'] == 100.55
    assert set(option['premium_scenarios']) == {'immediate','5m','15m','30m','primary'}
    levels = option['premium_scenarios']['primary']['levels']
    assert set(levels) == {'sl','tp1','tp2'}
    assert all(level['base_premium'] >= 0 and level['stressed_low'] >= 0 and
               level['stressed_high'] >= level['stressed_low'] and
               abs(level['base_premium']/.05-round(level['base_premium']/.05)) < 1e-6
               for level in levels.values())
    assert option['capital_required'] == 5027.5
    assert option['modeled_stop_path_gross_loss_rupees'] == round(
        max(0, (100.55-levels['sl']['stressed_low'])*50), 2)
    assert option['modeled_tp1_gross_reward_rupees'] == round(
        (levels['tp1']['stressed_low']-100.55)*50, 2)
    assert option['cost_policy_status'] == 'NET_R_UNAVAILABLE_COST_POLICY_MISSING'
    assert option['net_modeled_tp1_rr'] is None and plan == original


def _reference_bs(spot, strike, years, iv, call, rate):
    if years <= 0:
        return max(0, (spot-strike) if call else (strike-spot))
    normal = NormalDist()
    d1 = (math.log(spot/strike)+(rate+iv*iv/2)*years)/(iv*math.sqrt(years))
    d2 = d1-iv*math.sqrt(years)
    if call:
        return spot*normal.cdf(d1)-strike*math.exp(-rate*years)*normal.cdf(d2)
    return strike*math.exp(-rate*years)*normal.cdf(-d2)-spot*normal.cdf(-d1)


@pytest.mark.parametrize('direction', ['LONG','SHORT'])
def test_unshocked_and_stress_math_against_independent_normal_cdf(direction):
    plan, market = fixture(direction)
    option = market['options'][0]
    scenario = quote_anchored_scenario(option, market['spot']['price'],
        market['futures']['price'], plan['target_1'], 15, DEFAULT_POLICY)
    years = (datetime(2026,11,23,15,30,tzinfo=IST).timestamp()*1000-T)/(365*86400*1000)
    later = years-15/(365*24*60)
    call = direction == 'LONG'
    base = _reference_bs(22450, option['strike'], years, .18, call, .06)
    future_spot = 22450+plan['target_1']-market['futures']['price']
    expected = option['bid']+_reference_bs(future_spot, option['strike'], later,
                                            .18, call, .06)-base-.10
    expected = max(0, math.floor((max(0, expected)+1e-9)/.05)*.05)
    assert scenario['base_premium'] == pytest.approx(expected, abs=1e-6)
    stressed = []
    for basis in (-5, 5):
        for iv_change in (-.03, .03):
            estimate = (option['bid']+_reference_bs(future_spot+basis, option['strike'],
                later, .18+iv_change, call, .06)-base-.10)
            stressed.append(max(0, math.floor((max(0, estimate)+1e-9)/.05)*.05))
    assert scenario['stressed_low'] == pytest.approx(min(stressed), abs=1e-6)
    assert scenario['stressed_high'] == pytest.approx(max(stressed), abs=1e-6)
    assert scenario['stressed_low'] <= scenario['base_premium'] <= scenario['stressed_high']
    assert scenario['model_version'] == 'QUOTE_ANCHORED_BS_CHANGE_V1'


def test_no_tp2_and_deadline_horizons():
    ts = int(datetime(2026,11,23,15,10,tzinfo=IST).timestamp()*1000)
    plan, market = fixture(ts=ts)
    plan.pop('target_2')
    option = option_plan(plan, market, ts)
    assert option['tp2_status'] == 'TP2_NOT_DEFINED'
    assert 'tp2' not in option['premium_scenarios']['primary']['levels']
    assert option['primary_horizon_clipped'] and option['primary_horizon_minutes'] == 5
    assert option['premium_scenarios']['15m']['status'] == 'HORIZON_UNAVAILABLE'
    assert option['premium_scenarios']['30m']['status'] == 'HORIZON_UNAVAILABLE'
    assert option['premium_scenarios']['5m']['status'] == 'AVAILABLE'


@pytest.mark.parametrize('change,reason', [
    (lambda m:m['options'][0].update(iv=None), 'IV_MISSING_OR_INVALID'),
    (lambda m:m['options'][0].update(iv=float('nan')), 'IV_MISSING_OR_INVALID'),
    (lambda m:m['futures'].update(ts_ms=T-3000), 'FUTURES_PRICE_MISSING_OR_STALE_FOR_MODEL'),
    (lambda m:m['spot'].update(source_generation=8), 'SCENARIO_SOURCE_LINEAGE_UNVERIFIED'),
])
def test_valid_entry_without_scenario_evidence_has_no_fabricated_levels(change, reason):
    plan, market = fixture()
    change(market)
    option = option_plan(plan, market, T)
    assert option['status'] == 'PAPER_PLAN_READY'
    assert option['premium_estimate_status'] == 'OPTION_PLAN_READY_ESTIMATES_UNAVAILABLE'
    assert option['premium_estimate_reasons'] == [reason]
    assert 'premium_scenarios' not in option


@pytest.mark.parametrize('change,reason', [
    (lambda m:m['options'][0].update(bid=0), 'BID_ASK_UNAVAILABLE_OR_INVALID'),
    (lambda m:m['options'][0].update(quote_ts_ms=T-3001), 'QUOTE_STALE_OR_UNTIMED'),
    (lambda m:m['options'][0].update(chain_ts_ms=T-30001), 'CHAIN_MODEL_STALE_OR_UNTIMED'),
    (lambda m:m['options'][0].update(expiry='2026-11-22'), 'DATED_CALL_OR_PUT_UNAVAILABLE'),
    (lambda m:m['options'][0].update(bid=249.5,ask=250), 'FULL_PREMIUM_RISK_EXCEEDS_BUDGET'),
])
def test_quote_and_contract_gates_remain_blocking(change, reason):
    plan, market = fixture()
    change(market)
    option = option_plan(plan, market, T)
    assert option['status'] == 'NOT_EXECUTABLE'
    assert option['premium_estimate_status'] == 'OPTION_CONVERSION_BLOCKED'
    assert reason in option['reasons']


def test_expiry_day_and_no_remaining_horizon():
    ts = int(datetime(2026,11,23,15,14,59,tzinfo=IST).timestamp()*1000)
    plan, market = fixture(ts=ts)
    option = option_plan(plan, market, ts)
    assert option['primary_horizon_minutes'] == pytest.approx(1/60, abs=1e-4)
    assert option['premium_scenarios']['5m']['status'] == 'HORIZON_UNAVAILABLE'
    ts = int(datetime(2026,11,23,15,15,tzinfo=IST).timestamp()*1000)
    plan, market = fixture(ts=ts)
    option = option_plan(plan, market, ts)
    assert option['premium_estimate_status'] == 'OPTION_PLAN_READY_ESTIMATES_UNAVAILABLE'
    assert option['premium_estimate_reasons'] == ['NO_VALID_HOLDING_HORIZON']


def test_negative_reward_zero_stop_and_reviewed_costs(monkeypatch):
    plan, market = fixture()
    plan['target_1'] = plan['entry_reference_price']+.1
    option = option_plan(plan, market, T)
    assert option['modeled_tp1_gross_reward_rupees'] < 0
    assert 'MODELED_TP1_NOT_PROFITABLE' in option['model_warnings']
    import backend.amt_absorption_strategy as strategy
    def no_loss(*_args, **_kwargs):
        return {'base_premium':110,'stressed_low':105,'stressed_high':115,
                'assumed_hold_minutes':15,'basis_assumption':'TEST',
                'iv_assumption':'TEST','model_version':'TEST','low':105,'high':115}
    monkeypatch.setattr(strategy, 'quote_anchored_scenario', no_loss)
    option = option_plan(plan, market, T)
    assert option['modeled_stop_path_gross_loss_rupees'] == 0
    assert option['modeled_tp1_gross_rr'] is None
    option = option_plan(plan, market, T, pricing_policy={
        'cost_per_lot_roundtrip':100,'options_cost_policy_ref':'reviewed-test'})
    assert option['conservative_full_premium_risk_rupees'] == 5127.5
    assert option['net_modeled_tp1_rr'] is not None


def test_entry_and_exit_slippage_are_separate_and_tick_rounded():
    plan, market = fixture()
    option = option_plan(plan, market, T)
    assert option['planned_entry_premium'] == 100.55  # ask + one .05 tick
    assert option['execution_assumptions']['entry_slippage_ticks'] == 1
    assert option['execution_assumptions']['exit_slippage_ticks'] == 2
    changed = option_plan(plan, market, T, pricing_policy={'exit_slippage_ticks':4})
    assert changed['planned_entry_premium'] == option['planned_entry_premium']
    assert changed['premium_scenarios']['primary']['levels']['tp1']['base_premium'] == pytest.approx(
        option['premium_scenarios']['primary']['levels']['tp1']['base_premium']-.1)


def test_telegram_estimates_and_size_bound():
    plan, market = fixture()
    option = option_plan(plan, market, T)
    body = format_plan(plan, {'status':'PASS'}, option, 'SYNTHETIC-OPPORTUNITY')
    assert 'MODELED OPTION PREMIUMS' in body and 'TP1 R:R' in body
    assert 'Model estimates, not guaranteed fills' in body
    assert 'PAPER ONLY' in body and len(body) <= 4096
    plan['auction_references'] = {'defended':{'level':'x'*5000}}
    assert len(format_plan(plan, {'status':'PASS'}, option, 'SYNTHETIC-OPPORTUNITY')) <= 4096
