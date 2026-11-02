"""Fictional ordered observations only; no historical or prospective inputs."""
from copy import deepcopy
import hashlib
import json

import pytest

from tools.research.absorption_confirmation_ledger import ConfirmationLedger
from tools.research.absorption_reclaim import stamp, NS, MS

DAY='2026-01-05'
T=stamp(DAY,'09:45:00')


def evidence():
    return dict(status='PASS',reference='SYNTHETIC-REVIEW-ONLY',start_ns=stamp(DAY,'09:15:00'),
                end_ns=stamp(DAY,'10:30:00'),session_open_ns=stamp(DAY,'09:15:00'),
                cumulative_state='PASS',state_lineage='PASS',identity=['123',2],generation=1)


def state(t,sign=1):
    ms=t//MS
    return dict(best_bid=102.01 if sign==1 else 117.89,best_ask=102.11 if sign==1 else 117.99,
        spread_status='NORMAL',source_timestamps_ms={k:ms for k in ('book','flow','liquidity')},
        data_quality=dict(source_status={k:'FRESH' for k in ('book','flow','liquidity')},
                          book_crossed=False,spread_status='NORMAL'),
        amt_5m=dict(available=True,status='AVAILABLE',session_date=DAY,timestamp_ms=ms,
                   session_coverage='OPEN_ANCHORED',val=100,vpoc=110,vah=120),
        major_liquidity=dict(available=True,status='AVAILABLE',timestamp_ms=ms,
            data_quality=dict(source_complete=True),setup_candidates_complete=True,setup_candidate_regions=[]),
        setup_v1=dict(status='WATCH'),signal_v1=dict(status='NO_TRADE'))


def event(t,sign=1,eid='1'):
    return dict(engine_event_id=eid,classification='ABSORPTION_CANDIDATE',
        direction='SELL' if sign==1 else 'BUY',causal_window_complete=True,
        anchor_timestamp_ms=(t-NS)//MS,finalized_timestamp_ms=t//MS)


def contract():
    # Source metadata fixture, not a synthetic VERIFIED or PAPER_SIGNAL binding.
    c=dict(schema_version='NIFTYFlow-FuturesContract-V1',security_id='123',exchange_segment=2,
        underlying='NIFTY',instrument_type='FUTIDX',expiry='2026-01-29',lot_size=65,
        exchange_tick_size='0.10',effective_from='2026-01-01',effective_to='2026-01-29',
        source_date='2026-01-01',source_name='NSE',
        provenance=dict(reference='SYNTHETIC-METADATA',sha256='a'*64,available_at_ms=stamp(DAY,'08:00:00')//MS))
    return dict(metadata=c,sha256=hashlib.sha256(json.dumps(c,sort_keys=True).encode()).hexdigest(),review_reference='SYNTHETIC-REVIEW')


def bar(start,minutes,sign=1,success=True):
    return dict(start_ts_ms=start//MS,end_ts_ms=(start+minutes*60*NS)//MS,closed=True,
        largest_gap_ms=1000,open=100 if sign==1 else 120,low=98 if sign==1 else 116,
        high=104 if sign==1 else 122,close=(103 if success else 100) if sign==1 else (117 if success else 120))


def feed(o,t,sign=1,*,bars=(),events=(),price=None,ev=None,s=None,barrier=None,seq=0,kind='futures'):
    order=(t,1,seq)
    envelopes=[dict(minutes=m,bar=b,available_order=list(order)) for m,b in bars]
    o.observe(order,kind,state(t,sign) if s is None else s,events=events,
        quote=dict(ltp=(99 if sign==1 else 121) if price is None else price,
                   security_id='123',exchange_segment=2) if kind=='futures' else None,
        bars=envelopes,evidence=evidence() if ev is None else ev,barrier=barrier)


def run(sign=1,*,success=True,metadata=True,entry_state=None):
    o=ConfirmationLedger(DAY,contract=contract() if metadata else None)
    a=T+55*NS
    feed(o,a,sign,events=[event(a,sign)])
    for sec in range(56,301):
        bs=[]
        if sec%60==0:bs.append((1,bar(T+(sec-60)*NS,1,sign,success)))
        if sec==300:bs.append((5,bar(T,5,sign,success)))
        feed(o,T+sec*NS,sign,bars=bs,s=entry_state(T+sec*NS,sign) if entry_state else None)
        if sec in (60,300):
            t=T+sec*NS+250*MS
            feed(o,t,sign,s=entry_state(t,sign) if entry_state else None)
    return o


@pytest.mark.parametrize('sign',[1,-1])
def test_both_directions_and_arms_actual_publication_and_geometry(sign):
    o=run(sign);result=o.finish()
    assert len(result['attempts'])==2
    for a in result['attempts']:
        assert a['status']=='CONFIRMED'
        assert a['available_order'][0]<a['first_close']['bar']['end_ts_ms']*MS<=a['confirmation_order'][0]
        assert a['entry_order'][0]==a['confirmation_order'][0]+250*MS
        assert a['geometry']['status']=='DETACHED_REFERENCES'
        assert a['geometry']['costs']=='UNKNOWN'
        assert [t['label'] for t in a['geometry']['targets']]==['TP1','TP2']
        assert a['original_decisions']['signal_v1']['status']=='NO_TRADE'
        assert not a['geometry']['is_paperplan'] and not a['source_qualified']
        assert a['geometry']['structural_sl']==('97.9' if sign==1 else '122.1')


@pytest.mark.parametrize('sign',[1,-1])
def test_failed_or_equal_first_close_never_substitutes_later_winner(sign):
    o=run(sign,success=False)
    for a in o.attempts:
        assert a['status']=='REJECTED'
        assert a['reasons']==['FIRST_CLOSE_FAILED_RECLAIM']
        assert 'confirmation_order' not in a and 'geometry' not in a


def test_bar_ending_at_A_cannot_confirm_new_event_and_opening_quote_cannot_supply_excursion():
    o=ConfirmationLedger(DAY)
    feed(o,T+60*NS,bars=[(1,bar(T,1))],events=[event(T+60*NS)],price=101)
    a=o.attempts[0];assert 'first_close' not in a and 'excursion_order' not in a
    for sec in range(61,121):
        feed(o,T+sec*NS,price=101 if sec<120 else 99,bars=[(1,bar(T+60*NS,1))] if sec==120 else [])
    assert 'first_close' not in a and a['excursion_order'][0]==T+120*NS
    for sec in range(121,181):
        feed(o,T+sec*NS,bars=[(1,bar(T+120*NS,1))] if sec==180 else [])
    assert a['confirmation_order'][0]==T+180*NS


def test_missing_targets_do_not_invent_TP_or_search_another_E():
    def missing(t,sign):
        s=state(t,sign);s['major_liquidity']={};return s
    o=run(entry_state=missing)
    for a in o.attempts:
        assert a['status']=='CONFIRMED' and a['geometry']['status']=='UNKNOWN'
        assert not a['geometry']['targets']
    before=deepcopy(o.attempts[1]['geometry'])
    feed(o,T+301*NS)
    assert o.attempts[1]['geometry']==before


def test_metadata_missing_keeps_unrounded_only():
    o=run(metadata=False)
    g=o.attempts[0]['geometry']
    assert g['contract']=='UNKNOWN' and g['status']=='UNKNOWN'
    assert g['unrounded_references']['entry_reference'] and not g['targets']


@pytest.mark.parametrize('change',[None,'reset','generation','gap','identity'])
def test_unknown_source_reset_generation_gap_cancel_both_pending_arms(change):
    o=ConfirmationLedger(DAY);a=T+55*NS
    feed(o,a,events=[event(a)])
    e=evidence();barrier=None;t=a+NS
    if change is None:e={}
    if change=='reset':barrier='ANALYTICAL_RESET'
    if change=='generation':e['generation']=2
    if change=='gap':t=a+6*NS
    if change=='identity':e['identity']=['456',2]
    feed(o,t,ev=e,barrier=barrier)
    assert all(x['status']=='CANCELLED' for x in o.attempts)


def test_missing_publication_and_future_bar_fail_closed():
    for b in [bar(T+60*NS,1),dict(bar(T,1),largest_gap_ms=15001),dict(bar(T,1),close=float('nan'))]:
        o=ConfirmationLedger(DAY);feed(o,T+55*NS,events=[event(T+55*NS)])
        feed(o,T+56*NS,bars=[(1,b)])
        assert all(a['status']=='CANCELLED' for a in o.attempts)


def test_missing_completed_1m_bar_does_not_create_5m_structural_stop():
    o=ConfirmationLedger(DAY);a=T+55*NS;feed(o,a,events=[event(a)])
    for sec in range(56,301):
        feed(o,T+sec*NS,bars=[(5,bar(T,5))] if sec==300 else [])
    assert o.attempts[1]['status']=='UNKNOWN'
    assert o.attempts[1]['reasons']==['COMPLETED_1M_STRUCTURE_GAP']


def test_exact_group_boundary_and_overlapping_pending_groups():
    o=ConfirmationLedger(DAY);a=T+55*NS
    feed(o,a,events=[event(a)])
    for sec in range(56,176):
        evs=[event(T+sec*NS,eid='linked')] if sec==174 else [event(T+sec*NS,eid='new')] if sec==175 else []
        feed(o,T+sec*NS,events=evs)
    assert [g['event_ids'] for g in o.groups]==[['0:1','0:linked'],['0:new']]
    assert len(o.attempts)==4 and o.attempts[0]['deadline_ns']==a+600*NS


def test_expiry_and_end_of_evidence_keep_unsuccessful_attempts():
    o=ConfirmationLedger(DAY);a=T+55*NS;feed(o,a,events=[event(a)],price=101)
    for sec in range(56,657):
        bs=[]
        for m in (1,5):
            if sec%(m*60)==0:
                b=bar(T+(sec-m*60)*NS,m);b.update(open=101,low=101,close=101)
                bs.append((m,b))
        feed(o,T+sec*NS,price=101,bars=bs)
    assert all(x['status']=='EXPIRED' and x['reasons']==['NO_EXCURSION'] for x in o.attempts)
    other=ConfirmationLedger(DAY);feed(other,a,events=[event(a)])
    assert all(x['status']=='UNKNOWN' for x in other.finish()['attempts'])


def test_input_mutation_duplicate_order_and_absent_qualification():
    o=ConfirmationLedger(DAY);a=T+55*NS;s=state(a);e=event(a)
    feed(o,a,events=[e],s=s,ev={})
    e['direction']='BUY';s['amt_5m']['val']=500
    assert o.events[0]['event']['direction']=='SELL' and o.events[0]['status']=='UNKNOWN'
    assert not o.attempts
    with pytest.raises(ValueError):feed(o,a)


def test_first_invalid_entry_quote_terminal_and_does_not_modify_confirmation():
    def bad(t,sign):
        s=state(t,sign);s['best_bid']=s['best_ask'];return s
    o=run(entry_state=bad)
    assert all(x['status']=='CONFIRMED' and x['geometry']['status']=='UNKNOWN' for x in o.attempts)
    before=deepcopy(o.attempts[1]);feed(o,T+301*NS)
    assert o.attempts[1]==before


def test_nearest_target_too_close_is_not_skipped_to_rescue_farther_plan():
    def close_target(t,sign):
        s=state(t,sign);s['amt_5m']['vpoc']=102.12;return s
    o=run(entry_state=close_target)
    assert all(x['geometry']['status']=='UNKNOWN' for x in o.attempts)
    assert o.attempts[0]['geometry']['reasons']==['ROUNDING_OR_OBJECTIVE_TOO_CLOSE']


def test_barrier_starts_new_group_even_within_original_120_seconds():
    o=ConfirmationLedger(DAY);a=T+55*NS;feed(o,a,events=[event(a)])
    feed(o,a+NS,barrier='RESET')
    feed(o,a+2*NS,events=[event(a+2*NS,eid='after')])
    assert len(o.groups)==2 and len(o.attempts)==4
    assert all(a['status']=='CANCELLED' for a in o.attempts[:2])


def test_contract_wrong_identity_future_provenance_and_missing_review_stay_unknown():
    for mutation in ('identity','future','review'):
        c=contract()
        if mutation=='identity':c['metadata']['security_id']='456'
        if mutation=='future':c['metadata']['provenance']['available_at_ms']=(T+601*NS)//MS
        if mutation=='review':c.pop('review_reference')
        c['sha256']=hashlib.sha256(json.dumps(c['metadata'],sort_keys=True).encode()).hexdigest()
        o=ConfirmationLedger(DAY,contract=c);a=T+55*NS;feed(o,a,events=[event(a)])
        for sec in range(56,61):feed(o,T+sec*NS,bars=[(1,bar(T,1))] if sec==60 else [])
        feed(o,T+60*NS+250*MS)
        assert o.attempts[0]['geometry']['contract']=='UNKNOWN'


def test_actual_publication_delay_is_C_and_latency_not_nominal_bar_end():
    o=ConfirmationLedger(DAY);a=T+55*NS;feed(o,a,events=[event(a)])
    for sec in range(56,60):feed(o,T+sec*NS)
    c=T+60*NS+900*MS;feed(o,c,bars=[(1,bar(T,1))])
    assert o.attempts[0]['confirmation_order'][0]==c
    feed(o,c+249*MS);assert 'entry_order' not in o.attempts[0]
    feed(o,c+250*MS);assert o.attempts[0]['entry_order'][0]==c+250*MS


def test_missing_bar_publication_is_recorded_and_one_sided_lookahead_is_not_allowed():
    o=ConfirmationLedger(DAY);a=T+55*NS;feed(o,a,events=[event(a)])
    o.observe((a+NS,1,0),'clock',state(a+NS),bars=[dict(minutes=1,bar=bar(T,1))],evidence=evidence())
    assert all(a['status']=='CANCELLED' for a in o.attempts)


def test_causal_quote_location_not_event_anchor_price_and_boundary_never_moves():
    o=ConfirmationLedger(DAY);a=T+55*NS;e=event(a);e['event_price']=9999
    feed(o,a,events=[e])
    for sec in range(56,61):
        s=state(T+sec*NS);s['amt_5m']['val']=50
        feed(o,T+sec*NS,s=s,bars=[(1,bar(T,1))] if sec==60 else [])
    assert o.attempts[0]['boundary']==100 and o.attempts[0]['status']=='CONFIRMED'


def test_same_time_dedup_and_disjoint_selection_are_before_geometry_quality():
    # Two anchored groups, both pending until the same first decisive close.
    o=ConfirmationLedger(DAY);a=T+NS
    feed(o,a,events=[event(a)],price=101)
    for sec in range(2,301):
        bs=[]
        if sec%60==0:bs.append((1,dict(bar(T+(sec-60)*NS,1),close=101)))
        if sec==300:bs.append((5,bar(T,5)))
        evs=[event(T+sec*NS,eid='second')] if sec==121 else []
        feed(o,T+sec*NS,events=evs,price=99 if sec>=250 else 101,bars=bs)
    result=o.snapshot();eps=[e for e in result['episodes'] if e['minutes']==5]
    assert len(eps)==1 and eps[0]['linked_attempt_ids']==['0:1:5','0:second:5']
    assert eps[0]['available_order'][0]==a and eps[0]['disjoint']


def test_bad_5m_bar_does_not_invent_failure_of_valid_1m_arm():
    o=ConfirmationLedger(DAY);a=T+55*NS;feed(o,a,events=[event(a)])
    for sec in range(56,61):
        bs=[(1,bar(T,1)),(5,dict(bar(T,5),closed=False))] if sec==60 else []
        feed(o,T+sec*NS,bars=bs)
    assert o.attempts[0]['status']=='CONFIRMED' and o.attempts[1]['status']=='CANCELLED'


def test_missing_first_publication_cannot_be_replaced_by_delayed_clean_snapshot():
    o=ConfirmationLedger(DAY);a=T+55*NS;feed(o,a,events=[event(a)])
    for sec in range(56,61):feed(o,T+sec*NS)
    feed(o,T+60*NS+100*MS,bars=[(1,bar(T,1))])
    assert all(a['status']=='UNKNOWN' and 'confirmation_order' not in a for a in o.attempts)


def test_reviewed_cost_scenarios_reuse_paperplan_floors_without_signal_or_fill():
    policy=dict(schema_version='NIFTYFlow-IndicativeFuturesCosts-V1',status='REVIEWED',
        policy_id='synthetic-only',review_reference='synthetic-math',effective_from='2026-01-01',effective_to='2026-01-29',
        sources=[dict(reference='synthetic-only',sha256='b'*64,source_date='2026-01-01',available_at_ms=stamp(DAY,'08:00:00')//MS)],
        brokerage_per_order='20',exchange_rate='.00002',ipft_rate='.000001',sebi_rate='.000001',
        stt_sell_rate='.0005',stamp_buy_rate='.00002',gst_rate='.18',entry_slippage_ticks=1,exit_slippage_ticks=3)
    original=deepcopy(policy);o=ConfirmationLedger(DAY,contract=contract(),reviewed_costs=policy)
    a=T+55*NS;feed(o,a,events=[event(a)])
    for sec in range(56,61):feed(o,T+sec*NS,bars=[(1,bar(T,1))] if sec==60 else [])
    feed(o,T+60*NS+250*MS)
    g=o.attempts[0]['geometry']
    assert g['costs']=='SUPPLIED_REVIEWED_SCENARIOS' and policy==original
    assert g['cost_scenarios']['base']['policy']['entry_slippage_ticks']==2
    assert g['cost_scenarios']['base']['policy']['exit_slippage_ticks']==3
    assert g['cost_scenarios']['stress']['policy']['entry_slippage_ticks']==4
    assert g['cost_scenarios']['stress']['policy']['exit_slippage_ticks']==4
    assert g['fill'] is None and g['is_paperplan'] is False


@pytest.mark.parametrize('sign',[1,-1])
def test_existing_execution_and_amt_bar_publications_with_synthetic_prices(sign):
    from backend.execution_context_engine import ExecutionContextEngineV1
    from backend.amt_context_engine import AMTContextEngineV1, AMTContextConfig
    execution=ExecutionContextEngineV1()
    amt=AMTContextEngineV1(AMTContextConfig(profile_refresh_ms=0),state_path=None)
    o=ConfirmationLedger(DAY,contract=contract());last={1:None,5:None}
    for sec in range(302):
        t=T+sec*NS
        price=(99 if sign==1 else 121) if sec<=55 else (103 if sign==1 else 117)
        s=state(t,sign)
        one=execution.on_market_state(dict(s,timestamp_ms=t//MS,futures=price))
        five=amt.on_trade(dict(ts=t//MS,ltp=price,volume_delta=1))
        bars=[]
        for m,b in [(1,one.get('last_completed_bar')),(5,(five.get('recent_completed_bars') or [None])[-1])]:
            if b and b['end_ts_ms']!=last[m]:
                last[m]=b['end_ts_ms'];bars.append((m,b))
        # Actual engine bars, with an explicitly fictional independent source/
        # profile qualification fixture. No late-start engine profile is certified.
        feed(o,t,sign,price=price,bars=bars,events=[event(t,sign)] if sec==55 else [])
    assert all(a['status']=='CONFIRMED' for a in o.attempts)
    assert [a['confirmation_order'][0] for a in o.attempts]==[T+60*NS,T+300*NS]
