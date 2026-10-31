"""Permanent synthetic regressions for the two independent PR #46 findings."""
from decimal import Decimal
import pytest

from tools.research.absorption_confirmation_ledger import ConfirmationLedger, _geometry
from backend.paper_plan import _round
from tools.research.absorption_reclaim import research_geometry
from tests.absorption_confirmation_ledger_test import DAY, T, NS, MS, state, contract, event, feed


@pytest.mark.parametrize('sign',[1,-1])
def test_round_and_deduplicate_complete_objective_pool_before_taking_two(sign):
    t=T+60*NS+250*MS
    s=state(t,sign)
    s['amt_5m'].update(dict(val=100,vpoc=110.01,vah=110.04) if sign==1 else dict(val=110.01,vpoc=110.04,vah=120))
    s['major_liquidity']['setup_candidate_regions']=[dict(region_id=1,side='ASK' if sign==1 else 'BID',
        major_candidate=True,lower_price=120 if sign==1 else 99,upper_price=121 if sign==1 else 100)]
    a=dict(sign=sign,structural_extreme=98 if sign==1 else 122,identity=['123',2])
    actual=_geometry(a,s,(t,1,0),DAY,contract(),None)
    # Frozen protocol and PaperPlan round/front-run/group the full favorable
    # objective pool first. Two AMT levels share one tick; the major edge is TP2.
    q=Decimal('.1')
    expected=sorted({_round(Decimal(str(v)),q,sign==-1)-sign*q for v in (110.01,110.04,120 if sign==1 else 100)},reverse=sign==-1)[:2]
    assert expected==([Decimal('109.9'),Decimal('119.9')] if sign==1 else [Decimal('110.2'),Decimal('100.1')])
    assert actual['status']=='DETACHED_REFERENCES', actual
    assert [Decimal(v['price']) for v in actual['targets']]==expected
    assert {x['raw_price'] for x in actual['targets'][0]['sources']}=={'110.01','110.04'}
    # The old consumer's default remains nearest-two, unrounded and unchanged.
    old=research_geometry(dict(sign=sign,structural_extreme=a['structural_extreme'],confirmation_order=[t,1,0]),s)
    assert len(old['targets'])==2 and old['status']=='UNROUNDED_REFERENCES_ONLY'
    assert len(actual['unrounded_references']['targets'])==3


def test_reset_event_id_reuse_keeps_unknown_event_in_accounting():
    o=ConfirmationLedger(DAY)
    a=T+55*NS
    feed(o,a,events=[event(a,eid='1')])
    feed(o,a+NS,barrier='ANALYTICAL_RESET')
    assert all(x['status']=='CANCELLED' for x in o.attempts)
    # backend.app.reset_local_state reconstructs EventEngine; its next ID is 1.
    # Unknown state after reset must remain unknown, not abort the whole census.
    feed(o,a+2*NS,events=[event(a+2*NS,eid='1')],ev={})
    assert len(o.events)==2
    assert o.events[-1]['status']=='UNKNOWN'
    assert [row['original_event_id'] for row in o.events]==['1','1']
    assert [row['epoch'] for row in o.events]==[0,1]
    assert o.events[-1]['available_order']==[a+2*NS,1,0]
    assert o.events[-1]['event']['engine_event_id']=='1'
    assert o.events[0]['id']!=o.events[1]['id']
    assert len(o.attempts)==2 and all(not x['source_qualified'] for x in o.attempts)
    with pytest.raises(ValueError,match='duplicate original event ID in epoch'):
        feed(o,a+3*NS,events=[event(a+3*NS,eid='1')],ev={})


def test_same_original_id_cannot_link_old_and_new_epoch_groups():
    o=ConfirmationLedger(DAY)
    a=T+55*NS
    feed(o,a,events=[event(a,eid='1')])
    feed(o,a+NS,barrier='ANALYTICAL_RESET')
    feed(o,a+2*NS,events=[event(a+2*NS,eid='1')])
    assert [g['epoch'] for g in o.groups]==[0,1]
    assert [g['event_ids'] for g in o.groups]==[['0:1'],['1:1']]
    assert all(x['status']=='CANCELLED' for x in o.attempts[:2])
    assert all(x['epoch']==1 and x['status']=='PENDING' for x in o.attempts[2:])
    # The old price cannot establish a post-reset excursion without a new quote.
    other=ConfirmationLedger(DAY);feed(other,a,events=[event(a)])
    other.observe((a+NS,1,0),'control',state(a+NS),barrier='ANALYTICAL_RESET',evidence={})
    other.observe((a+2*NS,1,0),'control',state(a+2*NS),events=[event(a+2*NS,eid='1')],evidence={})
    assert other.quote is None and other.events[-1]['status']=='UNKNOWN'
