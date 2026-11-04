"""Synthetic-only detached ledger tests. No archive, network or flow inputs."""
from copy import deepcopy
from datetime import datetime
from zoneinfo import ZoneInfo

import pytest

from tools.research.displayed_liquidity_rejection import DisplayedLiquidityLedger, CHECKS
from backend.liquidity_zone_engine import LiquidityZoneEngineV1

START = int(datetime(2026, 11, 4, 9, 15, tzinfo=ZoneInfo('Asia/Kolkata')).timestamp()*1e9)


class Fixture:
    def __init__(self, short=False):
        self.ledger = DisplayedLiquidityLedger(['61471', 2])
        self.seq = 0
        self.short = short
        self.generation = 'source1'
        self.delivery = 'terminal1'

    def send(self, seconds, kind, payload, **kwargs):
        self.seq += 1
        ns = START+int(seconds*1e9)
        e = dict(status='PASS', reference='SYNTHETIC_ONLY', start_ns=START, end_ns=ns,
                 identity=['61471', 2], source_generation=self.generation,
                 delivery_generation=self.delivery, state_origin_known=True,
                 checks={k:'PASS' for k in CHECKS})
        e.update(kwargs.pop('evidence', {}))
        self.ledger.observe((ns, self.seq), kind, payload, e, **kwargs)

    def price(self, t, price=None, **kwargs):
        self.send(t, 'price', dict(price=(100.8 if self.short else 100.2) if price is None else price,
                                   volume=None, AMT=None, CVD=None), **kwargs)

    def book(self, t, qty=1000):
        bids=[dict(price=round(100-i*.05,2), quantity=1 if self.short or i else qty, orders=1) for i in range(200)]
        asks=[dict(price=round(101+i*.05,2), quantity=qty if self.short and i==0 else 1, orders=1) for i in range(200)]
        self.send(t, 'bid', bids)
        self.send(t+.001, 'ask', asks)

    def warm(self):
        self.price(0, initialize=True)
        for t in range(36):
            if t: self.price(t)
            self.book(t, qty=500 if t < 12 and t%2 else 1000)
        assert self.ledger.attempts[0]['decision'] == 'TESTING'

    def through(self, end, *, failed=False, single=False):
        for t in range(36, end+1):
            price = (101 if self.short else 100) if t in (36,38) and (not single or t==36) else None
            if failed and t==59: price=101 if self.short else 100
            self.price(t, price)
            self.book(t)


@pytest.fixture(autouse=True)
def prohibit_flow(monkeypatch):
    def forbidden(*args, **kwargs):
        raise AssertionError('Research must never call on_flow')
    monkeypatch.setattr(LiquidityZoneEngineV1, 'on_flow', forbidden)


@pytest.mark.parametrize('short', [False, True])
def test_success_both_directions_and_responses(short):
    f=Fixture(short); f.warm(); f.through(363)
    a=f.ledger.finish()['attempts'][0]
    assert a['decision']=='CONFIRMED' and a['qualification']=='QUALIFIED'
    assert len(a['tests'])==2
    assert a['confirmation_ns']==START+60*10**9
    assert a['reference']['order'][0]==START+61*10**9
    assert a['reference']['execution']=='UNKNOWN'
    assert all(r['status']=='QUALIFIED' for r in a['responses'].values())
    assert all(z.interactions==0 and z.aggressive_volume==0 for z in f.ledger.zones.zones.values())


def test_single_touch_and_stationary_repeats_insufficient():
    f=Fixture(); f.warm(); f.through(70,single=True)
    for t in range(71,76): f.price(t,100); f.book(t)
    # A second distinct visit is allowed only after departure, not each packet.
    assert len(f.ledger.attempts[0]['tests'])==2
    assert f.ledger.attempts[0]['decision']=='PENDING'
    g=Fixture();g.warm()
    for t in range(36,65): g.price(t,100);g.book(t)
    assert len(g.ledger.attempts[0]['tests'])==1
    assert g.ledger.finish()['attempts'][0]['qualification']=='UNKNOWN'


def test_failed_first_close_cannot_be_replaced():
    f=Fixture();f.warm();f.through(125,failed=True)
    a=f.ledger.finish()['attempts'][0]
    assert a['decision']=='FAILED' and a['reference'] is None


def test_publication_quote_not_reference_but_later_same_time_quote_is():
    f=Fixture();f.warm();f.through(59);f.price(60)
    a=f.ledger.attempts[0]
    assert a['decision']=='CONFIRMED' and a['reference'] is None
    before=deepcopy(f.ledger.snapshot())
    f.price(60,100.3)
    assert a['reference']['order'][0]==a['confirmation_ns']
    assert tuple(a['reference']['order'])>tuple(a['confirmation_order'])
    assert before['attempts'][0]['reference'] is None


@pytest.mark.parametrize('bad', ['ask','duplicate_bid','malformed','crossed','locked','limited'])
def test_invalid_atomic_input(bad):
    f=Fixture();f.price(0,initialize=True)
    rows=[dict(price=round(100-i*.05,2),quantity=1,orders=1) for i in range(200)]
    if bad=='ask': f.send(.1,'ask',rows)
    else:
        f.send(.1,'bid',rows)
        if bad=='duplicate_bid': f.send(.2,'bid',rows)
        else:
            asks=[dict(price=round((99 if bad=='crossed' else 100 if bad=='locked' else 101)+i*.05,2),quantity=1,orders=1) for i in range(200)]
            if bad=='malformed': asks[0]['quantity']=0
            if bad=='limited': asks=asks[:199]
            f.send(.2,'ask',asks)
    assert not f.ledger.active
    assert f.ledger.snapshot()['evidence'][-1]['status']=='REJECTED'


def test_missing_ask_does_not_commit():
    f=Fixture();f.warm()
    f.send(35.1,'bid',[dict(price=round(100-i*.05,2),quantity=1,orders=1) for i in range(200)])
    result=f.ledger.finish()
    assert result['attempts'][0]['decision']=='CANCELLED'
    assert 'MISSING_ASK' in result['attempts'][0]['reasons']


@pytest.mark.parametrize('which',['source','delivery','mask','missing','gap','identity'])
def test_loss_and_unknown_fail_closed(which):
    f=Fixture();f.warm();f.through(40)
    if which=='source': f.generation='source2'
    if which=='delivery': f.delivery='terminal2'
    e={'status':'FAIL'} if which=='mask' else {'status':'UNKNOWN'} if which=='missing' else {'identity':['999',2]} if which=='identity' else {}
    f.price(47 if which=='gap' else 41,evidence=e)
    a=f.ledger.finish()['attempts'][0]
    assert a['decision']=='CANCELLED' and a['qualification'] in ('UNKNOWN','REJECTED')
    assert a['reference'] is None


def test_missing_response_and_reset_censoring():
    f=Fixture();f.warm();f.through(95)
    f.delivery='new';f.price(96)
    a=f.ledger.finish()['attempts'][0]
    assert a['qualification']=='QUALIFIED'  # confirmation before loss is retained
    assert a['responses']['30']['status']=='QUALIFIED'
    assert a['responses']['120']['status']=='UNKNOWN'
    assert a['responses']['300']['signed_change'] is None


def test_end_of_input_response_unknown():
    f=Fixture();f.warm();f.through(62)
    a=f.ledger.finish()['attempts'][0]
    assert all(r['status']=='UNKNOWN' and r['signed_change'] is None for r in a['responses'].values())


def test_crossing_reappearance_new_lifecycle_and_overlap_accounting():
    f=Fixture();f.warm()
    old=f.ledger.attempts[0]['id']
    f.price(36,99.8);f.book(36)
    assert f.ledger.attempts[0]['decision']=='INVALIDATED'
    assert len(f.ledger.attempts)>1 and f.ledger.attempts[-1]['id']!=old
    result=f.ledger.finish()
    assert len({a['dependence_cluster'] for a in result['attempts']})==1


def test_no_future_price_selection_and_reversed_order():
    f=Fixture();f.warm();f.through(40)
    before=deepcopy(f.ledger.snapshot())
    assert before['attempts'][0]['decision']=='PENDING'
    f.ledger.observe((START,0),'price',{'price':999})
    assert f.ledger.attempts[0]['qualification']=='REJECTED'
    assert before['attempts'][0]['decision']=='PENDING'


def test_flow_input_rejected_and_resource_limit():
    f=Fixture()
    with pytest.raises(ValueError): f.send(0,'flow',{'volume':100},initialize=True)
    assert f.ledger.observations==1  # rejected input now consumes the budget
    f=Fixture()
    f.ledger.limit=1
    f.price(0,initialize=True);f.price(1)
    assert f.ledger.finalized and not f.ledger.active


def test_new_epoch_does_not_reuse_zone_tests_or_confirmations():
    f=Fixture(); f.warm(); f.through(40)
    old=f.ledger.attempts[0]['id']
    f.delivery='new'; f.price(41)
    f.price(42,initialize=True); f.book(42)
    new=f.ledger.attempts[-1]
    assert new['id']!=old and new['tests']==[] and new['qualification']=='OBSERVED'
    assert new['epoch']==2 and new['generations']==['source1','new']


def test_long_gap_quarantine_cannot_be_bypassed_by_initialization():
    f=Fixture();f.warm();f.through(40);f.price(47)
    f.price(48,initialize=True)
    assert not f.ledger.active
    assert f.ledger.evidence[-1]['reason']=='GAP_QUARANTINE'
    f.price(78,initialize=True)
    assert f.ledger.active and f.ledger.epoch==2


def test_partial_first_bar_and_absent_price_history():
    f=Fixture();f.price(.5,initialize=True)
    for t in range(1,60):
        f.price(t,100 if t in (36,38) else None)
        f.book(t,qty=500 if t<12 and t%2 else 1000)
    f.price(60)
    assert f.ledger.attempts[0]['decision']=='CANCELLED'
    g=Fixture();g.send(0,'bid',[dict(price=100-i*.05,quantity=1,orders=1) for i in range(200)],initialize=True)
    g.book(3)
    assert not g.ledger.active


def test_disappearance_and_attempt_output_cap():
    f=Fixture();f.warm()
    for t in (36,37):
        f.price(t)
        rows=[dict(price=round(99-i*.05,2),quantity=1,orders=1) for i in range(200)]
        asks=[dict(price=round(101+i*.05,2),quantity=1,orders=1) for i in range(200)]
        f.send(t,'bid',rows);f.send(t+.001,'ask',asks)
    assert f.ledger.attempts[0]['decision']=='INVALIDATED'
    g=Fixture();g.ledger.attempt_limit=1;g.warm();g.price(36,99.8);g.book(36)
    assert len(g.ledger.attempts)==1 and g.ledger.finalized


def test_synthetic_artifact_is_detached_and_does_not_mutate_snapshots():
    f=Fixture();f.warm();f.through(363)
    result=f.ledger.finish()
    assert result['scope']=='DETACHED_DEPTH_PRICE_ONLY'
    assert result['summary']['qualified_evidence_windows']
    assert 'amt' not in str(result).lower()
    result['attempts'][0]['boundary']=999
    assert f.ledger.attempts[0]['boundary']==100


@pytest.mark.parametrize('missing', CHECKS)
def test_aggregate_pass_cannot_replace_missing_dependency(missing):
    f=Fixture();f.warm();f.through(40)
    checks={k:'PASS' for k in CHECKS if k!=missing}
    f.price(41,evidence={'checks':checks})
    assert f.ledger.attempts[0]['qualification']=='UNKNOWN'


def test_exact_bar_boundary_visit_and_no_later_substitution():
    f=Fixture();f.warm()
    for t in range(36,60): f.price(t,100 if t==36 else None);f.book(t)
    f.price(60,100);f.book(60)
    assert f.ledger.attempts[0]['second_order'][0]==START+60*10**9
    assert f.ledger.attempts[0]['decision']=='PENDING'
    for t in range(61,121): f.price(t);f.book(t)
    assert f.ledger.attempts[0]['confirmation_ns']==START+120*10**9


def test_missing_reference_and_malformed_evidence_remain_unknown():
    f=Fixture();f.warm();f.through(59);f.price(60)
    a=f.ledger.finish()['attempts'][0]
    assert a['reference'] is None and 'REFERENCE_MISSING' in a['reasons']
    assert all(r['status']=='UNKNOWN' for r in a['responses'].values())
    g=Fixture();g.warm();g.price(36,evidence={'checks':['PASS']})
    assert not g.ledger.active


def pending_bid(f, t):
    f.send(t,'bid',[dict(price=round(100-i*.05,2),quantity=1000 if i==0 else 1,orders=1) for i in range(200)])


def test_review_missing_ask_before_confirmation_taints_original_boundary():
    f=Fixture();f.warm();f.through(59)
    pending_bid(f,59.5);f.price(60);f.price(60.25)
    a=f.ledger.finish()['attempts'][0]
    assert a['decision']=='CONFIRMED'  # retain observed decision, revoke qualification
    assert a['qualification']=='UNKNOWN'
    assert all(r['status']=='UNKNOWN' for r in a['responses'].values())
    assert f.ledger.evidence[-1]['start_ns']==START+59_500_000_000
    assert not f.ledger.snapshot()['summary']['qualified_evidence_windows']


@pytest.mark.parametrize('failure',['finish','invalid_ask','duplicate_bid'])
def test_pending_pair_taints_observed_response_but_preserves_earlier_horizon(failure):
    f=Fixture();f.warm();f.through(180)
    pending_bid(f,180.5);f.price(181);f.price(181.25)
    assert f.ledger.attempts[0]['responses']['120']['status']=='QUALIFIED'
    if failure=='invalid_ask':
        f.send(181.3,'ask',[dict(price=101+i*.05,quantity=0,orders=1) for i in range(200)])
    elif failure=='duplicate_bid': pending_bid(f,181.3)
    a=f.ledger.finish()['attempts'][0]
    assert a['qualification']=='QUALIFIED'  # confirmation preceded the affected pair
    assert a['responses']['30']['status']=='QUALIFIED'
    assert a['responses']['120']['status']=='UNKNOWN'
    assert a['responses']['120']['signed_change'] is None
    assert a['responses']['300']['status']=='UNKNOWN'


def test_independent_completed_outcomes_survive_later_missing_ask():
    f=Fixture();f.warm();f.through(363);pending_bid(f,363.2)
    a=f.ledger.finish()['attempts'][0]
    assert a['qualification']=='QUALIFIED'
    assert all(r['status']=='QUALIFIED' for r in a['responses'].values())


@pytest.mark.parametrize('bad',['reversed','malformed_order','unsupported_kind'])
def test_review_rejected_calls_cannot_bypass_observation_cap(bad):
    f=Fixture();f.ledger.limit=1;f.price(0,initialize=True)
    for _ in range(100):
        order=None if bad=='malformed_order' else (START,0)
        try: f.ledger.observe(order,'flow' if bad=='unsupported_kind' else 'price',{'price':100})
        except ValueError: pass
    assert f.ledger.finalized and not f.ledger.active
    assert f.ledger.observations==2  # one admitted call plus terminal overflow
    assert len(f.ledger.evidence)==2


def test_malformed_first_call_also_consumes_capacity():
    f=Fixture();f.ledger.limit=1
    with pytest.raises(ValueError): f.ledger.observe(None,'price',None)
    f.price(0,initialize=True)
    assert f.ledger.finalized and f.ledger.observations==2
