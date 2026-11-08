from copy import deepcopy
import json
import pytest
from tests.displayed_liquidity_rejection_test import Fixture, START
from tools.research.source_qualification_adapter import SourceQualificationAdapter


class AdapterFixture(Fixture):
    def __init__(self):
        super().__init__()
        self.adapter=SourceQualificationAdapter(['61471',2],mask_intervals=[],
            mask_reference='synthetic-mask',contract_reference='synthetic-contract')
        self.ledger=self.adapter.ledger

    def send(self,t,kind,payload,**kwargs):
        self.seq+=1
        payload=deepcopy(payload)
        if kind in ('bid','ask'):
            for i,row in enumerate(payload): row['level']=i+1
        self.adapter.observe(dict(ns=START+int(t*1e9),kind=kind,payload=payload,
            identity=['61471',2],generation=self.generation,mapped=True,
            reference='synthetic-row:'+str(self.seq),ordinal=self.seq))


def masked_fixture(tmp_path, streaming, intervals):
    from tools.research.streaming_census import PROFILE
    f = AdapterFixture()
    f.adapter = SourceQualificationAdapter(['61471', 2],
        mask_intervals=[(START+a, START+b) for a,b in intervals],
        mask_reference='synthetic-mask', contract_reference='synthetic-contract',
        **({'retention_profile': PROFILE, 'census_directory': tmp_path/'c'} if streaming else {}))
    f.ledger = f.adapter.ledger
    return f


def sealed_rows(f):
    from tools.research.streaming_census import Census
    result = f.adapter.finish()
    if getattr(f.ledger, '_streaming_retention', False):
        assert result['status'] == 'SEAL'
        return list(Census.read(f.ledger.census.root))
    return result['attempts']


def test_positive_synthetic_complete_path_and_sealing(monkeypatch):
    from backend.liquidity_zone_engine import LiquidityZoneEngineV1
    monkeypatch.setattr(LiquidityZoneEngineV1,'on_flow',lambda *a:pytest.fail('flow'))
    f=AdapterFixture();f.warm();f.through(363)
    result=f.adapter.finish()
    # Initialization begins at first BID, first partial bar cannot confirm;
    # this fixture starts exactly at the bar boundary.
    assert result['result']=='QUALIFIED_ATTEMPT_FOUND'
    assert result['earliest']['responses']['120']['status']=='QUALIFIED'
    assert not any(k in json.dumps(result) for k in ('signed_change','mfe','mae','"price":'))


def test_missing_ask_original_boundary():
    f=AdapterFixture();f.warm();f.through(59)
    f.send(59.5,'bid',[dict(price=100-i*.05,quantity=1000 if not i else 1,orders=1) for i in range(200)])
    f.price(60);f.price(60.25)
    r=f.adapter.finish()
    assert r['attempts'][0]['qualification']=='UNKNOWN'
    assert r['ledger_evidence'][-1]['start_ns']==START+59_500_000_000


@pytest.mark.parametrize('problem',['identity','generation','gap','ordering','receipt','contract','mask'])
def test_independent_missing_proof_and_barriers(problem):
    f=AdapterFixture();f.warm();f.through(40)
    e=dict(ns=START+41*10**9,kind='price',payload={'price':100.2},identity=['61471',2],
        generation='source1',mapped=True,reference='synthetic-row',ordinal=999)
    if problem=='identity':e['identity']=['999',2]
    if problem=='generation':e['generation']='new'
    if problem=='gap':e['ns']=START+47*10**9
    if problem=='receipt':e['mapped']=False
    if problem=='contract':f.adapter.contract_reference=None
    if problem=='mask':f.adapter.masks=((e['ns'],e['ns']+1),)
    f.adapter.observe(e,ordering_known=problem!='ordering')
    assert not f.ledger.active
    r=f.adapter.finish();assert not r['earliest']
    assert r['attempts'][0]['qualification'] in ('UNKNOWN','REJECTED')


@pytest.mark.parametrize('streaming', [False, True])
def test_mask_wholly_between_observations_reviewer_reproduction(tmp_path, streaming):
    f = masked_fixture(tmp_path, streaming, [(100_200_000_000, 100_400_000_000)])
    f.warm()
    f.through(363)
    rows = sealed_rows(f)
    qualified = [a for a in rows if a['qualification'] == 'QUALIFIED'
                 and a['responses'].get('120', {}).get('status') == 'QUALIFIED']
    assert not qualified
    original = rows[0]
    assert original['responses']['30']['status'] == 'QUALIFIED'
    assert original['responses']['120']['status'] == 'UNKNOWN'
    assert original['responses']['120']['reason'] == 'ORIGINAL_MASK'


@pytest.mark.parametrize('streaming', [False, True])
@pytest.mark.parametrize('stage', ['warmup', 'confirmation'])
def test_mask_cancels_warmup_and_first_confirmation(tmp_path, streaming, stage):
    start = 10_200_000_000 if stage == 'warmup' else 59_200_000_000
    f = masked_fixture(tmp_path, streaming, [(start, start+200_000_000)])
    if stage == 'warmup':
        f.book(0)
        for t in range(1, 12):
            f.price(t)
            f.book(t)
    else:
        f.warm()
        f.through(60)
    rows = sealed_rows(f)
    assert rows[0]['decision'] == 'CANCELLED'
    assert rows[0]['qualification'] == 'REJECTED'
    assert 'ORIGINAL_MASK' in rows[0]['reasons']
    assert rows[0]['confirmation_ns'] is None
    assert rows[1]['epoch'] == rows[0]['epoch']+1
    assert rows[1]['start_ns'] > START+start
    assert rows[1]['tests'] == []  # No inherited zone or touches.


@pytest.mark.parametrize('streaming', [False, True])
def test_mask_half_open_endpoints_and_fresh_pair_origin(tmp_path, streaming):
    f = masked_fixture(tmp_path, streaming, [(1_000_000_000, 2_000_000_000)])
    f.book(0)
    f.price(1)  # Included start, even with no preceding row inside the mask.
    assert not f.ledger.active
    f.book(1)
    f.price(2)  # Excluded end: price is clean, but cannot initialize zone state.
    assert not f.ledger.active
    f.book(2)
    f.price(2.001)  # Equal timestamp, later original ordinal than ASK.
    assert f.ledger.active and f.ledger.origin == START+2_000_000_000
    assert f.ledger.epoch == 2
    assert f.ledger.pending_bid_ns is None
    assert f.adapter.counts['FAIL'] == 3
    assert f.adapter.counts['UNKNOWN'] == 1
    rows = sealed_rows(f)
    assert rows[0]['qualification'] == 'REJECTED'
    assert rows[1]['start_ns'] == START+2_000_000_000


@pytest.mark.parametrize('streaming', [False, True])
@pytest.mark.parametrize('endpoint', [60, 181])
def test_mask_backdates_pending_bid_over_observed_confirmation_or_response(tmp_path, streaming, endpoint):
    f = masked_fixture(tmp_path, streaming,
        [(endpoint*10**9+100_000_000, endpoint*10**9+200_000_000)])
    f.warm()
    f.through(endpoint-1)
    f.send(endpoint-.5, 'bid', [dict(price=100-i*.05, quantity=1000 if not i else 1,
                                   orders=1) for i in range(200)])
    f.price(endpoint)
    a = f.ledger.attempts[0]
    assert a['qualification'] == 'QUALIFIED'
    if endpoint == 181:
        assert a['responses']['120']['status'] == 'QUALIFIED'
    f.price(endpoint+.25)
    assert not f.ledger.active and f.ledger.pending_bid_ns is None
    assert f.adapter.book._pending_bid is None  # No stale side across the mask.
    rows = sealed_rows(f)
    if endpoint == 60:
        assert rows[0]['qualification'] == 'REJECTED'
    else:
        assert rows[0]['responses']['30']['status'] == 'QUALIFIED'
        assert rows[0]['responses']['120']['status'] == 'UNKNOWN'
        assert rows[0]['responses']['120']['reason'] == 'ORIGINAL_MASK'


@pytest.mark.parametrize('streaming', [False, True])
@pytest.mark.parametrize('offset', [0, 1])
def test_mask_response_boundary_equality(tmp_path, streaming, offset):
    begin = 181_000_000_000+offset
    f = masked_fixture(tmp_path, streaming, [(begin, begin+200_000_000)])
    f.warm()
    f.through(180)
    f.price(181)
    f.price(181.25)
    rows = sealed_rows(f)
    assert rows[0]['responses']['120']['status'] == ('QUALIFIED' if offset else 'UNKNOWN')
    assert rows[0]['responses']['300']['status'] == 'UNKNOWN'


@pytest.mark.parametrize('streaming', [False, True])
def test_mask_does_not_hide_gap_backdating_or_quarantine(tmp_path, streaming):
    f = masked_fixture(tmp_path, streaming, [(185_200_000_000, 185_400_000_000)])
    f.warm()
    f.through(185)
    assert f.ledger.attempts[0]['responses']['120']['status'] == 'QUALIFIED'
    f.book(192)  # Gap backdates farther than the mask and imposes 30s quarantine.
    assert not f.ledger.active
    assert f.ledger.blocked_until_ns == START+222_000_000_000
    f.book(221)
    assert not f.ledger.active
    f.book(222)
    assert f.ledger.active and f.ledger.origin == START+222_000_000_000
    rows = sealed_rows(f)
    assert rows[0]['responses']['120']['status'] == 'UNKNOWN'
    assert rows[0]['responses']['120']['reason'] == 'FRESHNESS:book'
