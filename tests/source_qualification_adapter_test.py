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
