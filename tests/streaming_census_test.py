from copy import deepcopy
import json
import tracemalloc
import pytest
from tests.displayed_liquidity_rejection_test import Fixture,START
from tools.research.streaming_census import Census,StreamingDisplayedLiquidityLedger,PROFILE
from tools.research.source_qualification_adapter import SourceQualificationAdapter

def compare(f,g):
    expected=f.ledger.finish()['attempts'];manifest=g.ledger.finish()
    assert manifest['status']=='SEAL'
    actual=list(Census.read(g.ledger.census.root))
    from tools.research.streaming_census import sealed_attempt
    normalized=[]
    for a in expected:
        x=sealed_attempt(a);x.pop('stages');x['dependence_cluster']=a['dependence_cluster'];normalized.append(x)
    for a in actual:a.pop('stages');a.pop('creation_order',None)
    assert sorted(actual,key=lambda a:a['id'])==sorted(normalized,key=lambda a:a['id'])

@pytest.mark.parametrize('short,failed',[(False,False),(True,False),(False,True)])
def test_exact_response_parity(tmp_path,short,failed):
    f=Fixture(short);g=Fixture(short)
    g.ledger=StreamingDisplayedLiquidityLedger(['61471',2],directory=tmp_path/'c')
    for x in (f,g):x.warm();x.through(363,failed=failed)
    compare(f,g)

@pytest.mark.parametrize('kind',['pending','pending_response','gap','reset','missing_reference'])
def test_taint_parity(tmp_path,kind):
    f=Fixture();g=Fixture();g.ledger=StreamingDisplayedLiquidityLedger(['61471',2],directory=tmp_path/'c')
    for x in (f,g):
        x.warm();x.through(59)
        if kind=='pending':
            x.send(59.5,'bid',[dict(price=100-i*.05,quantity=1,orders=1) for i in range(200)])
            x.price(60);x.price(60.25)
        elif kind=='pending_response':
            x.through(180)
            x.send(180.5,'bid',[dict(price=100-i*.05,quantity=1,orders=1) for i in range(200)])
            x.price(181);x.price(181.25)
        elif kind=='gap':x.through(185);x.price(192)
        elif kind=='reset':x.price(60);x.generation='new';x.price(60.25)
        else:x.price(60)
    compare(f,g)

def terminal(i):
    f=Fixture();f.warm();a=deepcopy(f.ledger.attempts[0])
    a.update(id=f'1:{i}',decision='INVALIDATED',qualification='REJECTED',end_ns=START+1,
             confirmation_ns=None,reasons=['ZONE_REMOVED'],responses={})
    return a

def test_over_10000_terminal_records_and_measured_memory(tmp_path):
    g=StreamingDisplayedLiquidityLedger(['61471',2],directory=tmp_path/'c')
    row=terminal(0);g.frontier=START+2
    tracemalloc.start()
    for batch in range(110):
        g.attempts=[dict(row,id=f'1:{batch*100+i}') for i in range(100)]
        g._drain()
        assert not g.attempts
    _,peak=tracemalloc.get_traced_memory();tracemalloc.stop()
    m=g.finish();assert m['status']=='SEAL'
    assert sum(1 for _ in Census.read(tmp_path/'c'))==11000
    print('11000 terminal records tracemalloc peak bytes:',peak,'database bytes:',m['bytes'])

def test_frontier_equality(tmp_path):
    g=StreamingDisplayedLiquidityLedger(['61471',2],directory=tmp_path/'c');a=terminal(1)
    g.attempts=[a];g.frontier=a['end_ns'];g._drain();assert len(g.attempts)==1
    g.frontier+=1;g._drain();assert not g.attempts
    g.finish()

def test_corruption_duplicates_and_budget(tmp_path):
    from tools.research.streaming_census import sealed_attempt
    row=sealed_attempt(terminal(1));c=Census(tmp_path/'c');c.append('attempt',[row])
    with pytest.raises(Exception):c.append('attempt',[row])
    with pytest.raises(RuntimeError):c.append('attempt',[dict(row,id='other')])
    assert c.finish()['status']=='INCOMPLETE'
    c=Census(tmp_path/'valid');c.append('attempt',[row]);c.finish();p=tmp_path/'valid/census.sqlite'
    with p.open('ab') as f:f.write(b'corruption')
    with pytest.raises(ValueError):list(Census.read(tmp_path/'valid'))
    c=Census(tmp_path/'small',output_bytes=65537)
    with pytest.raises(ValueError):c.append('attempt',[row])
    assert c.finish(False,'BUDGET')['status']=='INCOMPLETE'

def test_writer_failure_is_incomplete(tmp_path,monkeypatch):
    g=StreamingDisplayedLiquidityLedger(['61471',2],directory=tmp_path/'c');f=Fixture();f.ledger=g
    def fail(*a):raise OSError('synthetic')
    monkeypatch.setattr(g.census,'append',fail)
    with pytest.raises(OSError):f.price(0,initialize=True)
    assert json.loads((tmp_path/'c/manifest.json').read_text())['status']=='INCOMPLETE'

def test_adapter_opt_in(tmp_path):
    a=SourceQualificationAdapter(['61471',2],mask_intervals=[],mask_reference='synthetic',
        retention_profile=PROFILE,census_directory=tmp_path/'c')
    a.observe(dict(ns=START,kind='price',payload={'price':100},identity=['61471',2],
        generation='synthetic',mapped=True,reference='synthetic-row',ordinal=1))
    assert not a.ledger.active
    assert a.finish()['status']=='SEAL'

def test_real_observation_path_over_10000_births(tmp_path):
    f=Fixture();f.ledger=StreamingDisplayedLiquidityLedger(['61471',2],directory=tmp_path/'c',tick_size=.1)
    tracemalloc.start()
    peak_resident=0
    for cycle in range(184):
        t=cycle*60
        f.generation='synthetic:'+str(cycle)
        f.send(t,'bid',[dict(price=1000-i*.1,quantity=i+1,orders=1) for i in range(200)],initialize=True)
        f.send(t+.001,'ask',[dict(price=1100+i*.1,quantity=i+1,orders=1) for i in range(200)])
        peak_resident=max(peak_resident,len(f.ledger.attempts))
        f.price(t+.5,1050,evidence={'status':'UNKNOWN'})
    _,peak=tracemalloc.get_traced_memory();tracemalloc.stop()
    assert f.ledger.finish()['status']=='SEAL'
    rows=list(Census.read(tmp_path/'c'));assert len(rows)==11040
    assert len({a['id'] for a in rows})==11040
    assert all(a['decision']=='CANCELLED' for a in rows)
    print('11040 observed births peak resident:',peak_resident,'tracemalloc bytes:',peak)

def test_resident_limit_remains_fail_closed(tmp_path):
    f=Fixture();f.ledger=StreamingDisplayedLiquidityLedger(['61471',2],directory=tmp_path/'c')
    # Lower test-only bound exercises the existing overflow path without tuning defaults.
    f.ledger.attempt_limit=1
    f.price(0,initialize=True)
    f.send(.1,'bid',[dict(price=100-i*.05,quantity=i+1,orders=1) for i in range(200)])
    with pytest.raises(ValueError):f.send(.101,'ask',[dict(price=101+i*.05,quantity=i+1,orders=1) for i in range(200)])
    assert json.loads((tmp_path/'c/manifest.json').read_text())['status']=='INCOMPLETE'

def test_unknown_export_fields_rejected(tmp_path):
    c=Census(tmp_path/'c')
    with pytest.raises(ValueError):c.append('source',[{'payload':{'price':1.}}])
    assert c.finish()['status']=='INCOMPLETE'

def test_disappear_reappear_crossing_parity(tmp_path):
    f=Fixture();g=Fixture();g.ledger=StreamingDisplayedLiquidityLedger(['61471',2],directory=tmp_path/'c',tick_size=.05)
    for x in (f,g):
        x.price(0,1050,initialize=True)
        for t,group in [(0,0),(.1,1),(.2,1),(.3,0)]:
            for side,base,sign in [('bid',1000,-1),('ask',1100,1)]:
                x.send(t+(0 if side=='bid' else .001),side,[dict(price=round(base+sign*(i*.05+group*30),2),quantity=i+1,orders=1) for i in range(200)])
        x.price(.4,1200)
    assert any('ZONE_REMOVED' in a['reasons'] for a in f.ledger.attempts)
    assert any('ZONE_CROSSED' in a['reasons'] for a in f.ledger.attempts)
    compare(f,g)

def test_clusters_ignore_drain_order(tmp_path):
    from tools.research.streaming_census import sealed_attempt
    c=Census(tmp_path/'c');a=sealed_attempt(terminal(1))
    rows=[dict(a,id='short',start_ns=10,end_ns=20,creation_order=2),
          dict(a,id='late',start_ns=150,end_ns=160,creation_order=3),
          dict(a,id='long',start_ns=0,end_ns=100,creation_order=1)]
    for row in rows:c.append('attempt',[row])
    assert c.finish()['status']=='SEAL'
    result=list(Census.read(tmp_path/'c'))
    assert [(a['id'],a['dependence_cluster']) for a in result]==[('long',1),('short',1),('late',2)]

def test_record_byte_limit_and_poison(tmp_path):
    c=Census(tmp_path/'c')
    with pytest.raises(ValueError):c.append('evidence',[{'reason':'x'*8193}])
    assert c.finish()['status']=='INCOMPLETE'

@pytest.mark.parametrize('resource',['observations','resident_bytes'])
def test_other_resource_limits(tmp_path,monkeypatch,resource):
    import tools.research.streaming_census as module
    f=Fixture();f.ledger=StreamingDisplayedLiquidityLedger(['61471',2],directory=tmp_path/'c')
    if resource=='resident_bytes':monkeypatch.setattr(module,'resident_bytes',lambda _:64*1024*1024+1)
    else:f.ledger.limit=0
    with pytest.raises(ValueError):f.price(0,initialize=True)
    assert json.loads((tmp_path/'c/manifest.json').read_text())['status']=='INCOMPLETE'


def test_mask_preserves_completed_and_drained_paths_with_exact_mode_parity(tmp_path):
    from tests.source_qualification_adapter_test import masked_fixture, sealed_rows
    from tools.research.streaming_census import sealed_attempt

    def normalized(row):
        return {k:v for k,v in row.items() if k not in ('stages', 'creation_order')}

    outputs = []
    for streaming in (False, True):
        f = masked_fixture(tmp_path, streaming, [(400_200_000_000, 400_400_000_000)])
        f.warm()
        f.through(363)
        completed = normalized(sealed_attempt(f.ledger.attempts[0]))
        assert all(r['status'] == 'QUALIFIED' for r in completed['responses'].values())
        for t in range(364, 401):
            f.price(t)
            f.book(t)
        if streaming:
            assert not f.ledger.attempts  # Already immutable and durably drained.
        f.price(401)
        assert not f.ledger.active
        f.book(401)
        assert f.ledger.epoch == 2
        rows = [normalized(a) for a in sealed_rows(f)]
        assert {k:v for k,v in rows[0].items() if k != 'dependence_cluster'} == completed
        assert rows[1]['epoch'] == 2 and rows[1]['qualification'] == 'UNKNOWN'
        outputs.append(rows)
    assert outputs[0] == outputs[1]


@pytest.mark.parametrize('mask_start', [10_200_000_000, 59_200_000_000, 100_200_000_000])
def test_mask_stage_census_parity_before_drain(tmp_path, monkeypatch, mask_start):
    from tests.source_qualification_adapter_test import masked_fixture, sealed_rows
    outputs = []
    for streaming in (False, True):
        f = masked_fixture(tmp_path, streaming, [(mask_start, mask_start+200_000_000)])
        detected = []
        if streaming:
            drain = f.ledger._drain
            def checked_drain(*args, **kwargs):
                if f.ledger.orders[0] >= START+mask_start and not detected:
                    evidence = [e for e in f.ledger.evidence if e.get('reason') == 'ORIGINAL_MASK']
                    assert evidence and evidence[0]['start_ns'] == START+mask_start
                    detected.append(True)
                return drain(*args, **kwargs)
            monkeypatch.setattr(f.ledger, '_drain', checked_drain)
        # Sequential native inputs; never restart Fixture.through at an older time.
        f.book(0)
        for t in range(1, 103):
            f.price(t, 100 if t in (36, 38) else None)
            f.book(t, qty=500 if t < 12 and t%2 else 1000)
        rows = sealed_rows(f)
        if streaming:
            assert detected
        outputs.append([{k:v for k,v in a.items() if k not in ('stages', 'creation_order')}
                        for a in rows])
    assert outputs[0] == outputs[1]


def test_late_exclusion_before_finality_fails_closed(tmp_path):
    f = Fixture()
    f.ledger = StreamingDisplayedLiquidityLedger(['61471', 2], directory=tmp_path/'c')
    f.warm()
    # Newly supplied, unfrozen evidence cannot silently amend an immutable prefix.
    with pytest.raises(ValueError, match='FINALITY_VIOLATION'):
        f.price(36, exclusion_start_ns=f.ledger.frontier-1)
    assert json.loads((tmp_path/'c/manifest.json').read_text())['status'] == 'INCOMPLETE'
