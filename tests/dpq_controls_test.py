"""Synthetic only: no archive or prospective roster access."""
from copy import deepcopy
from datetime import date
from collections import deque
from types import SimpleNamespace
import json

import pytest

from tools.research.dpq_controls import DPQSession, match_sessions, SECOND
from tools.research.streaming_census import Census


class Fixture:
    def __init__(self, tmp_path, role='CONTROL', day='2026-01-05', masks=()):
        self.s = DPQSession(day, role, ['61471',2], directory=tmp_path,
            tick_size=.1, mask_intervals=masks, mask_reference='synthetic-mask',
            contract_reference='synthetic-contract')
        self.seq = 0

    def send(self,t,kind,payload,**changes):
        self.seq += 1
        e=dict(ns=self.s.open_ns+round(t*SECOND),kind=kind,payload=payload,
            identity=['61471',2],generation='synthetic-generation',mapped=True,
            reference=f'synthetic-row:{self.seq}',ordinal=self.seq)
        e.update(changes)
        self.s.observe(e)

    def book(self,t,case=False):
        qty=500 if case and t<12 and t%2 else 1000
        for side,base,sign in [('bid',100 if case else 90,-1),('ask',110,1)]:
            rows=[dict(level=i+1,price=round(base+sign*i*.1,2) if i<5 else 0,
                       quantity=(qty if not i else 1) if i<5 else 0,
                       orders=1 if i<5 else 0) for i in range(200)]
            self.send(t if side=='bid' else t+.001,side,rows)

    def run(self,end=500,short=False,failed=False,early=False,case=False):
        for t in range(end+1):
            self.book(t,case=case)
            value=100.2 if case else 100.5
            if not case and t in (10,130):value=100
            if not case and t in (20,140):value=101
            visits=(65,68) if early else (185,188)
            if case:visits=(36,38)
            if t in visits:value=101 if short else 100
            if failed and t==(119 if early else 239):value=101 if short else 100
            self.send(t+.002,'price',dict(price=value))
        return self


@pytest.fixture(autouse=True)
def no_flow(monkeypatch):
    from backend.liquidity_zone_engine import LiquidityZoneEngineV1
    monkeypatch.setattr(LiquidityZoneEngineV1,'on_flow',lambda *a,**k:pytest.fail('flow ingestion'))


@pytest.mark.parametrize('short',[False,True])
def test_control_publication_selection_and_complete_responses(tmp_path,short):
    f=Fixture(tmp_path/'run').run(short=short,end=542)
    a=f.s.selection
    assert a['decision_order'][0]==f.s.open_ns+188002000000
    assert a['range_value']==1 and a['range_status']=='QUALIFIED'
    assert a['zone_absence']=='PASS'
    out=f.s.finish();a=out['selection']
    assert a['decision']=='CONFIRMED'
    assert a['confirmation_order'][0]==f.s.open_ns+240002000000
    assert a['reference_order'][0]==f.s.open_ns+241002000000
    assert all(r['status']=='QUALIFIED' for r in a['responses'].values())
    assert DPQSession.read(f.s.root)==out
    assert not any(k in json.dumps(out) for k in ['signed_change','mfe','mae','"price"'])


def test_failed_first_close_stays_selected_and_in_denominators(tmp_path):
    f=Fixture(tmp_path/'run').run(failed=True,end=420)
    uid=f.s.selected['id'];out=f.s.finish()
    assert out['selection']['id']==uid and out['selection']['decision']=='FAILED'
    assert out['selection']['responses']=={}
    assert out['selection']['range_status']=='QUALIFIED'


def test_missing_range_locks_first_selection(tmp_path):
    f=Fixture(tmp_path/'run').run(early=True,end=400)
    assert f.s.selection['decision_order'][0]==f.s.open_ns+68002000000
    assert f.s.selection['range_status']=='UNKNOWN'
    out=f.s.finish()
    assert out['selection']['decision']=='CONFIRMED'
    assert out['selection']['range_value'] is None


def test_case_first_selection_reuses_single_engine(tmp_path):
    f=Fixture(tmp_path/'run',role='CASE').run(case=True,end=220)
    assert f.s.selection is not None
    assert f.s.selection['decision_order'][0]==f.s.open_ns+38002000000
    assert f.s.selection['range_status']=='UNKNOWN'
    assert not f.s.controls
    out=f.s.finish()
    assert out['selection']['decision']=='CONFIRMED'
    assert out['selection']['responses']['120']['status']=='QUALIFIED'


def test_rollover_expires_single_visits_and_no_publication_self_test(tmp_path):
    f=Fixture(tmp_path/'run').run(end=185)
    first=[a for a in f.s.controls if a['birth_ns']==f.s.open_ns+60002000000]
    assert first and all(a['decision']=='EXPIRED' for a in first)
    assert all(not a['tests'] for a in first)
    pending=[a for a in f.s.controls if a['decision']=='TESTING' and a['side']=='BID']
    assert len(pending[-1]['tests'])==1
    assert f.s.selection is None
    f.s.finish()


@pytest.mark.parametrize('mode',['unknown','present'])
def test_zone_absence_required(tmp_path,mode,monkeypatch):
    f=Fixture(tmp_path/'run')
    monkeypatch.setattr(f.s,'_absence',lambda a:'UNKNOWN' if mode=='unknown' else 'FAIL')
    f.run(end=250)
    assert f.s.selection is None
    assert any('ZONE_ABSENCE_UNKNOWN' in a['reasons'] if mode=='unknown' else 'ZONE_PRESENT' in a['reasons'] for a in f.s.controls)
    f.s.finish()


def test_known_mask_during_response_preserves_earlier_endpoint(tmp_path):
    f=Fixture(tmp_path/'run')
    f.s.adapter.masks=((f.s.open_ns+280*SECOND,f.s.open_ns+281*SECOND),)
    f.run(end=400)
    out=f.s.finish();a=out['selection']
    assert a['responses']['30']['status']=='QUALIFIED'
    assert a['responses']['120']['status']=='UNKNOWN'
    assert a['reference_before_taint']


def test_pending_bid_backdates_taint_and_keeps_selection(tmp_path):
    f=Fixture(tmp_path/'run').run(end=239)
    f.send(239.5,'bid',[dict(level=i+1,price=90-i*.1,quantity=1,orders=1) for i in range(200)])
    f.send(240.002,'price',{'price':100.5})
    uid=f.s.selected['id']
    f.send(240.25,'price',{'price':100.5})
    out=f.s.finish()
    assert out['selection']['id']==uid
    assert out['selection']['qualification']=='UNKNOWN'
    assert out['selection']['responses']['120']['status']=='UNKNOWN'


def test_generation_change_does_not_replace_selection(tmp_path):
    f=Fixture(tmp_path/'run').run(end=189);uid=f.s.selected['id']
    f.send(190,'price',{'price':100.5},generation='new-generation')
    out=f.s.finish()
    assert out['selection']['id']==uid and out['selection']['decision']=='CANCELLED'


@pytest.mark.parametrize('problem',['reverse','missing','ordinal','budget'])
def test_rejected_calls_and_resource_fail_closed(tmp_path,problem):
    f=Fixture(tmp_path/'run');f.book(0)
    if problem=='budget':f.s.calls=100_000
    with pytest.raises((ValueError,KeyError)):
        if problem=='missing':f.s.observe({})
        else:f.send(-1 if problem=='reverse' else .002,'price',{'price':100},**({'ordinal':-1} if problem=='ordinal' else {}))
    assert f.s.failed
    n=f.s.calls
    with pytest.raises(RuntimeError):f.s.observe({})
    assert f.s.calls==n
    with pytest.raises((ValueError,KeyError)):DPQSession.read(f.s.root)


def test_write_failure_and_corruption_fail_closed(tmp_path,monkeypatch):
    f=Fixture(tmp_path/'fail').run(end=3)
    import tools.research.dpq_controls as module
    real=module.atomic_dump
    def fail(path,value):
        if path.name=='selection.json':raise OSError('synthetic disk failure')
        return real(path,value)
    monkeypatch.setattr(module,'atomic_dump',fail)
    with pytest.raises(OSError):f.s.finish()
    assert json.loads((f.s.root/'manifest.json').read_text())['status']=='INCOMPLETE'
    monkeypatch.setattr(module,'atomic_dump',real)
    g=Fixture(tmp_path/'corrupt').run(end=3);g.s.finish()
    (g.s.root/'selection.json').write_text('{}')
    with pytest.raises(ValueError):DPQSession.read(g.s.root)


@pytest.fixture(scope='module')
def summary(tmp_path_factory):
    return Fixture(tmp_path_factory.mktemp('matching')/'summary').run(end=362).s.finish()


def as_role(s,day,role):
    x=deepcopy(s);delta=(date.fromisoformat(day)-date.fromisoformat(s['day'])).days*86400*SECOND
    x.update(day=day,role=role)
    a=x['selection']
    for k in ('decision_order','confirmation_order','reference_order'):
        if a[k]:a[k][0]+=delta
    for k in ('source_origin_ns','range_start_ns'):a[k]+=delta
    for r in a['responses'].values():
        if 'observed_ns' in r:r['observed_ns']+=delta
    return x


def test_matching_failed_close_not_filtered_and_unmatched_retained(summary):
    case=as_role(summary,'2026-01-05','CASE');control=as_role(summary,'2026-01-06','CONTROL')
    case['selection'].update(decision='FAILED',responses={},confirmed_before_taint=False,reference_before_taint=False)
    other=as_role(summary,'2026-01-07','CONTROL')
    m=match_sessions([other,case,control])
    assert m['pairs'][0]['control_day']=='2026-01-06'
    assert m['horizons']['120']['denominator']==0
    assert m['unmatched']==[dict(day='2026-01-07',role='CONTROL',reason='UNUSED_CONTROL')]


@pytest.mark.parametrize('ratio,expected',[(.5,1),(2,1),(.499,0),(2.001,0)])
def test_matching_ratio_edges(summary,ratio,expected):
    a=as_role(summary,'2026-01-05','CASE');b=as_role(summary,'2026-01-06','CONTROL')
    a['selection']['range_value']=ratio
    assert len(match_sessions([a,b])['pairs'])==expected


def test_matching_bins_late_taint_and_duplicate_dates(summary):
    a=as_role(summary,'2026-01-05','CASE');b=as_role(summary,'2026-01-06','CONTROL')
    b['selection']['bin']=1;b['selection']['clock_ns']+=900*SECOND
    b['selection']['decision_order'][0]+=900*SECOND;b['selection']['range_start_ns']+=900*SECOND
    assert not match_sessions([a,b])['pairs']
    b=as_role(summary,'2026-01-06','CONTROL');b['selection']['responses']['120']=dict(status='UNKNOWN',reason='SOURCE_GAP')
    m=match_sessions([a,b]);assert m['horizons']['120']==dict(denominator=1,complete=0,censored=1)
    assert m['member_horizons']['120']==dict(denominator=2,complete=1,censored=1)
    assert len(m['sessions'])==2
    with pytest.raises(ValueError):match_sessions([a,a])


def test_range_endpoints_use_prefix_and_one_predecessor(tmp_path):
    f=Fixture(tmp_path/'run').run(end=188)
    # At D=188.002s, the retained predecessor is outside the open lower edge.
    assert f.s.prices[0][0][0]<=f.s.selection['range_start_ns']
    assert f.s.selection['range_value']==1
    before=deepcopy(f.s.selection)
    f.send(188.002,'price',{'price':999})
    assert f.s.selection['decision_order']==before['decision_order']
    assert f.s.selection['range_value']==before['range_value']
    f.s.finish()


@pytest.mark.parametrize('ns,bin_index',[(900*SECOND-1,0),(900*SECOND,1),(4500*SECOND-1,4)])
def test_exact_bin_and_range_endpoints(ns,bin_index):
    s=object.__new__(DPQSession);s.open_ns=0;s.history_start=0
    s.adapter=SimpleNamespace(mask_reference='mask',contract_reference='contract')
    lower=ns-120*SECOND
    s.prices=deque([((lower,1),999,'excluded-lower'),((lower+1,2),10,'first'),
                    ((ns,3),12,'decision'),((ns,4),888,'future-same-time')])
    a=dict(id='synthetic',start_ns=0,epoch=1,identity=['61471',2],
           generations=['source','offline'],direction='LONG')
    s._select(a,(ns,3),dict(ordinal=3,reference='decision'))
    assert s.selection['bin']==bin_index
    assert s.selection['range_value']==2


def test_missing_source_mapping_cannot_supply_control_state(tmp_path):
    f=Fixture(tmp_path/'run')
    f.s.adapter.contract_reference=None
    f.book(0);f.send(.002,'price',{'price':100})
    out=f.s.finish()
    assert out['selection'] is None and out['control_count']==0


def test_match_publication_write_failure_is_incomplete(tmp_path,summary,monkeypatch):
    import tools.research.dpq_controls as module
    monkeypatch.setattr(module.DPQSession,'read',lambda p:as_role(summary,str(p),'CASE' if str(p).endswith('05') else 'CONTROL'))
    real=module.atomic_dump
    def fail(path,value):
        if path.name=='matches.json':raise OSError('synthetic failure')
        return real(path,value)
    monkeypatch.setattr(module,'atomic_dump',fail)
    with pytest.raises(OSError):module.publish_matches(['2026-01-05','2026-01-06'],tmp_path/'matches')
    assert json.loads((tmp_path/'matches/manifest.json').read_text())['status']=='INCOMPLETE'


def test_overlap_clusters_retained_without_extra_session_selection(tmp_path):
    f=Fixture(tmp_path/'run').run(end=125);out=f.s.finish()
    import sqlite3
    db=sqlite3.connect((f.s.root/'census/census.sqlite').resolve().as_uri()+'?mode=ro',uri=True)
    try:rows=[json.loads(r[0]) for r in db.execute("select payload from records where kind='control'")]
    finally:db.close()
    assert len(rows)>=2 and len({r['dependence_cluster'] for r in rows})==1
    assert out['selection'] is None


@pytest.mark.parametrize('field,value',[('reasons',[{'hidden':100.5}]),
    ('range_value',float('nan')),('original_reference',{'price':100}),
    ('responses',{'120':{'status':'QUALIFIED','observed_ns':100.5}})])
def test_summary_schema_rejects_unsealed_or_malformed_payload(summary,field,value):
    bad=deepcopy(summary);bad['selection'][field]=value
    with pytest.raises(ValueError):match_sessions([bad])


def test_shared_budgets_include_retained_selection_and_price_contents(tmp_path,monkeypatch):
    import tools.research.dpq_controls as module
    f=Fixture(tmp_path/'run');f.book(0)
    f.s.prices.append(((f.s.open_ns,1),100,'synthetic-row'))
    real=module.resident_bytes
    def measure(x):
        assert isinstance(x[1],tuple) and x[1][0][2]=='synthetic-row'
        return real(x)
    monkeypatch.setattr(module,'resident_bytes',measure)
    f.s._budget()
    f.s.selected={};f.s.controls=[{}]*10_000
    with pytest.raises(ValueError,match='RESIDENT_RECORD_LIMIT'):f.s._budget()
    f.s.controls=[];f.s.selected=None
    monkeypatch.setattr(module,'resident_bytes',real)
    monkeypatch.setattr(module,'OUTPUT_BYTES',1)
    with pytest.raises(ValueError,match='OUTPUT_BYTES'):f.send(.002,'price',{'price':100})
    assert f.s.failed


def test_publication_and_reference_same_ns_later_ordinal(tmp_path):
    f=Fixture(tmp_path/'run').run(end=239)
    f.book(240);f.send(240.002,'price',{'price':100.5})
    assert f.s.selected['reference'] is None
    c=f.s.selected['confirmation_order']
    f.send(240.002,'price',{'price':100.5})
    out=f.s.finish();e=out['selection']['reference_order']
    assert e[0]==c[0] and e[1]>c[1]


def test_missing_mask_reference_fails_before_output(tmp_path):
    with pytest.raises(ValueError,match='MASK_REFERENCE_REQUIRED'):
        DPQSession('2026-01-05','CASE',['61471',2],directory=tmp_path/'run',
            tick_size=.1,mask_intervals=(),mask_reference=None,contract_reference='synthetic')
    assert not (tmp_path/'run').exists()


def test_backdated_taint_preserves_independent_endpoints_and_lock():
    s=object.__new__(DPQSession);s.prices=deque();s.history_start=0
    s.selection=dict(decision_order=[188,9],final_past_status='QUALIFIED',taints=[])
    a=dict(decision='CONFIRMED',qualification='QUALIFIED',confirmation_ns=240,
           reasons=[],responses={'30':dict(status='QUALIFIED',observed_ns=271),
           '120':dict(status='QUALIFIED',observed_ns=361),'300':dict(status='OBSERVED')})
    s.controls=[a]
    s._taint(450,372,'FRESHNESS:price')
    assert a['responses']['120']['status']=='QUALIFIED'
    assert a['responses']['300']['status']=='UNKNOWN'
    s._taint(460,251,'MISSING_ASK')
    assert a['responses']['30']['status']=='UNKNOWN'
    assert a['responses']['120']['status']=='UNKNOWN'
    assert s.selection['final_past_status']=='QUALIFIED'
    s._taint(470,180,'ORIGINAL_MASK')
    assert s.selection['decision_order']==[188,9]
    assert s.selection['final_past_status']=='UNKNOWN'


def test_missing_decisive_bar_cannot_substitute_later_close(tmp_path):
    f=Fixture(tmp_path/'run');f.book(0);f.send(.002,'price',{'price':100})
    o=f.s.open_ns
    f.s.controls=[dict(id='synthetic-boundary',epoch=f.s.ledger.epoch,
        decision='PENDING',qualification='OBSERVED',second_order=[o+188*SECOND,1],
        start_ns=o,reasons=[],end_ns=o,confirmation_ns=None,responses={})]
    f.s._publication((o+300*SECOND,2),dict(start_ts_ms=(o+240*SECOND)//1_000_000,
        end_ts_ms=(o+300*SECOND)//1_000_000,close=101,high=101,low=101))
    assert f.s.controls[0]['decision']=='CANCELLED'
    assert f.s.controls[0]['qualification']=='UNKNOWN'
    # Synthetic direct-method fixture is intentionally incomplete; no SEAL.
    f.s._abort('DIRECT_METHOD_FIXTURE_END')


def test_real_warm_strong_zone_excludes_price_only_control(tmp_path):
    f=Fixture(tmp_path/'run').run(case=True,end=60)
    for t in range(61,69):
        f.book(t,case=True)
        f.send(t+.002,'price',{'price':100 if t in (65,68) else 100.5})
    assert f.s.selection is None
    assert any(a['side']=='BID' and 'ZONE_PRESENT' in a['reasons'] for a in f.s.controls)
    f.s.finish()


def test_summary_budget_uses_actual_atomic_writer_bytes():
    from tools.research.dpq_controls import PROFILE, _validate_summary
    s=dict(profile=PROFILE,day='2026-01-05',role='CONTROL',status='COMPLETE',
        source_qualified=False,observations=0,selection=None,control_count=0,
        control_decisions={str(i):0 for i in range(750)},census_sha256='a'*64,
        response_magnitudes='SEALED_NOT_SERIALIZED')
    assert len(json.dumps(s).encode())<8192
    assert len((json.dumps(s,indent=2)+'\n').encode())>8192
    with pytest.raises(ValueError,match='SUMMARY_BYTES'):_validate_summary(s)
