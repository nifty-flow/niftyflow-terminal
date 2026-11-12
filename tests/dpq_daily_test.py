"""Entirely synthetic governance, master bytes, receipts and primary parts.

Fixture APPROVED_ACTIVE is not an approval or admission for a real study.
"""
from copy import deepcopy
from datetime import timedelta, datetime, time
import hashlib
import json
from pathlib import Path

import pytest

from collectors.instrument_provenance import preserve_provenance, SOURCE
from collectors.source_receipt import SourceReceipt, STREAMS, review_receipt
from tools.research import dpq_daily as daily
from tests.instrument_provenance_test import master
from tests.source_receipt_test import depth, quote, queue_input, write
from tests.unified_golden_test import AT, contracts

CODE = Path(__file__).resolve().parents[1]


def dump(path, value):
    path.write_text(json.dumps(value), encoding='utf-8')
    return daily.digest(path)


class Fixture:
    def __init__(self, root):
        self.root = root
        self.archive = root/'archive'
        self.archive.mkdir()
        self.at = AT.replace(hour=9, minute=15)
        self.day = self.at.date().isoformat()
        self.now = self.at + timedelta(hours=2)
        self.doc = root/'synthetic.txt'
        self.doc.write_text('Synthetic attestations and original-policy audit only. No real authorization.')
        self.ref = dict(path=self.doc.name, sha256=daily.digest(self.doc))
        days = []
        d = self.at.date()
        while len(days) < 60:
            if d.weekday() < 5:
                days.append(d.isoformat())
            d += timedelta(days=1)
        self.m = dict(version=daily.VERSION, status='APPROVED_ACTIVE', enrollment_authorized=True,
            v1_superseded=True, calendar_rule='PRIOR_DAY_1800_NO_REPLACEMENT',
            approved_at=(self.at-timedelta(days=2)).isoformat(),
            slots=[dict(slot=i+1, day=d, role='CASE' if i%2 == 0 else 'CONTROL') for i,d in enumerate(days)],
            sample_floors=dict(selected=20, selected_each_direction=5, matched=15,
                complete=12, complete_each_direction=5, censor_percent=20),
            budgets=dict(resident=10000, observations=100000, output_bytes=268435456),
            software={p:daily.digest(CODE/p) for p in daily.SOFTWARE},
            documents={k:self.ref for k in ('protocol','hypothesis','mask_policy','owner','enrollment')},
            reviewers=['Synthetic Reviewer'], attestors=['Synthetic Owner/Analyst/Custodian'],
            registry=str(root/'registry'))
        self.mp = root/'protocol.json'
        self.d = dict(slot=self.m['slots'][0], decided_at=(self.at-timedelta(days=1)).isoformat(),
            execute_before=(self.now+timedelta(days=1)).isoformat(),
            attestations={'Synthetic Owner/Analyst/Custodian':self.ref},
            calendar='OPEN', ownership='CLEAR', access='UNOPENED', calendar_evidence=self.ref)
        self.dp = root/'decision.json'
        self.b = None
        self.repin()

    def repin(self):
        self.mh = dump(self.mp, self.m)
        self.d['protocol_sha256'] = self.mh
        self.dh = dump(self.dp, self.d)
        if self.b is not None:
            self.bh = dump(self.bp, self.b)
            self.a.update(protocol_sha256=self.mh, bundle_sha256=self.bh)
            self.ah = dump(self.ap, self.a)

    def sources(self, tie=False, reverse=False):
        provenance = preserve_provenance(self.archive, master(), self.at.isoformat(), SOURCE, self.day, '99')
        expected = {'depth':['99',2], 'futures':['99',2], 'spot':['13',0]}
        plan = dict(start=self.at.isoformat(), end=(self.at+timedelta(minutes=75)).isoformat(), expected=expected,
            references=dict(collector_sha256='a'*64,sdk_manifest_sha256='b'*64,
                instrument_mapping_sha256=hashlib.sha256(json.dumps(expected,sort_keys=True).encode()).hexdigest()))
        plan['instrument_provenance'] = provenance
        r = SourceReceipt(self.archive, plan)
        r.boundary(STREAMS,'generation_start',self.at,generation=True)
        ns = contracts()
        bid = depth(ns, at=self.at+timedelta(milliseconds=1 if reverse else 0))
        ask = depth(ns, 'Ask', at=self.at+timedelta(milliseconds=0 if reverse else 1))
        sides = [bid,ask]
        write(ns,r,'depth',[queue_input(r,'depth',x) for x in sides])
        q = quote(at=self.at+timedelta(milliseconds=0 if tie else 2))
        q['ltp'] = 100.5
        write(ns,r,'futures',[queue_input(r,'futures',q)])
        write(ns,r,'spot',[queue_input(r,'spot',quote(at=self.at+timedelta(milliseconds=3),sid='13',seg=0))])
        r.checkpoint(producers_stopped=True,at=self.at+timedelta(minutes=75))
        review = review_receipt(r.path,self.archive)
        assert review['status'] == 'MAPPED', review
        self.review = review
        self.receipt = r.path
        mask = self.root/'masks.json'
        # Only three synthetic observations: whole window is explicitly excluded,
        # not presented as 75 minutes of uninterrupted fresh data.
        mask_hash = dump(mask,[dict(start_ns=daily.scope(self.day)[0],end_ns=daily.scope(self.day)[1],
                                   reason='SYNTHETIC_INCOMPLETE_OBSERVATIONS',evidence=self.ref)])
        self.b = dict(day=self.day,scope_ns=daily.scope(self.day),
            mask_policy_sha256=self.ref['sha256'],
            checks={k:dict(status='ACCOUNTED',scope_ns=daily.scope(self.day),evidence=self.ref) for k in daily.REQUIRED_CHECKS},
            stream_coverage={k:daily.scope(self.day) for k in STREAMS},
            ordering='RECEIPT_ORDINAL_MONOTONIC_NO_CROSS_STREAM_TIES',
            masks=dict(path=mask.name,sha256=mask_hash),
            receipt=dict(path=r.path.relative_to(self.archive).as_posix(),sha256=daily.digest(r.path)),
            collector_references=review['references'],receipt_implementation_sha256=review['implementation_sha256'],
            parts={p['path']:p['sha256'] for p in review['parts']})
        self.bp, self.ap = self.root/'bundle.json', self.root/'source-approval.json'
        self.a = dict(slot=self.m['slots'][0],reviewer='Synthetic Reviewer',
            decision='ORIGINAL_POLICY_EVIDENCE_REVIEWED',review_record=self.ref)
        self.repin()
        return self

    def run(self):
        kw = dict(code_root=CODE,registry=self.m['registry'],day=self.day,role='CASE',slot=1,
                  decision=self.dp,decision_hash=self.dh,now=self.now)
        if self.b is not None:
            kw.update(archive=self.archive,bundle=self.bp,bundle_hash=self.bh,
                      source_approval=self.ap,source_approval_hash=self.ah)
        return daily.execute(self.mp,self.mh,**kw)

    @property
    def run_path(self):
        return Path(self.m['registry'])/self.mh/'01'


@pytest.mark.parametrize('field,value,error',[
    ('status','BLOCKED_PROPOSED_NOT_FROZEN','INACTIVE_PROTOCOL'),
    ('enrollment_authorized',False,'ENROLLMENT_NOT_AUTHORIZED'),
    ('v1_superseded',False,'ENROLLMENT_NOT_AUTHORIZED'),
    ('attestors',[],'MISSING_REVIEW_ROLES'),
])
def test_approval_gates(tmp_path,field,value,error):
    f=Fixture(tmp_path);f.m[field]=value;f.repin()
    with pytest.raises(ValueError,match=error):f.run()
    assert not f.run_path.exists()


def test_hash_software_and_document_changes(tmp_path):
    f=Fixture(tmp_path);f.mp.write_text('{}')
    with pytest.raises(ValueError,match='MANIFEST_HASH'):f.run()
    f.repin();f.doc.write_text('changed')
    with pytest.raises(ValueError,match='INPUT_HASH'):f.run()


def test_missing_slot_hash_cannot_skip_approval(tmp_path):
    f=Fixture(tmp_path);f.dh=None
    with pytest.raises(ValueError,match='APPROVAL_HASH_REQUIRED'):f.run()
    assert not f.run_path.exists()


@pytest.mark.parametrize('field,value,error',[
    ('calendar','UNRECOGNIZED','CALENDAR'),
    ('attestations',{},'MISSING_ATTESTATION'),
    ('decided_at','2026-10-15T09:00:00+05:30','CUTOFF'),
    ('execute_before','2026-10-15T10:00:00+05:30','EXECUTION_CUTOFF'),
    ('slot',dict(slot=1,day='2026-10-15',role='CONTROL'),'SLOT_BINDING'),
])
def test_slot_admission(tmp_path,field,value,error):
    f=Fixture(tmp_path);f.d[field]=value;f.repin()
    with pytest.raises(ValueError,match=error):f.run()
    assert not f.run_path.exists()


@pytest.mark.parametrize('field,value',[('calendar','CLOSED'),('calendar','UNKNOWN'),
    ('ownership','CONFLICT'),('ownership','UNKNOWN'),('access','ACCESSED')])
def test_unavailable_consumes_without_reading_sources(tmp_path,field,value):
    f=Fixture(tmp_path);f.d[field]=value;f.repin()
    assert f.run()['status']=='UNAVAILABLE'
    with pytest.raises(FileExistsError):f.run()


def test_real_synthetic_receipt_provenance_mask_pipeline(tmp_path):
    f=Fixture(tmp_path).sources()
    before={p:daily.digest(p) for p in f.archive.rglob('*') if p.is_file()}
    result=f.run()
    assert result['status']=='COMPLETE' and result['observations']==3
    assert result['source_qualified'] is False
    assert {p:daily.digest(p) for p in before}==before
    assert daily.DPQSession.read(f.run_path/'session')['selection'] is None
    with pytest.raises(FileExistsError):f.run()
    text=''.join(p.read_text() for p in f.run_path.rglob('*.json'))
    assert '100.5' not in text and 'SYNTHETIC_INCOMPLETE_OBSERVATIONS' not in text


@pytest.mark.parametrize('failure',['coverage','receipt','provenance','review','proof','parts'])
def test_source_proof_failure_cannot_be_mapped_pass(tmp_path,failure):
    f=Fixture(tmp_path).sources()
    if failure=='coverage':f.b['stream_coverage']['spot'][1]-=1
    elif failure=='receipt':f.receipt.unlink()
    elif failure=='provenance':next((f.archive/'_instrument_provenance').rglob('*.csv')).unlink()
    elif failure=='review':f.a['decision']='MAPPED'
    elif failure=='proof':f.b['checks'].pop('freshness')
    elif failure=='parts':f.b['parts'].pop(next(iter(f.b['parts'])))
    f.repin()
    assert f.run()['status']=='SOURCE_BLOCKED'
    assert not (f.run_path/'session').exists()
    with pytest.raises(FileExistsError):f.run()


def test_ambiguous_cross_stream_fail(tmp_path):
    f=Fixture(tmp_path).sources(tie=True)
    with pytest.raises(ValueError,match='ORDER'):f.run()
    assert (f.run_path/'INCOMPLETE.json').exists()


def test_reader_never_repairs_timestamp_reversal(tmp_path,monkeypatch):
    f=Fixture(tmp_path).sources()
    reader=daily.primary_rows
    def reversed_times(path):
        for row in reader(path):
            if 'side' in row:
                row['received_at'] += timedelta(milliseconds=2 if row['side'].lower()=='bid' else 0)
            yield row
    monkeypatch.setattr(daily,'primary_rows',reversed_times)
    with pytest.raises(ValueError,match='ORIGINAL_ORDER'):
        list(daily.observations(f.archive,f.review,daily.scope(f.day),daily.digest(f.receipt)))


@pytest.mark.parametrize('error',[KeyboardInterrupt,MemoryError,OSError])
def test_interruption_does_not_retry_or_publish_prefix(tmp_path,monkeypatch,error):
    f=Fixture(tmp_path).sources()
    def fail(*args,**kwargs):raise error()
    monkeypatch.setattr(daily.DPQSession,'observe',fail)
    with pytest.raises(error):f.run()
    assert not (f.run_path/'RESULT.json').exists()
    assert daily.read_json(f.run_path/'session'/'manifest.json')['status']=='INCOMPLETE'
    with pytest.raises(ValueError,match='HALTED'):f.run()


def test_observation_budget_and_no_sensitive_error_export(tmp_path,monkeypatch):
    f=Fixture(tmp_path).sources()
    monkeypatch.setattr(daily,'OBSERVATIONS',2)
    result=f.run()
    assert result['status']=='SOURCE_BLOCKED' and result['reason']=='OBSERVATION_LIMIT'
    assert '100.5' not in (f.run_path/'RESULT.json').read_text()


def test_full_fixed_roster_before_matching_and_floors(tmp_path):
    f=Fixture(tmp_path)
    f.d['calendar']='CLOSED';f.repin();f.run()
    later=datetime.fromisoformat(f.m['slots'][-1]['day']).replace(tzinfo=daily.IST)+timedelta(days=2)
    with pytest.raises(ValueError,match='JSON_INPUT'):
        daily.account(f.mp,f.mh,code_root=CODE,registry=f.m['registry'],now=later)
    for s in f.m['slots'][1:]:
        d=deepcopy(f.d);d['slot']=s
        day=datetime.fromisoformat(s['day']).replace(tzinfo=daily.IST)
        d['decided_at']=(day-timedelta(days=1)).isoformat()
        d['execute_before']=(day+timedelta(days=2)).isoformat()
        path=tmp_path/f"decision-{s['slot']}.json";h=dump(path,d)
        daily.execute(f.mp,f.mh,code_root=CODE,registry=f.m['registry'],decision=path,
                      decision_hash=h,now=day+timedelta(hours=11),**s)
    result=daily.account(f.mp,f.mh,code_root=CODE,registry=f.m['registry'],now=later)
    assert len(result['slots'])==60
    assert result['floors']['verdict']=='INSUFFICIENT_EVIDENCE'
    assert result['floors']['censoring']['denominator']==0
    with pytest.raises(FileExistsError):
        daily.account(f.mp,f.mh,code_root=CODE,registry=f.m['registry'],now=later)


def test_minimum_floors_are_not_predictive_approval():
    result=dict(sessions=[dict(selection=dict(final_past_status='QUALIFIED',direction='LONG' if i%2 else 'SHORT')) for i in range(30)],
        pairs=[dict(direction='LONG' if i%2 else 'SHORT',horizons={'120':dict(complete=int(i<12))}) for i in range(15)],
        horizons={'120':dict(denominator=15,complete=12,censored=3)})
    assert daily.floors(result)['verdict']=='GO_FOR_SEPARATE_STUDY_APPROVAL'
    result['horizons']['120']['censored']=4
    assert daily.floors(result)['verdict']=='INSUFFICIENT_EVIDENCE'


def test_wrong_requested_role_date_registry_and_incomplete_marker(tmp_path):
    f=Fixture(tmp_path)
    common=dict(code_root=CODE,registry=f.m['registry'],day=f.day,role='CONTROL',slot=1,
                decision=f.dp,decision_hash=f.dh,now=f.now)
    with pytest.raises(ValueError,match='DATE_ROLE'):
        daily.execute(f.mp,f.mh,**common)
    common.update(role='CASE',day='2026-10-16')
    with pytest.raises(ValueError,match='DATE_ROLE'):
        daily.execute(f.mp,f.mh,**common)
    common.update(day=f.day,registry=tmp_path/'other-registry')
    with pytest.raises(ValueError,match='REGISTRY_CHANGED'):
        daily.execute(f.mp,f.mh,**common)
    f.run_path.mkdir(parents=True)
    with pytest.raises(ValueError,match='UNFINISHED_EXECUTION'):f.run()


def test_missing_source_package_consumes_slot_without_analytical_access(tmp_path):
    f=Fixture(tmp_path)
    result=f.run()
    assert result['status']=='SOURCE_BLOCKED' and result['reason']=='MISSING_SOURCE_PROOF'
    assert not (f.run_path/'session').exists()


def test_write_failure_preserves_consumption_even_if_failure_marker_fails(tmp_path,monkeypatch):
    f=Fixture(tmp_path)
    def fail(*args,**kwargs):raise OSError('synthetic storage failure')
    monkeypatch.setattr(daily,'atomic_dump',fail)
    with pytest.raises(OSError):f.run()
    assert f.run_path.exists() and not (f.run_path/'RESULT.json').exists()
    with pytest.raises(ValueError,match='UNFINISHED_EXECUTION'):f.run()


def test_explicit_verified_tick_and_fresh_masked_state(tmp_path,monkeypatch):
    f=Fixture(tmp_path).sources()
    observed=[]
    original=daily.DPQSession.__init__
    def capture(self,*args,**kwargs):
        observed.append((args,kwargs))
        original(self,*args,**kwargs)
        assert self.selected is None and self.ordinals=={}
        assert self.ledger.tick_size==.1
    monkeypatch.setattr(daily.DPQSession,'__init__',capture)
    assert f.run()['status']=='COMPLETE'
    assert len(observed)==1 and observed[0][1]['tick_size']==.1
    assert observed[0][1]['mask_intervals']==[tuple(daily.scope(f.day))]


def test_output_budget_and_engine_errors_cannot_export_price(tmp_path,monkeypatch):
    f=Fixture(tmp_path).sources()
    def fail(*args,**kwargs):raise ValueError('price=100.5')
    monkeypatch.setattr(daily.DPQSession,'observe',fail)
    with pytest.raises(ValueError):f.run()
    text=(f.run_path/'INCOMPLETE.json').read_text()
    assert 'price' not in text and '100.5' not in text


def test_final_output_exhaustion_never_publishes_success(tmp_path,monkeypatch):
    f=Fixture(tmp_path);f.d['calendar']='CLOSED';f.repin()
    monkeypatch.setattr(daily,'OUTPUT_BYTES',daily.RESERVE)
    with pytest.raises(ValueError,match='OUTPUT_BYTES'):f.run()
    assert not (f.run_path/'RESULT.json').exists()


def test_source_input_change_during_single_pass_is_not_success(tmp_path,monkeypatch):
    f=Fixture(tmp_path).sources()
    original=daily.observations
    def changed(*args,**kwargs):
        yield from original(*args,**kwargs)
        f.bp.write_text('{}')
    monkeypatch.setattr(daily,'observations',changed)
    with pytest.raises(ValueError,match='MANIFEST_HASH'):f.run()
    assert (f.run_path/'INCOMPLETE.json').exists()
    assert not (f.run_path/'RESULT.json').exists()


@pytest.mark.parametrize('action',['execute','account'])
@pytest.mark.parametrize('completed',['UNAVAILABLE','COMPLETE'])
def test_incomplete_overrides_result_when_halt_publication_fails(tmp_path,monkeypatch,action,completed):
    from unittest.mock import Mock
    f=Fixture(tmp_path)
    if completed=='COMPLETE':
        f.sources()
    else:
        f.d['calendar']='CLOSED';f.repin()

    def other_slot(s):
        at=datetime.fromisoformat(s['day']).replace(tzinfo=daily.IST)
        decision=dict(f.d,slot=s,calendar='CLOSED',
            decided_at=(at-timedelta(days=1)).isoformat(),
            execute_before=(at+timedelta(days=2)).isoformat())
        path=tmp_path/f"decision-{s['slot']}.json";h=dump(path,decision)
        return dict(manifest=f.mp,manifest_hash=f.mh,code_root=CODE,
            registry=f.m['registry'],decision=path,decision_hash=h,
            now=at+timedelta(hours=11),**s)

    # Account has a genuinely complete roster, so the old guard reaches matching
    # rather than merely failing on an unrelated missing slot.
    if action=='account':
        for s in f.m['slots'][1:]:
            assert daily.execute(**other_slot(s))['status']=='UNAVAILABLE'
    original_sync,original_dump=daily._sync_directory,daily.atomic_dump
    def fail_final_sync(path):
        if Path(path)==f.run_path and (Path(path)/'RESULT.json').exists():
            raise OSError('synthetic final directory sync failure')
        return original_sync(path)
    def fail_halt(path,value):
        if Path(path).name=='HALT.json':
            raise OSError('synthetic HALT publication failure')
        return original_dump(path,value)
    with monkeypatch.context() as fault:
        fault.setattr(daily,'_sync_directory',fail_final_sync)
        fault.setattr(daily,'atomic_dump',fail_halt)
        with pytest.raises(OSError,match='final directory sync failure'):f.run()
    assert (f.run_path/'RESULT.json').exists()
    assert (f.run_path/'INCOMPLETE.json').exists()
    assert not (f.run_path.parent/'HALT.json').exists()
    pointer=daily.read_json(f.run_path/'RESULT.json')
    assert daily.read_json(f.run_path/pointer['path'])['status']==completed
    preserved={p:daily.digest(p) for p in f.run_path.rglob('*') if p.is_file()}
    matcher=Mock(wraps=daily.match_sessions)
    monkeypatch.setattr(daily,'match_sessions',matcher)
    if action=='execute':
        with pytest.raises(ValueError,match='UNFINISHED_EXECUTION'):
            daily.execute(**other_slot(f.m['slots'][1]))
        assert not (f.run_path.parent/'02').exists()
    else:
        later=datetime.fromisoformat(f.m['slots'][-1]['day']).replace(tzinfo=daily.IST)+timedelta(days=2)
        with pytest.raises(ValueError,match='INCOMPLETE_SLOT'):
            daily.account(f.mp,f.mh,code_root=CODE,registry=f.m['registry'],now=later)
        assert not (f.run_path.parent/'cohort').exists()
    assert matcher.call_count==0
    assert {p:daily.digest(p) for p in f.run_path.rglob('*') if p.is_file()}==preserved
