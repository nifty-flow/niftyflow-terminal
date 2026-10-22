"""Synthetic contract attestations only; no instrument master or network."""
from copy import deepcopy
from datetime import datetime
from decimal import Decimal
from zoneinfo import ZoneInfo

import pytest

from backend.paper_contract import BINDING_SCHEMA, CONTRACT_SCHEMA, validate_paper_contract
from backend.signal_engine import SignalConfig, SignalEngineV1
from backend.paper_signal_journal import PaperSignalJournal
from tests.phase8_signal_engine_test import fixture


def stamp(day, hour=9):
    return int(datetime.fromisoformat(day).replace(hour=hour, tzinfo=ZoneInfo('Asia/Kolkata')).timestamp()*1000)


def inputs():
    signal = SignalEngineV1().on_market_state(fixture())
    # Synthetic specifications, NOT assertions about any actual NIFTY contract.
    record = dict(schema_version=CONTRACT_SCHEMA, security_id='999001', exchange_segment=2,
        underlying='NIFTY', instrument_type='FUTIDX', expiry='2026-10-27',
        exchange_tick_size='0.10', lot_size=65, effective_from='2026-10-01', effective_to='2026-10-27',
        source_name='NSE', source_date='2026-09-30',
        provenance=dict(reference='synthetic-reviewed-fixture:contract-1', sha256='a'*64,
                        available_at_ms=stamp('2026-09-30')))
    binding = dict(schema_version=BINDING_SCHEMA, signal_id=signal['signal_id'],
        observed_at_ms=signal['paper_signal']['observed_at_ms'], session_date=signal['session_date'],
        **{k:record[k] for k in ('security_id','exchange_segment','underlying','instrument_type','expiry')})
    return record, signal, binding, [deepcopy(record)]


def validate(metadata, signal, binding, references):
    return validate_paper_contract(metadata, signal_context=signal,
        observed_instrument=binding, authoritative_records=references)


def test_verified_contract_is_detached_and_independent_of_analytical_tick():
    values=inputs(); before=deepcopy(values)
    result=validate(*values)
    assert result['status']=='VERIFIED' and result['reasons']==[]
    assert result['contract']['exchange_tick_size']=='0.1'
    assert SignalConfig().tick_size==0.05
    assert values==before
    result['contract']['provenance']['reference']='changed-output'
    assert values==before


@pytest.mark.parametrize('field,value,reason', [
    ('security_id','999002','SIGNAL_INSTRUMENT_MISMATCH:security_id'),
    ('security_id',True,'SECURITY_ID_INVALID'), ('exchange_segment',1,'SEGMENT_INVALID'),
    ('underlying','BANKNIFTY','INSTRUMENT_INVALID'), ('instrument_type','OPTIDX','INSTRUMENT_INVALID'),
    ('expiry','2026-10-26','SIGNAL_INSTRUMENT_MISMATCH:expiry'),
    ('lot_size',None,'LOT_SIZE_INVALID'), ('lot_size',0,'LOT_SIZE_INVALID'),
    ('lot_size',65.0,'LOT_SIZE_INVALID'), ('lot_size',True,'LOT_SIZE_INVALID'),
    ('exchange_tick_size',None,'EXCHANGE_TICK_SIZE_INVALID'),
    ('exchange_tick_size',0,'EXCHANGE_TICK_SIZE_INVALID'),
    ('exchange_tick_size','NaN','EXCHANGE_TICK_SIZE_INVALID'),
    ('exchange_tick_size','Infinity','EXCHANGE_TICK_SIZE_INVALID'),
    ('effective_from','2026-10-28','EFFECTIVE_DATES_INVALID'),
    ('effective_from','20261001','EFFECTIVE_DATES_INVALID'),
    ('effective_to','2026-10-28','EFFECTIVE_DATES_INVALID'),
    ('effective_to',None,'EFFECTIVE_DATES_INVALID'),
    ('source_date',None,'SOURCE_DATE_INVALID'), ('source_name','UNKNOWN','PROVENANCE_INVALID'),
    ('schema_version','other','CONTRACT_SCHEMA_INVALID'),
])
def test_invalid_or_inconsistent_metadata_fails_closed(field,value,reason):
    metadata, signal, binding, references=inputs()
    metadata[field]=value
    if field=='expiry': metadata['effective_to']=value
    result=validate(metadata,signal,binding,references)
    assert result['status']=='REJECTED' and result['contract'] is None
    assert reason in result['reasons']


@pytest.mark.parametrize('field,value', [('lot_size',75),('exchange_tick_size','0.05')])
def test_specs_must_match_independently_reviewed_reference(field,value):
    metadata, signal, binding, references=inputs()
    metadata[field]=value
    result=validate(metadata,signal,binding,references)
    assert result['status']=='REJECTED'
    assert 'AUTHORITATIVE_FIELD_MISMATCH:'+field in result['reasons']


@pytest.mark.parametrize('mutation,reason', [
    ('absent','METADATA_MISSING'), ('no_references','UNVERIFIED_PROVENANCE'),
    ('unknown_hash','UNVERIFIED_PROVENANCE'), ('bad_hash','PROVENANCE_INVALID'),
    ('missing_availability','PROVENANCE_INVALID'), ('duplicate_reference','AMBIGUOUS_AUTHORITATIVE_REFERENCE'),
    ('bad_reference','AUTHORITATIVE_RECORD_INVALID'),
])
def test_provenance_requires_explicit_independent_trust_input(mutation,reason):
    metadata, signal, binding, references=inputs()
    metadata['verified']=True  # A self-attested flag cannot authorize acceptance.
    if mutation=='absent': metadata=None
    elif mutation=='no_references': references=[]
    elif mutation=='unknown_hash': metadata['provenance']['sha256']='b'*64
    elif mutation=='bad_hash': metadata['provenance']['sha256']='not-a-hash'
    elif mutation=='missing_availability': del metadata['provenance']['available_at_ms']
    elif mutation=='duplicate_reference': references*=2
    elif mutation=='bad_reference': references[0]['lot_size']=None
    result=validate(metadata,signal,binding,references)
    assert result['status']=='REJECTED' and result['contract'] is None
    assert reason in result['reasons']


@pytest.mark.parametrize('mutation,reason', [
    ('absent','SIGNAL_INSTRUMENT_BINDING_INVALID'),
    ('signal_id','SIGNAL_INSTRUMENT_BINDING_INVALID'),
    ('observed_at_ms','SIGNAL_INSTRUMENT_BINDING_INVALID'),
    ('session_date','SIGNAL_INSTRUMENT_BINDING_INVALID'),
    ('security_id','SIGNAL_INSTRUMENT_MISMATCH:security_id'),
    ('expiry','SIGNAL_INSTRUMENT_EXPIRY_INVALID'),
])
def test_identity_is_bound_to_this_signal(mutation,reason):
    metadata, signal, binding, references=inputs()
    if mutation=='absent': binding=None
    elif mutation=='observed_at_ms': binding[mutation]+=1
    elif mutation=='security_id': binding[mutation]='999002'
    else: binding[mutation]='different'
    result=validate(metadata,signal,binding,references)
    assert result['status']=='REJECTED' and reason in result['reasons']


def on_day(day):
    metadata, _, _, references=inputs()
    market=fixture(stamp(day,11))
    setup=market['setup_v1']
    setup['session_date']=day
    setup['candidate_id']=f"{day}:{setup['setup']['pattern']}:{setup['trigger_confirmed_at_ms']}"
    signal=SignalEngineV1().on_market_state(market)
    binding=dict(inputs()[2], signal_id=signal['signal_id'], session_date=day,
                 observed_at_ms=signal['timestamp_ms'])
    return metadata,signal,binding,references


@pytest.mark.parametrize('day,reason', [
    ('2026-09-30','METADATA_NOT_EFFECTIVE_FOR_SESSION'), ('2026-10-28','CONTRACT_EXPIRED'),
])
def test_historical_session_not_today_controls_validity(day,reason):
    result=validate(*on_day(day))
    assert result['status']=='REJECTED' and reason in result['reasons']


def test_same_day_publication_after_signal_is_not_causal():
    metadata, signal, binding, references=inputs()
    for record in (metadata,references[0]):
        record['source_date']=signal['session_date']
        record['provenance']['available_at_ms']=signal['timestamp_ms']+1
    result=validate(metadata,signal,binding,references)
    assert result['reasons']==['SOURCE_NOT_AVAILABLE_AT_SIGNAL']


@pytest.mark.parametrize('day', ['2026-10-01','2026-10-27'])
def test_inclusive_dates_and_expiry_day_policy_separation(day):
    assert validate(*on_day(day))['status']=='VERIFIED'


def test_decimal_precision_is_not_rounded_to_match_reference():
    metadata, signal, binding, references=inputs()
    metadata['exchange_tick_size']=Decimal('0.100000000000000000000000000001')
    assert 'AUTHORITATIVE_FIELD_MISMATCH:exchange_tick_size' in validate(metadata,signal,binding,references)['reasons']


def test_signal_history_and_journal_unchanged(tmp_path):
    metadata, signal, binding, references=inputs()
    engine=SignalEngineV1(); original=engine.on_market_state(fixture())
    before=deepcopy(original),engine.health(),engine.recent_paper_observations()
    assert validate(metadata,original,binding,references)['status']=='VERIFIED'
    assert (original,engine.health(),engine.recent_paper_observations())==before
    assert original==signal
    journal=PaperSignalJournal(tmp_path/'journal')
    assert journal.append(signal['session_date'],signal['paper_signal'])
    assert not journal.append(signal['session_date'],signal['paper_signal'])
    assert journal.load_day(signal['session_date'])==[signal['paper_signal']]
    assert engine.on_market_state(fixture())['status']=='NO_TRADE'

@pytest.mark.parametrize('field,value,reason', [
    ('status','NO_TRADE','PAPER_SIGNAL_INVALID'),
    ('session_date','2026-10-13','SIGNAL_SESSION_INVALID'),
    ('timestamp_ms',1,'SIGNAL_ID_OR_TIME_INVALID'),
])
def test_invalid_signal_is_rejected_without_mutation(field,value,reason):
    metadata, signal, binding, references=inputs()
    signal[field]=value; before=deepcopy(signal)
    assert reason in validate(metadata,signal,binding,references)['reasons']
    assert signal==before


def test_future_source_date_does_not_authorize_historical_signal():
    metadata, signal, binding, references=inputs()
    for record in (metadata,references[0]):
        record['source_date']='2026-10-13'
        record['provenance']['available_at_ms']=stamp('2026-10-13')
    result=validate(metadata,signal,binding,references)
    assert result['status']=='REJECTED'
    assert 'SOURCE_NOT_AVAILABLE_FOR_SESSION' in result['reasons']
    assert 'SOURCE_NOT_AVAILABLE_AT_SIGNAL' in result['reasons']


def test_source_cannot_claim_availability_before_its_publication_date():
    metadata, signal, binding, references=inputs()
    metadata['provenance']['available_at_ms']=stamp('2026-09-29')
    assert validate(metadata,signal,binding,references)['reasons']==['PROVENANCE_AVAILABILITY_INVALID']


def test_metadata_outside_earlier_valid_range_is_not_reused():
    metadata, signal, binding, references=inputs()
    for record in (metadata,references[0]): record['effective_to']='2026-10-11'
    assert validate(metadata,signal,binding,references)['reasons']==['METADATA_NOT_EFFECTIVE_FOR_SESSION']


@pytest.mark.parametrize('references', [None, {}, 'self-attested'])
def test_reference_input_requires_explicit_record_sequence(references):
    metadata, signal, binding, _=inputs()
    assert validate(metadata,signal,binding,references)['reasons']==['AUTHORITATIVE_RECORDS_INVALID']


def test_valid_dhan_reference_and_integer_identity_normalize_deterministically():
    metadata, signal, binding, references=inputs()
    for record in (metadata,references[0]): record['source_name']='DHAN_INSTRUMENT_MASTER'
    metadata['security_id']=999001
    result=validate(metadata,signal,binding,references)
    assert result['status']=='VERIFIED' and result['contract']['security_id']=='999001'
    assert validate(metadata,signal,binding,references)==result
