"""Explicit, offline contract verification for the future PaperPlan calculator.

No discovery, defaults, I/O, or Signal Engine changes. Authoritative records
are a caller-controlled trust input, independently reviewed against dated
sources; a candidate's own provenance/verified flag cannot establish trust.
"""
from collections.abc import Mapping, Sequence
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
import re
from zoneinfo import ZoneInfo

CONTRACT_SCHEMA = 'NIFTYFlow-FuturesContract-V1'
BINDING_SCHEMA = 'NIFTYFlow-SignalInstrument-V1'
RESULT_SCHEMA = 'NIFTYFlow-ContractValidation-V1'
IST = ZoneInfo('Asia/Kolkata')


def _day(value):
    if not isinstance(value, str):
        raise ValueError
    parsed = date.fromisoformat(value)
    if parsed.isoformat() != value:
        raise ValueError
    return parsed


def _identity(record):
    sid = record.get('security_id')
    if isinstance(sid, bool) or not isinstance(sid, (str, int)) or not re.fullmatch(r'[1-9][0-9]*', str(sid)):
        raise ValueError('SECURITY_ID_INVALID')
    if type(record.get('exchange_segment')) is not int or record['exchange_segment'] != 2:
        raise ValueError('SEGMENT_INVALID')
    if record.get('underlying') != 'NIFTY' or record.get('instrument_type') != 'FUTIDX':
        raise ValueError('INSTRUMENT_INVALID')
    try:
        expiry = _day(record.get('expiry'))
    except (ValueError, TypeError):
        raise ValueError('EXPIRY_INVALID') from None
    return dict(security_id=str(sid), exchange_segment=2, underlying='NIFTY',
                instrument_type='FUTIDX', expiry=expiry.isoformat())


def _contract(record):
    if not isinstance(record, Mapping):
        raise ValueError('METADATA_MISSING')
    if record.get('schema_version') != CONTRACT_SCHEMA:
        raise ValueError('CONTRACT_SCHEMA_INVALID')
    result = dict(schema_version=CONTRACT_SCHEMA, **_identity(record))
    tick = record.get('exchange_tick_size')
    try:
        if isinstance(tick, bool) or not isinstance(tick, (str, int, float, Decimal)):
            raise ValueError
        tick = Decimal(str(tick))
        if not tick.is_finite() or tick <= 0:
            raise ValueError
    except (ValueError, InvalidOperation):
        raise ValueError('EXCHANGE_TICK_SIZE_INVALID') from None
    lot = record.get('lot_size')
    if type(lot) is not int or lot <= 0:
        raise ValueError('LOT_SIZE_INVALID')
    try:
        start, end = _day(record.get('effective_from')), _day(record.get('effective_to'))
        if start > end or end > _day(result['expiry']):
            raise ValueError
    except (TypeError, ValueError):
        raise ValueError('EFFECTIVE_DATES_INVALID') from None
    try:
        source_date = _day(record.get('source_date'))
    except (TypeError, ValueError):
        raise ValueError('SOURCE_DATE_INVALID') from None
    provenance = record.get('provenance')
    if (record.get('source_name') not in ('NSE', 'DHAN_INSTRUMENT_MASTER') or
        not isinstance(provenance, Mapping) or
        not isinstance(provenance.get('reference'), str) or not provenance['reference'].strip() or
        not isinstance(provenance.get('sha256'), str) or
        not re.fullmatch(r'[0-9a-f]{64}', provenance['sha256']) or
        type(provenance.get('available_at_ms')) is not int or provenance['available_at_ms'] <= 0):
        raise ValueError('PROVENANCE_INVALID')
    try:
        if source_date > datetime.fromtimestamp(provenance['available_at_ms'] / 1000, IST).date():
            raise ValueError
    except (ValueError, OverflowError, OSError):
        raise ValueError('PROVENANCE_AVAILABILITY_INVALID') from None
    tick_text = format(tick, 'f')
    if '.' in tick_text:
        tick_text = tick_text.rstrip('0').rstrip('.')
    result.update(exchange_tick_size=tick_text, lot_size=lot,
                  effective_from=start.isoformat(), effective_to=end.isoformat(),
                  source_name=record['source_name'], source_date=source_date.isoformat(),
                  provenance=dict(reference=provenance['reference'], sha256=provenance['sha256'],
                                  available_at_ms=provenance['available_at_ms']))
    return result


def validate_paper_contract(metadata, *, signal_context, observed_instrument,
                            authoritative_records=()):
    """Match explicit metadata to trusted records and a signal-bound identity.

    effective_from/to are inclusive session dates. Source publication must be
    on/before the signal session; review of an old source may happen later.
    No wall-clock 'today' is used. Expiry day itself is not yet expired here;
    any PaperPlan expiry-day exclusion is a separate later policy.
    """
    result = dict(schema_version=RESULT_SCHEMA, status='REJECTED', reasons=[],
                  signal_id=None, session_date=None, contract=None)
    reasons = result['reasons']
    if not isinstance(signal_context, Mapping):
        reasons.append('PAPER_SIGNAL_INVALID')
        return result
    paper = signal_context.get('paper_signal')
    if (signal_context.get('status') != 'PAPER_SIGNAL' or
        signal_context.get('schema_version') != 'NIFTYFlow-Signal-V1' or
        not isinstance(paper, Mapping) or paper.get('paper_only') is not True):
        reasons.append('PAPER_SIGNAL_INVALID')
        return result
    sid, ts = paper.get('signal_id'), paper.get('observed_at_ms')
    if (not isinstance(sid, str) or not sid or sid != signal_context.get('signal_id') or
        type(ts) is not int or ts <= 0 or ts != signal_context.get('timestamp_ms')):
        reasons.append('SIGNAL_ID_OR_TIME_INVALID')
        return result
    try:
        day = datetime.fromtimestamp(ts / 1000, IST).date()
        if _day(signal_context.get('session_date')) != day:
            raise ValueError
    except (ValueError, TypeError, OverflowError, OSError):
        reasons.append('SIGNAL_SESSION_INVALID')
        return result
    result.update(signal_id=sid, session_date=day.isoformat())
    try:
        candidate = _contract(metadata)
    except ValueError as exc:
        reasons.append(str(exc))
        return result

    if _day(candidate['expiry']) < day:
        reasons.append('CONTRACT_EXPIRED')
    if not _day(candidate['effective_from']) <= day <= _day(candidate['effective_to']):
        reasons.append('METADATA_NOT_EFFECTIVE_FOR_SESSION')
    if _day(candidate['source_date']) > day:
        reasons.append('SOURCE_NOT_AVAILABLE_FOR_SESSION')
    if candidate['provenance']['available_at_ms'] > ts:
        reasons.append('SOURCE_NOT_AVAILABLE_AT_SIGNAL')

    if (not isinstance(observed_instrument, Mapping) or
        observed_instrument.get('schema_version') != BINDING_SCHEMA or
        observed_instrument.get('signal_id') != sid or
        type(observed_instrument.get('observed_at_ms')) is not int or
        observed_instrument['observed_at_ms'] != ts or
        observed_instrument.get('session_date') != day.isoformat()):
        reasons.append('SIGNAL_INSTRUMENT_BINDING_INVALID')
    else:
        try:
            identity = _identity(observed_instrument)
            for field in identity:
                if candidate[field] != identity[field]:
                    reasons.append('SIGNAL_INSTRUMENT_MISMATCH:' + field)
        except ValueError as exc:
            reasons.append('SIGNAL_INSTRUMENT_' + str(exc))

    references = []
    if not isinstance(authoritative_records, Sequence) or isinstance(authoritative_records, (str, bytes)):
        reasons.append('AUTHORITATIVE_RECORDS_INVALID')
    else:
        for record in authoritative_records:
            try:
                reference = _contract(record)
            except ValueError:
                reasons.append('AUTHORITATIVE_RECORD_INVALID')
                continue
            if all(reference[k] == candidate[k] for k in ('source_name', 'source_date', 'provenance')):
                references.append(reference)
        if not references:
            reasons.append('UNVERIFIED_PROVENANCE')
        elif len(references) != 1:
            reasons.append('AMBIGUOUS_AUTHORITATIVE_REFERENCE')
        else:
            for field in candidate:
                if candidate[field] != references[0][field]:
                    reasons.append('AUTHORITATIVE_FIELD_MISMATCH:' + field)
    result['reasons'] = list(dict.fromkeys(reasons))
    if not result['reasons']:
        result.update(status='VERIFIED', contract=candidate)
    return result
