"""Daily public-master evidence, outside callbacks and primary market payloads.

VERIFIED authenticates the selected row against retained collector-observed HTTPS
response bytes. It is neither a vendor signature nor market-data qualification.
"""
import csv
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
import hashlib
import io
import json
import os
from pathlib import Path
import tempfile

SOURCE = 'https://images.dhan.co/api-data/api-scrip-master-detailed.csv'
TICK_AUTHORITY = 'https://dhan.co/support/platforms/dhanhq-api/how-should-i-interpret-the-tick-size-value-from-the-scrip-master/'
VERSION = 'DHAN_NIFTY_MASTER_V1'
MAX_MASTER_BYTES = 128 * 1024 * 1024
MAX_METADATA_BYTES = 64 * 1024
IST = timezone(timedelta(hours=5, minutes=30))


def _sha(raw):
    return hashlib.sha256(raw).hexdigest()


def _json(document):
    return json.dumps(document, sort_keys=True, ensure_ascii=True).encode('utf-8')


def _selected(raw, security_id, session):
    aliases = dict(security_id=('SECURITY_ID', 'SEM_SMST_SECURITY_ID', 'SEM_SECURITY_ID'),
        exchange=('EXCH_ID', 'SEM_EXM_EXCH_ID'), segment=('SEGMENT', 'SEM_SEGMENT'),
        instrument=('INSTRUMENT', 'SEM_INSTRUMENT_NAME'), underlying=('UNDERLYING_SYMBOL',),
        symbol=('SYMBOL_NAME', 'SM_SYMBOL_NAME'), expiry=('SM_EXPIRY_DATE', 'SEM_EXPIRY_DATE'),
        tick=('TICK_SIZE', 'SEM_TICK_SIZE'))
    if not isinstance(security_id, str) or not security_id.isascii() or not security_id.isdigit() or int(security_id) <= 0:
        raise ValueError('MASTER_IDENTITY')
    reader = csv.DictReader(io.StringIO(raw.decode('utf-8-sig'), newline=''))
    headers = [h.strip().upper() for h in (reader.fieldnames or [])]
    if len(headers) != len(set(headers)): raise ValueError('MASTER_COLUMNS')
    columns = {k: next((h for h in choices if h in headers), None) for k, choices in aliases.items()}
    if not all(columns.values()): raise ValueError('MASTER_FIELDS_MISSING')
    selected = None
    for ordinal, values in enumerate(reader, 1):
        row = {h: values[original] for h, original in zip(headers, reader.fieldnames)}
        if row[columns['security_id']] != security_id: continue
        if any(v is None for v in row.values()) or None in values: raise ValueError('MASTER_ROW_INCOMPLETE')
        fields = {k: row[c].strip() for k, c in columns.items()}
        if (fields['exchange'] != 'NSE' or fields['segment'] != 'D' or
                fields['instrument'] != 'FUTIDX' or fields['underlying'] != 'NIFTY' or not fields['symbol']):
            # A security ID may also occur on other exchanges/segments.
            if fields['exchange'] != 'NSE' or fields['segment'] != 'D': continue
            raise ValueError('MASTER_IDENTITY')
        expiry = datetime.fromisoformat(fields['expiry']).date()
        if expiry < date.fromisoformat(session): raise ValueError('MASTER_EXPIRED')
        tick = Decimal(fields['tick'])
        if not tick.is_finite() or tick <= 0: raise ValueError('MASTER_TICK')
        contract = dict(security_id=security_id, exchange_segment=2, exchange='NSE',
            instrument=fields['instrument'], underlying=fields['underlying'], symbol=fields['symbol'],
            expiry=fields['expiry'], raw_tick_size=fields['tick'], raw_tick_units='PAISA',
            normalized_tick_size_inr=str(tick / Decimal(100)), tick_authority=TICK_AUTHORITY)
        item = dict(row_ordinal=ordinal, raw_row=row, contract=contract)
        if selected is not None and (selected['raw_row'] != row): raise ValueError('MASTER_AMBIGUOUS')
        if selected is None: selected = item
    if selected is None: raise ValueError('MASTER_IDENTITY_MISSING')
    return selected


def _document(raw, security_id, session, retrieved_at, source):
    if source != SOURCE: raise ValueError('MASTER_SOURCE')
    when = datetime.fromisoformat(retrieved_at)
    if when.tzinfo is None or when.astimezone(IST).date().isoformat() != session:
        raise ValueError('MASTER_RETRIEVAL_SESSION')
    if not 0 < len(raw) <= MAX_MASTER_BYTES: raise ValueError('MASTER_SIZE')
    return dict(version=VERSION, session_date=session, retrieved_at=retrieved_at, source_url=source,
        master_sha256=_sha(raw), master_bytes=len(raw),
        selected=_selected(raw, security_id, session))


def _sync_directory(path):
    if os.name != 'nt':
        fd = os.open(path, os.O_RDONLY)
        try: os.fsync(fd)
        finally: os.close(fd)


def _immutable(path, raw):
    """Same durability order as Operations; atomic exclusive link, never replace.

    A crash before publication can leave only a temporary file, never ready
    metadata. Existing final files must match; they are never adopted blindly.
    """
    if path.is_symlink(): raise ValueError('MASTER_SYMLINK')
    path.parent.mkdir(parents=True, exist_ok=True)
    _sync_directory(path.parent.parent)
    _sync_directory(path.parent.parent.parent)
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(dir=path.parent, prefix='.pending-', delete=False) as output:
            temporary = Path(output.name)
            output.write(raw)
            output.flush()
            os.fsync(output.fileno())
        try: os.link(temporary, path)
        except FileExistsError:
            if path.is_symlink() or path.read_bytes() != raw: raise ValueError('MASTER_COLLISION')
        _sync_directory(path.parent)
    finally:
        if temporary is not None: temporary.unlink(missing_ok=True)


def _artifact(root, relative, session, suffix, limit):
    p = Path(relative)
    if (p.is_absolute() or len(p.parts) != 3 or p.parts[:2] != ('_instrument_provenance', session)
            or p.suffix != suffix or p.stem != p.stem.lower() or len(p.stem) != 64
            or any(c not in '0123456789abcdef' for c in p.stem)):
        raise ValueError('MASTER_ARTIFACT_PATH')
    target = root / p
    if target.resolve() != target or target.is_symlink(): raise ValueError('MASTER_SYMLINK')
    if not 0 < target.stat().st_size <= limit: raise ValueError('MASTER_ARTIFACT_SIZE')
    raw = target.read_bytes()
    if _sha(raw) != p.stem: raise ValueError('MASTER_ARTIFACT_HASH')
    return raw


def review_provenance(root, reference, session, security_id):
    """Independent retained-byte reconciliation; absent/legacy proof is UNKNOWN."""
    try:
        if not isinstance(reference, dict) or reference.get('status') != 'VERIFIED':
            raise ValueError('MASTER_PROVENANCE_MISSING')
        root = Path(root).resolve()
        metadata = _artifact(root, reference['metadata_path'], session, '.json', MAX_METADATA_BYTES)
        if _sha(metadata) != reference['metadata_sha256']: raise ValueError('MASTER_METADATA_HASH')
        document = json.loads(metadata)
        raw = _artifact(root, reference['master_path'], session, '.csv', MAX_MASTER_BYTES)
        expected = _document(raw, security_id, session, document['retrieved_at'], document['source_url'])
        if document != expected: raise ValueError('MASTER_METADATA_MISMATCH')
        return dict(status='VERIFIED', session_date=session, contract=document['selected']['contract'],
                    reference=reference)
    except Exception as exc:
        return dict(status='UNKNOWN', reason=str(exc) if isinstance(exc, ValueError) else type(exc).__name__)


def preserve_provenance(root, raw, retrieved_at, source, session, security_id):
    """Initialization only. Caller contains errors so primary collection continues."""
    document = _document(raw, security_id, session, retrieved_at, source)
    metadata = _json(document)
    if len(metadata) > MAX_METADATA_BYTES: raise ValueError('MASTER_METADATA_SIZE')
    root = Path(root).resolve()
    relative = Path('_instrument_provenance') / session
    master_path = relative / (_sha(raw) + '.csv')
    metadata_path = relative / (_sha(metadata) + '.json')
    # Refuse symlinked parents before writing anything.
    if (root / relative).resolve() != root / relative: raise ValueError('MASTER_SYMLINK')
    _immutable(root / master_path, raw)
    _immutable(root / metadata_path, metadata)
    reference = dict(status='VERIFIED', master_path=master_path.as_posix(),
        metadata_path=metadata_path.as_posix(), metadata_sha256=_sha(metadata))
    if review_provenance(root, reference, session, security_id)['status'] != 'VERIFIED':
        raise ValueError('MASTER_READBACK')
    return reference
