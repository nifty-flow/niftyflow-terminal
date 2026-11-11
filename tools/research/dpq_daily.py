"""Manually invoked offline DPQ accounting. No authority to activate a study.

Approval hashes are out-of-band trust anchors, not signatures. See the documented
review boundary: this consumes reviewed, input-bound original-policy masks; it
does not manufacture source qualification from receipt MAPPED.
"""
import argparse
from collections import Counter
from datetime import date, datetime, time, timedelta
from heapq import merge
import hashlib
from itertools import groupby
import json
from pathlib import Path
import re

from backend.engine import IST
from collectors.instrument_provenance import _sync_directory
from collectors.source_receipt import review_receipt
from .census_sealing import atomic_dump
from .dpq_controls import DPQSession, match_sessions
from .streaming_census import digest, OUTPUT_BYTES, RESERVE

VERSION = 'DPQ_DAILY_V1'
SECOND = 10**9
JSON_LIMIT = 4 * 1024 * 1024
OBSERVATIONS = 100_000
REQUIRED_CHECKS = {'identity', 'original_order', 'source_admission_loss',
                   'depth_integrity', 'freshness', 'gap_recovery',
                   'state_lineage', 'delivery_continuity', 'futures_volume'}
SOFTWARE = ('tools/research/dpq_daily.py', 'tools/research/dpq_controls.py',
    'tools/research/source_qualification_adapter.py', 'tools/research/streaming_census.py',
    'tools/research/census_sealing.py', 'tools/research/displayed_liquidity_rejection.py',
    'tools/research/absorption_reclaim.py', 'collectors/source_receipt.py',
    'collectors/instrument_provenance.py', 'backend/replay_engine.py',
    'backend/engine.py', 'backend/liquidity_zone_engine.py',
    'backend/execution_context_engine.py')


class AdmissionError(ValueError):
    """Fixed code only; never a source price or arbitrary exception payload."""


def require(condition, reason):
    if not condition:
        raise AdmissionError(reason)


def sha(data):
    return hashlib.sha256(data).hexdigest()


def instant(value):
    t = datetime.fromisoformat(value)
    require(t.tzinfo is not None, 'NAIVE_TIME')
    return t


def scope(day):
    start = int(datetime.combine(date.fromisoformat(day), time(9, 15), IST).timestamp()) * SECOND
    return [start, start + 4500 * SECOND]


def inside(root, relative):
    root = Path(root).resolve()
    p = Path(relative)
    require(not p.is_absolute() and '..' not in p.parts, 'PATH_ESCAPE')
    p = root / p
    require(p.resolve().is_relative_to(root) and not any(x.is_symlink() for x in (p, *p.parents)), 'SYMLINK')
    return p


def pinned(root, entry):
    p = inside(root, entry['path'])
    require(p.is_file() and digest(p) == entry['sha256'], 'INPUT_HASH')
    return p


def read_json(path, expected=None):
    p = Path(path)
    require(p.is_file() and not p.is_symlink() and p.stat().st_size <= JSON_LIMIT, 'JSON_INPUT')
    raw = p.read_bytes()
    require(expected is None or sha(raw) == expected, 'MANIFEST_HASH')
    def pairs(items):
        d = {}
        for k, v in items:
            require(k not in d, 'DUPLICATE_JSON_KEY')
            d[k] = v
        return d
    return json.loads(raw, object_pairs_hook=pairs,
                      parse_constant=lambda _: require(False, 'NONFINITE_JSON'))


def approval_hash(value):
    require(isinstance(value, str) and re.fullmatch('[0-9a-f]{64}', value) is not None,
            'APPROVAL_HASH_REQUIRED')


def publish(root, value):
    """Content-addressed metadata only; callers construct closed schemas."""
    raw = (json.dumps(value, indent=2, allow_nan=False) + '\n').encode()
    require(len(raw) <= JSON_LIMIT, 'METADATA_BUDGET')
    name = sha(raw) + '.json'
    atomic_dump(Path(root) / name, value)
    _sync_directory(root)
    return name


def primary_rows(path):
    """Bounded physical-order Parquet batches; no timestamp sort or payload export."""
    import pyarrow.parquet as pq
    with pq.ParquetFile(path) as pf:
        columns = [c for c in ('received_at', 'security_id', 'exchange_segment',
            'snapshot_id', 'side', 'level', 'price', 'quantity', 'orders', 'ltp')
            if c in pf.schema_arrow.names]
        for batch in pf.iter_batches(batch_size=200, columns=columns):
            yield from batch.to_pandas().to_dict(orient='records')


def protocol(path, expected, code_root):
    approval_hash(expected)
    require(Path(code_root).resolve() == Path(__file__).resolve().parents[2], 'EXECUTING_CODE_ROOT')
    m = read_json(path, expected)
    require(m.get('version') == VERSION and m.get('status') == 'APPROVED_ACTIVE', 'INACTIVE_PROTOCOL')
    require(m.get('enrollment_authorized') is True and m.get('v1_superseded') is True,
            'ENROLLMENT_NOT_AUTHORIZED')
    require(m.get('calendar_rule') == 'PRIOR_DAY_1800_NO_REPLACEMENT', 'CALENDAR_RULE')
    slots = m['slots']
    require(all(set(s) == {'slot', 'day', 'role'} for s in slots), 'SLOT_SCHEMA')
    require(len(slots) == 60 and [s['slot'] for s in slots] == list(range(1, 61)), 'FIXED_ROSTER')
    require([s['day'] for s in slots] == sorted({s['day'] for s in slots}), 'ROSTER_DATES')
    require(all(date.fromisoformat(s['day']).isoformat() == s['day'] for s in slots), 'ROSTER_DATE_FORMAT')
    require(all(s['role'] == ('CASE' if s['slot'] % 2 else 'CONTROL') for s in slots), 'ROSTER_ROLES')
    require(instant(m['approved_at']) < datetime.fromtimestamp(scope(slots[0]['day'])[0]/SECOND, IST), 'LATE_ACTIVATION')
    require(m['sample_floors'] == dict(selected=20, selected_each_direction=5,
        matched=15, complete=12, complete_each_direction=5, censor_percent=20), 'SAMPLE_FLOORS')
    require(m['budgets'] == dict(resident=10000, observations=100000, output_bytes=268435456), 'BUDGET_CHANGE')
    require(set(m['software']) == set(SOFTWARE), 'SOFTWARE_SET')
    for p, h in m['software'].items():
        pinned(code_root, dict(path=p, sha256=h))
    require(m.get('reviewers') and m.get('attestors'), 'MISSING_REVIEW_ROLES')
    require(Path(m['registry']).is_absolute(), 'REGISTRY_REQUIRED')
    # The approval package includes immutable protocol/hypothesis/mask definitions
    # and owner/enrollment decisions. Their authority is reviewed outside this CLI.
    require(set(m['documents']) == {'protocol', 'hypothesis', 'mask_policy', 'owner', 'enrollment'}, 'APPROVAL_DOCUMENTS')
    for e in m['documents'].values():
        pinned(Path(path).parent, e)
    return m


def slot_decision(m, day, role, slot, decision_path, decision_hash, now):
    approval_hash(decision_hash)
    require(1 <= slot <= 60, 'SLOT')
    s = m['slots'][slot-1]
    require((s['day'], s['role']) == (day, role), 'DATE_ROLE')
    d = read_json(decision_path, decision_hash)
    require(d['slot'] == s and d['protocol_sha256'] == m['_hash'], 'SLOT_BINDING')
    cutoff = datetime.combine(date.fromisoformat(day)-timedelta(days=1), time(18), IST)
    require(instant(d['decided_at']) <= cutoff and instant(d['decided_at']) <= now, 'CUTOFF')
    require(set(d['attestations']) == set(m['attestors']), 'MISSING_ATTESTATION')
    for entry in d['attestations'].values():
        pinned(Path(decision_path).parent, entry)
    require(d['calendar'] in ('OPEN', 'CLOSED', 'UNKNOWN', 'INCOMPATIBLE'), 'CALENDAR')
    require(d['ownership'] in ('CLEAR', 'CONFLICT', 'UNKNOWN') and d['access'] in ('UNOPENED', 'ACCESSED', 'UNKNOWN'), 'ATTESTATION_STATUS')
    if d['calendar'] == 'OPEN':
        require(d.get('calendar_evidence'), 'CALENDAR_EVIDENCE')
        pinned(Path(decision_path).parent, d['calendar_evidence'])
    return d


def source_bundle(path, expected, approval_path, approval_hash, m, slot, archive):
    """Authenticate previously reviewed quality outputs, then recheck raw mapping.

    The independent quality review is mandatory. It pins original-policy validator
    outputs and complete assessment coverage (including excluded/unknown intervals).
    No caller-supplied generic PASS, receipt status, or file footer substitutes for it.
    """
    require(all(isinstance(h, str) and re.fullmatch('[0-9a-f]{64}', h) for h in (expected, approval_hash)),
            'APPROVAL_HASH_REQUIRED')
    b = read_json(path, expected)
    a = read_json(approval_path, approval_hash)
    require(a['protocol_sha256'] == m['_hash'] and a['bundle_sha256'] == expected and
            a['slot'] == slot and a['reviewer'] in m['reviewers'] and
            a['decision'] == 'ORIGINAL_POLICY_EVIDENCE_REVIEWED', 'SOURCE_REVIEW_REQUIRED')
    pinned(Path(approval_path).parent, a['review_record'])
    require(b['day'] == slot['day'] and b['scope_ns'] == scope(slot['day']), 'SOURCE_SCOPE')
    require(b['mask_policy_sha256'] == m['documents']['mask_policy']['sha256'], 'MASK_POLICY')
    require(set(b['checks']) == REQUIRED_CHECKS, 'MISSING_SOURCE_PROOF')
    for check in b['checks'].values():
        require(check['status'] == 'ACCOUNTED' and check['scope_ns'] == b['scope_ns'], 'INCOMPLETE_SOURCE_COVERAGE')
        pinned(Path(path).parent, check['evidence'])
    require(set(b['stream_coverage']) == {'depth', 'futures', 'spot'}, 'STREAM_COVERAGE')
    require(all(x == b['scope_ns'] for x in b['stream_coverage'].values()), 'INCOMPLETE_SOURCE_COVERAGE')
    require(b['ordering'] == 'RECEIPT_ORDINAL_MONOTONIC_NO_CROSS_STREAM_TIES', 'ORDER_PROOF')
    masks = read_json(pinned(Path(path).parent, b['masks']))
    require(isinstance(masks, list) and len(masks) <= OBSERVATIONS, 'MASK_BUDGET')
    intervals = []
    for x in masks:
        require(set(x) == {'start_ns', 'end_ns', 'reason', 'evidence'}, 'MASK_SCHEMA')
        require(type(x['start_ns']) is int and type(x['end_ns']) is int and
                x['start_ns'] < x['end_ns'] and x['reason'], 'MASK_INTERVAL')
        pinned(Path(path).parent, x['evidence'])
        intervals.append((x['start_ns'], x['end_ns']))
    receipt_path = pinned(archive, b['receipt'])
    review = review_receipt(receipt_path, archive)
    require(review['status'] == 'MAPPED', 'RECEIPT_UNKNOWN')
    doc = read_json(receipt_path)
    header = doc['records'][0]
    require(doc['session_date'] == slot['day'] and [header['start_ns'], header['end_ns']] == b['scope_ns'], 'RECEIPT_SCOPE')
    require(review['references'] == b['collector_references'] and
            review['implementation_sha256'] == b['receipt_implementation_sha256'], 'COLLECTOR_IDENTITY')
    provenance = review['futures_instrument_provenance']
    require(provenance['status'] == 'VERIFIED', 'PROVENANCE_UNKNOWN')
    c = provenance['contract']
    require(header['expected']['depth'] == header['expected']['futures'] == [c['security_id'], c['exchange_segment']], 'CONTRACT_MISMATCH')
    require(c['raw_tick_units'] == 'PAISA', 'TICK_UNITS')
    # Full exact committed set, including spot. No selected-part substitution.
    require({p['path']: p['sha256'] for p in review['parts']} == b['parts'], 'PART_SET')
    require(sum(review['counts'][s]['accepted'] for s in ('depth', 'futures')) <= OBSERVATIONS, 'OBSERVATION_LIMIT')
    for relative, h in b['parts'].items():
        pinned(archive, dict(path=relative, sha256=h))
    return b, review, intervals, c


def observations(archive, review, window, receipt_hash):
    """Receipt-ordinal traversal, bounded per side; never timestamp-sort a stream.

    Strict per-stream timestamp validation precedes a causal two-stream merge.
    Cross-stream equal timestamps lack an authoritative shared ordinal: stop,
    rather than choose a favorable depth/price publication ordering.
    """
    def stream(name):
        parts = [p for p in review['parts'] if p['spans'] and p['spans'][0]['stream'] == name]
        parts.sort(key=lambda p:min((s['first'], s['input_offset']) for s in p['spans']))
        previous_ns = -1
        previous_ordinal = 0
        def rows():
            for p in parts:
                path = inside(archive, p['path'])
                spans = iter(sorted(p['spans'], key=lambda s:s['start']))
                s = next(spans)
                for i, row in enumerate(primary_rows(path)):
                    while i >= s['stop']:
                        s = next(spans, None)
                        if s is None:
                            break
                    if s is None:
                        break
                    if not s['start'] <= i < s['stop']:
                        continue
                    n = s['first'] + (s['input_offset'] + i - s['start']) // s['rows_per_input']
                    yield n, row, p, s, i
        for ordinal, group in groupby(rows(), key=lambda x: x[0]):
            items = []
            for item in group:
                items.append(item)
                require(len(items) <= (200 if name == 'depth' else 1), 'NATIVE_ROW_COUNT')
            _, row, p, s, _ = items[0]
            ns = int(row['received_at'].value)
            require(ordinal > previous_ordinal and ns >= previous_ns, 'ORIGINAL_ORDER')
            previous_ordinal, previous_ns = ordinal, ns
            require(window[0] <= ns < window[1], 'ROW_SCOPE')
            require(all(int(r['received_at'].value) == ns and t['generation'] == s['generation']
                        for _, r, _, t, _ in items), 'SIDE_LINEAGE')
            locations = []
            for n, _, q, t, i in items:
                if locations and locations[-1]['path'] == q['path'] and locations[-1]['stop'] == i:
                    locations[-1]['stop'] = i + 1
                else:
                    locations.append(dict(path=q['path'], start=i, stop=i+1,
                        sha256=q['sha256'], receipt=receipt_hash, ordinal=n, boundary=t['boundary']))
            if name == 'depth':
                require(len(items) == 200 and len({(r['snapshot_id'], r['side'], str(r['security_id'])) for _,r,_,_,_ in items}) == 1, 'NATIVE_SIDE')
                kind = row['side'].lower()
                payload = [{k:r[k] for k in ('level', 'price', 'quantity', 'orders')} for _,r,_,_,_ in items]
                identity = [str(row['security_id']), s['segment']]
            else:
                kind, payload = 'price', {'price':row['ltp']}
                identity = [str(row['security_id']), int(row['exchange_segment'])]
            yield dict(ns=ns, kind=kind, payload=payload, identity=identity,
                generation='receipt:'+str(s['generation']), mapped=all(t['identity_valid'] for _,_,_,t,_ in items),
                ordinal=ordinal, locations=locations,
                reference=sha(json.dumps(locations, sort_keys=True).encode()))
    previous = None
    for e in merge(stream('depth'), stream('futures'), key=lambda x:x['ns']):
        family = 'price' if e['kind'] == 'price' else 'depth'
        require(previous is None or previous != (e['ns'], 'depth' if family == 'price' else 'price'), 'AMBIGUOUS_CROSS_STREAM_ORDER')
        previous = (e['ns'], family)
        yield e


def execute(manifest, manifest_hash, *, code_root, registry, day, role, slot,
            decision, decision_hash, archive=None, bundle=None, bundle_hash=None,
            source_approval=None, source_approval_hash=None, now=None):
    now = now or datetime.now(IST)
    m = protocol(manifest, manifest_hash, code_root)
    m['_hash'] = manifest_hash
    require(Path(registry).resolve() == Path(m['registry']).resolve(), 'REGISTRY_CHANGED')
    require(not any(p.is_symlink() for p in (Path(registry), *Path(registry).parents)), 'REGISTRY_SYMLINK')
    if archive is not None:
        aroot, rroot = Path(archive).resolve(), Path(registry).resolve()
        require(not rroot.is_relative_to(aroot) and not aroot.is_relative_to(rroot), 'OUTPUT_OVERLAPS_SOURCE')
    d = slot_decision(m, day, role, slot, decision, decision_hash, now)
    require(now >= datetime.fromtimestamp(scope(day)[1]/SECOND, IST), 'SESSION_NOT_COMPLETE')
    require(now <= instant(d['execute_before']), 'EXECUTION_CUTOFF')
    root = Path(registry) / manifest_hash
    root.mkdir(parents=True, exist_ok=True)
    _sync_directory(root.parent)
    require(not (root/'HALT.json').exists(), 'COHORT_HALTED')
    # A crash can prevent HALT publication. Any unfinished earlier invocation
    # still blocks enrollment, even if RESULT preceded a failed final sync.
    require(not any(p.is_dir() and p.name.isdigit() and
                    ((p/'INCOMPLETE.json').exists() or not (p/'RESULT.json').exists())
                    for p in root.iterdir()), 'UNFINISHED_EXECUTION')
    run = root / f'{slot:02d}'
    # Exclusive directory is the durable no-retry marker, even after a crash or
    # failure to publish START. Never delete it, resume it, or choose a new root.
    run.mkdir(exist_ok=False)
    _sync_directory(root)
    session = None
    stage = 'START'
    try:
        atomic_dump(run/'START.json', dict(version=VERSION, protocol_sha256=manifest_hash,
            slot=slot, day=day, role=role, decision_sha256=decision_hash, started_at=now.isoformat(),
            source_bundle_sha256=bundle_hash if isinstance(bundle_hash, str) and re.fullmatch('[0-9a-f]{64}', bundle_hash) else None,
            source_approval_sha256=source_approval_hash if isinstance(source_approval_hash, str) and re.fullmatch('[0-9a-f]{64}', source_approval_hash) else None))
        _sync_directory(run)
        available = d['calendar'] == 'OPEN' and d['ownership'] == 'CLEAR' and d['access'] == 'UNOPENED'
        if not available:
            result = dict(status='UNAVAILABLE', calendar=d['calendar'], ownership=d['ownership'], access=d['access'])
        else:
            stage = 'SOURCE_PREFLIGHT'
            require(all(x is not None for x in (archive, bundle, bundle_hash,
                source_approval, source_approval_hash)), 'MISSING_SOURCE_PROOF')
            b, review, masks, contract = source_bundle(bundle, bundle_hash, source_approval,
                source_approval_hash, m, m['slots'][slot-1], archive)
            stage = 'ANALYTICAL_PASS'
            session = DPQSession(day, role, [contract['security_id'], contract['exchange_segment']],
                directory=run/'session', tick_size=float(contract['normalized_tick_size_inr']),
                mask_intervals=masks, mask_reference=b['masks']['sha256'],
                contract_reference=review['futures_instrument_provenance']['reference']['metadata_sha256'])
            counts = Counter()
            for e in observations(archive, review, b['scope_ns'], b['receipt']['sha256']):
                require(sum(counts.values()) < OBSERVATIONS, 'OBSERVATION_LIMIT')
                session.observe(e)
                counts[e['kind']] += 1
            require(counts['bid'] + counts['ask'] == review['counts']['depth']['accepted'] and
                    counts['price'] == review['counts']['futures']['accepted'], 'INPUT_CENSUS')
            # Rehash the proof and all inputs before sealing; changed evidence can
            # never convert a committed prefix into a successful daily result.
            source_bundle(bundle, bundle_hash, source_approval, source_approval_hash,
                          m, m['slots'][slot-1], archive)
            protocol(manifest, manifest_hash, code_root)
            session.finish()
            DPQSession.read(run/'session')
            result = dict(status='COMPLETE', observations=sum(counts.values()),
                input_counts=dict(counts), source_bundle_sha256=bundle_hash,
                source_approval_sha256=source_approval_hash,
                session_manifest_sha256=digest(run/'session'/'manifest.json'))
        result.update(version=VERSION, slot=slot, day=day, role=role,
                      protocol_sha256=manifest_hash, source_qualified=False,
                      response_magnitudes='SEALED_NOT_SERIALIZED')
        name = publish(run, result)
        require(sum(p.stat().st_size for p in run.rglob('*') if p.is_file()) + RESERVE <= OUTPUT_BYTES,
                'OUTPUT_BYTES')
        atomic_dump(run/'RESULT.json', dict(path=name, sha256=digest(run/name)))
        _sync_directory(run)
        return result
    except BaseException as exc:
        if session is not None and not session.finished:
            session._abort('DAILY_INCOMPLETE')
        # Whitelisted reasons only: exception strings may contain market values.
        reason = 'INTERRUPTED' if isinstance(exc, (KeyboardInterrupt, SystemExit)) else (
            str(exc) if isinstance(exc, ValueError) and re.fullmatch('[A-Z_]{1,80}', str(exc)) else type(exc).__name__)
        # Known missing/invalid source proof consumes this slot without a pass;
        # it does not authorize a retry or erase the other fixed dates.
        if stage == 'SOURCE_PREFLIGHT' and isinstance(exc, AdmissionError):
            blocked = dict(version=VERSION, status='SOURCE_BLOCKED', slot=slot, day=day,
                role=role, protocol_sha256=manifest_hash, reason=reason,
                source_qualified=False, response_magnitudes='SEALED_NOT_SERIALIZED')
            try:
                name = publish(run, blocked)
                atomic_dump(run/'RESULT.json', dict(path=name, sha256=digest(run/name)))
                _sync_directory(run)
                return blocked
            except OSError:
                pass
        for target, value in ((run/'INCOMPLETE.json', dict(status='INCOMPLETE', reason=reason)),
                              (root/'HALT.json', dict(status='HALT', slot=slot, reason=reason))):
            try:
                atomic_dump(target, value)
                _sync_directory(target.parent)
            except OSError:
                pass  # Missing RESULT is itself INCOMPLETE; never retry.
        raise


def floors(result):
    selected = [s['selection'] for s in result['sessions'] if s['selection'] and
                s['selection']['final_past_status'] == 'QUALIFIED']
    directions = Counter(s['direction'] for s in selected)
    complete = [p for p in result['pairs'] if p['horizons']['120']['complete']]
    cd = Counter(p['direction'] for p in complete)
    h = result['horizons']['120']
    passed = (len(selected) >= 20 and min(directions['LONG'], directions['SHORT']) >= 5 and
              len(result['pairs']) >= 15 and len(complete) >= 12 and
              min(cd['LONG'], cd['SHORT']) >= 5 and h['denominator'] > 0 and
              h['censored'] * 100 <= 20 * h['denominator'])
    return dict(selected=len(selected), selected_directions=dict(directions),
        matched=len(result['pairs']), complete_120=len(complete), complete_directions=dict(cd),
        censoring=h, verdict='GO_FOR_SEPARATE_STUDY_APPROVAL' if passed else 'INSUFFICIENT_EVIDENCE')


def account(manifest, manifest_hash, *, code_root, registry, now=None):
    m = protocol(manifest, manifest_hash, code_root)
    require(Path(registry).resolve() == Path(m['registry']).resolve(), 'REGISTRY_CHANGED')
    root = Path(registry) / manifest_hash
    require((now or datetime.now(IST)) >= datetime.fromtimestamp(scope(m['slots'][-1]['day'])[1]/SECOND, IST), 'COHORT_NOT_ENDED')
    require(not (root/'HALT.json').exists(), 'COHORT_HALTED')
    rows, sessions = [], []
    for s in m['slots']:
        run = root / f"{s['slot']:02d}"
        require(not (run/'INCOMPLETE.json').exists(), 'INCOMPLETE_SLOT')
        pointer = read_json(run/'RESULT.json')
        require(pointer['path'] == pointer['sha256']+'.json', 'CONTENT_ADDRESS')
        row = read_json(pinned(run, pointer), pointer['sha256'])
        require(all(row[k] == v for k, v in s.items()) and row['protocol_sha256'] == manifest_hash, 'ACCOUNT_BINDING')
        require(row['status'] in ('COMPLETE', 'UNAVAILABLE', 'SOURCE_BLOCKED'), 'INCOMPLETE_SLOT')
        if row['status'] == 'COMPLETE':
            require(digest(run/'session'/'manifest.json') == row['session_manifest_sha256'], 'SESSION_CHANGED')
            sessions.append(DPQSession.read(run/'session'))
        rows.append(row)
    out = root/'cohort'
    out.mkdir(exist_ok=False)
    try:
        result = match_sessions(sessions)
        require(len(json.dumps(result).encode()) <= 1024*1024, 'MATCH_OUTPUT_BYTES')
        name = publish(out, result)
        summary = dict(version=VERSION, protocol_sha256=manifest_hash, slots=rows,
            matches=dict(path=name, sha256=digest(out/name)), floors=floors(result),
            response_magnitudes='SEALED_NOT_SERIALIZED', source_qualified=False)
        target = publish(out, summary)
        atomic_dump(out/'RESULT.json', dict(path=target, sha256=digest(out/target)))
        return summary
    except BaseException:
        atomic_dump(out/'INCOMPLETE.json', dict(status='INCOMPLETE'))
        raise


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('action', choices=('run', 'account'))
    for name in ('manifest', 'manifest-hash', 'registry'):
        p.add_argument('--'+name, required=True)
    p.add_argument('--code-root', default=str(Path(__file__).resolve().parents[2]))
    for name in ('day', 'role', 'decision', 'decision-hash', 'archive', 'bundle',
                 'bundle-hash', 'source-approval', 'source-approval-hash'):
        p.add_argument('--'+name)
    p.add_argument('--slot', type=int)
    a = vars(p.parse_args())
    action = a.pop('action')
    if action == 'account':
        a = {k:v for k,v in a.items() if k in ('manifest', 'manifest_hash', 'registry', 'code_root')}
    try:
        (execute if action == 'run' else account)(**a)
    except BaseException:
        # Do not expose a source-bearing exception/traceback on the CLI either.
        raise SystemExit('DPQ_DAILY_STOPPED; inspect sealed accounting or admission inputs') from None


if __name__ == '__main__':
    main()
