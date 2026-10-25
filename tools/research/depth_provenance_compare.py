"""Read-only stage comparison for bounded Issue #34 diagnostic bundles.

Application WebSocket bytes are not exchange wire. No data/policy repair and no
source qualification is granted, even when all captured transformations agree.
"""
from __future__ import annotations

import argparse
import ast
import base64
from collections import defaultdict
from datetime import datetime, timezone
import hashlib
from itertools import count
import json
from pathlib import Path
import struct

from collectors.depth_provenance import normalizer_tree, normalizer_digest, restore, _json_value


def equal(a, b):
    if isinstance(a, (list, tuple)) and isinstance(b, (list, tuple)):
        return len(a) == len(b) and all(equal(x, y) for x, y in zip(a, b))
    if type(a) is float or type(b) is float:
        try:
            return struct.pack('<d', float(a)) == struct.pack('<d', float(b))
        except (TypeError, ValueError):
            return False
    return type(a) is type(b) and a == b


def _utc(value):
    if not isinstance(value, datetime):
        value = datetime.fromisoformat(value)
    if value.tzinfo is None:
        raise ValueError('Naive captured/persisted timestamp')
    return value.astimezone(timezone.utc)


def packet_key(header):
    market, snapshot, received, sid, side = header
    return market, int(snapshot), _utc(received), int(sid) if sid is not None else None, side


def read_bundle(path):
    if path.stat().st_size > 128*1024*1024:
        raise ValueError('Capture exceeds approved byte bound')
    rows = []
    with path.open('rb') as stream:
        while True:
            line = stream.readline(128*1024+1)
            if not line:
                break
            if len(line) > 128*1024 or len(rows) >= 20000:
                raise ValueError('Capture record bound exceeded')
            try:
                rows.append(restore(json.loads(line)))
            except (ValueError, json.JSONDecodeError):
                # A partial final write cannot be mistaken for complete evidence.
                return rows, False
    complete = bool(rows and rows[-1].get('kind') == 'footer' and rows[-1].get('complete') is True)
    return rows, complete


def compare(capture_file, parquet_files=(), *, flushed=False, collector_source=None):
    capture_file = Path(capture_file)
    records, complete = read_bundle(capture_file)
    if not records or records[0].get('kind') != 'header' or records[0].get('schema') != 1:
        raise ValueError('Diagnostic header missing/unsupported')
    header = records[0]
    source = Path(collector_source or 'collectors/dhan_depth_collector.py').read_text(encoding='utf-8')
    if normalizer_digest(source) != header.get('normalizer_sha256'):
        raise ValueError('Exact captured normalizer contract required')
    normalizer = {'json': json}
    exec(compile(normalizer_tree(source), '<captured normalizer functions>', 'exec'), normalizer)
    frames, sides = {}, []
    for record in records[1:]:
        if record.get('kind') == 'message':
            if record['message_id'] in frames:
                raise ValueError('Duplicate message ID')
            raw = base64.b64decode(record['payload_b64'], validate=True)
            if len(raw) > 64*1024 or hashlib.sha256(raw).hexdigest() != record['payload_sha256']:
                raise ValueError('Message payload integrity failure')
            packets, offset = {}, 0
            while offset < len(raw):
                if len(raw)-offset < 12:
                    raise ValueError('Invalid captured header')
                size, code, segment, sid, n = struct.unpack_from('<hBBiI', raw, offset)
                if (code not in (41, 51) or segment != 2 or sid != header['instrument']
                        or not 1 <= n <= 200 or size != 12+16*n or offset+size > len(raw)):
                    raise ValueError('Invalid captured packet boundary/identity')
                vector = [list(struct.unpack_from('<dII', raw, offset+12+16*i)) for i in range(n)]
                packets[offset] = dict(side='Bid' if code == 41 else 'Ask', sid=sid, segment=segment,
                                       vector=vector, consumed=size)
                offset += size
            frames[record['message_id']] = dict(record=record, packets=packets)
        elif record.get('kind') == 'side':
            sides.append(record)

    expected_keys = {packet_key(s['normalized_header']) for s in sides if s.get('normalized_header')}
    persisted = defaultdict(list)
    inventory = {}
    import pyarrow.parquet as pq
    for file in map(Path, parquet_files):
        if file.resolve() == capture_file.resolve():
            raise ValueError('Parquet input must be separate from capture')
        before = (file.stat().st_size, file.stat().st_mtime_ns)
        pf = pq.ParquetFile(file)
        columns = ['market', 'snapshot_id', 'received_at', 'security_id', 'side', 'level', 'price', 'quantity', 'orders']
        for batch in pf.iter_batches(columns=columns):
            for row in batch.to_pylist():
                key = packet_key([row[k] for k in columns[:5]])
                if key in expected_keys:
                    persisted[key].append([row[k] for k in columns[5:]])
        pf.close()
        if before != (file.stat().st_size, file.stat().st_mtime_ns):
            raise ValueError('Parquet changed during read; wait for a closed part')
        inventory[str(file)] = list(before)

    seen, seen_packets, details, bbo, recoveries = set(), set(), [], {}, []
    recovery_start = latest_bad = None
    for side in sides:
        if side['side_id'] in seen:
            raise ValueError('Duplicate side ID')
        seen.add(side['side_id'])
        token = side['message_id'], side['offset']
        if token in seen_packets or token[0] not in frames or token[1] not in frames[token[0]]['packets']:
            raise ValueError('Missing or duplicate message/offset association')
        seen_packets.add(token)
        frame = frames[token[0]]
        native = frame['packets'][token[1]]
        sdk_match = (side['sdk_side'] == native['side'] and side['sdk_security_id'] == native['sid']
                     and side['sdk_segment'] == native['segment'] and equal(side['sdk_vector'], native['vector'])
                     and side['consumed_bytes'] == native['consumed'])
        if not (frame['record']['received_monotonic_ns'] <= side['decode_start_ns'] <= side['decode_end_ns']):
            raise ValueError('Noncausal decode timestamps')
        captured_header = side.get('normalized_header')
        observed_vector = side.get('normalized_vector')
        norm_match = None
        if captured_header:
            normalizer.update(MARKETS={'NIFTY': {'futures_security_id': side['configured_id']}},
                              SNAPSHOT_COUNTER=count(captured_header[1]))
            sdk = dict(type=side['sdk_side'], security_id=side['sdk_security_id'], exchange_segment=side['sdk_segment'],
                       depth=[dict(zip(('price', 'quantity', 'orders'), row)) if row is not None else None
                              for row in side['sdk_vector']])
            expected = normalizer['normalize_depth_response'](sdk, datetime.fromisoformat(side['received_at']), 'NIFTY')
            expected_header = [expected[0][k] for k in ('market', 'snapshot_id', 'received_at', 'security_id', 'side')] if expected else None
            expected_vector = [[r[k] for k in ('level', 'price', 'quantity', 'orders')] for r in expected]
            norm_match = (expected_header is not None and packet_key(expected_header) == packet_key(captured_header)
                          and equal(expected_vector, observed_vector))
        elif observed_vector == []:
            norm_match = not any(row is not None and row[0] is not None for row in side['sdk_vector'])
        stored = persisted.get(packet_key(captured_header), []) if captured_header else []
        if side['queue_outcome'] != 'ACCEPTED':
            disk = 'NOT_ENQUEUED'
        elif not stored:
            disk = 'MISSING_AFTER_REPORTED_FLUSH' if flushed else 'PENDING_OR_UNRESOLVED'
        else:
            disk = 'MATCH' if equal(stored, observed_vector) else 'QUEUE_OR_PERSISTENCE_DIFFERENCE'
        intrinsic = []
        vector = native['vector']
        prices = [p for p, q, o in vector if p > 0]
        if len(prices) != len(set(prices)):
            intrinsic.append('DUPLICATE_POSITIVE_PRICE')
        if any(not all(math_isfinite(v) for v in (p, q, o)) or not ((p > 0 and q > 0) or (p == q == o == 0))
               for p, q, o in vector):
            intrinsic.append('INVALID_LEVEL_VALUES')
        positive = [p for p, q, o in vector if p > 0 and q > 0]
        if any((a <= z if native['side'] == 'Bid' else a >= z) for a, z in zip(positive, positive[1:])):
            intrinsic.append('PRICE_ORDER_VIOLATION')
        pair = None
        if captured_header:
            delta = _utc(captured_header[2])-datetime(1970, 1, 1, tzinfo=timezone.utc)
            now = (delta.days*86400+delta.seconds)*1_000_000+delta.microseconds
            bbo[native['side']] = dict(best=(max(positive) if native['side'] == 'Bid' else min(positive)) if positive else None,
                                       at=now, index=side['side_id'], valid=not intrinsic, message_id=side['message_id'])
            if 'Bid' in bbo and 'Ask' in bbo:
                bid, ask = bbo['Bid'], bbo['Ask']
                skew = abs(bid['at']-ask['at'])/1000
                state = ('UNPAIRED' if skew > 1500 or bid['best'] is None or ask['best'] is None else
                         'CROSSED' if bid['best'] > ask['best'] else 'LOCKED' if bid['best'] == ask['best'] else 'UNCROSSED')
                pair = dict(state=state, side_skew_ms=skew, bid=bid['best'], ask=ask['best'],
                            same_application_message=bid['message_id'] == ask['message_id'],
                            atomic_exchange_snapshot='UNKNOWN')
                bad = state != 'UNCROSSED' or not bid['valid'] or not ask['valid']
                if bad:
                    recovery_start = now if recovery_start is None else recovery_start
                    latest_bad = side['side_id']
                elif recovery_start is not None and min(bid['index'], ask['index']) > latest_bad:
                    recoveries.append(dict(start_unix_us=recovery_start, end_unix_us=now,
                                           duration_ms=(now-recovery_start)/1000))
                    recovery_start = latest_bad = None
        details.append(dict(side_id=side['side_id'], message_id=side['message_id'], offset=side['offset'],
                            websocket_to_sdk='MATCH' if sdk_match else 'SDK_OR_WRAPPER_DIFFERENCE',
                            sdk_to_normalizer='MATCH' if norm_match else 'COLLECTOR_DIFFERENCE_OR_MISSING',
                            queue_outcome=side['queue_outcome'], persistence=disk,
                            first_transform_difference=('SDK_OR_WRAPPER' if not sdk_match else
                                'COLLECTOR_NORMALIZATION' if not norm_match else
                                'QUEUE_OR_PERSISTENCE' if disk == 'QUEUE_OR_PERSISTENCE_DIFFERENCE' else None),
                            first_intrinsic_visibility='APPLICATION_WEBSOCKET' if intrinsic else 'NONE_OBSERVED',
                            intrinsic=intrinsic, pair=pair,
                            receive_to_decode_ns=side['decode_end_ns']-frame['record']['received_monotonic_ns']))
    associated = sum(len(frame['packets']) for frame in frames.values()) == len(seen_packets)
    footer = records[-1] if records[-1].get('kind') == 'footer' else {}
    reconciled = associated and footer.get('sides') == len(sides) and footer.get('admitted') == len(frames)+len(sides)
    return dict(schema=1, visibility=header['visibility'], capture_complete=complete and reconciled,
                capture_stop_reason=footer.get('reason'), all_message_offsets_reconciled=associated,
                source_qualification='NOT_GRANTED', exchange_wire_visibility=False,
                sides=details, recoveries=recoveries, recovery_open=recovery_start is not None,
                parquet_inventory=inventory)


def math_isfinite(value):
    import math
    return math.isfinite(value)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--capture', type=Path, required=True)
    parser.add_argument('--parquet-file', type=Path, action='append', default=[])
    parser.add_argument('--normal-flush-established', action='store_true', help='Operator evidence, not a source flush request')
    parser.add_argument('--collector-source', type=Path)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args(argv)
    if args.output.exists() or args.output.resolve() in {p.resolve() for p in [args.capture, *args.parquet_file]}:
        raise ValueError('Use a new report path outside input files')
    result = compare(args.capture, args.parquet_file, flushed=args.normal_flush_established, collector_source=args.collector_source)
    with args.output.open('x', encoding='utf-8') as stream:
        json.dump(_json_value(result), stream, indent=2, allow_nan=False)


if __name__ == '__main__':
    main()
