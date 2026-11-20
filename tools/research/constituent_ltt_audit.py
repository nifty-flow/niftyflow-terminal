"""Bounded, read-only timestamp projection; never chooses an LTT correction.

Explicit local files only. Reports both interpretations as hypotheses, not
exchange truth. No collector import, network, replay or Parquet write.
"""
from __future__ import annotations

import argparse
from datetime import datetime, time, timedelta
import hashlib
import json
from pathlib import Path
from statistics import median
from zoneinfo import ZoneInfo

IST = ZoneInfo('Asia/Kolkata')
COLUMNS = ['received_at', 'received_at_epoch_ms', 'session_date', 'ltt']
OFFSET_HYPOTHESIS = timedelta(hours=5, minutes=30)


def digest(path):
    with path.open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def aware(value):
    parsed = datetime.fromisoformat(value) if isinstance(value, str) else value
    if not isinstance(parsed, datetime) or parsed.utcoffset() is None:
        raise ValueError('Expected timezone-aware recorded timestamp')
    return parsed


def regular_session(value):
    # Descriptive bounds only: not a holiday/special-session or quality gate.
    return time(9, 15) <= value.astimezone(IST).time() <= time(15, 30)


def audit_file(path, max_rows=256):
    import pyarrow.parquet as pq

    if not 1 <= max_rows <= 4096:
        raise ValueError('max_rows must be between 1 and 4096')
    path = Path(path)
    before = (path.stat().st_size, path.stat().st_mtime_ns, digest(path))
    with pq.ParquetFile(path) as part:
        names = part.schema_arrow.names
        missing = set(COLUMNS) - set(names)
        if missing:
            raise ValueError('Missing timestamp columns: ' + ', '.join(sorted(missing)))
        total_rows = part.metadata.num_rows
        batch = next(part.iter_batches(batch_size=max_rows, columns=COLUMNS), None)
        rows = batch.to_pylist() if batch is not None else []
    counts = dict(sampled_rows=len(rows), missing_ltt=0, invalid_timestamp_rows=0,
                  receive_epoch_mismatches=0, receive_session_mismatches=0,
                  receive_backsteps=0, receive_regular_session=0,
                  recorded_future_ltt=0, candidate_future_ltt=0,
                  recorded_regular_session=0, candidate_regular_session=0)
    recorded_gaps, candidate_gaps = [], []
    prior = None
    for row in rows:
        try:
            received = aware(row['received_at'])
            counts['receive_epoch_mismatches'] += int(int(received.timestamp()*1000) != row['received_at_epoch_ms'])
            counts['receive_session_mismatches'] += int(received.astimezone(IST).date().isoformat() != row['session_date'])
            counts['receive_backsteps'] += int(prior is not None and received < prior)
            prior = received
            counts['receive_regular_session'] += int(regular_session(received))
            if row['ltt'] is None:
                counts['missing_ltt'] += 1
                continue
            recorded = aware(row['ltt'])
            candidate = recorded - OFFSET_HYPOTHESIS
            recorded_gap = (recorded - received).total_seconds()
            candidate_gap = (candidate - received).total_seconds()
            recorded_gaps.append(recorded_gap)
            candidate_gaps.append(candidate_gap)
            counts['recorded_future_ltt'] += int(recorded_gap > 0)
            counts['candidate_future_ltt'] += int(candidate_gap > 0)
            counts['recorded_regular_session'] += int(regular_session(recorded))
            counts['candidate_regular_session'] += int(regular_session(candidate))
        except (ValueError, TypeError, OverflowError, OSError):
            counts['invalid_timestamp_rows'] += 1
    after = (path.stat().st_size, path.stat().st_mtime_ns, digest(path))
    if before != after:
        raise RuntimeError('Source changed during read-only audit')

    def summary(values):
        return dict(min=min(values), median=median(values), max=max(values)) if values else None

    return dict(file=str(path), sha256=before[2], size_bytes=before[0], mtime_ns=before[1],
                total_rows=total_rows, projected_columns=COLUMNS, schema_columns=names,
                counts=counts, recorded_ltt_minus_receive_seconds=summary(recorded_gaps),
                hypothetical_minus_19800_ltt_minus_receive_seconds=summary(candidate_gaps),
                source_unchanged=True,
                qualification='Converted LTT only; no original wire epoch or independent clock proof')


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('files', nargs='+', type=Path)
    parser.add_argument('--max-rows', type=int, default=256)
    args = parser.parse_args(argv)
    if not 1 <= len(args.files) <= 32:
        parser.error('Provide 1 to 32 explicit files; no discovery or archive-wide scan')
    if not 1 <= args.max_rows <= 4096:
        parser.error('--max-rows must be between 1 and 4096')
    print(json.dumps(dict(status='BLOCKED_BY_SOURCE_SEMANTICS',
                          files=[audit_file(p, args.max_rows) for p in args.files]), indent=2))


if __name__ == '__main__':
    main()
