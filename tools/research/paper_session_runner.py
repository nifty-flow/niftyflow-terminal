"""Offline Issue #9 journal-to-paper-result command. No replay or feed access."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import tempfile

from backend.paper_signal_journal import PaperSignalJournal
from tools.research.paper_execution import simulate_day

MAX_QUOTES_BYTES = 20_000_000
MAX_QUOTES = 100_000


def _reject_constant(value):
    raise ValueError(f'NONFINITE_JSON_VALUE:{value}')


def _json(raw):
    return json.loads(raw, parse_constant=_reject_constant)


def _reference(path, max_bytes):
    path = Path(path).resolve(strict=True)
    if not path.is_file() or path.stat().st_size > max_bytes:
        raise ValueError(f'INPUT_NOT_REGULAR_OR_TOO_LARGE:{path.name}')
    raw = path.read_bytes()
    return path, raw, dict(path=str(path), size_bytes=len(raw),
                           sha256=hashlib.sha256(raw).hexdigest())


def _object_file(path):
    resolved, raw, ref = _reference(path, 5_000_000)
    value = _json(raw)
    if not isinstance(value, dict):
        raise ValueError(f'OBJECT_JSON_REQUIRED:{resolved.name}')
    return value, ref


def _quotes(path):
    _, raw, ref = _reference(path, MAX_QUOTES_BYTES)
    rows = []
    for number, line in enumerate(raw.splitlines(), 1):
        if not line.strip():
            raise ValueError(f'EMPTY_QUOTE_LINE:{number}')
        row = _json(line)
        if not isinstance(row, dict):
            raise ValueError(f'QUOTE_OBJECT_REQUIRED:{number}')
        rows.append(row)
        if len(rows) > MAX_QUOTES:
            raise ValueError('QUOTE_COUNT_LIMIT')
    return rows, ref


def _journal(root, day):
    journal = PaperSignalJournal(root)
    path, raw, ref = _reference(journal._path(day), 5_000_000)
    complete = 0
    for number, line in enumerate(raw.splitlines(), 1):
        if not line.strip():
            raise ValueError(f'EMPTY_JOURNAL_LINE:{number}')
        row = _json(line)
        if not isinstance(row, dict):
            raise ValueError(f'JOURNAL_OBJECT_REQUIRED:{number}')
        if row.get('type') == 'paper_observation_record':
            complete += 1
    # The source path may change after the read. Validate and load the exact
    # byte snapshot bound by ref.sha256 through the journal's existing loader.
    with tempfile.TemporaryDirectory(prefix='paper-journal-snapshot-') as directory:
        (Path(directory) / path.name).write_bytes(raw)
        loaded = PaperSignalJournal(directory).load_observations(day)
    if complete != len(loaded) or not loaded:
        raise ValueError('JOURNAL_OBSERVATION_INCOMPLETE_OR_DUPLICATE')
    return loaded, ref


def run(*, journal_root, day, quotes_path, contract_path, output_path,
        cost_policy_path=None):
    observations, journal_ref = _journal(journal_root, day)
    quotes, quotes_ref = _quotes(quotes_path)  # Preserve file order.
    contract, contract_ref = _object_file(contract_path)
    cost_policy, cost_ref = _object_file(cost_policy_path) if cost_policy_path else (None, None)
    results = simulate_day(observations, quotes, selected_contract=contract,
                           reviewed_cost_policy=cost_policy)
    if len(results) != len(observations):
        raise ValueError('RESULT_COUNT_MISMATCH')
    resolved = {'TARGET', 'STOP', 'TIME_EXIT'}
    report = dict(schema_version='NIFTYFlow-OfflinePaperSessionReport-V1',
        session_date=day,
        input_references=dict(journal=journal_ref, quotes=quotes_ref,
                              session_contract=contract_ref, cost_policy=cost_ref),
        counts=dict(signals=len(results), entries=sum(r['entry_fill'] is not None for r in results),
            resolved_exits=sum(r['status'] in resolved for r in results),
            censored_exits=sum(r['entry_fill'] is not None and r['status'].startswith('UNKNOWN_EXIT') for r in results),
            skipped_signals=sum(r['status'] == 'SKIPPED_POSITION_BUSY' for r in results),
            no_entry=sum(r['status'] == 'NO_ENTRY' for r in results)),
        results=results)
    output = Path(output_path).resolve()
    if output.exists():
        raise FileExistsError(f'OUTPUT_EXISTS:{output}')
    output.parent.mkdir(parents=True, exist_ok=True)
    data = (json.dumps(report, indent=2, sort_keys=True, ensure_ascii=False,
                       allow_nan=False) + '\n').encode('utf-8')
    with tempfile.NamedTemporaryFile(mode='wb', prefix='.paper-session-', suffix='.tmp',
                                     dir=output.parent, delete=False) as fp:
        temporary = Path(fp.name)
        try:
            fp.write(data)
            fp.flush()
            os.fsync(fp.fileno())
        except Exception:
            temporary.unlink(missing_ok=True)
            raise
    try:
        os.link(temporary, output)  # Exclusive, same-directory atomic publication.
    finally:
        temporary.unlink(missing_ok=True)
    return report, hashlib.sha256(data).hexdigest()


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--journal-root', required=True, type=Path)
    parser.add_argument('--date', required=True)
    parser.add_argument('--quotes-jsonl', required=True, type=Path)
    parser.add_argument('--session-contract-json', required=True, type=Path)
    parser.add_argument('--cost-policy-json', type=Path)
    parser.add_argument('--output', required=True, type=Path)
    args = parser.parse_args(argv)
    try:
        report, digest = run(journal_root=args.journal_root, day=args.date,
            quotes_path=args.quotes_jsonl, contract_path=args.session_contract_json,
            cost_policy_path=args.cost_policy_json, output_path=args.output)
    except (ValueError, OSError, KeyError, TypeError) as exc:
        parser.exit(2, f'PAPER_SESSION_FAILED: {exc}\n')
    print(json.dumps(dict(output=str(args.output.resolve()), sha256=digest,
                          counts=report['counts']), sort_keys=True))


if __name__ == '__main__':
    main()
