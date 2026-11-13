"""Saved synthetic journal and quote files only; no market archive access."""
import json
import hashlib
from pathlib import Path
import shutil
import subprocess
import sys

import pytest

from tests.paper_plan_test import policy
from backend.paper_signal_journal import PaperSignalJournal
from tools.research import paper_session_runner
from tools.research.paper_session_runner import run

FIXTURE = Path(__file__).parent / 'fixtures' / 'issue9_paper_session'
DAY = '2026-10-12'


def inputs(tmp_path):
    root = tmp_path / 'inputs'
    shutil.copytree(FIXTURE, root)
    return root


def execute(root, output, cost=None):
    return run(journal_root=root / 'journal', day=DAY,
        quotes_path=root / 'quotes.jsonl', contract_path=root / 'session_contract.json',
        cost_policy_path=cost, output_path=output)


def command(root, output):
    return [sys.executable, '-m', 'tools.research.paper_session_runner',
        '--journal-root', str(root / 'journal'), '--date', DAY,
        '--quotes-jsonl', str(root / 'quotes.jsonl'),
        '--session-contract-json', str(root / 'session_contract.json'),
        '--output', str(output)]


def test_repeatable_saved_journal_report_and_unknown_net(tmp_path):
    root = inputs(tmp_path)
    first, sha_a = execute(root, tmp_path / 'a.json')
    second, sha_b = execute(root, tmp_path / 'b.json')
    assert first == second and sha_a == sha_b
    assert (tmp_path / 'a.json').read_bytes() == (tmp_path / 'b.json').read_bytes()
    assert first['counts'] == dict(signals=2, entries=2, resolved_exits=1,
                                    censored_exits=1, skipped_signals=0, no_entry=0)
    assert [row['status'] for row in first['results']] == ['TARGET', 'UNKNOWN_EXIT']
    assert first['results'][0]['gross_inr'] == '3217.50'
    for row in first['results']:
        assert row['net_inr'] is None and row['net_r'] is None
    assert first['results'][1]['gross_inr'] is None and first['results'][1]['gross_r'] is None
    assert first['input_references']['cost_policy'] is None
    assert first['input_references']['quotes']['sha256']
    with pytest.raises(FileExistsError):
        execute(root, tmp_path / 'a.json')


def test_journal_swap_after_hash_uses_the_hashed_snapshot(tmp_path, monkeypatch):
    root = inputs(tmp_path)
    journal_path = root / 'journal' / f'{DAY}.jsonl'
    original_bytes = journal_path.read_bytes()
    records = [json.loads(line) for line in original_bytes.splitlines()]
    replacement = records[1]['observation']
    replacement_id = 'PAPER:replacement-valid-second'
    replacement['signal_id'] = replacement_id
    replacement['signal_context']['signal_id'] = replacement_id
    replacement['signal_context']['paper_signal']['signal_id'] = replacement_id
    replacement['paper_plan']['signal_id'] = replacement_id
    replacement_bytes = b''.join((json.dumps(row, separators=(',', ':')) + '\n').encode()
                                 for row in records)
    assert len(replacement_bytes.splitlines()) == len(original_bytes.splitlines())
    original_ids = [row['observation']['signal_id'] for row in
                    (json.loads(line) for line in original_bytes.splitlines())]
    original_reference = paper_session_runner._reference

    def swap_after_reference(path, max_bytes):
        value = original_reference(path, max_bytes)
        if Path(path).resolve() == journal_path.resolve():
            journal_path.write_bytes(replacement_bytes)
        return value

    monkeypatch.setattr(paper_session_runner, '_reference', swap_after_reference)
    report, _ = execute(root, tmp_path / 'snapshot.json')
    assert report['input_references']['journal']['sha256'] == hashlib.sha256(original_bytes).hexdigest()
    assert [row['signal_id'] for row in report['results']] == original_ids
    assert PaperSignalJournal(root / 'journal').load_observations(DAY)[1]['signal_id'] == replacement_id


def test_optional_fictional_tariff_only_resolves_trade_net(tmp_path):
    root = inputs(tmp_path)
    journal = json.loads((root / 'journal' / f'{DAY}.jsonl').read_text().splitlines()[0])
    signal_ts = journal['observation']['timestamp_ms']
    cost = root / 'cost_policy.json'
    cost.write_text(json.dumps(policy(signal_ts)), encoding='utf-8')
    report, _ = execute(root, tmp_path / 'costed.json', cost)
    assert report['results'][0]['net_inr'] is not None
    assert report['results'][1]['net_inr'] is None
    assert report['input_references']['cost_policy']['sha256']


@pytest.mark.parametrize('failure', ['malformed_quote', 'unordered_quotes', 'invalid_journal'])
def test_bad_inputs_fail_visibly_without_output(tmp_path, failure):
    root = inputs(tmp_path)
    if failure == 'malformed_quote':
        (root / 'quotes.jsonl').write_text('{', encoding='utf-8')
    elif failure == 'unordered_quotes':
        path = root / 'quotes.jsonl'
        lines = path.read_text().splitlines()
        lines[0], lines[1] = lines[1], lines[0]
        path.write_text('\n'.join(lines) + '\n', encoding='utf-8')
    else:
        path = root / 'journal' / f'{DAY}.jsonl'
        path.write_text(path.read_text() + '{', encoding='utf-8')
    output = tmp_path / 'failure.json'
    completed = subprocess.run(command(root, output), capture_output=True, text=True)
    assert completed.returncode == 2
    assert 'PAPER_SESSION_FAILED:' in completed.stderr
    assert not output.exists()
