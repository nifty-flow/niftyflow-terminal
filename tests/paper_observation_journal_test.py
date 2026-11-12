"""Fictional paper observations only; no market archive or broker access."""
from copy import deepcopy
import json
from unittest.mock import patch
import pytest

from backend.paper_plan_integration import PaperPlanIntegration, evaluate_signal
from backend.paper_signal_journal import PaperSignalJournal
from backend.signal_engine import SignalEngineV1
from tests.paper_plan_integration_test import bundle_file, identity
from tests.paper_plan_test import case


def test_original_long_entry_stop_two_targets_survive_restart(tmp_path):
    _, signal, market = case()
    plans = PaperPlanIntegration(bundle_file(tmp_path))
    journal = PaperSignalJournal(tmp_path / 'journal')
    observed = []
    assert evaluate_signal(SignalEngineV1(), market, identity(), plans,
                           on_observation=observed.append) == signal
    row = deepcopy(observed[0])
    assert row['paper_plan']['status'] == 'PROVISIONAL_PLAN'
    plan = row['paper_plan']['plan']
    assert float(plan['entry_reference']['price']) > 0
    assert float(plan['stop']['price']) < float(plan['entry_reference']['price'])
    assert len(plan['targets']) == 2
    assert all(float(t['price']) > float(plan['entry_reference']['price']) for t in plan['targets'])
    day = signal['session_date']
    assert journal.append_observation(day, row) is True
    assert journal.append_observation(day, row) is False
    market['amt_5m']['vah'] = 999999  # later prices cannot change recorded targets
    restarted = PaperPlanIntegration()
    restarted.restore_observations(PaperSignalJournal(tmp_path / 'journal').load_observations(day))
    assert restarted.signal_observations(signal['timestamp_ms']) == [row]
    assert restarted.signal_observations(signal['timestamp_ms']-1) == []
    signals = PaperSignalJournal(tmp_path / 'journal').load_day(day)
    assert signals == [signal['paper_signal']]
    signal_engine = SignalEngineV1()
    assert signal_engine.restore_paper_observations(day, signals) == 1
    assert journal._path(day).read_text().count('\n') == 1


def test_no_plan_and_legacy_signal_restore_without_fabrication(tmp_path):
    _, signal, market = case()
    journal = PaperSignalJournal(tmp_path / 'journal')
    day = signal['session_date']
    assert journal.append(day, signal['paper_signal'])
    assert journal.load_observations(day) == []
    plans = PaperPlanIntegration()
    observed = []
    evaluate_signal(SignalEngineV1(), market, identity(), plans, on_observation=observed.append)
    assert observed[0]['paper_plan']['status'] == 'NO_PLAN'
    assert observed[0]['paper_plan']['reasons'] == ['REVIEWED_EVIDENCE_UNAVAILABLE']
    assert not journal.append_observation(day, observed[0])  # original ID already present
    second = PaperSignalJournal(tmp_path / 'other')
    assert second.append_observation(day, observed[0])
    restored = PaperPlanIntegration()
    restored.restore_observations(second.load_observations(day))
    assert restored.signal_observations(signal['timestamp_ms'])[0]['paper_plan'] == observed[0]['paper_plan']


def test_truncated_and_malformed_observation_never_restores_plan(tmp_path):
    _, signal, market = case()
    plans = PaperPlanIntegration(bundle_file(tmp_path))
    observed = []
    evaluate_signal(SignalEngineV1(), market, identity(), plans, on_observation=observed.append)
    journal = PaperSignalJournal(tmp_path / 'journal')
    day = signal['session_date']
    assert journal.append_observation(day, observed[0])
    with journal._path(day).open('a', encoding='utf-8') as fp:
        fp.write(json.dumps({'type':'paper_observation_record', 'session_date':day,
                             'observation':{'signal_id':'forged','signal_context':[]}}) + '\n{')
    assert journal.load_observations(day) == observed
    assert journal.load_day(day) == [signal['paper_signal']]


def test_failed_fsync_rolls_back_and_incomplete_tail_blocks_append(tmp_path):
    _, signal, market = case()
    plans = PaperPlanIntegration(bundle_file(tmp_path))
    observed = []
    evaluate_signal(SignalEngineV1(), market, identity(), plans, on_observation=observed.append)
    journal = PaperSignalJournal(tmp_path / 'journal')
    day = signal['session_date']
    original_sync = __import__('os').fsync
    calls = 0
    def fail_first(fd):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise OSError('synthetic failed commit')
        return original_sync(fd)
    with patch('backend.paper_signal_journal.os.fsync', side_effect=fail_first):
        with pytest.raises(OSError):
            journal.append_observation(day, observed[0])
    assert PaperSignalJournal(tmp_path / 'journal').load_observations(day) == []
    assert journal.append_observation(day, observed[0]) is True
    broken = PaperSignalJournal(tmp_path / 'broken')
    broken.root.mkdir()
    with broken._path(day).open('a', encoding='utf-8') as fp:
        fp.write('{"type":"paper_observation_record"')
    with pytest.raises(ValueError, match='incomplete tail'):
        broken.append_observation(day, observed[0])
