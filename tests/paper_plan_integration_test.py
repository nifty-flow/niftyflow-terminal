"""Synthetic integration only: no app import, config, archives or network."""
import ast
from copy import deepcopy
import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from backend.local_adapter import LocalAdapter
from backend.paper_plan_integration import BUNDLE_SCHEMA, PaperPlanIntegration, evaluate_signal
from backend.replay_engine import ReplayEngineV1
from backend.signal_engine import SignalEngineV1
from tests.paper_contract_test import inputs
from tests.paper_plan_test import case, policy


def bundle_file(tmp_path, **changes):
    metadata, _, _, references = inputs()
    bundle = dict(schema_version=BUNDLE_SCHEMA, contracts=[metadata], authoritative_records=references)
    bundle.update(changes)
    path = tmp_path / 'fictional-reviewed-evidence.json'
    path.write_text(json.dumps(bundle), encoding='utf-8')
    return path


def identity():
    return dict(security_id='999001', exchange_segment=2)


def test_same_snapshot_once_detached_and_retained(tmp_path, monkeypatch):
    from backend import paper_plan_integration as module
    _, expected, market = case()
    plans = PaperPlanIntegration(bundle_file(tmp_path))
    original = deepcopy(market)
    engine = SignalEngineV1()
    calls = []
    real = module.calculate_paper_plan
    def calculate(contract, signal, snapshot, **kwargs):
        assert snapshot is market
        calls.append(signal['signal_id'])
        return real(contract, signal, snapshot, **kwargs)
    monkeypatch.setattr(module, 'calculate_paper_plan', calculate)
    signal = evaluate_signal(engine, market, identity(), plans)
    assert signal == expected and market == original
    result = plans.observations()[0]
    assert result['status'] == 'PROVISIONAL_PLAN'
    plans.on_signal(signal, market, identity())
    assert evaluate_signal(engine, market, identity(), plans)['status'] == 'NO_TRADE'
    market['amt_5m']['vah'] = 999999
    assert plans.observations() == [result]
    result['plan']['targets'].clear()
    assert len(plans.observations()[0]['plan']['targets']) == 2
    assert len(calls) == 1


@pytest.mark.parametrize('kind,reason', [
    ('absent', 'REVIEWED_EVIDENCE_UNAVAILABLE'), ('bad_file', 'REVIEWED_EVIDENCE_INVALID'),
    ('wrong_id', 'REVIEWED_CONTRACT_MISSING'), ('no_identity', 'OBSERVED_FUTURES_IDENTITY_INVALID'),
    ('no_reference', 'UNVERIFIED_PROVENANCE'), ('future_source', 'SOURCE_NOT_AVAILABLE_AT_SIGNAL'),
    ('ambiguous', 'REVIEWED_CONTRACT_AMBIGUOUS')])
def test_fail_closed_without_changing_signal(tmp_path, kind, reason):
    _, expected, market = case()
    path = bundle_file(tmp_path)
    observed = identity()
    if kind == 'absent': path = None
    elif kind == 'bad_file': path.write_text('{')
    elif kind == 'wrong_id': observed['security_id'] = '999002'
    elif kind == 'no_identity': observed = None
    else:
        bundle = json.loads(path.read_text())
        if kind == 'no_reference': bundle['authoritative_records'] = []
        if kind == 'future_source':
            for record in bundle['contracts'] + bundle['authoritative_records']:
                record['provenance']['available_at_ms'] = market['timestamp_ms'] + 1
        if kind == 'ambiguous': bundle['contracts'] *= 2
        path.write_text(json.dumps(bundle))
    plans = PaperPlanIntegration(path)
    assert evaluate_signal(SignalEngineV1(), market, observed, plans) == expected
    result = plans.observations()[0]
    assert result['status'] == 'NO_PLAN' and result['plan'] is None
    assert reason in result['reasons']
    assert result['signal_id'] == expected['signal_id']


def test_bundle_loaded_once_costs_explicit_and_future_snapshot_rejected(tmp_path):
    _, signal, market = case()
    path = bundle_file(tmp_path, reviewed_cost_policy=policy(market['timestamp_ms']))
    plans = PaperPlanIntegration(path)
    path.write_text('not valid anymore')
    plans.on_signal(signal, market, identity())
    assert plans.observations()[0]['plan']['cost_model']['status'] == 'INDICATIVE'
    fresh = PaperPlanIntegration(bundle_file(tmp_path))
    market['timestamp_ms'] += 1
    fresh.on_signal(signal, market, identity())
    assert fresh.observations()[0]['reasons'] == ['SIGNAL_TIME_SNAPSHOT_REQUIRED']


def test_adapter_uses_envelope_not_payload_identity():
    rows = []
    adapter = LocalAdapter(lambda *a: None, rows.append, lambda *a: None,
                           lambda *a: None, lambda *a: None)
    payload = dict(security_id='666', exchange_segment=1, LTP=22680)
    event = dict(stream='futures', payload=payload, received_ts_ms=123, **identity())
    adapter.on_event(event)
    assert rows[0]['__local_futures_identity'] == identity()
    assert rows[0]['__local_received_ts_ms'] == 123
    assert '__local_futures_identity' not in payload


def test_no_trade_does_not_validate_or_calculate(tmp_path, monkeypatch):
    from backend import paper_plan_integration as module
    validate = Mock(side_effect=AssertionError('unexpected validation'))
    calculate = Mock(side_effect=AssertionError('unexpected calculation'))
    monkeypatch.setattr(module, 'validate_paper_contract', validate)
    monkeypatch.setattr(module, 'calculate_paper_plan', calculate)
    plans = PaperPlanIntegration(bundle_file(tmp_path))
    plans.on_signal({'status': 'NO_TRADE'}, {}, None)
    assert plans.observations() == []
    validate.assert_not_called()
    calculate.assert_not_called()


def test_validation_exception_does_not_suppress_signal(tmp_path, monkeypatch):
    from backend import paper_plan_integration as module
    _, expected, market = case()
    plans = PaperPlanIntegration(bundle_file(tmp_path))
    monkeypatch.setattr(module, 'validate_paper_contract', Mock(side_effect=RuntimeError('private input')))
    assert evaluate_signal(SignalEngineV1(), market, identity(), plans) == expected
    assert plans.observations()[0]['reasons'] == ['PAPER_PLAN_INTEGRATION_ERROR']


@pytest.mark.parametrize('field', ['amt_5m', 'major_liquidity'])
def test_future_objectives_never_enter_integrated_plan(tmp_path, field):
    _, signal, market = case()
    plans = PaperPlanIntegration(bundle_file(tmp_path))
    market[field]['timestamp_ms'] += 1
    plans.on_signal(signal, market, identity())
    result = plans.observations()[0]
    assert result['status'] == 'NO_PLAN' and result['plan'] is None
    assert 'NOT_CAUSAL_OR_FRESH' in result['reasons'][0]


@pytest.mark.parametrize('mode', ['live', 'replay'])
@pytest.mark.parametrize('metadata', [True, False])
def test_actual_live_and_replay_call_sites(tmp_path, mode, metadata):
    _, expected, market = case()
    ts = market['timestamp_ms']
    engine = SignalEngineV1()
    signal_spy = Mock(wraps=engine)
    feature = SimpleNamespace(snapshot=Mock(return_value=market), on_trade=Mock(),
        on_liquidity=Mock(), update_context=Mock())
    evidence = bundle_file(tmp_path) if metadata else None
    packet = dict(ltp=market['futures'], ltq=1, volume=1, **identity())
    if mode == 'replay':
        replay = ReplayEngineV1(paper_evidence_path=evidence)
        replay.feature_engine = feature
        replay.signal_engine = signal_spy
        plans = replay.paper_plans
        run = lambda: replay._process_futures(packet, ts, evaluation_start_ms=None)
    else:
        from tests.depth_callback_test import callback_harness
        ns = callback_harness()
        plans = PaperPlanIntegration(evidence)
        journal = Mock()
        ns.update(feature_engine=feature, signal_engine=signal_spy, paper_plans=plans,
            evaluate_signal=evaluate_signal, local_journal_ready=True,
            local_amt_needs_recovery=False, analyst_amt_trail=Mock(),
            combined_health_snapshot=lambda: {'type': 'health'},
            paper_signal_journal=journal)
        tree = ast.parse(Path('backend/app.py').read_text(encoding='utf-8'))
        function = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == 'on_futures')
        exec(compile(ast.Module(body=[function], type_ignores=[]), 'backend/app.py', 'exec'), ns)
        run = lambda: ns['on_futures']({**packet, '__local_received_ts_ms': ts,
                                      '__local_futures_identity': identity()})
    run()
    assert signal_spy.on_market_state.call_args.args[0] is market
    assert plans.observations()[0]['signal_id'] == expected['signal_id']
    assert plans.observations()[0]['status'] == ('PROVISIONAL_PLAN' if metadata else 'NO_PLAN')
    if mode == 'live':
        journal.append_observation.assert_called_once()
        assert journal.append_observation.call_args.args[1] == plans.signal_observations(ts)[0]
    retained = plans.observations()
    run()
    assert plans.observations() == retained
    assert feature.update_context.call_args.kwargs['signal_v1']['status'] == 'NO_TRADE'
    if mode == 'live': assert journal.append_observation.call_count == 1
