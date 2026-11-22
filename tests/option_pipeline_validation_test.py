"""One-shot next-session validation never creates a market-data feed or trade."""
import asyncio
import argparse
import importlib
import time
from datetime import datetime
from zoneinfo import ZoneInfo

from backend.telegram_paper import PaperJournal
from tools.ops import option_pipeline_validation as validation
from tools.ops.option_pipeline_validation import assess
from tools.paper_trading_preflight import delivered_test_exists


def fixture():
    now = datetime(2026, 11, 23, 10, 0, tzinfo=ZoneInfo('Asia/Kolkata'))
    ts = int(now.timestamp() * 1000)
    health = {
        'terminal_initialization': {'status': 'READY'},
        'local_feed': {'ready': True, 'received_option_quote': 3,
                       'collector': {'subscriber_send_timeouts': 0}},
        'live_paper_research': {'enabled': True, 'alerts_enabled': True,
                                'worker': {'worker_errors': 0, 'queue_drops': 0}},
        'last_futures_ms': ts-100, 'last_depth_ms': ts-100, 'last_spot_ms': ts-100,
    }
    context = {'live_contract': {'security_id': '123'}, 'live_chain_rows': 16,
               'fresh_chain_model_rows': 16, 'verified_contract_rows': 16,
               'fresh_full_quote_rows': 6, 'valid_iv_rows': 16}
    service = {'ActiveState': 'active', 'MainPID': '123', 'NRestarts': '0'}
    return now, health, context, service


def test_readiness_distinguishes_inputs_from_actual_conversion(tmp_path):
    now, health, context, service = fixture()
    calendar = tmp_path/'holidays.json'
    calendar.write_text('{"2026": {"11-24": "Holiday"}}')
    result = assess(now, calendar, health, context, service, service)
    assert result['deployment_ready'] and result['option_input_ready']
    assert result['conversion_status'] == 'INPUTS_PRESENT_ACTUAL_PLAN_PENDING'
    assert result['transport_metrics']['received_option_quote'] == 3
    context['fresh_full_quote_rows'] = 0
    result = assess(now, calendar, health, context, service, service)
    assert result['deployment_ready'] and not result['option_input_ready']
    assert result['blockers'] == ['option_full_fresh']
    context['fresh_full_quote_rows'] = 6
    health['last_futures_ms'] = int(now.timestamp() * 1000) + 100
    result = assess(now, calendar, health, context, service, service)
    assert not result['option_input_ready'] and 'futures_full_fresh' in result['blockers']


def test_operational_notice_has_separate_stable_id(tmp_path):
    journal = PaperJournal(tmp_path/'paper.sqlite3')
    for _ in range(2):
        journal.enqueue_notice('2026-11-23', 'READINESS', 'operational evidence',
                               intent_id='OPTION_PIPELINE_READINESS:2026-11-23')
    journal.enqueue_notice('2026-11-23', 'READINESS', 'paper worker readiness')
    with journal.connect() as db:
        rows = list(db.execute('SELECT intent_id,state FROM outbox ORDER BY intent_id'))
    assert [(row['intent_id'], row['state']) for row in rows] == [
        ('OPTION_PIPELINE_READINESS:2026-11-23', 'PENDING'),
        ('READINESS:2026-11-23', 'PENDING')]


def test_context_counts_only_fresh_chain_and_full_quote(monkeypatch):
    app = importlib.import_module('backend.app')
    now = int(time.time() * 1000)
    row = {'security_id': '123', 'metadata_ref': 'retained-master#123',
           'type': 'CE', 'lot_size': 65, 'tick_size': 0.05,
           'chain_ts_ms': now-100, 'iv': 18.0,
           'quote_source': 'DHAN_FULL_PACKET_RECEIVE', 'quote_ts_ms': now-100}
    monkeypatch.setattr(app, 'manual_live_market',
                        {'options': [row, {**row, 'security_id': '124',
                                          'chain_ts_ms': now+10_000,
                                          'quote_ts_ms': now+10_000}]})
    result = asyncio.run(app.manual_options_context())
    assert result['live_chain_rows'] == 2
    assert result['fresh_chain_model_rows'] == 1
    assert result['valid_iv_rows'] == 1
    assert result['fresh_full_quote_rows'] == 1
    assert result['verified_contract_rows'] == 2


def test_failed_terminal_endpoint_still_records_blocker_and_notice(tmp_path, monkeypatch):
    calendar = tmp_path/'holidays.json'
    calendar.write_text(f'{{"{datetime.now(ZoneInfo("Asia/Kolkata")).year}": {{}}}}')
    def unavailable(_):
        raise TimeoutError('endpoint offline')
    monkeypatch.setattr(validation, '_json_get', unavailable)
    monkeypatch.setattr(validation, '_service',
                        lambda _: {'ActiveState': 'active', 'MainPID': '123', 'NRestarts': '0'})
    day = datetime.now(ZoneInfo('Asia/Kolkata')).date().isoformat()
    result = validation.run(argparse.Namespace(session=day, url='http://127.0.0.1:8090',
                            calendar=calendar, db=tmp_path/'paper.sqlite3',
                            output_dir=tmp_path/'reports', notify=True))
    assert not result['option_input_ready']
    assert result['observation_errors']['terminal_endpoint'] == 'TimeoutError'
    assert result['sqlite_integrity'] == 'ok'
    with PaperJournal(tmp_path/'paper.sqlite3').connect() as db:
        assert db.execute('SELECT count(*) FROM outbox WHERE intent_id=?',
                          (f'OPTION_PIPELINE_READINESS:{day}',)).fetchone()[0] == 1


def test_preflight_recognizes_any_acknowledged_session_test(tmp_path):
    journal = PaperJournal(tmp_path/'paper.sqlite3')
    journal.enqueue_notice('2026-11-23', 'TEST', 'acknowledged',
                           intent_id='TEST:2026-11-23:OPTION_PIPELINE_8B8F1AF')
    with journal.connect() as db:
        db.execute("UPDATE outbox SET state='DELIVERED' WHERE kind='TEST'")
        assert delivered_test_exists(db, '2026-11-23')
        assert not delivered_test_exists(db, '2026-11-24')
