"""One-shot, read-only live option-pipeline check with a durable readiness notice.

Run only on the intended session date. This script never opens a market socket,
creates a trade plan, or calls a broker order API.
"""
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import urllib.request
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from backend.telegram_paper import PaperJournal
from collectors.session_operations import session_for

IST = ZoneInfo('Asia/Kolkata')


def _json_get(url: str) -> dict:
    with urllib.request.urlopen(url, timeout=5) as response:
        return json.load(response)


def _service(name: str) -> dict:
    result = subprocess.run(['systemctl', 'show', name, '--property=ActiveState,MainPID,NRestarts'],
                            capture_output=True, text=True, timeout=5, check=True)
    fields = dict(line.split('=', 1) for line in result.stdout.splitlines() if '=' in line)
    return {key: fields.get(key) for key in ('ActiveState', 'MainPID', 'NRestarts')}


def assess(now: datetime, calendar: Path, health: dict, context: dict,
           collector: dict, terminal: dict) -> dict:
    """Keep deployment health distinct from observed market evidence."""
    now_ms = int(now.timestamp() * 1000)
    local = health.get('local_feed') or {}
    research = health.get('live_paper_research') or {}
    worker = research.get('worker') or {}
    checks = {
        'exchange_session': session_for(now, calendar)['status'] == 'TRADING',
        'collector_active': collector.get('ActiveState') == 'active' and int(collector.get('MainPID') or 0) > 0,
        'terminal_active': terminal.get('ActiveState') == 'active' and int(terminal.get('MainPID') or 0) > 0,
        'terminal_ready': health.get('terminal_initialization', {}).get('status') == 'READY',
        'ipc_connected': local.get('ready') is True,
        'paper_research': research.get('enabled') is True,
        'telegram_alerts': research.get('alerts_enabled') is True,
        'paper_worker_clean': not worker.get('worker_errors') and not worker.get('queue_drops'),
        'futures_full_fresh': isinstance(health.get('last_futures_ms'), int) and
                              0 <= now_ms - health['last_futures_ms'] <= 2_500,
        'depth_fresh': isinstance(health.get('last_depth_ms'), int) and
                       0 <= now_ms - health['last_depth_ms'] <= 2_500,
        'spot_fresh': isinstance(health.get('last_spot_ms'), int) and
                      0 <= now_ms - health['last_spot_ms'] <= 5_000,
        'dated_futures_contract': bool(context.get('live_contract')),
        'chain_rows': int(context.get('live_chain_rows') or 0) > 0,
        'chain_model_fresh': int(context.get('fresh_chain_model_rows') or 0) > 0,
        'metadata_verified': int(context.get('verified_contract_rows') or 0) > 0,
        'option_full_fresh': int(context.get('fresh_full_quote_rows') or 0) > 0,
        'iv_available': int(context.get('valid_iv_rows') or 0) > 0,
    }
    deployment = all(checks[key] for key in ('collector_active', 'terminal_active',
                    'terminal_ready', 'paper_research', 'telegram_alerts', 'paper_worker_clean'))
    input_ready = all(checks[key] for key in ('exchange_session', 'ipc_connected',
                      'futures_full_fresh', 'depth_fresh', 'spot_fresh',
                      'dated_futures_contract', 'chain_rows', 'chain_model_fresh',
                      'metadata_verified', 'option_full_fresh', 'iv_available'))
    return {'deployment_ready': deployment, 'option_input_ready': input_ready,
            'conversion_status': ('INPUTS_PRESENT_ACTUAL_PLAN_PENDING' if input_ready else
                                  'OPTION_CONVERSION_BLOCKED'),
            'blockers': [key for key, passed in checks.items() if not passed],
            'checks': checks,
            'observations': {key: context.get(key) for key in
                             ('live_source', 'live_chain_rows', 'fresh_chain_model_rows',
                              'verified_contract_rows', 'fresh_full_quote_rows',
                              'valid_iv_rows', 'futures_age_ms', 'spot_age_ms')},
            'services': {'collector': collector, 'terminal': terminal},
            'worker': {key: worker.get(key) for key in ('queue_drops', 'worker_errors')},
            'ipc': {key: local.get(key) for key in ('ready', 'reason', 'status')},
            'transport_metrics': {key: local.get(key) for key in
                                  ('received_option_chain', 'received_option_quote',
                                   'received_futures', 'received_depth', 'received_spot',
                                   'max_decode_ms', 'max_processing_queue_residence_ms',
                                   'processing_backlog')},
            'collector_metrics': {key: (local.get('collector') or {}).get(key) for key in
                                  ('published', 'subscriber_send_timeouts', 'backlog',
                                   'max_encode_ms')},
            'note': 'Full packet receive time is not an exchange quote-generation time. '
                    'Input readiness does not prove a qualifying setup, executable fill, or option P&L.'}


def run(args) -> dict:
    now = datetime.now(IST)
    day = now.date().isoformat()
    if args.session != day:
        raise RuntimeError('VALIDATION_SESSION_DATE_MISMATCH')
    errors = {}
    try:
        health = _json_get(args.url.rstrip('/') + '/health')
        context = _json_get(args.url.rstrip('/') + '/api/manual-options/context')
    except Exception as exc:
        health, context = {}, {}
        errors['terminal_endpoint'] = type(exc).__name__
    try:
        collector = _service('dhan-unified-collector.service')
    except Exception as exc:
        collector = {}
        errors['collector_service'] = type(exc).__name__
    try:
        terminal = _service('niftyflow-local.service')
    except Exception as exc:
        terminal = {}
        errors['terminal_service'] = type(exc).__name__
    result = assess(now, args.calendar, health, context, collector, terminal)
    result.update(session_date=day, checked_at_ist=now.isoformat(),
                  source='LIVE_READ_ONLY_ENDPOINTS_AND_SYSTEMD', observation_errors=errors)
    journal = None
    try:
        journal = PaperJournal(args.db)
        with journal.connect() as db:
            result['sqlite_integrity'] = db.execute('PRAGMA quick_check').fetchone()[0]
    except Exception as exc:
        result['sqlite_integrity'] = 'UNAVAILABLE'
        result['observation_errors']['paper_journal'] = type(exc).__name__
    args.output_dir.mkdir(parents=True, exist_ok=True)
    destination = args.output_dir / f'{day}-{now.strftime("%H%M%S")}-option-pipeline.json'
    temporary = destination.with_suffix('.tmp')
    with temporary.open('w', encoding='utf-8') as stream:
        json.dump(result, stream, indent=2, sort_keys=True)
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(temporary, destination)
    result['report_path'] = str(destination)
    if args.notify and journal is not None and result['sqlite_integrity'] == 'ok':
        body = (f'NIFTYFLOW OPTION PIPELINE READINESS — {now.strftime("%Y-%m-%d %H:%M")} IST\n'
                f'Collector: {"ACTIVE" if result["checks"]["collector_active"] else "BLOCKED"}; '
                f'Terminal: {"READY" if result["checks"]["terminal_ready"] else "BLOCKED"}; '
                f'Futures/DOM/spot: {"FRESH" if all(result["checks"][k] for k in ("futures_full_fresh", "depth_fresh", "spot_fresh")) else "BLOCKED"}\n'
                f'Option chain: {"FRESH" if result["checks"]["chain_model_fresh"] else "BLOCKED"}; '
                f'Option Full: {"FRESH" if result["checks"]["option_full_fresh"] else "BLOCKED"}; '
                f'IV: {"AVAILABLE" if result["checks"]["iv_available"] else "BLOCKED"}\n'
                f'Automatic conversion inputs: {result["conversion_status"]}; '
                f'blockers: {", ".join(result["blockers"]) or "none"}\n'
                f'Report: {destination.name}\n'
                'OPERATIONAL CHECK ONLY — NO TRADE PLAN OR BROKER ORDER')
        journal.enqueue_notice(day, 'READINESS', body,
                               intent_id=f'OPTION_PIPELINE_READINESS:{day}')
    elif args.notify:
        result['notification_status'] = 'BLOCKED_JOURNAL_UNAVAILABLE'
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--session', required=True)
    parser.add_argument('--url', default='http://127.0.0.1:8090')
    parser.add_argument('--calendar', type=Path, required=True)
    parser.add_argument('--db', type=Path, required=True)
    parser.add_argument('--output-dir', type=Path, required=True)
    parser.add_argument('--notify', action='store_true')
    args = parser.parse_args()
    try:
        print(json.dumps(run(args), sort_keys=True))
    except Exception as exc:
        print(json.dumps({'error': type(exc).__name__, 'detail': str(exc)}, sort_keys=True))
        raise SystemExit(1) from None


if __name__ == '__main__':
    main()
