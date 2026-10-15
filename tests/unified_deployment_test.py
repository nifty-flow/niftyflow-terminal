from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def test_candidate_units_cannot_couple_terminal_restart_to_acquisition():
    terminal = (ROOT/'deploy/unified/niftyflow-local.service.example').read_text()
    settings = [line for line in terminal.splitlines() if not line.startswith('#')]
    assert not any(line.startswith(('Requires=', 'PartOf=', 'BindsTo=')) for line in settings)
    assert '--workers 1' in terminal
    config = (ROOT/'deploy/unified/terminal.env.example').read_text()
    assert 'NIFTYFLOW_FEED_SOURCE=local' in config
    assert not any(line.startswith(('DHAN_', 'CLIENT_ID=', 'TELEGRAM_')) for line in config.splitlines())
    collector = (ROOT/'collectors/.env.example').read_text()
    assert 'COLLECTOR_LOCK_FILE=/REPLACE_WITH_ORIGINAL/' in collector
    assert 'COLLECTOR_DATA_ROOT=/REPLACE_WITH_EXISTING/' in collector
    assert 'CONSTITUENTS_DATA_DIR=/REPLACE_WITH_EXISTING/' in collector


def test_candidate_lock_keeps_production_sdk_separate_from_rollback():
    candidate = (ROOT/'requirements-unified.lock').read_text()
    assert 'dhanhq==2.2.0' in candidate
    assert 'dhanhq==2.3.0' in (ROOT/'requirements-deploy.lock').read_text()
    assert 'typing-inspection==0.4.4' in candidate
