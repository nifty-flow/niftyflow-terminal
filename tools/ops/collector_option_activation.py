"""Pinned, reversible option-stream flag activation for the unified collector.

Run as root on the inspected Oracle host. This only adds/removes a systemd
drop-in; it never replaces collector code, reads broker credentials, or opens a
market-data connection itself.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import subprocess
import time
from pathlib import Path

SERVICE = 'dhan-unified-collector.service'
UNIT = Path('/etc/systemd/system/dhan-unified-collector.service')
DROPIN = Path('/etc/systemd/system/dhan-unified-collector.service.d/option-stream-paper.conf')
FLAGS = Path('/etc/niftyflow-deploy/collector-option-stream.env')
BACKUP = Path('/etc/niftyflow-deploy/collector-option-backups/20261122')
COLLECTOR = Path('/home/ubuntu/trading-bot/unified-staging/354d5b828aa9ba1017a11a1ecaae931cbcafa22d-608272383f66f709/collector')
EXPECTED_SOURCE_SHA = '3761512bea6d729cc650484c9baa24d37b7096e716abb1b22aeabc1110fb05e9'


def _call(*args: str) -> str:
    return subprocess.run(args, check=True, capture_output=True, text=True,
                          timeout=120).stdout.strip()


def _pid() -> int:
    return int(_call('systemctl', 'show', '-p', 'MainPID', '--value', SERVICE))


def _active() -> bool:
    return _call('systemctl', 'is-active', SERVICE) == 'active' and _pid() > 0


def _check_source() -> None:
    source = COLLECTOR/'collectors/dhan_depth_collector.py'
    if hashlib.sha256(source.read_bytes()).hexdigest() != EXPECTED_SOURCE_SHA:
        raise RuntimeError('INSTALLED_COLLECTOR_SOURCE_UNEXPECTED')
    if not UNIT.is_file() or 'unified-staging/354d5b828aa9ba1017a11a1ecaae931cbcafa22d' not in UNIT.read_text():
        raise RuntimeError('INSTALLED_COLLECTOR_UNIT_UNEXPECTED')


def _wait_active() -> int:
    for _ in range(40):
        if _active():
            return _pid()
        time.sleep(2)
    raise RuntimeError('COLLECTOR_DID_NOT_RECOVER')


def prepare() -> dict:
    _check_source()
    if not _active() or DROPIN.exists() or FLAGS.exists():
        raise RuntimeError('COLLECTOR_STATE_CHANGED_OR_OPTIONS_ALREADY_CONFIGURED')
    BACKUP.mkdir(parents=True, exist_ok=True)
    os.chmod(BACKUP, 0o700)
    if not (BACKUP/'collector.service').exists():
        shutil.copy2(UNIT, BACKUP/'collector.service')
        original = {'collector_pid': _pid(),
                    'unit_sha256': hashlib.sha256(UNIT.read_bytes()).hexdigest(),
                    'source_sha256': EXPECTED_SOURCE_SHA,
                    'prepared_at_ms': int(time.time()*1000)}
        (BACKUP/'baseline.json').write_text(json.dumps(original, indent=2))
        os.chmod(BACKUP/'baseline.json', 0o600)
    return json.loads((BACKUP/'baseline.json').read_text())


def activate() -> dict:
    _check_source()
    baseline = json.loads((BACKUP/'baseline.json').read_text())
    if (not _active() or _pid() != baseline['collector_pid'] or
            hashlib.sha256(UNIT.read_bytes()).hexdigest() != baseline['unit_sha256'] or
            DROPIN.exists() or FLAGS.exists()):
        raise RuntimeError('COLLECTOR_BASELINE_CHANGED')
    DROPIN.parent.mkdir(parents=True, exist_ok=True)
    FLAGS.write_text('MANUAL_OPTIONS_IPC_ENABLED=1\nMANUAL_OPTIONS_FULL_ENABLED=1\n')
    os.chmod(FLAGS, 0o640)
    shutil.chown(FLAGS, user='root', group='niftyflow-feed')
    DROPIN.write_text('[Service]\nEnvironmentFile=/etc/niftyflow-deploy/collector-option-stream.env\n')
    os.chmod(DROPIN, 0o644)
    _call('systemctl', 'daemon-reload')
    try:
        _call('systemctl', 'restart', SERVICE)
        new_pid = _wait_active()
        if new_pid == baseline['collector_pid']:
            raise RuntimeError('COLLECTOR_PID_DID_NOT_CHANGE')
        return {'state': 'OPTION_FLAGS_ACTIVE', 'old_pid': baseline['collector_pid'],
                'new_pid': new_pid, 'rollback': 'python3 tools/ops/collector_option_activation.py restore'}
    except Exception:
        restore()
        raise


def restore() -> dict:
    if not (BACKUP/'baseline.json').is_file():
        raise RuntimeError('NO_RECORDED_BASELINE')
    if DROPIN.exists():
        if DROPIN.read_text() != '[Service]\nEnvironmentFile=/etc/niftyflow-deploy/collector-option-stream.env\n':
            raise RuntimeError('OPTION_DROPIN_CHANGED_EXTERNALLY')
        DROPIN.unlink()
    _call('systemctl', 'daemon-reload')
    _call('systemctl', 'restart', SERVICE)
    pid = _wait_active()
    if FLAGS.exists() and FLAGS.read_text() == 'MANUAL_OPTIONS_IPC_ENABLED=1\nMANUAL_OPTIONS_FULL_ENABLED=1\n':
        FLAGS.unlink()
    return {'state': 'PRIOR_COLLECTOR_CONFIGURATION_RESTORED', 'pid': pid,
            'prior_unit_sha256': json.loads((BACKUP/'baseline.json').read_text())['unit_sha256']}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=('prepare', 'activate', 'restore'))
    args = parser.parse_args()
    if os.geteuid() != 0:
        raise SystemExit('Run as root')
    print(json.dumps(globals()[args.action](), sort_keys=True))


if __name__ == '__main__':
    main()
