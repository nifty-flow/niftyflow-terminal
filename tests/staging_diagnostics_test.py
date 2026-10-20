"""Staging procfs reaping race and retained, redacted prerequisite failures."""
import json
import os
from pathlib import Path
import subprocess
from unittest.mock import Mock

import pytest

from tools.ops import unified_deploy_remote as remote, unified_linux_verify as linux
from tests.fixtures import staging_proc_exit_race as evidence


@pytest.mark.parametrize('error',[FileNotFoundError,ProcessLookupError])
def test_reaped_child_disappearing_during_stat_read_is_success(monkeypatch,error):
    # Old code observed exists=True, then failed on read_text after reaping.
    info=Mock(); info.exists.return_value=True; info.read_text.side_effect=error
    path=Mock(); path.__truediv__=Mock(return_value=path)
    path.read_text=info.read_text
    monkeypatch.setattr(linux,'Path',lambda _:path)
    with pytest.raises(error):
        _=not info.exists() or info.read_text().split(') ')[1].split()[0]=='Z'
    assert linux.process_exited(262569)
    assert evidence.EXIT_CODE==1 and 'FileNotFoundError' in evidence.STDERR


@pytest.mark.parametrize('status,exited',[('Z',True),('R',False),('S',False),('D',False)])
def test_live_child_is_not_mistaken_for_reaped_child(monkeypatch,status,exited):
    monkeypatch.setattr(Path,'read_text',lambda *a,**kw:'262569 (python worker) '+status+' 1 2 3')
    assert linux.process_exited(262569) is exited


@pytest.mark.parametrize('failure',[PermissionError('denied'),ValueError('malformed')])
def test_missing_permission_or_malformed_evidence_is_not_exit(monkeypatch,failure):
    monkeypatch.setattr(Path,'read_text',Mock(side_effect=failure))
    with pytest.raises(type(failure)): linux.process_exited(262569)


def test_malformed_proc_stat_still_fails(monkeypatch):
    monkeypatch.setattr(Path,'read_text',lambda *a,**kw:'not a proc stat record')
    with pytest.raises(IndexError): linux.process_exited(262569)


@pytest.mark.parametrize('check',['collector_environment','terminal_environment','collector_locked_versions',
    'terminal_locked_versions','linux_ipc_acceptance','preapproval_linux_ipc_acceptance',
    'rendered_systemd_units','preapproval_systemd_units','preapproval_ownership'])
def test_adjacent_staging_checks_retain_exact_command_and_redacted_failure(tmp_path,check):
    stderr=evidence.STDERR+'access_token=secret1 password=secret2 nonce=secret3 https://example.invalid/?key=secret4 Bearer secret5'
    error=subprocess.CalledProcessError(1,evidence.COMMAND,output=b'api_key=secret6',stderr=stderr.encode())
    operation=Mock(side_effect=error)
    with pytest.raises(subprocess.CalledProcessError) as caught:
        remote.staging_check(tmp_path,check,operation,'argument',quiet=True)
    assert caught.value is error
    operation.assert_called_once_with('argument',quiet=True)
    records=list(tmp_path.glob('staging-diagnostic-*.json')); assert len(records)==1
    raw=records[0].read_text(); data=json.loads(raw)
    assert data['command']==evidence.COMMAND and data['exit_code']==1 and data['check']==check
    assert 'FileNotFoundError' in data['stderr'] and '/proc/262569/stat' in data['stderr']
    assert all('secret'+str(i) not in raw for i in range(1,7))
    message=remote.public_error(error)
    assert check in message and str(records[0]) in message and 'exit 1' in message and 'bash deploy.sh' in message
    assert 'secret' not in message and not (tmp_path/'transaction.json').exists()
    if os.name=='posix': assert records[0].stat().st_mode & 0o777==0o600


def test_successful_staging_check_has_no_diagnostic_side_effect(tmp_path):
    assert remote.staging_check(tmp_path,'linux_ipc_acceptance',lambda:'PASS')=='PASS'
    assert not list(tmp_path.iterdir())


def test_ownership_failure_keeps_specific_public_diagnostic(tmp_path):
    error=ValueError('Unknown or missing collector singleton ownership')
    with pytest.raises(ValueError):
        remote.staging_check(tmp_path,'preapproval_ownership',Mock(side_effect=error))
    assert str(error) in remote.public_error(error)


def test_timeout_and_inline_source_are_safe_and_distinct_attempts_preserved(tmp_path):
    args=['python','-c','arbitrary private inline source']
    for _ in range(2):
        error=subprocess.TimeoutExpired(args,120,output=b'',stderr=b'token=private-value')
        with pytest.raises(subprocess.TimeoutExpired):
            remote.staging_check(tmp_path,'collector_locked_versions',Mock(side_effect=error))
    records=list(tmp_path.glob('staging-diagnostic-*.json')); assert len(records)==2
    for path in records:
        raw=path.read_text(); data=json.loads(raw)
        assert data['timeout_seconds']==120 and data['exit_code'] is None
        assert 'arbitrary private' not in raw and 'private-value' not in raw


def test_diagnostic_disk_failure_keeps_original_exception(tmp_path,monkeypatch):
    monkeypatch.setattr(remote,'save',Mock(side_effect=OSError('full')))
    error=subprocess.CalledProcessError(1,evidence.COMMAND,stderr=evidence.STDERR)
    with pytest.raises(subprocess.CalledProcessError) as caught:
        remote.staging_check(tmp_path,'preapproval_linux_ipc_acceptance',Mock(side_effect=error))
    assert caught.value is error
    assert 'could not be saved' in remote.public_error(error)


def test_preapproval_failure_preserves_unused_ticket_and_never_runs_systemd(tmp_path,monkeypatch):
    plan=dict(revision='a'*40,collector_release=str(tmp_path/'collector'),terminal_release=str(tmp_path/'terminal'))
    ticket=dict(plan=plan,root=str(tmp_path),journal=str(tmp_path/'transaction.json'),baseline={},status='UPLOADING',used=False)
    state=dict(installation=ticket)
    monkeypatch.setattr(remote,'installation_previous',lambda _: {})
    monkeypatch.setattr(remote,'installation_baseline',lambda *a: {})
    monkeypatch.setattr(remote.release,'verify_staged_inputs',lambda _:None)
    command=Mock(side_effect=subprocess.CalledProcessError(1,evidence.COMMAND,stderr=evidence.STDERR))
    monkeypatch.setattr(remote,'command',command)
    with pytest.raises(subprocess.CalledProcessError): remote.prevalidate_installation({}, {}, state)
    assert command.call_count==1 and command.call_args.args[0][-1].endswith('unified_linux_verify.py')
    assert ticket['used'] is False and 'nonce' not in ticket and not Path(ticket['journal']).exists()
    assert json.loads(next(tmp_path.glob('staging-diagnostic-*.json')).read_text())['check']=='preapproval_linux_ipc_acceptance'
