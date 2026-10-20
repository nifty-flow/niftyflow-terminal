"""The final clipped observer must not masquerade as a five-second IPC failure."""
import json
import subprocess
import sys
import time
from pathlib import Path
from unittest.mock import Mock

import pytest

from tools.ops import unified_deploy_remote as remote
from tests.emergency_recovery_test import live,identity
from tests.unified_release_test import plan
from tests.ordinary_installation_test import host


@pytest.mark.skipif(sys.platform!='linux',reason='Real Linux process groups and procfs required')
def test_actual_deadline_clips_process_allowance_and_reaps_healthy_child():
    code='import os,json,time; print(json.dumps(dict(phase="observing",pid=os.getpid())),flush=True); time.sleep(10)'
    token=remote.HEALTH_DEADLINE.set(time.monotonic()+.8)
    try:
        with pytest.raises(subprocess.TimeoutExpired) as caught:
            remote.command([sys.executable,'-I','-S','-B','-u','-c',code],timeout=5,isolated=True)
    finally: remote.HEALTH_DEADLINE.reset(token)
    assert 0<caught.value.timeout<.8
    report=remote.observer_result(caught.value.stdout)
    assert report['phase']=='observing'
    proc=Path('/proc')/str(report['pid'])/'stat'
    try: alive=proc.read_text().rsplit(') ',1)[1].split()[0]!='Z'
    except FileNotFoundError: alive=False
    assert not alive


@pytest.mark.parametrize('remaining',[0,.1,1,4.999])
def test_insufficient_overall_budget_never_subscribes(monkeypatch,remaining):
    command=Mock(); monkeypatch.setattr(remote,'command',command)
    monkeypatch.setattr(remote.time,'monotonic',lambda:10)
    token=remote.HEALTH_DEADLINE.set(10+remaining)
    try:
        with pytest.raises(remote.IPCObservationError) as caught: remote.ipc_observation()
    finally: remote.HEALTH_DEADLINE.reset(token)
    assert caught.value.sample['phase']=='not_started_budget'
    assert caught.value.sample['failed_predicates'][0]['predicate']=='observer_budget'
    command.assert_not_called()


@pytest.mark.parametrize('timeout',[.7,5])
def test_real_timeout_retains_actual_budget_progress_stderr_and_cleanup(monkeypatch,timeout):
    partial=dict(phase='observing',sequence=5168,counts={'depth':4,'spot':6},failed_predicates=[])
    error=subprocess.TimeoutExpired(['private observer'],timeout,output=json.dumps(partial),stderr='token=hidden Traceback marker')
    monkeypatch.setattr(remote,'command',Mock(side_effect=error))
    with pytest.raises(remote.IPCObservationError) as caught: remote.ipc_observation()
    sample=caught.value.sample; process=sample['observer_process']
    assert sample['sequence']==5168 and sample['counts']==partial['counts']
    assert process['actual_timeout_seconds']==timeout and process['configured_timeout_seconds']==5
    assert 'Traceback marker' in process['stderr'] and 'hidden' not in process['stderr']
    assert process['cleanup']=='process_group_killed_launcher_reaped'
    assert str(timeout) in sample['failed_predicates'][-1]['required']
    assert process['command'][:7]==['runuser','-u','ubuntu','-g','niftyflow-feed','--',remote.sys.executable]
    assert 'sha256=' in process['command'][-1]


def test_nonzero_observer_exit_is_still_fatal(monkeypatch):
    error=subprocess.CalledProcessError(3,['observer'],output='{}',stderr='Traceback: permission error')
    monkeypatch.setattr(remote,'command',Mock(side_effect=error))
    with pytest.raises(remote.IPCObservationError) as caught: remote.ipc_observation()
    assert caught.value.sample['observer_process']['returncode']==3
    assert 'permission error' in caught.value.sample['observer_process']['stderr']
    assert caught.value.sample['failed_predicates'][-1]['required']=='exit 0'


def test_final_budget_exhaustion_preserves_real_previous_integrity_rejections(monkeypatch):
    service=object.__new__(remote.EmergencyServices); service.plan=plan(); service.settings={}
    service.evidence={}; service.keep_terminal=False; service.started=time.time(); service.before={}
    sample,health,market=live(); health['local_feed'].update(invalid_events=1,processing_discarded=7)
    sample['control']['collector'].update(subscriber_send_timeouts=1,equity_fresh_count=37)
    clock=[0.]; calls=[]
    monkeypatch.setattr(remote.time,'monotonic',lambda:clock[0])
    monkeypatch.setattr(remote.time,'sleep',lambda n:clock.__setitem__(0,clock[0]+n))
    monkeypatch.setattr(remote,'collector_identity',lambda *a:identity())
    monkeypatch.setattr(remote,'established_tls',lambda *a:2)
    monkeypatch.setattr(remote,'get_json',lambda path:health if path=='/health' else market)
    def observe():
        calls.append(True)
        if len(calls)==1: return sample
        raise remote.IPCObservationError(dict(phase='not_started_budget',failed_predicates=[dict(predicate='observer_budget')]))
    monkeypatch.setattr(remote,'ipc_observation',observe)
    assert service._live_until(6) is False
    evidence=service.live_evidence
    assert evidence['phase']=='deadline' and evidence['failure_kind']=='predicate_deadline'
    assert 'terminal_invalid_events' in evidence['failure'] and 'observer_process' not in evidence['failure']
    assert {p['predicate'] for p in evidence['failed_predicates']} >= {
        'terminal_invalid_events','terminal_processing_discarded','collector_subscriber_send_timeouts','constituent_fresh_count'}
    assert evidence['observer_budget']['phase']=='not_started_budget'
    assert len(evidence['rejections'])==1 and evidence['ipc_probe']==sample


def test_ordinary_retry_from_completed_failed_live_cutover_preserves_every_journal(tmp_path,monkeypatch):
    p,state,_,_=host(tmp_path,monkeypatch,active=False,terminal=True)
    p['revision']='bb9402981fadfb06113f00c840cc523acfe6bd0b'
    journal=Path(remote.STAGING)/'failed-ordinary'/'transaction.json'; journal.parent.mkdir()
    record=dict(revision=p['revision'],plan=p,status='rolled_back_degraded',resume_acquisition=False,
                live_installation=True,acceptance=dict(failure='strict live predicates failed'))
    journal.write_text(json.dumps(record)); preserved=journal.read_bytes()
    item=dict(revision=p['revision'],plan=p,journal=str(journal))
    state.update(last_result='FAILED_ROLLED_BACK',pending=dict(item),installation=dict(item,status='FAILED',used=True))
    monkeypatch.setattr(remote,'preflight',Mock()); monkeypatch.setattr(remote.os,'chown',Mock(),raising=False)
    result=remote.prepare_installation(dict(revision='c'*40),dict(state_file=str(tmp_path/'state.json')),p,state)
    ticket=state['installation']
    assert result['baseline']=='inactive_collector' and not ticket['baseline']['resume_acquisition']
    assert ticket['baseline']['lock_holders']==[] and not ticket['used'] and 'nonce' not in ticket
    assert journal.read_bytes()==preserved
    archived=json.loads(Path(ticket['archive']).read_text())
    assert archived['installation']['used'] is True and archived['pending']['journal']==str(journal)
