"""Inactive degraded recovery contracts; synthetic files/processes only."""
import copy
import hashlib
import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from tools.ops import unified_deploy_remote as remote, unified_release as release
from tools.ops import unified_deploy as local
from tests.emergency_recovery_test import EmergencyFake, transaction_mocks, live
from tests.unified_release_test import plan
from tests.emergency_terminal_test import staged


def baseline(tmp_path, monkeypatch):
    monkeypatch.setattr(remote,'STAGING',str(tmp_path))
    revision='b'*40
    journal=tmp_path/revision/'transaction.json'; journal.parent.mkdir()
    states={n:dict(active='inactive',enabled='disabled') for n in remote.SERVICES}
    states[remote.SERVICES[3]]['enabled']='enabled'
    states[remote.SERVICES[4]]=dict(active='active',enabled='enabled')
    record=dict(status='rolled_back_degraded',emergency=True,revision=revision,plan=plan(),
                unit_backup={'old':'unit'},unit_metadata={},enabled_states=states)
    journal.write_text(json.dumps(record))
    state=dict(last_result='EMERGENCY_ROLLED_BACK_DEGRADED',deployment={'revision':'c'*40},
               emergency=dict(status='FAILED',used=True,revision=revision,journal=str(journal),plan=plan(),
                              evidence={'identity':dict(revision='c'*40,cwd='/old')}))
    state['emergency']['evidence'].update(no_market_progress=True,observed_seconds=70,samples=6,errors={'mapping_failures':4})
    record['emergency_evidence']=copy.deepcopy(state['emergency']['evidence'])
    journal.write_text(json.dumps(record))
    return state,record,journal


def test_completed_failed_transaction_and_consumed_approval_are_retained(tmp_path,monkeypatch):
    state,record,journal=baseline(tmp_path,monkeypatch)
    original=journal.read_bytes()
    archive=tmp_path/'reconciled.json'; remote.save(archive,state)
    reference=dict(path=str(archive),sha256=hashlib.sha256(archive.read_bytes()).hexdigest(),
                   journal_sha256=hashlib.sha256(original).hexdigest())
    new=dict(emergency=dict(mode='inactive',reconciliation=reference))
    assert remote.degraded_record(new)[1]['used'] is True
    assert journal.read_bytes()==original
    journal.write_text(json.dumps({**record,'extra':'changed'}))
    with pytest.raises(ValueError,match='journal changed'): remote.degraded_record(new)
    archive.write_text('{}')
    with pytest.raises(ValueError,match='evidence changed'): remote.degraded_record(new)


@pytest.mark.parametrize('fault',['pending','unused','journal_status','plan','missing_snapshot','missing_failure_proof'])
def test_unresolved_or_mismatched_failed_transaction_is_not_reconciled(tmp_path,monkeypatch,fault):
    state,record,journal=baseline(tmp_path,monkeypatch)
    if fault=='pending': state['last_result']='CUTOVER_PENDING'
    if fault=='unused': state['emergency']['used']=False
    if fault=='journal_status': record['status']='rollback_failed'
    if fault=='plan': record['plan']={}
    if fault=='missing_snapshot': record.pop('unit_backup')
    if fault=='missing_failure_proof': record.pop('emergency_evidence')
    journal.write_text(json.dumps(record))
    with pytest.raises(ValueError): remote.degraded_record(state)


def inactive_mocks(tmp_path,monkeypatch):
    state,record,journal=baseline(tmp_path,monkeypatch)
    monkeypatch.setattr(remote,'require_emergency_window',Mock())
    monkeypatch.setattr(remote.release,'verify_lock_identity',Mock())
    monkeypatch.setattr(remote,'check_process_owners',Mock())
    monkeypatch.setattr(remote,'service_states',Mock(return_value=record['enabled_states']))
    monkeypatch.setattr(remote,'singleton_holders',Mock(return_value=[]))
    monkeypatch.setattr(remote,'no_dhan_socket_owner',Mock(return_value={'dhan_owners':0}))
    monkeypatch.setattr(remote,'fcntl',SimpleNamespace(flock=Mock(),LOCK_EX=1,LOCK_NB=2,LOCK_UN=4))
    monkeypatch.setattr(remote.ManagedServices,'snapshot_configuration',lambda self,r:r.update(copy.deepcopy(record)))
    proc=tmp_path/'proc'; (proc/'net').mkdir(parents=True)
    (proc/'net/unix').write_text('header\n')
    terminal=proc/'123/cwd'; terminal.mkdir(parents=True)
    (terminal/'RELEASE.json').write_text(json.dumps(dict(role='terminal',revision='c'*40)))
    (proc/'123/stat').write_text('123 (python) '+' '.join(['0']*19+['100']))
    monkeypatch.setattr(remote,'Path',lambda p:proc/str(p)[6:] if str(p).startswith('/proc/') else Path(p))
    def command(args):
        if 'WorkingDirectory' in args: return str(terminal)
        return '123' if args[2]==remote.SERVICES[4] else '0'
    monkeypatch.setattr(remote,'command',command)
    lock=tmp_path/'lock'; lock.touch()
    p=plan(); p['paths']['COLLECTOR_LOCK_FILE']=str(lock)
    return state,p,record


def test_inactive_baseline_eligible_without_restarting_failed_collector(tmp_path,monkeypatch):
    state,p,record=inactive_mocks(tmp_path,monkeypatch)
    evidence=remote.inactive_failure({},p,state)
    assert evidence['inactive'] and evidence['identity']['pid']==0
    assert evidence['failed_revision']=='b'*40
    assert state['emergency']['used'] is True


@pytest.mark.parametrize('fault',['healthy_collector','lock','unknown_socket','ambiguous','unit_changed','enabled_changed'])
def test_inactive_recovery_fails_closed(tmp_path,monkeypatch,fault):
    state,p,record=inactive_mocks(tmp_path,monkeypatch)
    if fault=='healthy_collector':
        monkeypatch.setattr(remote,'command',lambda args:'42')
    if fault=='lock': remote.singleton_holders.return_value=[99]
    if fault=='unknown_socket': remote.no_dhan_socket_owner.side_effect=ValueError('unknown socket owner')
    if fault=='ambiguous': record['enabled_states'][remote.SERVICES[3]]['active']='activating'
    if fault=='unit_changed':
        monkeypatch.setattr(remote.ManagedServices,'snapshot_configuration',lambda self,r:r.update(unit_backup={}))
    if fault=='enabled_changed': record['enabled_states'][remote.SERVICES[0]]['enabled']='enabled'
    with pytest.raises(ValueError): remote.inactive_failure({},p,state)


@pytest.mark.parametrize('failure',[None,RuntimeError,KeyboardInterrupt])
def test_inactive_transaction_stages_both_roles_and_restores_safe_baseline(tmp_path,monkeypatch,failure):
    transaction_mocks(monkeypatch)
    p=plan(); services=EmergencyFake(); services.keep_terminal=False
    services.evidence={'inactive':True}; services.states[p['collector_service']]=False
    if failure: services.local_health=Mock(side_effect=failure())
    journal=tmp_path/'journal'
    if failure:
        with pytest.raises(failure):
            release.transition(p,'emergency-recovery','emergency-recovery:'+p['revision'],journal,services)
        assert not services.active(p['collector_service']) and services.active(p['terminal_service'])
        assert json.loads(journal.read_text())['status']=='rolled_back_degraded'
    else:
        assert release.transition(p,'emergency-recovery','emergency-recovery:'+p['revision'],journal,services)['status']=='emergency_live_verified'
    assert services.calls.index(('install',None))<services.calls.index(('start',p['collector_service']))
    release.verify_staged_inputs.assert_called_once()


@pytest.mark.parametrize('key,value',[('slow_callbacks',1),('invalid_events',1),('subscriber_drops',1),('max_callback_ms',49830)])
def test_fresh_events_do_not_mask_callback_or_integrity_failures(key,value):
    sample,health,market=live(); health['local_feed'][key]=value
    with pytest.raises(ValueError,match='callback budget'): remote.validate_live_sample(sample,health,market)


def test_prepare_archives_before_new_ticket_and_never_reuses_failed_approval(tmp_path,monkeypatch):
    state,record,journal=baseline(tmp_path,monkeypatch); original=copy.deepcopy(state)
    monkeypatch.setattr(remote,'preflight',Mock())
    monkeypatch.setattr(remote,'inactive_failure',Mock(return_value=dict(failed_revision='b'*40,
        identity={'revision':'c'*40},journal_sha256=hashlib.sha256(journal.read_bytes()).hexdigest())))
    monkeypatch.setattr(remote.os,'chown',Mock(),raising=False)
    monkeypatch.setattr(remote,'pwd',SimpleNamespace(getpwnam=lambda n:SimpleNamespace(pw_uid=1,pw_gid=1)))
    settings=dict(state_file=str(tmp_path/'state.json'))
    remote.prepare_inactive({'revision':'a'*40},settings,plan(),state)
    archive=Path(state['emergency']['reconciliation']['path'])
    assert json.loads(archive.read_text())==original
    assert state['emergency']['used'] is False and 'nonce' not in state['emergency']
    assert json.loads(journal.read_text())==record
    with pytest.raises(ValueError,match='no automatic repeat'):
        remote.prepare_inactive({'revision':'a'*40},settings,plan(),state)


def test_interrupted_reconciliation_archive_is_not_overwritten(tmp_path,monkeypatch):
    state,_,_=baseline(tmp_path,monkeypatch)
    archive=tmp_path/('reconciled-'+'a'*40+'.json'); archive.write_text('retained evidence')
    monkeypatch.setattr(remote,'preflight',Mock())
    monkeypatch.setattr(remote,'inactive_failure',Mock(return_value=dict(failed_revision='b'*40,identity={'revision':'c'*40})))
    with pytest.raises(ValueError,match='Existing reconciliation'):
        remote.prepare_inactive({'revision':'a'*40},{},plan(),state)
    assert archive.read_text()=='retained evidence'


def test_inactive_resume_revalidates_zero_owner_evidence_and_rotates_expired_nonce(tmp_path,monkeypatch):
    state,settings,calls=staged(tmp_path,monkeypatch)
    state['emergency'].update(mode='inactive',expires=0)
    monkeypatch.setattr(remote,'inactive_failure',Mock(return_value={'inactive':True}))
    result=remote.resume_emergency({'revision':'a'*40},settings,plan(),state)
    assert result['nonce']!='old-server-nonce'
    remote.inactive_failure.assert_called_once()
    assert 'sustained-failure' not in calls


@pytest.mark.parametrize('owner',['dhan','python','unattributed','safe','dns_failure','candidate'])
def test_socket_audit_rejects_unknown_upstream_owners(tmp_path,monkeypatch,owner):
    proc=tmp_path/'proc'; (proc/'net').mkdir(parents=True)
    # Kernel IPv4 hex is little endian: 1.2.3.4.
    (proc/'net/tcp').write_text('header\n0: 00000000:1234 04030201:01BB 01 0 0 0 0 0 77\n')
    (proc/'net/tcp6').write_text('header\n')
    (proc/'7').mkdir()
    monkeypatch.setattr(remote,'Path',lambda p:proc if str(p)=='/proc' else proc/str(p)[6:] if str(p).startswith('/proc/') else Path(p))
    monkeypatch.setattr(remote.socket,'getaddrinfo',Mock(return_value=[(None,None,None,None,('1.2.3.4' if owner in ('dhan','candidate') else '5.6.7.8',443))]))
    if owner=='dns_failure': remote.socket.getaddrinfo.side_effect=OSError('DNS unavailable')
    monkeypatch.setattr(remote,'process_sockets',lambda pid:[] if owner=='unattributed' else ['socket:[77]'])
    def process_owners(connections):
        return {key:([] if owner=='unattributed' else [dict(pid=7,executable='/usr/bin/python3' if owner in ('python','candidate') else '/usr/sbin/tailscaled',
            cgroup='0::/system.slice/tailscaled.service',units=['tailscaled.service'],
            native_service=owner not in ('python','candidate'),acquisition_hint=False)]) for key in connections}
    monkeypatch.setattr(remote,'tls_process_owners',process_owners)
    if owner in ('safe','candidate'): assert remote.no_dhan_socket_owner(7 if owner=='candidate' else None)['dhan_owners']==0
    else:
        with pytest.raises((ValueError,OSError)): remote.no_dhan_socket_owner()


def test_operator_command_stages_then_requests_fresh_local_approval(tmp_path,monkeypatch):
    calls=[]; revision='a'*40
    monkeypatch.setattr(local,'configuration',lambda p:{'staging_root':remote.STAGING,'ssh_host':'alias'})
    monkeypatch.setattr(local,'verify_local',lambda:calls.append('tests'))
    monkeypatch.setattr(local.shutil,'which',lambda t:t)
    monkeypatch.setattr(local.tempfile,'mkdtemp',lambda **kw:str(tmp_path))
    monkeypatch.setattr(release,'package',lambda *a:[dict(role=r,revision=revision,archive=r+'.tar') for r in ('collector','terminal')])
    monkeypatch.setattr(local,'run',lambda *a,**kw:calls.append('upload'))
    def api(config,action,**values):
        calls.append(action)
        if action=='inactive-recovery-prepare': return {'incoming':remote.STAGING+'/incoming-'+revision}
        if action=='emergency-stage': return {'nonce':'brand-new'}
        if action=='emergency-activate':
            assert values==dict(revision=revision,approval='emergency-recovery:'+revision,nonce='brand-new')
        return {}
    monkeypatch.setattr(local,'remote',api)
    monkeypatch.setattr(local.sys,'stdin',SimpleNamespace(isatty=lambda:True))
    monkeypatch.setenv('NIFTYFLOW_DEPLOY_APPROVAL','cutover:'+revision)
    def answer(prompt):
        calls.append('local-approval'); return 'emergency-recovery:'+revision+' brand-new'
    monkeypatch.setattr('builtins.input',answer)
    local.main(['--emergency-recover-inactive'])
    assert calls==['tests','preflight','inactive-recovery-prepare',*['upload']*4,
                   'emergency-stage','local-approval','emergency-activate']
