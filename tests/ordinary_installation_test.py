"""The ordinary command installs from reviewed stopped/active/rollback states."""
import copy
import hashlib
import json
from pathlib import Path
import time
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from tools.ops import unified_deploy as local, unified_deploy_remote as remote, unified_release as release
from tests.unified_release_test import plan, Services


def host(tmp_path,monkeypatch,active=False,terminal=True):
    root=tmp_path/'staging'; root.mkdir()
    proc=tmp_path/'proc'; (proc/'net').mkdir(parents=True)
    units=tmp_path/'units'; units.mkdir()
    monkeypatch.setattr(remote,'STAGING',str(root)); monkeypatch.setattr(remote,'UNIT_ROOT',units)
    p=plan(); lock=tmp_path/'original.lock'; lock.touch(); p['paths']['COLLECTOR_LOCK_FILE']=str(lock)
    p['baseline_paths']['COLLECTOR_LOCK_FILE']=str(lock)
    revision='b'*40
    states={n:dict(active='inactive',enabled='disabled') for n in remote.SERVICES}
    states[remote.SERVICES[3]]['enabled']='enabled'; states[remote.SERVICES[4]]['enabled']='enabled'
    pids={n:0 for n in remote.SERVICES}
    cwd={}
    for role,enabled,pid,name in [('collector',active,10,remote.SERVICES[3]),('terminal',terminal,20,remote.SERVICES[4])]:
        directory=root/revision/role; directory.mkdir(parents=True)
        (directory/'RELEASE.json').write_text(json.dumps(dict(revision=revision,role=role)))
        (units/name).write_text('Reviewed unit '+role)
        if enabled:
            states[name]['active']='active'; pids[name]=pid; cwd[name]=directory
            entry=proc/str(pid); entry.mkdir(); (entry/'cwd').mkdir()
            (entry/'cwd'/'RELEASE.json').write_text(json.dumps(dict(revision=revision,role=role)))
            (entry/'stat').write_text(str(pid)+' (python) '+' '.join(['0']*19+['100']))
    raw='header\n'
    if active: raw+='0: 0 0 00010000 0001 01 10 /run/niftyflow-feed/market.sock\n'
    (proc/'net/unix').write_text(raw)
    def path(value):
        value=str(value)
        return proc if value=='/proc' else proc/value[6:] if value.startswith('/proc/') else Path(value)
    monkeypatch.setattr(remote,'Path',path)
    original_resolve=Path.resolve
    def resolve(value,**kwargs):
        for name,pid in pids.items():
            if pid and value==proc/str(pid)/'cwd': return cwd[name]
        return original_resolve(value,**kwargs)
    monkeypatch.setattr(Path,'resolve',resolve)
    user=SimpleNamespace(pw_uid=proc.stat().st_uid,pw_gid=1)
    monkeypatch.setattr(remote,'pwd',SimpleNamespace(getpwnam=lambda n:user))
    monkeypatch.setattr(remote,'fcntl',SimpleNamespace(flock=Mock(),LOCK_EX=1,LOCK_NB=2,LOCK_UN=4))
    monkeypatch.setattr(remote,'service_states',Mock(side_effect=lambda:copy.deepcopy(states)))
    def command(args,**kw):
        if args[4]=='MainPID': return str(pids[args[2]])
        if args[4]=='WorkingDirectory': return str(cwd[args[2]])
        if args[4]=='ExecStart':
            role='collector' if args[2]==remote.SERVICES[3] else 'terminal'
            return str(cwd[args[2]]/('.venv-'+role)/'bin')+'/python '+(str(cwd[args[2]]/'collectors/dhan_depth_collector.py') if role=='collector' else 'backend.app:app')
        return ''
    monkeypatch.setattr(remote,'command',command)
    monkeypatch.setattr(remote,'process_sockets',lambda pid:['socket:[10]'] if pid==10 else [])
    monkeypatch.setattr(remote,'singleton_holders',Mock(side_effect=lambda *a:[10] if active else []))
    monkeypatch.setattr(remote,'no_dhan_socket_owner',Mock())
    monkeypatch.setattr(remote,'check_process_owners',Mock())
    monkeypatch.setattr(release,'verify_lock_identity',Mock())
    state=dict(deployment=dict(revision=revision,status='DEPLOYED_AWAITING_LIVE_VALIDATION'))
    return p,state,states,pids


@pytest.mark.parametrize('active,terminal,kind',[(True,True,'active_unified'),(True,False,'active_unified'),
    (False,True,'inactive_collector'),(False,False,'clean_installation')])
def test_supported_states_do_not_require_a_healthy_ui(tmp_path,monkeypatch,active,terminal,kind):
    p,state,_,_=host(tmp_path,monkeypatch,active,terminal)
    proof=remote.installation_baseline({},p,state)
    assert proof['kind']==kind and not proof['resume_acquisition']
    remote.no_dhan_socket_owner.assert_called_once()


@pytest.mark.parametrize('fault',['lock','unknown_process','unknown_tls','service_pid','unknown_revision','ambiguous'])
def test_ambiguous_ownership_is_refused(tmp_path,monkeypatch,fault):
    p,state,states,pids=host(tmp_path,monkeypatch)
    if fault=='lock': remote.singleton_holders.side_effect=lambda *a:[99]
    if fault=='unknown_process': remote.check_process_owners.side_effect=ValueError('unknown process')
    if fault=='unknown_tls': remote.no_dhan_socket_owner.side_effect=ValueError('unknown TLS owner')
    if fault=='service_pid': pids[remote.SERVICES[3]]=77
    if fault=='unknown_revision': state['deployment']['revision']='f'*40
    if fault=='ambiguous': states[remote.SERVICES[3]]['active']='activating'
    with pytest.raises(ValueError): remote.installation_baseline({},p,state)


def test_completed_degraded_transaction_is_retained_and_integrity_checked(tmp_path,monkeypatch):
    p,state,_,_=host(tmp_path,monkeypatch)
    journal=Path(remote.STAGING)/'old'/'transaction.json'; journal.parent.mkdir()
    record=dict(revision='c'*40,plan=p,status='rolled_back_degraded',emergency=True)
    journal.write_text(json.dumps(record)); raw=journal.read_bytes()
    state['emergency']=dict(revision='c'*40,plan=p,journal=str(journal),status='FAILED',used=True,mode='inactive')
    proof=remote.installation_baseline({},p,state)
    assert proof['journals'][str(journal)]==hashlib.sha256(raw).hexdigest()
    assert journal.read_bytes()==raw and state['emergency']['used'] is True
    record['status']='rollback_failed'; journal.write_text(json.dumps(record))
    with pytest.raises(ValueError,match='Unfinished'): remote.installation_baseline({},p,state)


def test_ordinary_preparation_archives_state_without_touching_services(tmp_path,monkeypatch):
    p,state,_,_=host(tmp_path,monkeypatch)
    before=copy.deepcopy(state)
    monkeypatch.setattr(release,'assert_after_market',Mock()); monkeypatch.setattr(remote,'preflight',Mock())
    monkeypatch.setattr(remote.os,'chown',Mock(),raising=False)
    settings=dict(state_file=str(tmp_path/'state.json'))
    result=remote.prepare_installation(dict(revision='a'*40),settings,p,state)
    ticket=state['installation']
    assert result['baseline']=='inactive_collector'
    assert json.loads(Path(ticket['archive']).read_text())==before
    assert 'nonce' not in ticket and not ticket['used']
    assert result['incoming'].startswith(str(Path(remote.STAGING)/('incoming-'+'a'*40+'-')))
    # Interrupted upload: same ordinary command can finish without directory edits.
    assert remote.prepare_installation(dict(revision='a'*40),settings,p,state)['incoming']==result['incoming']


def test_interrupted_staging_preserves_prior_attempt(tmp_path,monkeypatch):
    p,state,_,_=host(tmp_path,monkeypatch)
    monkeypatch.setattr(release,'assert_after_market',Mock()); monkeypatch.setattr(remote,'preflight',Mock())
    monkeypatch.setattr(remote.os,'chown',Mock(),raising=False)
    settings=dict(state_file=str(tmp_path/'state.json'))
    remote.prepare_installation(dict(revision='a'*40),settings,p,state)
    old=copy.deepcopy(state['installation'])
    (Path(old['root'])/'collector').mkdir()
    retained=Path(old['archive']).read_bytes()
    remote.prepare_installation(dict(revision='a'*40),settings,p,state)
    assert state['installation']['root']!=old['root']
    assert Path(old['archive']).read_bytes()==retained and (Path(old['root'])/'collector').exists()
    assert json.loads(Path(state['installation']['archive']).read_text())['installation']==old


def test_unused_prevalidated_staging_is_reused(tmp_path,monkeypatch):
    p,state,_,_=host(tmp_path,monkeypatch)
    monkeypatch.setattr(release,'assert_after_market',Mock()); monkeypatch.setattr(remote,'preflight',Mock())
    state['installation']=dict(status='PREVALIDATED',revision='a'*40,used=False,incoming='retained')
    assert remote.prepare_installation(dict(revision='a'*40),{},p,state)==dict(incoming='retained',staged=True)


@pytest.mark.parametrize('fault',['baseline','expired'])
def test_last_precheck_refuses_changed_baseline_or_expired_approval(tmp_path,monkeypatch,fault):
    p,state,_,_=host(tmp_path,monkeypatch)
    service=remote.ManagedServices(p,{},tmp_path)
    service.installation_previous=state
    service.installation_evidence=remote.installation_baseline({},p,state)
    service.approval_expires=time.time()+300
    if fault=='baseline': service.installation_evidence['pids'][remote.SERVICES[4]]=999
    else: service.approval_expires=0
    monkeypatch.setattr(release,'assert_after_market',Mock())
    with pytest.raises(ValueError,match='baseline changed|expired'): service.installation_precheck()


class Installed(Services):
    feed_state='MARKET_CLOSED'
    def __init__(self,active=False,fail=False):
        super().__init__(); self.states={remote.SERVICES[3]:active,remote.SERVICES[4]:True}; self.fail=fail
    def installation_precheck(self): self.calls.append(('precheck',None))
    def installation_restore_precheck(self,record): self.calls.append(('restore_precheck',None))
    def verify_stopped(self):
        assert not any(self.active(n) for n in remote.SERVICES)
        self.calls.append(('released',None))
    def snapshot_configuration(self,record): record['unit_backup']={'unit':'original'}
    def install_configuration(self,record): self.calls.append(('install',None))
    def restore_configuration(self,record): self.calls.append(('restore',None))
    def local_health(self): return not self.fail


def activation(tmp_path,monkeypatch,active=False,resume=False,fail=False):
    monkeypatch.setattr(release,'market_collection_hours',lambda:False)
    p=plan(); journal=tmp_path/'transaction.json'; archive=tmp_path/'prior-state.json'; archive.write_text('{}')
    proof=dict(pids={n:0 for n in remote.SERVICES},resume_acquisition=resume)
    proof['pids'][remote.SERVICES[4]]=20
    if active: proof['pids'][remote.SERVICES[3]]=10
    ticket=dict(revision=p['revision'],status='PREVALIDATED',nonce='fresh',used=False,expires=time.time()+300,
                archive=str(archive),archive_sha256=hashlib.sha256(archive.read_bytes()).hexdigest(),baseline=proof,
                plan=p,journal=str(journal))
    state=dict(installation=ticket); settings=dict(state_file=str(tmp_path/'state.json'))
    service=Installed(active,fail)
    monkeypatch.setattr(remote,'ManagedServices',lambda *a:service)
    for name in ('verify_staged_inputs','verify_lock_identity','assert_after_market'): monkeypatch.setattr(release,name,Mock())
    request=dict(revision=p['revision'],approval='cutover:'+p['revision'],nonce='fresh')
    return request,settings,p,state,service,journal


def test_inactive_installation_succeeds_after_hours_without_market_packets(tmp_path,monkeypatch):
    request,settings,p,state,s,j=activation(tmp_path,monkeypatch)
    result=remote.activate_installation(request,settings,p,state)
    assert result['state']=='DEPLOYED_AWAITING_LIVE_VALIDATION' and result['live_dhan_verified'] is False
    assert s.calls.index(('released',None))<s.calls.index(('start',p['collector_service']))
    assert s.calls.index(('install',None))<s.calls.index(('start',p['terminal_service']))
    assert state['installation']['used']
    with pytest.raises(ValueError,match='single-use'): remote.activate_installation(request,settings,p,state)


@pytest.mark.parametrize('fault',['wrong_revision','wrong_nonce','expired','used','emergency_approval','ordinary_env'])
def test_single_exact_fresh_approval_is_required(tmp_path,monkeypatch,fault):
    request,settings,p,state,s,_=activation(tmp_path,monkeypatch)
    if fault=='wrong_revision': request['revision']='b'*40
    if fault=='wrong_nonce': request['nonce']='wrong'
    if fault=='expired': state['installation']['expires']=0
    if fault=='used': state['installation']['used']=True
    if fault=='emergency_approval': request['approval']='emergency-recovery:'+p['revision']
    if fault=='ordinary_env':
        monkeypatch.setenv('NIFTYFLOW_DEPLOY_APPROVAL',request['approval']); request.pop('nonce')
    with pytest.raises(ValueError): remote.activate_installation(request,settings,p,state)
    assert not s.calls


@pytest.mark.parametrize('active,resume',[(False,False),(True,False),(True,True)])
def test_failure_restores_only_safe_acquisition_and_original_terminal(tmp_path,monkeypatch,active,resume):
    request,settings,p,state,s,j=activation(tmp_path,monkeypatch,active,resume,True)
    with pytest.raises(ValueError,match='FAILED_ROLLED_BACK'): remote.activate_installation(request,settings,p,state)
    assert s.active(p['collector_service']) is resume and s.active(p['terminal_service'])
    assert ('restore',None) in s.calls
    assert state['last_result']=='FAILED_ROLLED_BACK'
    assert json.loads(j.read_text())['resume_acquisition'] is resume


def test_market_hours_refuse_approval_without_interruption_warning(tmp_path,monkeypatch):
    request,settings,p,state,s,j=activation(tmp_path,monkeypatch,active=True)
    monkeypatch.setattr(release,'market_collection_hours',lambda:True)
    with pytest.raises(ValueError,match='INTERRUPT-LIVE'): remote.activate_installation(request,settings,p,state)
    assert not s.calls and not state['installation']['used']


@pytest.mark.parametrize('approved',[False,True])
@pytest.mark.parametrize('fail',[False,True])
def test_live_ordinary_transaction_requires_explicit_context_and_never_restarts_old(tmp_path,monkeypatch,approved,fail):
    request,settings,p,state,s,j=activation(tmp_path,monkeypatch,active=True,resume=True,fail=fail)
    monkeypatch.setattr(release,'market_collection_hours',lambda:True)
    monkeypatch.setattr(remote,'parquet_inventory',lambda settings:{'synthetic':{}})
    state['installation']['interruption']=True
    s.live_evidence=dict(phase='accepted' if not fail else 'deadline')
    if approved:
        request.update(interrupt_live=True,approval=request['approval']+' INTERRUPT-LIVE')
    if not approved:
        with pytest.raises(ValueError,match='INTERRUPT-LIVE'): remote.activate_installation(request,settings,p,state)
        assert not s.calls and not state['installation']['used']; return
    if fail:
        with pytest.raises(ValueError,match='FAILED_ROLLED_BACK'): remote.activate_installation(request,settings,p,state)
        assert not s.active(p['collector_service'])
        assert s.calls.count(('start',p['collector_service']))==1
    else:
        result=remote.activate_installation(request,settings,p,state)
        assert result['state']=='DEPLOYED_LIVE_VERIFIED' and result['live_dhan_verified']
    record=json.loads(j.read_text())
    assert record['resume_acquisition'] is False and record['cutover_gap']['research_continuity']=='PARTIAL'
    assert record['acceptance']==s.live_evidence and state['installation']['used']


def test_local_live_warning_and_exact_approval(monkeypatch,capsys):
    monkeypatch.setattr(local.sys,'stdin',SimpleNamespace(isatty=lambda:True))
    challenge=dict(nonce='fresh',interruption=True)
    monkeypatch.setattr('builtins.input',lambda prompt:'cutover:'+'a'*40+' fresh')
    with pytest.raises(ValueError,match='declined'): local.approve_installation('a'*40,challenge)
    monkeypatch.setattr('builtins.input',lambda prompt:'cutover:'+'a'*40+' fresh INTERRUPT-LIVE')
    assert local.approve_installation('a'*40,challenge)=='cutover:'+'a'*40+' INTERRUPT-LIVE'
    assert 'unavoidable research data gap' in capsys.readouterr().out


@pytest.mark.parametrize('fault',['ordinary_approval','nonce','expired','used'])
def test_live_approval_is_server_validated_and_single_use(tmp_path,monkeypatch,fault):
    request,settings,p,state,s,j=activation(tmp_path,monkeypatch,active=True)
    monkeypatch.setattr(release,'market_collection_hours',lambda:True)
    state['installation']['interruption']=True
    request.update(interrupt_live=True,approval=request['approval']+' INTERRUPT-LIVE')
    if fault=='ordinary_approval': request['approval']='cutover:'+p['revision']
    elif fault=='nonce': request['nonce']='old'
    elif fault=='expired': state['installation']['expires']=0
    else: state['installation']['used']=True
    with pytest.raises(ValueError,match='single-use'): remote.activate_installation(request,settings,p,state)
    assert not s.calls


@pytest.mark.parametrize('fault',[None,'core','equity','timeout'])
def test_live_writer_completion_proof_required(monkeypatch,tmp_path,fault):
    s=remote.ManagedServices(plan(),{},tmp_path); s.last_stopped_collector=123; s.interruption_started=100
    core='All core Parquet writers drained before singleton lock release'
    equity='Equity writer shutdown: pending=0 drops=0 errors=0 alive=False'
    logs=('' if fault=='core' else core)+'\n'+('' if fault=='equity' else equity)
    monkeypatch.setattr(remote,'command',lambda args:('timeout' if fault=='timeout' else 'success') if args[0]=='systemctl' else logs)
    if fault:
        with pytest.raises(ValueError,match='writer completion'): s.verify_writer_completion()
    else: s.verify_writer_completion()


@pytest.mark.parametrize('accepted',[False,True])
def test_ordinary_live_acceptance_reuses_strict_validator(monkeypatch,tmp_path,accepted):
    service=remote.ManagedServices(plan(),{},tmp_path)
    service.live_installation=True; service.interruption_started=100; service.parquet_before={'prior':{}}
    validator=SimpleNamespace(local_health=lambda:accepted,live_evidence=dict(failure='stale market data'),feed_state='RECEIVING')
    factory=Mock(return_value=validator); monkeypatch.setattr(remote,'EmergencyServices',factory)
    assert service.local_health() is accepted
    assert factory.call_args.args[-1]=={'inactive':True}
    assert validator.started==100 and validator.before=={'prior':{}}
    assert service.live_evidence==validator.live_evidence
    if not accepted: assert service.last_health_failure=='stale market data'


def test_ordinary_approval_ignores_reusable_environment(monkeypatch):
    monkeypatch.setenv('NIFTYFLOW_DEPLOY_APPROVAL','cutover:'+'a'*40)
    monkeypatch.setattr(local.sys,'stdin',SimpleNamespace(isatty=lambda:False))
    with pytest.raises(ValueError,match='rerun|Rerun'): local.approve_installation('a'*40,dict(nonce='fresh'))


@pytest.mark.parametrize('fault',[None,'invalid_events','callback_errors','processing_overflows','unfinished_processing','slow_callbacks','max_callback_ms','collector_stale','collector_loss'])
def test_closed_installation_needs_healthy_control_not_market_packets(fault):
    health=dict(feed_source='local',market_open=False,session='closed',local_feed=dict(ready=False,
        upstream_ts_ms=time.time()*1000,collector_metrics_current=True,collector={}))
    if fault=='collector_stale': health['local_feed']['collector_metrics_current']=False
    elif fault=='collector_loss': health['local_feed']['collector']['subscriber_drops']=1
    elif fault: health['local_feed'][fault]=2501 if fault=='max_callback_ms' else 1
    if fault:
        with pytest.raises(ValueError): remote.validate_installation_health(health)
    else: assert remote.validate_installation_health(health)=='MARKET_CLOSED'
