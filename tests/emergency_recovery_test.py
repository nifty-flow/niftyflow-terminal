"""Emergency transactions: synthetic services/IPC only, no broker or Oracle."""
import copy
import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock
import time

import pytest

from tools.ops import unified_deploy as local, unified_deploy_remote as remote, unified_release as release
from tests.unified_release_test import plan, Services


def identity():
    return dict(revision='b'*40,pid=99,start='100',cwd='/old',pids={n:99 if n==remote.SERVICES[3] else 0 for n in remote.SERVICES},
        starts={remote.SERVICES[3]:'100'},services={n:dict(active='active' if n==remote.SERVICES[3] else 'inactive',enabled='disabled') for n in remote.SERVICES},
        sockets=['socket:[123]'],lock_holders=[99])


def failed_sample():
    return dict(counts={},control={'state':'STALE'})


def failure_mocks(monkeypatch,sample=None):
    monkeypatch.setattr(remote,'require_emergency_window',Mock())
    clock=[0.0]
    monkeypatch.setattr(remote.time,'monotonic',lambda:clock[0])
    monkeypatch.setattr(remote.time,'sleep',lambda n:clock.__setitem__(0,clock[0]+n))
    monkeypatch.setattr(remote,'collector_identity',Mock(side_effect=lambda *a:identity()))
    monkeypatch.setattr(remote,'check_ipc',Mock())
    monkeypatch.setattr(remote,'ipc_observation',Mock(return_value=sample or failed_sample()))
    monkeypatch.setattr(remote,'collector_errors',Mock(return_value={'mapping_failures':2}))
    monkeypatch.setattr(remote,'get_json',Mock(side_effect=OSError('synthetic UI unavailable')))
    return dict(deployment=dict(status='DEPLOYED_AWAITING_LIVE_VALIDATION',revision='b'*40)),clock


@pytest.mark.parametrize('ui_unavailable',[True,False])
def test_healthy_collector_refused_even_if_ui_down(monkeypatch,ui_unavailable):
    state,_=failure_mocks(monkeypatch,dict(counts={'futures':1},control={'state':'STALE'}))
    monkeypatch.setattr(remote,'get_json',Mock(side_effect=OSError('UI down') if ui_unavailable else None))
    with pytest.raises(ValueError,match='progress'): remote.emergency_failure({},plan(),state)
    remote.get_json.assert_not_called()


def test_sustained_failed_collector_is_eligible(monkeypatch):
    state,clock=failure_mocks(monkeypatch)
    evidence=remote.emergency_failure({},plan(),state)
    assert clock[0]>=60 and evidence['samples']>=7 and evidence['no_market_progress']
    assert evidence['identity']['revision']=='b'*40


@pytest.mark.parametrize('fault',['missing_error','missing_control','identity_change','unknown_lock'])
def test_ambiguous_or_unproven_failure_refused(monkeypatch,fault):
    state,_=failure_mocks(monkeypatch)
    if fault=='missing_error': remote.collector_errors.return_value={'mapping_failures':0}
    if fault=='missing_control': remote.ipc_observation.return_value={'counts':{}}
    if fault=='identity_change': remote.collector_identity.side_effect=[identity(),{**identity(),'pid':100}]
    if fault=='unknown_lock': remote.collector_identity.side_effect=ValueError('unknown singleton lock holder')
    with pytest.raises(ValueError): remote.emergency_failure({},plan(),state)


def live():
    now=time.time()*1000
    metrics=dict(equity_fresh_count=50,equity_ages_ms={str(i):100 for i in range(50)})
    sample=dict(counts={'depth':3,'futures':2,'spot':2,'equity_quote':10},sides=['bid','ask'],
        stamps={k:now for k in ('depth','futures','spot')},control=dict(state='RECEIVING',collector=metrics),
        ids={'depth':['42',2],'futures':['42',2],'spot':['13',0]})
    health=dict(feed_source='local',market_open=True,local_feed=dict(ready=True,upstream_state='RECEIVING',upstream_ts_ms=now,
        source_timestamps_ms={k:now for k in ('depth','futures','spot')}))
    return sample,health,{'timestamp_ms':now}


def test_live_data_acceptance_success():
    remote.validate_live_sample(*live())


@pytest.mark.parametrize('fault',['stale','control_only','no_spot','bad_depth','coverage','writer','closed','api','identity'])
def test_live_acceptance_requires_real_fresh_data(fault):
    sample,health,market=live()
    if fault=='stale': sample['stamps']['futures']-=10000
    if fault=='control_only': sample['counts']={}
    if fault=='no_spot': sample['counts']['spot']=0
    if fault=='bad_depth': sample['sides']=['bid']
    if fault=='coverage': sample['control']['collector']['equity_fresh_count']=49
    if fault=='writer': sample['control']['collector']['equity_writer_errors']=1
    if fault=='closed': health['market_open']=False
    if fault=='api': market['timestamp_ms']-=5000
    if fault=='identity': sample['ids']['spot']=['999',0]
    with pytest.raises(ValueError): remote.validate_live_sample(sample,health,market)


class EmergencyFake(Services):
    keep_terminal=True
    def __init__(self,fail=False):
        super().__init__(); self.states={remote.SERVICES[3]:True,remote.SERVICES[4]:True}; self.health_ok=not fail
    def emergency_precheck(self): self.calls.append(('precheck',None))
    def verify_stopped(self):
        assert not self.active(remote.SERVICES[3])
        self.calls.append(('released',None))
    def verify_preserved_terminal(self,record): assert self.active(remote.SERVICES[4])
    def snapshot_configuration(self,record): record['unit_backup']={'synthetic':'original'}
    def install_configuration(self,record): self.calls.append(('install',None))
    def restore_configuration(self,record): self.calls.append(('restore',None))
    def local_health(self): return self.health_ok


def transaction_mocks(monkeypatch):
    monkeypatch.setattr(release,'verify_lock_identity',Mock())
    monkeypatch.setattr(release,'verify_staged_inputs',Mock())
    monkeypatch.setattr(release,'assert_after_market',Mock(side_effect=ValueError('market hours')))


def test_emergency_success_preserves_terminal_and_stops_before_start(tmp_path,monkeypatch):
    transaction_mocks(monkeypatch); p=plan(); p['after_market_approved']=False; services=EmergencyFake()
    result=release.transition(p,'emergency-recovery','emergency-recovery:'+p['revision'],tmp_path/'journal',services)
    assert result['emergency'] and result['keep_terminal']
    assert ('stop',p['terminal_service']) not in services.calls
    assert services.calls.index(('released',None)) < services.calls.index(('start',p['collector_service']))
    release.assert_after_market.assert_not_called()


@pytest.mark.parametrize('interrupted',[False,True])
def test_failed_and_interrupted_transactions_rollback_without_restarting_failed_collector(tmp_path,monkeypatch,interrupted):
    transaction_mocks(monkeypatch); p=plan(); services=EmergencyFake(fail=True); journal=tmp_path/'journal'
    if interrupted:
        services.local_health=Mock(side_effect=KeyboardInterrupt())
    with pytest.raises((RuntimeError,KeyboardInterrupt)):
        release.transition(p,'emergency-recovery','emergency-recovery:'+p['revision'],journal,services)
    record=json.loads(journal.read_text()); assert record['status']=='rolled_back_degraded'
    assert not services.active(p['collector_service']) and services.active(p['terminal_service'])
    assert services.calls.count(('start',p['collector_service']))==1
    release.transition(p,'rollback','rollback:'+p['revision'],journal,services)
    assert not services.active(p['collector_service'])


def test_ordinary_market_hours_guard_unchanged(tmp_path,monkeypatch):
    transaction_mocks(monkeypatch)
    with pytest.raises(ValueError,match='market hours'):
        release.transition(plan(),'cutover','cutover:'+'a'*40,tmp_path/'journal',EmergencyFake())


@pytest.mark.parametrize('fault',['cutover','wrong_revision','wrong_nonce','expired','used'])
def test_fresh_action_revision_specific_ticket_required(tmp_path,monkeypatch,fault):
    ticket=dict(status='PREVALIDATED',revision='a'*40,nonce='fresh',expires=time.time()+300,used=False)
    state={'emergency':ticket}; request=dict(revision='a'*40,nonce='fresh',approval='emergency-recovery:'+'a'*40)
    if fault=='cutover': request['approval']='cutover:'+'a'*40
    if fault=='wrong_revision': request['revision']='c'*40
    if fault=='wrong_nonce': request['nonce']='old'
    if fault=='expired': ticket['expires']=time.time()-1
    if fault=='used': ticket['used']=True
    forbidden=Mock(side_effect=AssertionError('no service action before approval'))
    monkeypatch.setattr(remote,'emergency_failure',forbidden)
    with pytest.raises(ValueError,match='single-use'): remote.activate_emergency(request,{},plan(),state)
    forbidden.assert_not_called()


def test_ticket_consumed_even_if_baseline_recovers_before_cutover(tmp_path,monkeypatch):
    state=dict(emergency=dict(status='PREVALIDATED',revision='a'*40,nonce='fresh',expires=time.time()+300,used=False))
    monkeypatch.setattr(remote,'emergency_failure',Mock(side_effect=ValueError('healthy now')))
    with pytest.raises(ValueError,match='healthy now'):
        remote.activate_emergency(dict(revision='a'*40,nonce='fresh',approval='emergency-recovery:'+'a'*40),
                                  {'state_file':str(tmp_path/'state')},plan(),state)
    assert json.loads((tmp_path/'state').read_text())['emergency']['used'] is True


def test_interactive_emergency_approval_ignores_saved_approvals(monkeypatch):
    monkeypatch.setenv('NIFTYFLOW_DEPLOY_APPROVAL','emergency-recovery:'+'a'*40)
    monkeypatch.setattr(local.sys,'stdin',SimpleNamespace(isatty=lambda:False))
    with pytest.raises(ValueError,match='interactive'): local.approve_emergency('emergency-recovery','a'*40,{'nonce':'n'})
    monkeypatch.setattr(local.sys,'stdin',SimpleNamespace(isatty=lambda:True))
    monkeypatch.setattr('builtins.input',lambda _: 'emergency-recovery:'+'a'*40+' n')
    assert local.approve_emergency('emergency-recovery','a'*40,{'nonce':'n'})=='emergency-recovery:'+'a'*40


def test_parquet_progress_refuses_truncation_or_replacement():
    before={k:{'/old/'+k:[1,100,1]} for k in ('depth_200','futures_full','spot')}
    after=copy.deepcopy(before)
    assert not remote.parquet_advanced(before,after)
    for k in after: after[k]['/new/'+k]=[2,50,2]
    assert remote.parquet_advanced(before,after)
    after['spot']['/old/spot'][1]=1
    with pytest.raises(ValueError,match='truncated'): remote.parquet_advanced(before,after)


@pytest.mark.parametrize('action',['emergency-prepare','receive','deploy'])
def test_concurrent_emergency_deployment_refused(tmp_path,monkeypatch,action):
    monkeypatch.setattr(remote,'require_controller',Mock())
    monkeypatch.setattr(remote,'STAGING',str(tmp_path))
    monkeypatch.setattr(remote,'public_config',lambda path: {'plan_template':'/layout','state_file':str(tmp_path/'state')})
    monkeypatch.setattr(remote,'fcntl',SimpleNamespace(LOCK_EX=1,LOCK_NB=2,
        flock=Mock(side_effect=BlockingIOError('transaction already locked'))))
    forbidden=Mock(side_effect=AssertionError('must not inspect/start service'))
    monkeypatch.setattr(remote,'emergency_failure',forbidden)
    with pytest.raises(BlockingIOError):
        remote.entry(dict(staging=str(tmp_path),config='/config',action=action,revision='a'*40))
    forbidden.assert_not_called()


def test_ipc_listener_identity_excludes_accepted_connections():
    table='Num RefCount Protocol Flags Type St Inode Path\n'
    table+='1: 2 0 00010000 0001 01 123 /run/niftyflow-feed/market.sock\n'
    table+='2: 3 0 00000000 0001 03 456 /run/niftyflow-feed/market.sock\n'
    assert remote.ipc_listeners(table)==['123']


def test_unknown_singleton_owner_blocks_replacement(monkeypatch):
    service=object.__new__(remote.EmergencyServices); service.plan=plan()
    service.evidence={'identity':{**identity(),'pid':99999999}}
    monkeypatch.setattr(service,'active',lambda n:False)
    monkeypatch.setattr(remote,'command',lambda a:'0')
    monkeypatch.setattr(release,'verify_lock_identity',Mock())
    monkeypatch.setattr(remote,'check_process_owners',Mock())
    monkeypatch.setattr(remote,'singleton_holders',lambda p:[666])
    with pytest.raises(ValueError,match='still held'): service.verify_stopped()


@pytest.mark.parametrize('fresh',[True,False])
@pytest.mark.parametrize('inactive',[True,False])
def test_actual_emergency_acceptance_loop_requires_live_progress(monkeypatch,fresh,inactive):
    service=object.__new__(remote.EmergencyServices); service.plan=plan(); service.settings={}
    service.evidence={'inactive':inactive}
    monkeypatch.setattr(remote,'no_dhan_socket_owner',Mock())
    service.keep_terminal=False; service.started=time.time(); service.before={k:{} for k in ('depth_200','futures_full','spot')}
    clock=[0.0]
    monkeypatch.setattr(remote.time,'monotonic',lambda:clock[0])
    monkeypatch.setattr(remote.time,'sleep',lambda n:clock.__setitem__(0,clock[0]+n))
    monkeypatch.setattr(remote,'collector_identity',lambda *a:identity())
    monkeypatch.setattr(remote,'established_tls',lambda pid:2)
    sample,health,market=live()
    if not fresh: sample['counts']={}
    monkeypatch.setattr(remote,'ipc_observation',lambda:sample)
    monkeypatch.setattr(remote,'get_json',lambda path:health if path=='/health' else market)
    monkeypatch.setattr(remote,'collector_errors',lambda since:dict(auth_ok=True,resolved=True,retries=0,futures_id='42'))
    monkeypatch.setattr(remote,'parquet_inventory',lambda s:{k:{'/new/'+k:[2,100,1]} for k in service.before})
    monkeypatch.setattr(remote,'command',Mock())
    assert service._live_until(5) is fresh
    assert bool(remote.no_dhan_socket_owner.call_count) is inactive
    assert remote.HEALTH_DEADLINE.get() is None
    if fresh: assert service.live_evidence['parquet_new_parts'] and service.feed_state=='RECEIVING'
    else:
        assert 'depth_observations' in {p['predicate'] for p in service.live_evidence['failed_predicates']}
        assert clock[0]==5


def test_emergency_worker_is_hard_bounded(monkeypatch):
    import subprocess
    service=object.__new__(remote.EmergencyServices); service.plan=plan(); service.settings={}; service.rendered=Path('/units')
    service.evidence={}; service.keep_terminal=False; service.started=time.time(); service.before={}
    runner=Mock(side_effect=subprocess.TimeoutExpired('synthetic worker',420))
    monkeypatch.setattr(remote.subprocess,'run',runner)
    assert not service.local_health()
    assert 0<runner.call_args.kwargs['timeout']<=420
    assert service.live_evidence['timeout_seconds']==420


def test_one_command_emergency_prevalidates_before_fresh_authorization(tmp_path,monkeypatch):
    config=dict(ssh_host='alias',staging_root=remote.STAGING)
    monkeypatch.setattr(local,'configuration',lambda p:config)
    monkeypatch.setattr(local,'verify_local',Mock())
    monkeypatch.setattr(local.shutil,'which',lambda t:'/mock/'+t)
    monkeypatch.setattr(local.tempfile,'mkdtemp',lambda **kw:str(tmp_path))
    monkeypatch.setattr(release,'package',lambda *a:[dict(role='collector',archive='c.tar',revision='a'*40)])
    calls=[]
    def api(cfg,action,**kw):
        calls.append(action)
        if action=='emergency-prepare': return dict(incoming=remote.STAGING+'/incoming-'+'a'*40)
        if action=='emergency-stage': return dict(nonce='fresh',revision='a'*40)
        if action=='emergency-activate':
            assert kw['nonce']=='fresh' and kw['approval']=='emergency-recovery:'+'a'*40
        return dict(state='PASS')
    monkeypatch.setattr(local,'remote',api)
    monkeypatch.setattr(local,'run',lambda *a,**kw:calls.append('scp'))
    def approve(*a): calls.append('final-approval'); return 'emergency-recovery:'+'a'*40
    monkeypatch.setattr(local,'approve_emergency',approve)
    local.main(['--emergency-recovery'])
    assert calls==['preflight','emergency-prepare','scp','scp','emergency-stage','final-approval','emergency-activate']


def test_persisted_interrupted_emergency_journal_restores_without_failed_owner(tmp_path,monkeypatch):
    transaction_mocks(monkeypatch); p=plan(); journal=tmp_path/'journal'; service=EmergencyFake()
    journal.write_text(json.dumps(dict(revision=p['revision'],plan=p,emergency=True,keep_terminal=True,
        baseline={n:n in remote.SERVICES[3:] for n in remote.SERVICES},unit_backup={'synthetic':'old'},status='preparing')))
    release.transition(p,'rollback','rollback:'+p['revision'],journal,service)
    assert json.loads(journal.read_text())['status']=='rolled_back_degraded'
    assert ('start',p['collector_service']) not in service.calls


@pytest.mark.parametrize('healthy',[True,False])
def test_activation_persists_live_success_or_degraded_rollback(tmp_path,monkeypatch,healthy):
    transaction_mocks(monkeypatch)
    p=plan(); evidence=dict(identity=identity(),no_market_progress=True,observed_at=time.time())
    ticket=dict(status='PREVALIDATED',revision=p['revision'],nonce='fresh',expires=time.time()+300,
                used=False,plan=p,journal=str(tmp_path/'journal'))
    state=dict(emergency=ticket,deployment=dict(revision='b'*40,status='DEPLOYED_AWAITING_LIVE_VALIDATION'))
    monkeypatch.setattr(remote,'emergency_failure',lambda *args:evidence)
    monkeypatch.setattr(remote,'preserve_terminal',lambda *a:True)
    class Recovery(EmergencyFake):
        def __init__(self,*args): super().__init__(fail=not healthy)
        def emergency_precheck(self):
            persisted=json.loads((tmp_path/'state').read_text())
            assert persisted['emergency']['used'] and persisted['last_result']=='CUTOVER_PENDING'
        def local_health(self):
            if healthy:
                remote.validate_live_sample(*live()); self.feed_state='RECEIVING'; self.live_evidence={'fresh':True}
                return True
            self.live_evidence={'failure':'stale market data'}; return False
    monkeypatch.setattr(remote,'EmergencyServices',Recovery)
    request=dict(revision=p['revision'],nonce='fresh',approval='emergency-recovery:'+p['revision'])
    if healthy:
        result=remote.activate_emergency(request,{'state_file':str(tmp_path/'state')},p,state)
        assert result['live_dhan_verified'] and state['last_result']=='EMERGENCY_LIVE_VERIFIED'
    else:
        with pytest.raises(ValueError,match='EMERGENCY_ROLLED_BACK_DEGRADED: stale market data'):
            remote.activate_emergency(request,{'state_file':str(tmp_path/'state')},p,state)
        assert state['last_result']=='EMERGENCY_ROLLED_BACK_DEGRADED'
        assert json.loads((tmp_path/'journal').read_text())['status']=='rolled_back_degraded'
    assert ticket['used']


@pytest.mark.parametrize('hour,minute,allowed',[(9,14,False),(9,15,True),(15,22,True),(15,23,False),(16,0,False)])
def test_emergency_window_does_not_replace_after_hours_guard(monkeypatch,hour,minute,allowed):
    from datetime import datetime
    monkeypatch.setattr(release,'datetime',SimpleNamespace(now=lambda tz:datetime(2026,10,16,hour,minute,tzinfo=tz)))
    if allowed: remote.require_emergency_window()
    else:
        with pytest.raises(ValueError,match='seven minutes'): remote.require_emergency_window()
