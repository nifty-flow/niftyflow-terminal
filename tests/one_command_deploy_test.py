"""Offline orchestration regressions. Never invokes SSH, sudo, systemd or Dhan."""
import copy
import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock
import time

import pytest

from tools.ops import unified_deploy as local
from tools.ops import unified_deploy_remote as remote
from tools.ops import unified_release as release
from tests.unified_release_test import plan, Services, commit_unified_fixture
from tests.deploy_script_test import checkout, checked, GIT


def test_local_configuration_rejects_wrong_manager_and_shell_injection(tmp_path):
    path=tmp_path/'config'
    for settings in ({'ssh_host':'alias;echo'}, {'ssh_host':'alias','remote_python':'/usr/bin/python3'},
                     {'ssh_host':'alias','staging_root':'/tmp/other'}):
        path.write_text(json.dumps(settings))
        with pytest.raises(ValueError): local.configuration(path)
    path.write_text(json.dumps({'ssh_host':'oracle-existing-alias'}))
    assert local.configuration(path)['remote_python']=='/home/ubuntu/miniconda/bin/python'


def test_remote_uses_stdin_and_correct_interpreter_without_shell_interpolation(monkeypatch):
    runner=Mock(return_value=SimpleNamespace(stdout='{"state":"PASS"}'))
    monkeypatch.setattr(local,'run',runner)
    config=dict(ssh_host='oracle-alias',remote_python='/home/ubuntu/miniconda/bin/python',remote_config='/etc/niftyflow-deploy/config.json',staging_root=remote.STAGING)
    assert local.remote(config,'status')['state']=='PASS'
    args=runner.call_args.args[0]
    assert args[-1]=='sudo -n /home/ubuntu/miniconda/bin/python -'
    assert '\n' not in args[-1] and 'StrictHostKeyChecking=yes' in args
    source=runner.call_args.kwargs['input']; compile(source,'<ssh-stdin>','exec')
    assert "'action': 'status'" in source


def test_unattended_approval_is_revision_and_action_scoped(monkeypatch):
    monkeypatch.setattr(local.sys,'stdin',SimpleNamespace(isatty=lambda:False))
    monkeypatch.delenv('NIFTYFLOW_DEPLOY_APPROVAL',raising=False)
    with pytest.raises(ValueError): local.approve({'maintenance_approval':'cutover:'+'b'*40},'cutover','a'*40)
    assert local.approve({'maintenance_approval':'cutover:'+'a'*40},'cutover','a'*40)=='cutover:'+'a'*40
    with pytest.raises(ValueError): local.approve({'maintenance_approval':'cutover:'+'a'*40},'rollback','a'*40)


def test_dry_run_does_not_load_config_or_contact_vps(tmp_path,monkeypatch,capsys):
    monkeypatch.setattr(local,'verify_local',Mock())
    monkeypatch.setattr(local.tempfile,'mkdtemp',lambda **kw:str(tmp_path))
    manifest=dict(role='collector',archive='source.tar',revision='a'*40)
    monkeypatch.setattr(release,'package',Mock(return_value=[manifest]))
    monkeypatch.setattr(release,'stage',Mock())
    forbidden=Mock(side_effect=AssertionError('network/config in dry-run'))
    monkeypatch.setattr(local,'remote',forbidden); monkeypatch.setattr(local,'configuration',forbidden)
    local.main(['--dry-run'])
    assert 'STAGED_OFFLINE' in capsys.readouterr().out
    release.stage.assert_called_once()


@pytest.mark.parametrize('action',['status','logs','preflight'])
def test_operational_commands_do_not_build_or_deploy(action,monkeypatch,capsys):
    monkeypatch.setattr(local,'configuration',Mock(return_value={}))
    monkeypatch.setattr(local.shutil,'which',lambda tool:'/mock/'+tool)
    caller=Mock(return_value={'state':action.upper()}); monkeypatch.setattr(local,'remote',caller)
    monkeypatch.setattr(local,'verify_local',Mock(side_effect=AssertionError('unnecessary build')))
    local.main(['--'+action]); caller.assert_called_once_with({},action)


@pytest.mark.parametrize('failure',[None,'collector','terminal','health','configuration'])
@pytest.mark.parametrize('upgrade',[False,True])
def test_transaction_restores_units_and_active_enabled_baseline(tmp_path,monkeypatch,failure,upgrade):
    for name in ('verify_lock_identity','verify_staged_inputs','assert_after_market'):
        monkeypatch.setattr(release,name,Mock())
    p=plan()
    class TransactionServices(Services):
        def __init__(self):
            super().__init__()
            self.unit_revision='old'; self.enabled='old'; self.failed=False
            if upgrade:
                self.states={p['collector_service']:True,p['terminal_service']:True}
        def snapshot_configuration(self,record): record['config_revision']=self.unit_revision
        def install_configuration(self,record):
            self.unit_revision='new'; self.enabled='new'
            if failure=='configuration': raise PermissionError('unit install denied')
        def restore_configuration(self,record):
            self.unit_revision=record['config_revision']; self.enabled='old'
        def action(self,action,name):
            if not self.failed and action=='start' and failure in ('collector','terminal') and name==p[failure+'_service']:
                self.failed=True; raise RuntimeError('start failed')
            return super().action(action,name)
        def local_health(self): return failure!='health'
    if upgrade: p['previous_release']='b'*40
    services=TransactionServices(); baseline=copy.deepcopy(services.states)
    journal=tmp_path/'journal'
    if failure:
        with pytest.raises((RuntimeError,PermissionError)): release.transition(p,'cutover','cutover:'+p['revision'],journal,services)
    else:
        release.transition(p,'cutover','cutover:'+p['revision'],journal,services)
        assert services.unit_revision=='new' and services.enabled=='new'
        release.transition(p,'rollback','rollback:'+p['revision'],journal,services)
    assert services.unit_revision=='old' and services.enabled=='old'
    assert all(services.active(name)==baseline.get(name,False) for name in remote.SERVICES)
    assert json.loads(journal.read_text())['status']=='rolled_back'


def test_upgrade_refuses_legacy_and_unified_simultaneous_owners(tmp_path,monkeypatch):
    for name in ('verify_lock_identity','verify_staged_inputs','assert_after_market'): monkeypatch.setattr(release,name,Mock())
    p=plan(); p['previous_release']='b'*40
    services=Services(); services.states[p['collector_service']]=True; services.states[p['terminal_service']]=True
    with pytest.raises(ValueError,match='only both'): release.transition(p,'cutover','cutover:'+p['revision'],tmp_path/'journal',services)
    assert not services.calls


def test_market_closed_is_not_an_excuse_for_missing_application_or_local_mode():
    health=dict(feed_source='local',market_open=False,session='closed',local_feed={'ready':False,'upstream_ts_ms':time.time()*1000})
    assert remote.validate_health(health)=='MARKET_CLOSED'
    with pytest.raises(ValueError): remote.validate_health({**health,'feed_source':'dhan'})
    with pytest.raises(ValueError): remote.validate_health({**health,'local_feed':{}})
    with pytest.raises(ValueError): remote.validate_health({**health,'market_open':True})
    fresh=dict(ready=True,upstream_state='RECEIVING',upstream_ts_ms=time.time()*1000,source_timestamps_ms={k:time.time()*1000 for k in ('depth','futures','spot')})
    assert remote.validate_health(dict(feed_source='local',market_open=True,local_feed=fresh))=='RECEIVING'
    fresh['source_timestamps_ms']['depth']-=2501
    with pytest.raises(ValueError,match='freshness'): remote.validate_health(dict(feed_source='local',market_open=True,local_feed=fresh))


@pytest.mark.parametrize('fault',['missing_tool','permissions','missing_group'])
def test_preflight_stops_without_service_changes(monkeypatch,fault):
    p=plan(); settings=dict(plan_template='/protected/layout.json',collector_env=p['paths']['COLLECTOR_ENV_FILE'],terminal_env='/protected/terminal.env',state_file='/protected/state.json',persistent_paths={k:'/original/'+k for k in ('state','replay_cache','logs')},terminal_paths={k:'/original/'+k for k in ('PAPER_SIGNAL_JOURNAL_ROOT','NIFTY_DATA_ROOT','ANALYST_AMT_TRAIL_ROOT')})
    monkeypatch.setattr(release,'verify_lock_identity',Mock())
    runner=Mock(side_effect=FileNotFoundError('missing') if fault=='missing_tool' else None)
    monkeypatch.setattr(remote,'command',runner)
    monkeypatch.setattr(remote,'pwd',SimpleNamespace(getpwnam=lambda name:SimpleNamespace(pw_gid=1)))
    monkeypatch.setattr(remote,'grp',SimpleNamespace(getgrnam=lambda name:SimpleNamespace(gr_gid=2,gr_mem=[] if fault=='missing_group' else ['ubuntu'])))
    # Missing original path is a permissions/path preflight failure, never cutover.
    with pytest.raises((FileNotFoundError,ValueError,PermissionError)): remote.preflight(settings,p)
    assert not any('start' in call.args[0] or 'stop' in call.args[0] for call in runner.call_args_list)


def test_bootstrap_first_install_and_refusal_to_overwrite(tmp_path,monkeypatch):
    configroot=tmp_path/'protected'; staging=tmp_path/'staging'; original=tmp_path/'original'; original.mkdir()
    settings=dict(plan_template=str(configroot/'layout.json'),state_file=str(configroot/'state.json'),
                  terminal_env=str(configroot/'terminal.env'),collector_env='/original/collector_env_file',
                  persistent_paths={k:str(original) for k in ('state','replay_cache','logs')},
                  terminal_paths={k:str(original) for k in ('PAPER_SIGNAL_JOURNAL_ROOT','NIFTY_DATA_ROOT','ANALYST_AMT_TRAIL_ROOT')})
    p=plan(); p['paths']['COLLECTOR_ENV_FILE']=settings['collector_env']; p['baseline_paths']=dict(p['paths'])
    monkeypatch.setattr(remote,'CONFIG_ROOT',configroot); monkeypatch.setattr(remote,'STAGING',str(staging))
    monkeypatch.setattr(remote,'absolute',lambda path:Path(path))
    monkeypatch.setattr(release,'verify_lock_identity',Mock())
    monkeypatch.setattr(remote,'grp',SimpleNamespace(getgrnam=lambda name:SimpleNamespace(gr_gid=123)))
    monkeypatch.setattr(remote.os,'chown',Mock(),raising=False); runner=Mock(); monkeypatch.setattr(remote,'command',runner)
    request=dict(config=str(configroot/'config.json'),settings=settings,plan=p,approval='bootstrap:niftyflow-unified-v1')
    assert remote.bootstrap(request)['state']=='BOOTSTRAPPED'
    assert 'NIFTYFLOW_FEED_SOURCE=local' in Path(settings['terminal_env']).read_text()
    assert not any('systemctl' in call.args[0] for call in runner.call_args_list)
    with pytest.raises(ValueError,match='already exists'): remote.bootstrap(request)


def test_installed_units_restore_actual_files_and_enable_states(tmp_path,monkeypatch):
    units=tmp_path/'units'; units.mkdir(); rendered=tmp_path/'rendered'; rendered.mkdir()
    for name in remote.SERVICES[3:]: (units/name).write_text('OLD'); (rendered/name).write_text('NEW')
    monkeypatch.setattr(remote,'UNIT_ROOT',units)
    states={name:dict(enabled='enabled' if i==0 else 'disabled',active='active' if i==0 else 'inactive') for i,name in enumerate(remote.SERVICES)}
    monkeypatch.setattr(remote,'service_states',lambda:copy.deepcopy(states))
    calls=[]
    def fake(args):
        calls.append(args)
        if args[1] in ('enable','disable'): states[args[2]]['enabled']='enabled' if args[1]=='enable' else 'disabled'
        return states[args[2]]['enabled'] if args[1]=='show' else ''
    monkeypatch.setattr(remote,'command',fake)
    services=remote.ManagedServices(plan(),{},rendered); monkeypatch.setattr(services,'verify_units',Mock())
    record={}; services.snapshot_configuration(record); services.install_configuration(record)
    assert all((units/name).read_text()=='NEW' for name in remote.SERVICES[3:])
    services.restore_configuration(record)
    assert all((units/name).read_text()=='OLD' for name in remote.SERVICES[3:])
    assert states==record['enabled_states']


@pytest.mark.parametrize('wrong', ['revision','role','archive'])
def test_mismatched_uploads_are_rejected_before_staging(tmp_path,wrong):
    revision='a'*40
    manifest=dict(revision=revision,role='collector',archive='collector-'+revision+'.tar')
    manifest[wrong]='wrong'
    (tmp_path/('collector-'+revision+'.json')).write_text(json.dumps(manifest))
    with pytest.raises(ValueError,match='mismatch'): remote.uploaded_manifest(tmp_path,'collector',revision)


def test_one_command_orders_preflight_transfer_and_activation(tmp_path,monkeypatch,capsys):
    config=dict(ssh_host='oracle-alias',staging_root=remote.STAGING,maintenance_approval='cutover:'+'a'*40)
    monkeypatch.setattr(local,'configuration',lambda p:config)
    monkeypatch.setattr(local,'verify_local',Mock())
    monkeypatch.setattr(local.shutil,'which',lambda tool:'/mock/'+tool)
    monkeypatch.setattr(local.tempfile,'mkdtemp',lambda **kw:str(tmp_path))
    manifests=[dict(role=role,archive=role+'-'+'a'*40+'.tar',revision='a'*40) for role in ('collector','terminal')]
    monkeypatch.setattr(release,'package',Mock(return_value=manifests))
    monkeypatch.setattr(local.sys,'stdin',SimpleNamespace(isatty=lambda:True))
    monkeypatch.setattr('builtins.input',lambda prompt:'cutover:'+'a'*40+' fresh')
    monkeypatch.delenv('NIFTYFLOW_DEPLOY_APPROVAL',raising=False)
    calls=[]
    def fake_remote(cfg,action,**values):
        calls.append(action)
        if action=='deploy' and not values.get('approval'): return {'nonce':'fresh'}
        if action=='deploy': assert values['nonce']=='fresh' and values['approval']=='cutover:'+'a'*40
        return {'incoming':remote.STAGING+'/incoming-'+'a'*40} if action=='receive' else {'state':'DEPLOYED_AWAITING_LIVE_VALIDATION'}
    monkeypatch.setattr(local,'remote',fake_remote)
    def fake_run(args,**kwargs):
        calls.append('scp'); assert ':' not in args[-2] and kwargs['cwd']==tmp_path
    monkeypatch.setattr(local,'run',fake_run)
    local.main([])
    assert calls==['preflight','receive','scp','scp','scp','scp','deploy','deploy','notify-outcome']
    assert 'DEPLOYED_AWAITING_LIVE_VALIDATION' in capsys.readouterr().out


def test_interrupted_transaction_targets_pending_rollback_not_previous():
    previous=dict(revision='a'*40); pending=dict(revision='b'*40)
    state=dict(deployment=previous,pending=pending,last_result='CUTOVER_PENDING')
    assert remote.rollback_target(state)==pending
    state['last_result']='FAILED_ROLLED_BACK'
    assert remote.rollback_target(state)==previous


def test_log_redaction_avoids_urls_and_common_secret_fields():
    sanitized=remote.redact_logs('access_token=fake123 pin=1234 https://feed.invalid/?token=fake456 Bearer fake789')
    for secret in ('fake123','1234','fake456','fake789'): assert secret not in sanitized


def test_closed_market_still_rejects_stale_or_missing_ipc_heartbeat():
    for timestamp in (None,0,time.time()*1000-2501):
        with pytest.raises(ValueError,match='heartbeat'):
            remote.validate_health(dict(feed_source='local',market_open=False,session='closed',local_feed={'upstream_ts_ms':timestamp}))


@pytest.mark.parametrize('failure',['ipc','api'])
def test_application_validation_failure_fails_closed(monkeypatch,failure):
    services=remote.ManagedServices(plan(),{},'/unused')
    monkeypatch.setattr(services,'active',lambda name:True)
    clock=[0.0]
    monkeypatch.setattr(remote.time,'monotonic',lambda:clock[0])
    monkeypatch.setattr(remote.time,'sleep',lambda seconds:clock.__setitem__(0,clock[0]+seconds))
    monkeypatch.setattr(remote,'command',lambda args:'1' if args[2]==plan()['collector_service'] else '2')
    old_resolve=Path.resolve
    def resolved(path,*args,**kwargs):
        if str(path).replace('\\','/') in ('/proc/1/cwd','/proc/2/cwd'):
            return Path(plan()['collector_release'] if '1' in str(path) else plan()['terminal_release'])
        return old_resolve(path,*args,**kwargs)
    monkeypatch.setattr(Path,'resolve',resolved)
    ipc=Mock(side_effect=OSError('socket inaccessible') if failure=='ipc' else None)
    monkeypatch.setattr(remote,'check_ipc',ipc)
    monkeypatch.setattr(remote,'check_process_owners',Mock())
    monkeypatch.setattr(remote,'get_json',Mock(side_effect=OSError('API unavailable')))
    assert not services._health_loop()
    assert clock[0]==remote.HEALTH_STARTUP_SECONDS and ipc.call_count==remote.HEALTH_STARTUP_SECONDS*2
    if failure=='api': assert remote.get_json.call_count==remote.HEALTH_STARTUP_SECONDS*2


@pytest.mark.parametrize('emergency',[False,True,'inactive','ordinary'])
@pytest.mark.parametrize('upgrade',[False,True])
def test_remote_stages_both_real_archives_before_transaction(checkout,tmp_path,monkeypatch,upgrade,emergency):
    repo=commit_unified_fixture(checkout)
    for filename in ('dhan-unified-collector.service.example','niftyflow-local.service.example'):
        (repo/'deploy/unified'/filename).write_text((local.ROOT/'deploy/unified'/filename).read_text())
    checked([GIT,'add','.'],repo)
    checked([GIT,'-c','user.name=Test','-c','user.email=test@example.invalid','-c','commit.gpgsign=false','commit','-m','unit fixtures'],repo)
    staging=tmp_path/'staging'; staging.mkdir(); artifacts=tmp_path/'artifacts'
    manifests=release.package(repo,artifacts); revision=manifests[0]['revision']
    incoming=staging/('incoming-'+revision); incoming.mkdir()
    for file in artifacts.iterdir(): (incoming/file.name).write_bytes(file.read_bytes())
    monkeypatch.setattr(remote,'STAGING',str(staging)); monkeypatch.setattr(remote,'absolute',lambda p:Path(p))
    monkeypatch.setattr(remote,'preflight',Mock()); monkeypatch.setattr(release,'validate_plan',lambda p:p)
    monkeypatch.setattr(release,'assert_after_market',Mock()); monkeypatch.setattr(release,'verify_lock_identity',Mock())
    monkeypatch.setattr(remote.os,'chown',Mock(),raising=False)
    monkeypatch.setattr(remote,'grp',SimpleNamespace(getgrnam=lambda name:SimpleNamespace(gr_gid=1)))
    monkeypatch.setattr(remote,'pwd',SimpleNamespace(getpwnam=lambda name:SimpleNamespace(pw_uid=1)))
    events=[]
    def environment(root,python,quiet=False):
        role=json.loads((root/'RELEASE.json').read_text())['role']
        executable=root/('.venv-'+role)/'bin/python'; executable.parent.mkdir(parents=True); executable.write_text('mock')
        events.append('prepared:'+role)
    monkeypatch.setattr(release,'prepare_environment',environment)
    monkeypatch.setattr(remote,'command',lambda args:json.dumps({'status':'PASS','broker_connections':0}) if str(args[-1]).endswith('unified_linux_verify.py') else '')
    class Managed(Services):
        feed_state='MARKET_CLOSED'
        def __init__(self,p,*args):
            super().__init__()
            if upgrade: self.states={p['collector_service']:True,p['terminal_service']:True}
        def snapshot_configuration(self,record): events.append('snapshot')
        def install_configuration(self,record): events.append('install')
        def restore_configuration(self,record): events.append('restore')
    monkeypatch.setattr(remote,'ManagedServices',Managed)
    settings=dict(state_file=str(tmp_path/'state.json'),collector_env='/protected/collector.env',terminal_env='/protected/terminal.env',persistent_paths={})
    state={'deployment':{'revision':'b'*40,'status':'DEPLOYED_AWAITING_LIVE_VALIDATION'}} if upgrade else {}
    if emergency=='ordinary':
        import hashlib
        root=staging/revision; root.mkdir()
        archive=root/'prior-state.json'; archive.write_text(json.dumps(state))
        proof={'kind':'inactive_collector'}
        state['installation']=dict(root=str(root),incoming=str(incoming),baseline=proof,
            archive=str(archive),archive_sha256=hashlib.sha256(archive.read_bytes()).hexdigest(),status='UPLOADING',revision=revision)
        monkeypatch.setattr(remote,'installation_baseline',lambda *a:dict(proof))
        result=remote.deploy(dict(action='deploy',revision=revision),settings,plan(),state)
        assert result['state']=='INSTALLATION_PREVALIDATED' and result['nonce']
        assert events==['prepared:collector','prepared:terminal']
        assert state['installation']['plan']['after_market_approved'] is True
        assert not Path(state['installation']['journal']).exists()
        return
    if emergency:
        state['emergency']=dict(revision=revision,status='UPLOADING')
        monkeypatch.setattr(remote,'emergency_failure',lambda *a:dict(no_market_progress=True))
        if emergency=='inactive':
            state['emergency']['mode']='inactive'
            monkeypatch.setattr(remote,'inactive_failure',lambda *a:dict(no_market_progress=True,inactive=True))
        result=remote.deploy(dict(action='emergency-stage',revision=revision),settings,plan(),state)
        assert result['state']=='EMERGENCY_PREVALIDATED' and result['nonce']
        assert events==['prepared:collector','prepared:terminal']  # no stop/install/start
        assert state['emergency']['plan']['after_market_approved'] is False
        assert not Path(state['emergency']['journal']).exists()
        return
    result=remote.deploy(dict(revision=revision,approval='cutover:'+revision),settings,plan(),state)
    assert result['state']=='DEPLOYED_AWAITING_LIVE_VALIDATION' and result['live_dhan_verified'] is False
    assert events==['prepared:collector','prepared:terminal','snapshot','install']
    saved=json.loads(Path(settings['state_file']).read_text())
    assert bool(saved['deployment']['plan'].get('previous_release'))==upgrade
    for role in ('collector','terminal'):
        root=staging/revision/role
        runtime=(root/'deploy-runtime.env').read_text()
        assert ('UNIFIED_IPC_ENABLED=1' if role=='collector' else 'NIFTYFLOW_FEED_SOURCE=local') in runtime
        unit=(staging/revision/'units'/saved['deployment']['plan'][role+'_service']).read_text()
        assert unit.index('EnvironmentFile='+settings[role+'_env']) < unit.index('EnvironmentFile='+str(root/'deploy-runtime.env'))


@pytest.mark.parametrize('structured',[False,True])
def test_remote_errors_are_actionable_without_echoing_stderr(monkeypatch,structured):
    error=local.subprocess.CalledProcessError(1,['ssh'],output=json.dumps({'error':'Permission denied'}) if structured else '',stderr='access_token=DO_NOT_DISPLAY')
    monkeypatch.setattr(local,'run',Mock(side_effect=error))
    config=dict(ssh_host='alias',remote_config='/etc/niftyflow-deploy/config.json',staging_root=remote.STAGING,remote_python='/home/ubuntu/miniconda/bin/python')
    with pytest.raises(ValueError) as caught: local.remote(config,'preflight')
    assert 'DO_NOT_DISPLAY' not in str(caught.value)
    assert ('Permission denied' if structured else 'inspect --status') in str(caught.value)


@pytest.mark.parametrize('bad_endpoint',[None,'/api/events','/'])
def test_market_closed_requires_complete_browser_and_ipc_acceptance(monkeypatch,bad_endpoint):
    services=remote.ManagedServices(plan(),{},'/unused')
    monkeypatch.setattr(services,'active',lambda name:True)
    clock=[0.0]
    monkeypatch.setattr(remote.time,'monotonic',lambda:clock[0])
    monkeypatch.setattr(remote.time,'sleep',lambda seconds:clock.__setitem__(0,clock[0]+seconds))
    monkeypatch.setattr(remote,'command',lambda args:'1' if args[2]==plan()['collector_service'] else '2')
    old_resolve=Path.resolve
    def resolved(path,*args,**kwargs):
        normalized=str(path).replace('\\','/')
        if normalized in ('/proc/1/cwd','/proc/2/cwd'):
            return Path(plan()['collector_release'] if '/1/' in normalized else plan()['terminal_release'])
        return old_resolve(path,*args,**kwargs)
    monkeypatch.setattr(Path,'resolve',resolved)
    monkeypatch.setattr(remote,'check_ipc',Mock()); monkeypatch.setattr(remote,'check_process_owners',Mock())
    seen=[]
    def api(endpoint):
        seen.append(endpoint)
        if endpoint==bad_endpoint: raise OSError('endpoint failed')
        return dict(feed_source='local',market_open=False,session='closed',local_feed={'upstream_ts_ms':time.time()*1000}) if endpoint=='/health' else {}
    monkeypatch.setattr(remote,'get_json',api)
    class Page:
        status=200
        def __enter__(self): return self
        def __exit__(self,*args): pass
        def read(self,size): return b'' if bad_endpoint=='/' else b'<!DOCTYPE html><html></html>'
    monkeypatch.setattr(remote.urllib.request,'urlopen',lambda *args,**kwargs:Page())
    assert services._health_loop() is (bad_endpoint is None)
    assert '/api/events' in seen
