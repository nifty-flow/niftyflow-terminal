"""Approved finalization regressions: temporary data, no Oracle/service actions."""
import json
from pathlib import Path
import subprocess
import sys
import time
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from backend.paper_signal_journal import PaperSignalJournal
from tools.ops import unified_deploy_remote as remote
from tests.unified_release_test import plan


def journal_settings(tmp_path,monkeypatch):
    monkeypatch.setattr(remote,'absolute',lambda value:Path(value))
    data=tmp_path/'data'; data.mkdir()
    nifty=data/'nifty'; nifty.mkdir()
    for directory in ('state','replay_cache','amt'): (tmp_path/directory).mkdir()
    p=plan(); p['paths']['COLLECTOR_DATA_ROOT']=str(data)
    s=dict(plan_template=str(tmp_path/'config/layout.json'),collector_env=p['paths']['COLLECTOR_ENV_FILE'],
           terminal_env=str(tmp_path/'config/terminal.env'),state_file=str(tmp_path/'config/state.json'),logging='journald',
           persistent_paths={key:str(tmp_path/key) for key in ('state','replay_cache')},
           terminal_paths=dict(NIFTY_DATA_ROOT=str(nifty),ANALYST_AMT_TRAIL_ROOT=str(tmp_path/'amt'),
                               PAPER_SIGNAL_JOURNAL_ROOT=str(data/'niftyflow/paper_journal')),
           paper_journal_setup=dict(create_if_missing=True,legacy_roots=[str(nifty/'paper_signals')]))
    return s,p


def test_journald_schema_needs_no_filesystem_logs(tmp_path,monkeypatch):
    settings,p=journal_settings(tmp_path,monkeypatch)
    assert remote.validate_settings(settings,p)==settings
    remote.check_journal_setup(settings,p)
    assert 'logs' not in settings['persistent_paths'] and not (tmp_path/'logs').exists()


def test_posix_production_paths_validate_on_windows_and_linux():
    p=plan(); data=p['paths']['COLLECTOR_DATA_ROOT']
    settings=dict(plan_template='/protected/layout.json',collector_env=p['paths']['COLLECTOR_ENV_FILE'],
                  terminal_env='/protected/terminal.env',state_file='/protected/state.json',logging='journald',
                  persistent_paths=dict(state='/existing/state',replay_cache='/existing/replay_cache'),
                  terminal_paths=dict(NIFTY_DATA_ROOT='/existing/data/nifty',ANALYST_AMT_TRAIL_ROOT='/existing/amt',
                                      PAPER_SIGNAL_JOURNAL_ROOT=data+'/niftyflow/paper_journal'),
                  paper_journal_setup=dict(create_if_missing=True,legacy_roots=['/existing/data/nifty/paper_signals']))
    assert remote.validate_settings(settings,p)==settings


@pytest.mark.parametrize('change',['arbitrary_target','legacy_check_removed','implicit_creation'])
def test_only_approved_paper_directory_can_be_created(tmp_path,monkeypatch,change):
    settings,p=journal_settings(tmp_path,monkeypatch)
    if change=='arbitrary_target': settings['terminal_paths']['PAPER_SIGNAL_JOURNAL_ROOT']=str(tmp_path/'elsewhere')
    elif change=='legacy_check_removed': settings['paper_journal_setup']['legacy_roots']=[]
    else: settings['paper_journal_setup']['create_if_missing']=False
    with pytest.raises(ValueError): remote.provision_journal(settings,p)
    assert not (tmp_path/'data/niftyflow').exists()


def test_legacy_records_block_provisioning_without_relocation(tmp_path,monkeypatch):
    settings,p=journal_settings(tmp_path,monkeypatch)
    legacy=Path(settings['paper_journal_setup']['legacy_roots'][0]); legacy.mkdir()
    record=legacy/'2026-10-15.jsonl'; record.write_bytes(b'{"synthetic":true}\n')
    before=record.stat().st_mtime_ns
    with pytest.raises(ValueError,match='reconciliation'): remote.provision_journal(settings,p)
    assert record.read_bytes()==b'{"synthetic":true}\n' and record.stat().st_mtime_ns==before
    assert not Path(settings['terminal_paths']['PAPER_SIGNAL_JOURNAL_ROOT']).exists()


def test_bootstrap_provisions_only_approved_directory_and_never_overwrites_records(tmp_path,monkeypatch):
    settings,p=journal_settings(tmp_path,monkeypatch)
    monkeypatch.setattr(remote.os,'chown',Mock(),raising=False)
    monkeypatch.setattr(remote,'pwd',SimpleNamespace(getpwnam=lambda name:SimpleNamespace(pw_uid=1001)))
    monkeypatch.setattr(remote,'grp',SimpleNamespace(getgrnam=lambda name:SimpleNamespace(gr_gid=123)))
    target=Path(settings['terminal_paths']['PAPER_SIGNAL_JOURNAL_ROOT'])
    assert remote.provision_journal(settings,p)==[str(target.parent),str(target)]
    journal=PaperSignalJournal(target)
    signal=dict(signal_id='synthetic-paper-id',paper_only=True)
    assert journal.append('2026-10-15',signal)
    file=target/'2026-10-15.jsonl'; before=file.read_bytes(); mtime=file.stat().st_mtime_ns
    assert remote.provision_journal(settings,p)==[]
    restarted=PaperSignalJournal(target)
    assert restarted.load_day('2026-10-15')==[signal]
    assert not restarted.append('2026-10-15',signal)
    assert file.read_bytes()==before and file.stat().st_mtime_ns==mtime


def test_symlink_journal_is_rejected_before_provisioning(tmp_path,monkeypatch):
    settings,p=journal_settings(tmp_path,monkeypatch)
    original=Path.is_symlink; target=Path(settings['terminal_paths']['PAPER_SIGNAL_JOURNAL_ROOT'])
    monkeypatch.setattr(Path,'is_symlink',lambda path:path==target or original(path))
    with pytest.raises(ValueError,match='symlinks'): remote.provision_journal(settings,p)
    assert not target.exists()


def test_simulated_bootstrap_journald_and_approved_journal(tmp_path,monkeypatch):
    settings,p=journal_settings(tmp_path,monkeypatch)
    monkeypatch.setattr(remote,'CONFIG_ROOT',tmp_path/'config'); monkeypatch.setattr(remote,'STAGING',str(tmp_path/'stage'))
    monkeypatch.setattr(remote.release,'validate_plan',Mock()); monkeypatch.setattr(remote.release,'verify_lock_identity',Mock())
    monkeypatch.setattr(remote.os,'chown',Mock(),raising=False)
    monkeypatch.setattr(remote,'pwd',SimpleNamespace(getpwnam=lambda name:SimpleNamespace(pw_uid=1001)))
    monkeypatch.setattr(remote,'grp',SimpleNamespace(getgrnam=lambda name:SimpleNamespace(gr_gid=123)))
    commands=Mock(); monkeypatch.setattr(remote,'command',commands)
    result=remote.bootstrap(dict(approval='bootstrap:niftyflow-unified-v1',settings=settings,plan=p,config=str(tmp_path/'config/config.json')))
    assert result['services_modified'] is False and len(result['created_persistence_dirs'])==2
    assert 'NIFTYFLOW_FEED_SOURCE=local' in Path(settings['terminal_env']).read_text()
    assert 'logs' not in json.loads((tmp_path/'config/config.json').read_text())['persistent_paths']
    assert not any('systemctl' in call.args[0] for call in commands.call_args_list)


@pytest.fixture
def healthy_probe(monkeypatch):
    clock=[0.0]; state=dict(ready_at=45.0,mode='local',stale=False)
    services=remote.ManagedServices(plan(),{},'/unused')
    monkeypatch.setattr(remote.time,'monotonic',lambda:clock[0])
    monkeypatch.setattr(remote.time,'time',lambda:1000000+clock[0])
    monkeypatch.setattr(remote.time,'sleep',lambda seconds:clock.__setitem__(0,clock[0]+seconds))
    monkeypatch.setattr(services,'active',lambda name:True)
    monkeypatch.setattr(remote,'command',lambda args:'1' if args[2]==plan()['collector_service'] else '2')
    resolve=Path.resolve
    def resolved(path,*args,**kwargs):
        normalized=str(path).replace('\\','/')
        if normalized in ('/proc/1/cwd','/proc/2/cwd'):
            return Path(plan()['collector_release'] if '/1/' in normalized else plan()['terminal_release'])
        return resolve(path,*args,**kwargs)
    monkeypatch.setattr(Path,'resolve',resolved)
    monkeypatch.setattr(remote,'check_ipc',Mock()); monkeypatch.setattr(remote,'check_process_owners',Mock())
    def api(endpoint):
        if clock[0]<state['ready_at']: raise OSError('synthetic cold startup')
        return dict(feed_source=state['mode'],market_open=False,session='closed',
                    local_feed={'upstream_ts_ms':(1000000+clock[0])*1000-(2501 if state['stale'] else 0)}) if endpoint=='/health' else {}
    monkeypatch.setattr(remote,'get_json',api)
    class Page:
        status=200
        def __enter__(self): return self
        def __exit__(self,*args): pass
        def read(self,size): return b'<html></html>'
    monkeypatch.setattr(remote.urllib.request,'urlopen',lambda *args,**kwargs:Page())
    return services,clock,state


def test_cold_application_ready_after_45_seconds_passes(healthy_probe):
    services,clock,_=healthy_probe
    assert services._health_loop() and clock[0]==45
    assert services.feed_state=='MARKET_CLOSED' and remote.HEALTH_DEADLINE.get() is None


@pytest.mark.parametrize('failure',['never_ready','wrong_mode','stale'])
def test_bounded_startup_does_not_weaken_acceptance(healthy_probe,failure):
    services,clock,state=healthy_probe
    if failure=='never_ready': state['ready_at']=remote.HEALTH_STARTUP_SECONDS+1
    elif failure=='wrong_mode': state['mode']='dhan'
    else: state['stale']=True
    assert not services._health_loop() and clock[0]==remote.HEALTH_STARTUP_SECONDS
    assert remote.HEALTH_DEADLINE.get() is None


def test_probe_timeout_clamped_to_remaining_budget(monkeypatch):
    monkeypatch.setattr(remote.time,'monotonic',lambda:119.75)
    runner=Mock(return_value=SimpleNamespace(stdout='ok',returncode=0))
    monkeypatch.setattr(remote.subprocess,'run',runner)
    token=remote.HEALTH_DEADLINE.set(120)
    try:
        remote.command(['synthetic-query'])
        assert runner.call_args.kwargs['timeout']==.25
        remote.ManagedServices(plan(),{},'/unused').active('synthetic.service')
        assert runner.call_args.kwargs['timeout']==.25
        response=SimpleNamespace(status=200,read=lambda size:b'{}')
        class Response:
            def __enter__(self): return response
            def __exit__(self,*args): pass
        opener=Mock(return_value=Response()); monkeypatch.setattr(remote.urllib.request,'urlopen',opener)
        assert remote.get_json('/health')=={}
        assert opener.call_args.kwargs['timeout']==.25
    finally: remote.HEALTH_DEADLINE.reset(token)


def test_expired_budget_never_launches_another_probe(monkeypatch):
    monkeypatch.setattr(remote.time,'monotonic',lambda:120)
    runner=Mock(); monkeypatch.setattr(remote.subprocess,'run',runner)
    token=remote.HEALTH_DEADLINE.set(120)
    try:
        with pytest.raises(TimeoutError): remote.command(['synthetic-query'])
        runner.assert_not_called()
    finally: remote.HEALTH_DEADLINE.reset(token)


@pytest.mark.parametrize('result',[dict(accepted=True,feed='MARKET_CLOSED'),dict(accepted=False,feed=None)])
def test_controller_worker_is_bounded_and_propagates_result(monkeypatch,result):
    runner=Mock(return_value=SimpleNamespace(stdout=json.dumps(result)))
    monkeypatch.setattr(remote.subprocess,'run',runner)
    services=remote.ManagedServices(plan(),{},'/unused')
    assert services.local_health()==result['accepted']
    assert 0<runner.call_args.kwargs['timeout']<=remote.HEALTH_STARTUP_SECONDS+remote.HEALTH_WORKER_REPORT_SECONDS
    request=json.loads(runner.call_args.kwargs['input'])
    assert request['source']==plan()['collector_release'] and request['deadline']>0


def test_blocked_probe_process_is_actually_killed_by_parent_deadline(monkeypatch):
    run=subprocess.run
    def blocked(args,**kwargs):
        return run([sys.executable,'-B','-c','import time; time.sleep(10)'],**kwargs)
    monkeypatch.setattr(remote.subprocess,'run',blocked)
    monkeypatch.setattr(remote,'HEALTH_STARTUP_SECONDS',.1)
    monkeypatch.setattr(remote,'HEALTH_WORKER_REPORT_SECONDS',.1)
    before=time.monotonic()
    service=remote.ManagedServices(plan(),{},'/unused')
    assert not service.local_health()
    assert 'startup validation worker exceeded' in service.last_health_failure
    assert time.monotonic()-before<5


def test_failed_first_install_restores_configuration_with_missing_units(tmp_path,monkeypatch):
    monkeypatch.setattr(remote,'UNIT_ROOT',tmp_path)
    calls=[]
    def command(args,**kwargs):
        calls.append(args)
        if args[1]=='show': return {'LoadState':'not-found','ActiveState':'inactive','MainPID':'0','UnitFileState':''}[args[4]]
        if args[1]=='disable': raise AssertionError('must not disable a nonexistent unit')
        return ''
    monkeypatch.setattr(remote,'command',command)
    base=Mock(); monkeypatch.setattr(remote.release.SystemServices,'action',base)
    services=remote.ManagedServices(plan(),{},'/unused')
    for name in remote.SERVICES[3:]: services.action('stop',name)
    base.assert_not_called()
    services.restore_configuration(dict(unit_backup={name:None for name in remote.SERVICES[3:]},
                                        enabled_states={name:dict(enabled='') for name in remote.SERVICES}))
    assert not list(tmp_path.iterdir())


def test_absent_unit_with_nonzero_pid_is_not_silently_ignored(monkeypatch):
    monkeypatch.setattr(remote,'command',lambda args:{'LoadState':'not-found','ActiveState':'inactive','MainPID':'1'}[args[4]])
    with pytest.raises(RuntimeError,match='ambiguous'):
        remote.ManagedServices(plan(),{},'/unused').action('stop','niftyflow-local.service')


def test_measured_125_second_preparation_still_requires_complete_startup(healthy_probe,monkeypatch):
    services,clock,state=healthy_probe
    state['ready_at']=131  # Includes candidate import before the measured prep.
    allowance=remote.HEALTH_STARTUP_SECONDS
    monkeypatch.setattr(remote,'HEALTH_STARTUP_SECONDS',120)
    assert not services._health_loop() and clock[0]==120
    clock[0]=0
    monkeypatch.setattr(remote,'HEALTH_STARTUP_SECONDS',allowance)
    assert services._health_loop() and clock[0]==131


@pytest.mark.parametrize('status',['PREPARING','FAILED'])
def test_initialization_cannot_pass_even_with_fresh_ipc(status,monkeypatch):
    monkeypatch.setattr(remote.time,'time',lambda:1000)
    health=dict(feed_source='local',market_open=False,session='closed',
        terminal_initialization={'status':status},local_feed={'upstream_ts_ms':1000000})
    with pytest.raises(ValueError,match='initialization incomplete'):
        remote.validate_health(health)
    health['terminal_initialization']['status']='READY'
    assert remote.validate_health(health)=='MARKET_CLOSED'


def test_worker_report_preserves_specific_initialization_failure(monkeypatch):
    failure='Terminal initialization incomplete: {"status":"PREPARING"}'
    monkeypatch.setattr(remote.subprocess,'run',Mock(return_value=SimpleNamespace(
        stdout=json.dumps(dict(accepted=False,feed=None,failure=failure)))))
    service=remote.ManagedServices(plan(),{},'/unused')
    assert not service.local_health() and service.last_health_failure==failure


def test_worker_report_allowance_cannot_accept_late_success(monkeypatch):
    clock=[0.0]
    monkeypatch.setattr(remote.time,'monotonic',lambda:clock[0])
    def report(*args,**kwargs):
        clock[0]=remote.HEALTH_STARTUP_SECONDS+1
        return SimpleNamespace(stdout=json.dumps(dict(accepted=True,feed='MARKET_CLOSED')))
    monkeypatch.setattr(remote.subprocess,'run',report)
    assert not remote.ManagedServices(plan(),{},'/unused').local_health()
