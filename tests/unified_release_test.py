import hashlib
import io
import json
from pathlib import Path
import tarfile
from unittest.mock import Mock

import pytest
from tools.ops import unified_release as release
from tests.deploy_script_test import checkout, checked, invoke, GIT


def commit_unified_fixture(checkout):
    repo, _, _ = checkout
    files={'backend/local_adapter.py':'# synthetic\n', 'requirements-unified.lock':'dhanhq==2.2.0\n',
           'collectors/dhan_depth_collector.py':'# synthetic\n','collectors/local_ipc.py':'# synthetic\n',
           'deploy/unified/terminal.env.example':'NIFTYFLOW_FEED_SOURCE=local\n',
           'docs/sdk/dhan_sdk_manifest.json':'{}\n'}
    for name,text in files.items():
        path=repo/name; path.parent.mkdir(parents=True,exist_ok=True); path.write_text(text)
    checked([GIT,'add','.'],repo)
    checked([GIT,'-c','user.name=Test','-c','user.email=test@example.invalid','-c','commit.gpgsign=false',
             'commit','-m','Synthetic unified source'],repo)
    return repo


@pytest.mark.parametrize('dry', [False,True])
def test_legacy_deploy_dispatches_unified_without_legacy_packaging(checkout,dry):
    commit_unified_fixture(checkout)
    result=invoke(checkout,*(['--dry-run'] if dry else []))
    # Fixture Python is a no-op: dispatch must bypass every legacy action.
    assert result.returncode == 0
    assert not (checkout[2]/'network.log').exists()
    assert not (checkout[2]/'copied.tar').exists()


def test_separate_packages_include_runtime_and_preserve_original(checkout,tmp_path):
    repo=commit_unified_fixture(checkout)
    manifests=release.package(repo,tmp_path/'artifacts')
    assert [m['role'] for m in manifests] == ['collector','terminal']
    for m in manifests:
        assert {'collectors/dhan_depth_collector.py','collectors/local_ipc.py','requirements-unified.lock',
                'deploy/unified/terminal.env.example'} <= set(m['files'])
        assert '.env' not in m['files'] and 'credentials.key' not in m['files']
        destination=tmp_path/m['role']
        release.stage(tmp_path/'artifacts'/m['archive'],m,destination)
        assert json.loads((destination/'RELEASE.json').read_text())['revision'] == m['revision']
        with pytest.raises(FileExistsError): release.stage(tmp_path/'artifacts'/m['archive'],m,destination)
    assert (repo/'.env').read_text() == 'SYNTHETIC_ONLY=yes\n'


def plan():
    paths={key:'/original/'+key.lower() for key in release.PATH_KEYS}
    return dict(revision='a'*40, paths=paths,baseline_paths=dict(paths),baseline_lock_identity=[1,2],layout_manifest='/protected/layout.json',
        collector_release='/candidate/collector',terminal_release='/candidate/terminal',
        collector_venv='/candidate/collector/.venv-collector',terminal_venv='/candidate/terminal/.venv-terminal',
        legacy_collector_venv='/original/collector-env',legacy_terminal_venv='/original/terminal-env',
        legacy_collector_service='dhan-collector.service',legacy_terminal_service='niftyflow.service',
        constituents_service='nifty-constituents-collector.service',collector_service='dhan-unified-collector.service',
        terminal_service='niftyflow-local.service',linux_acceptance_passed=True,after_market_approved=True)


class Services:
    def __init__(self,fail=None):
        self.states={'dhan-collector.service':True}
        self.calls=[]; self.fail=fail
    def active(self,name): return self.states.get(name,False)
    def local_health(self): return True
    def action(self,action,name):
        self.calls.append((action,name))
        if (action,name) == self.fail: raise RuntimeError('simulated service failure')
        self.states[name] = action == 'start'


def test_operator_approval_and_path_identity_are_mandatory(tmp_path,monkeypatch):
    p=plan(); services=Services()
    with pytest.raises(ValueError): release.transition(p,'cutover','yes',tmp_path/'journal',services)
    assert not services.calls
    p['paths']['COLLECTOR_DATA_ROOT']='/different/data'
    with pytest.raises(ValueError): release.validate_plan(p)
    p=plan(); p['terminal_venv']=p['legacy_terminal_venv']
    with pytest.raises(ValueError): release.validate_plan(p)
    p=plan(); p['linux_acceptance_passed']=False
    with pytest.raises(ValueError): release.transition(p,'cutover','cutover:'+'a'*40,tmp_path/'journal',services)
    assert not services.calls


def test_successful_cutover_and_rollback_restore_stopped_terminal_baseline(tmp_path,monkeypatch):
    monkeypatch.setattr(release,'verify_lock_identity',Mock())
    monkeypatch.setattr(release,'verify_staged_inputs',Mock())
    monkeypatch.setattr(release,'assert_after_market',Mock())
    p=plan(); services=Services(); journal=tmp_path/'journal'
    result=release.transition(p,'cutover','cutover:'+'a'*40,journal,services)
    assert result['status'] == 'started_acceptance_pending'
    assert services.active(p['collector_service']) and services.active(p['terminal_service'])
    assert not services.active(p['legacy_collector_service'])
    release.transition(p,'rollback','rollback:'+'a'*40,journal,services)
    assert services.active(p['legacy_collector_service'])
    assert not services.active(p['legacy_terminal_service']) and not services.active(p['constituents_service'])
    assert not services.active(p['collector_service'])
    assert json.loads(journal.read_text())['status'] == 'rolled_back'


def test_activation_failure_rolls_back_without_starting_inactive_legacy_consumers(tmp_path,monkeypatch):
    monkeypatch.setattr(release,'verify_lock_identity',Mock())
    monkeypatch.setattr(release,'verify_staged_inputs',Mock())
    monkeypatch.setattr(release,'assert_after_market',Mock())
    p=plan(); services=Services(fail=('start',p['terminal_service']))
    with pytest.raises(RuntimeError): release.transition(p,'cutover','cutover:'+'a'*40,tmp_path/'journal',services)
    assert services.active(p['legacy_collector_service'])
    assert ('start',p['legacy_terminal_service']) not in services.calls
    assert not services.active(p['collector_service'])


def test_rendered_units_use_separate_venvs_and_original_path_overrides(tmp_path):
    p=plan(); release.render_units(p,'/protected/collector.env','/protected/terminal.env',tmp_path/'units')
    collector=(tmp_path/'units'/p['collector_service']).read_text()
    terminal=(tmp_path/'units'/p['terminal_service']).read_text()
    assert p['collector_venv']+'/bin/python' in collector
    assert p['terminal_venv']+'/bin/uvicorn' in terminal
    for key,path in p['paths'].items(): assert 'Environment="'+key+'='+path+'"' in collector
    assert 'Requires=' not in '\n'.join(l for l in terminal.splitlines() if not l.startswith('#'))


def test_environment_preparation_never_touches_rollback_runtime(tmp_path,monkeypatch):
    root=tmp_path/'collector'; root.mkdir()
    (root/'RELEASE.json').write_text(json.dumps({'role':'collector'}))
    calls=Mock(); monkeypatch.setattr(release.subprocess,'run',calls)
    release.prepare_environment(root,'/approved/python3.14')
    assert calls.call_args_list[0].args[0] == ['/approved/python3.14','-m','venv',str(root/'.venv-collector')]
    assert 'requirements-unified.lock' in calls.call_args_list[1].args[0][-1]
    (root/'.venv-collector').mkdir()
    with pytest.raises(ValueError): release.prepare_environment(root,'/approved/python3.14')
    assert calls.call_count == 3


def test_wrong_local_feed_health_rolls_back(tmp_path,monkeypatch):
    for name in ('verify_lock_identity','verify_staged_inputs','assert_after_market'):
        monkeypatch.setattr(release,name,Mock())
    services=Services(); services.local_health=lambda:False
    with pytest.raises(RuntimeError):
        release.transition(plan(),'cutover','cutover:'+'a'*40,tmp_path/'journal',services)
    assert services.active('dhan-collector.service') and not services.active('dhan-unified-collector.service')


@pytest.mark.parametrize('name',['../escape.py','backend/../../escape.py','backend/..\\escape.py'])
def test_stage_rejects_traversal_without_writing(tmp_path,name):
    buffer=io.BytesIO()
    with tarfile.open(fileobj=buffer,mode='w') as tar:
        member=tarfile.TarInfo(name); member.size=1; tar.addfile(member,io.BytesIO(b'x'))
    data=buffer.getvalue(); archive=tmp_path/'bad.tar'; archive.write_bytes(data)
    manifest=dict(role='collector',revision='a'*40,sha256=hashlib.sha256(data).hexdigest(),files=[name])
    with pytest.raises(ValueError): release.stage(archive,manifest,tmp_path/'staged')
    assert not (tmp_path/'staged').exists()
