"""Git Bash/native Windows terminal bridge and non-destructive resume tests."""
import copy
import json
import os
from pathlib import Path
import subprocess
import time
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from tools.ops import unified_deploy as local, unified_deploy_remote as remote, unified_release as release
from tests.deploy_script_test import BASH, checkout
from tests.unified_release_test import commit_unified_fixture, plan


@pytest.mark.parametrize('action',['--deploy','default','--emergency-recovery','--emergency-recover-inactive','--emergency-resume','--emergency-rollback'])
@pytest.mark.parametrize('tty',[True,False])
def test_git_bash_windows_bridge_preserves_args_and_requires_shell_tty(checkout,action,tty):
    repo=commit_unified_fixture(checkout); _,env,tmp=checkout
    capture=tmp/'adapter-args'
    stub=tmp/'bin/winpty'
    stub.write_text('#!/usr/bin/env bash\nprintf "%s\\n" "$@" > "$ADAPTER_CAPTURE"\nexec "$@"\n',newline='\n')
    stub.chmod(0o755)
    harness='''if command -v cygpath >/dev/null; then TEST_BIN="$(cygpath -u "$TEST_BIN")"; fi
export PATH="$TEST_BIN:$PATH"; OSTYPE=msys
test() { if [[ "$1" == -t && "$2" == 0 ]]; then return "$SIMULATED_TTY_STATUS"; fi; builtin test "$@"; }
source "$@"
'''
    args=([] if action=='default' else [action])+(['a'*40] if action=='--emergency-resume' else [])+['--config','config with spaces.json']
    result=subprocess.run([BASH,'-c',harness,'probe',(repo/'deploy.sh').as_posix(),*args],env=dict(env,
        ADAPTER_CAPTURE=capture.as_posix(),SIMULATED_TTY_STATUS='0' if tty else '1'),capture_output=True,text=True)
    assert result.returncode==0,result.stderr
    assert capture.exists() is tty
    if tty:
        assert capture.read_text().splitlines()[1:]==['-m','tools.ops.unified_deploy',*args]


def test_git_bash_ordinary_deployment_does_not_use_emergency_adapter(checkout):
    repo=commit_unified_fixture(checkout); _,env,tmp=checkout
    harness='OSTYPE=msys; test() { return 0; }; winpty() { exit 88; }; source "$@"'
    result=subprocess.run([BASH,'-c',harness,'probe',(repo/'deploy.sh').as_posix(),'--dry-run'],env=env,capture_output=True,text=True)
    assert result.returncode==0,result.stderr


def test_missing_windows_adapter_fails_before_python_or_network(checkout):
    repo=commit_unified_fixture(checkout); _,env,_=checkout
    harness='''OSTYPE=msys
test() { return 0; }
command() { if [[ "$1" == -v && "$2" == winpty ]]; then return 1; fi; builtin command "$@"; }
source "$@"
'''
    result=subprocess.run([BASH,'-c',harness,'probe',(repo/'deploy.sh').as_posix(),'--emergency-recovery'],env=env,capture_output=True,text=True)
    assert result.returncode!=0 and 'winpty' in result.stderr
    assert not (checkout[2]/'network.log').exists()


@pytest.mark.parametrize('answer',['wrong','emergency-recovery:'+'a'*40+' n ',EOFError()])
def test_emergency_input_is_exact_and_eof_is_safe(monkeypatch,answer):
    monkeypatch.setattr(local.sys,'stdin',SimpleNamespace(isatty=lambda:True))
    def read(prompt):
        if isinstance(answer,Exception): raise answer
        return answer
    monkeypatch.setattr('builtins.input',read)
    with pytest.raises(ValueError): local.approve_emergency('emergency-recovery','a'*40,dict(nonce='n'))


def test_native_pipe_displays_retained_challenge_and_resume_hint(monkeypatch,capsys):
    monkeypatch.setattr(local.sys,'stdin',SimpleNamespace(isatty=lambda:False))
    monkeypatch.setenv('NIFTYFLOW_DEPLOY_APPROVAL','emergency-recovery:'+'a'*40)
    with pytest.raises(ValueError,match='--emergency-resume '+'a'*40):
        local.approve_emergency('emergency-recovery','a'*40,dict(nonce='server-owned'))
    assert 'server-owned' in capsys.readouterr().out


def staged(tmp_path,monkeypatch):
    revision='a'*40; root=tmp_path/revision
    p=plan(); p.update(collector_release=str(root/'collector'),terminal_release=str(root/'terminal'))
    ticket=dict(revision=revision,status='PREVALIDATED',used=False,nonce='old-server-nonce',
                expires=time.time()+300,plan=p,journal=str(root/'transaction.json'))
    state=dict(emergency=ticket,last_result='EMERGENCY_PREVALIDATED')
    monkeypatch.setattr(remote,'STAGING',str(tmp_path))
    calls=[]
    monkeypatch.setattr(remote,'preflight',lambda *a:calls.append('preflight'))
    monkeypatch.setattr(release,'verify_staged_inputs',lambda *a:calls.append('checksums'))
    def command(args):
        calls.append('linux' if str(args[-1]).endswith('unified_linux_verify.py') else 'systemd')
        return json.dumps(dict(status='PASS',broker_connections=0))
    monkeypatch.setattr(remote,'command',command)
    monkeypatch.setattr(remote,'emergency_failure',lambda *a:calls.append('sustained-failure') or dict(no_market_progress=True))
    return state,dict(state_file=str(tmp_path/'state.json')),calls


@pytest.mark.parametrize('expired',[False,True])
def test_resume_retains_or_refreshes_nonce_after_full_prevalidation(tmp_path,monkeypatch,expired):
    state,settings,calls=staged(tmp_path,monkeypatch)
    if expired: state['emergency']['expires']=time.time()-1
    before=copy.deepcopy(state)
    result=remote.resume_emergency(dict(revision='a'*40),settings,plan(),state)
    assert calls==['preflight','checksums','linux','systemd','sustained-failure']
    assert result['services_modified'] is False and result['nonce_refreshed'] is expired
    assert (result['nonce']==before['emergency']['nonce']) is not expired
    assert state['emergency']['plan']==before['emergency']['plan'] and state['emergency']['used'] is False
    assert not Path(state['emergency']['journal']).exists()
    if expired:
        with pytest.raises(ValueError,match='single-use'):
            remote.activate_emergency(dict(revision='a'*40,approval='emergency-recovery:'+'a'*40,
                nonce=before['emergency']['nonce']),settings,plan(),state)


@pytest.mark.parametrize('fault',['used','revision','status','journal','hashes','linux','healthy'])
def test_resume_refuses_unsafe_staging_without_changing_ticket(tmp_path,monkeypatch,fault):
    state,settings,calls=staged(tmp_path,monkeypatch)
    request=dict(revision='a'*40)
    if fault=='used': state['emergency']['used']=True
    if fault=='revision': request['revision']='b'*40
    if fault=='status': state['last_result']='CUTOVER_PENDING'
    if fault=='journal':
        p=Path(state['emergency']['journal']); p.parent.mkdir(); p.write_text('{}')
    if fault=='hashes': monkeypatch.setattr(release,'verify_staged_inputs',Mock(side_effect=ValueError('hash mismatch')))
    if fault=='linux': monkeypatch.setattr(remote,'command',lambda args:'{"status":"FAIL"}')
    if fault=='healthy': monkeypatch.setattr(remote,'emergency_failure',Mock(side_effect=ValueError('collector making progress')))
    before=copy.deepcopy(state)
    with pytest.raises(ValueError): remote.resume_emergency(request,settings,plan(),state)
    assert state==before and not Path(settings['state_file']).exists()


def test_local_resume_never_uploads_or_stages_and_passes_exact_server_nonce(monkeypatch):
    config={}; calls=[]
    monkeypatch.setattr(local,'configuration',lambda p:config)
    monkeypatch.setattr(local.shutil,'which',lambda t:t)
    monkeypatch.setattr(local,'verify_local',lambda:calls.append('tests'))
    monkeypatch.setattr(local.subprocess,'check_output',lambda args:b'')
    def api(cfg,action,**values):
        calls.append(action)
        if action=='emergency-resume': return dict(revision='a'*40,nonce='server-nonce')
        assert values==dict(revision='a'*40,approval='emergency-recovery:'+'a'*40,nonce='server-nonce')
        return dict(state='MOCK_ONLY')
    monkeypatch.setattr(local,'remote',api)
    monkeypatch.setattr(local,'approve_emergency',lambda *args:'emergency-recovery:'+'a'*40)
    local.main(['--emergency-resume','a'*40])
    assert calls==['tests','emergency-resume','emergency-activate']


def test_ssh_approval_uses_encrypted_stdin_not_remote_tty_or_arguments(monkeypatch):
    runner=Mock(return_value=SimpleNamespace(stdout='{"state":"MOCK"}'))
    monkeypatch.setattr(local,'run',runner)
    cfg=dict(ssh_host='alias',remote_config='/etc/niftyflow-deploy/config.json',staging_root=remote.STAGING,
             remote_python='/home/ubuntu/miniconda/bin/python')
    local.remote(cfg,'emergency-activate',revision='a'*40,approval='emergency-recovery:'+'a'*40,nonce='private-challenge')
    args=runner.call_args.args[0]
    assert '-t' not in args and '-tt' not in args and 'private-challenge' not in ' '.join(args)
    source=runner.call_args.kwargs['input']
    assert 'private-challenge' in source and runner.call_args.kwargs['capture_output']
    compile(source,'<ssh-controller>','exec')
