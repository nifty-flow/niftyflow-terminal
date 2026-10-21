"""Windows/Git Bash entry point. Remote execution is explicit; dry-run is offline."""
import argparse
import json
import os
from pathlib import Path
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
import uuid

from tools.ops import unified_release as release

ROOT = Path(__file__).resolve().parents[2]


def run(args, **kwargs):
    return subprocess.run(args, check=True, text=True, **kwargs)


def configuration(path):
    config = json.loads(Path(path).read_text(encoding='utf-8-sig'))
    if not re.fullmatch(r'[A-Za-z0-9_.-]+', config['ssh_host']) or config['ssh_host'].startswith('-'):
        raise ValueError('Use an existing SSH alias or hostname')
    if config.get('ssh_user', 'ubuntu') != 'ubuntu': raise ValueError('Expected ubuntu SSH user')
    for key, default in [('remote_python','/home/ubuntu/miniconda/bin/python'),
                         ('staging_root','/home/ubuntu/trading-bot/unified-staging'),
                         ('remote_config','/etc/niftyflow-deploy/config.json')]:
        config.setdefault(key, default)
        if not re.fullmatch(r'/[A-Za-z0-9_./-]+', config[key]) or '..' in Path(config[key]).parts:
            raise ValueError('Unsafe '+key)
    if config['remote_python'] != '/home/ubuntu/miniconda/bin/python':
        raise ValueError('Release manager must use the production Miniconda Python')
    if config['staging_root'] != '/home/ubuntu/trading-bot/unified-staging':
        raise ValueError('Unexpected staging root')
    return config


def remote(config, action, **values):
    # A single shell-quoted command, code through stdin: no multiline shell interpolation.
    request = dict(action=action, config=config['remote_config'], staging=config['staging_root'], **values)
    source = 'import types,sys\nrelease=types.ModuleType("release")\nexec('+repr((ROOT/'tools/ops/unified_release.py').read_text())+',release.__dict__)\n'
    source += (ROOT/'tools/ops/unified_deploy_remote.py').read_text()
    source += '\ntry:\n    entry('+repr(request)+')\nexcept Exception as exc:\n    print(json.dumps({"state":"FAILED","error":public_error(exc)}))\n    sys.exit(1)\n'
    command = shlex.join(['sudo','-n',config['remote_python'],'-'])
    try:
        result = run(['ssh','-o','BatchMode=yes','-o','StrictHostKeyChecking=yes','-o','ConnectTimeout=15',
                      '-o','ServerAliveInterval=15','-o','ServerAliveCountMax=3',
                      'ubuntu@'+config['ssh_host'], command], input=source, capture_output=True)
    except subprocess.CalledProcessError as exc:
        try: message=json.loads(exc.stdout)['error']
        except (ValueError,TypeError,KeyError): message='SSH/privilege/controller failure; inspect --status before retrying'
        raise ValueError('Remote: '+message) from None
    return json.loads(result.stdout)


def verify_local():
    run([sys.executable,'-m','pytest','-q'], cwd=ROOT)
    run([sys.executable,'-m','tests.smoke_test'], cwd=ROOT)
    run([sys.executable,'-m','compileall','-q','backend','collectors','tools'], cwd=ROOT)
    run([sys.executable,'-m','pip','check'], cwd=ROOT)
    if not shutil.which('node'): raise ValueError('Node.js is required')
    for test in sorted((ROOT/'tests').glob('*test.js')): run(['node',str(test)], cwd=ROOT)


def approve(config, action, revision):
    expected = action+':'+revision
    if os.getenv('NIFTYFLOW_DEPLOY_APPROVAL', config.get('maintenance_approval','')) == expected:
        return expected
    if not sys.stdin.isatty(): raise ValueError('Explicit approval required: '+expected)
    if input('After-hours maintenance: type '+expected+' to proceed: ').strip() != expected:
        raise ValueError('Approval declined')
    return expected


def approve_emergency(action, revision, challenge):
    """Always fresh interactive approval; environment/config approvals ignored."""
    expected=action+':'+revision+' '+challenge['nonce']
    print(json.dumps(challenge,indent=2),flush=True)
    if not sys.stdin.isatty():
        recovery='--emergency-resume '+revision if action=='emergency-recovery' else '--emergency-rollback'
        raise ValueError('Emergency approval requires an interactive operator terminal; in Windows Git Bash use '
                         'bash deploy.sh (winpty adapter), or an interactive Windows console. '
                         'Staging is retained; resume with '+recovery)
    try:
        answer=input('Final emergency authorization: type '+expected+' to proceed: ')
    except EOFError:
        raise ValueError('Emergency approval input closed; staging and unused server challenge retained') from None
    if answer!=expected:
        raise ValueError('Emergency approval declined')
    return action+':'+revision


def approve_installation(revision,challenge):
    """The ordinary command requests one fresh approval after both roles stage."""
    expected='cutover:'+revision+' '+challenge['nonce']
    if challenge.get('interruption'):
        print('WARNING: ACTIVE TRADING SESSION. This stops live collection and both services, flushes writers, and creates an unavoidable research data gap. Failed acquisition will remain stopped; the broken collector will not restart.',flush=True)
        expected+=' INTERRUPT-LIVE'
    print(json.dumps(challenge,indent=2),flush=True)
    if not sys.stdin.isatty():
        raise ValueError('Installation staged; interactive approval required. Rerun bash deploy.sh in Git Bash or a Windows console')
    label='Trading-session interruption' if challenge.get('interruption') else 'After-hours installation'
    try: answer=input(label+': type '+expected+' to change services: ')
    except EOFError: raise ValueError('Approval input closed; rerun bash deploy.sh to revalidate retained staging') from None
    if answer!=expected: raise ValueError('Installation approval declined; staging retained')
    return 'cutover:'+revision+(' INTERRUPT-LIVE' if challenge.get('interruption') else '')


def _main(argv=None, attempt=None):
    parser=argparse.ArgumentParser(description=__doc__)
    group=parser.add_mutually_exclusive_group()
    for action in ('dry-run','status','logs','rollback','preflight','deploy','bootstrap',
                   'emergency-recovery','emergency-recover-inactive','inactive-recovery-inspect','emergency-rollback','recovery-status','emergency-inspect'):
        group.add_argument('--'+action, dest='action', action='store_const', const=action)
    group.add_argument('--emergency-resume',metavar='REVISION')
    parser.add_argument('--config',default='.env.deploy')
    args=parser.parse_args(argv); action='emergency-resume' if args.emergency_resume else args.action or 'deploy'
    if action == 'dry-run':
        verify_local()
        output=Path(tempfile.mkdtemp(prefix='niftyflow-unified-'))
        manifests=release.package(ROOT,output)
        for m in manifests: release.stage(output/m['archive'],m,output/m['role'])
        print(json.dumps(dict(state='STAGED_OFFLINE',revision=manifests[0]['revision'],artifacts=str(output),vps_modified=False),indent=2))
        return
    config=configuration(args.config)
    if attempt is not None and action == 'deploy':
        attempt.update(config=config, revision=subprocess.check_output(['git','-C',str(ROOT),'rev-parse','HEAD'],text=True).strip())
    if not shutil.which('ssh'): raise ValueError('OpenSSH is required')
    if action == 'bootstrap':
        if config.get('bootstrap_approval') != 'bootstrap:niftyflow-unified-v1':
            raise ValueError('Explicit bootstrap:niftyflow-unified-v1 approval required in local config')
        settings=json.loads(Path(config['bootstrap_settings_file']).read_text())
        plan=json.loads(Path(config['bootstrap_layout_file']).read_text())
        result=remote(config,'bootstrap',settings=settings,plan=plan,approval=config['bootstrap_approval'])
    elif action in ('status','logs','preflight','recovery-status','emergency-inspect','inactive-recovery-inspect'):
        result=remote(config,action)
    elif action == 'emergency-resume':
        revision=args.emergency_resume
        if not re.fullmatch('[0-9a-f]{40}',revision): raise ValueError('Exact 40-character staged revision required')
        verify_local()
        if subprocess.check_output(['git','-C',str(ROOT),'status','--porcelain','--untracked-files=normal']).strip():
            raise ValueError('Clean committed controller checkout required')
        challenge=remote(config,'emergency-resume',revision=revision)
        approval=approve_emergency('emergency-recovery',revision,challenge)
        result=remote(config,'emergency-activate',revision=revision,approval=approval,nonce=challenge['nonce'])
    elif action == 'emergency-rollback':
        challenge=remote(config,'emergency-rollback-prepare')
        result=remote(config,'emergency-rollback',
                      approval=approve_emergency('emergency-rollback',challenge['revision'],challenge),
                      nonce=challenge['nonce'])
    elif action == 'rollback':
        status=remote(config,'status')
        revision=status.get('rollback_revision')
        if not revision: raise ValueError('No rollback transaction available')
        result=remote(config,'rollback',approval=approve(config,'rollback',revision))
    else:
        verify_local()
        output=Path(tempfile.mkdtemp(prefix='niftyflow-unified-'))
        manifests=release.package(ROOT,output); revision=manifests[0]['revision']
        if attempt is not None and 'config' in attempt: attempt['revision']=revision
        emergency=action in ('emergency-recovery','emergency-recover-inactive')
        approval=None
        remote(config,'preflight')
        prepared=(remote(config,'inactive-recovery-prepare' if action=='emergency-recover-inactive' else 'emergency-prepare',revision=revision) if emergency else
                  remote(config,'receive',revision=revision))
        incoming=prepared['incoming']
        if not re.fullmatch(re.escape(config['staging_root']+'/incoming-'+revision)+r'(?:-[0-9a-f]{16})?',incoming):
            raise ValueError('Unexpected upload destination')
        for m in ([] if prepared.get('staged') else manifests):
            for file in (output/m['archive'], (output/m['archive']).with_suffix('.json')):
                # Relative basename avoids scp interpreting Windows C: as a host.
                run(['scp','-o','BatchMode=yes','-o','StrictHostKeyChecking=yes',file.name,
                     'ubuntu@'+config['ssh_host']+':'+incoming+'/'],cwd=output)
        if emergency:
            challenge=remote(config,'emergency-stage',revision=revision)
            approval=approve_emergency('emergency-recovery',revision,challenge)
            result=remote(config,'emergency-activate',revision=revision,approval=approval,nonce=challenge['nonce'])
        else:
            challenge=remote(config,'deploy',revision=revision)
            approval=approve_installation(revision,challenge)
            result=remote(config,'deploy',revision=revision,approval=approval,nonce=challenge['nonce'],
                          **({'interrupt_live':True} if challenge.get('interruption') else {}))
    if attempt is not None: attempt['result']=result
    print(json.dumps(result,indent=2))


def main(argv=None):
    attempt = {'id': uuid.uuid4().hex}
    try:
        return _main(argv, attempt)
    except BaseException as exc:
        attempt['failure'] = (str(exc)[:500] if isinstance(exc, ValueError) else type(exc).__name__)
        raise
    finally:
        if 'config' in attempt:
            try:
                result = remote(attempt['config'], 'notify-outcome', attempt_id=attempt['id'],
                    revision=attempt['revision'], outcome=attempt.get('result',{}).get('state','FAILED'),
                    failure=attempt.get('failure'))
                if result.get('notification') != 'SENT':
                    print('Deployment notification delivery unconfirmed; inspect retained outcome.', file=sys.stderr)
            except Exception:
                # Notification transport never changes deployment/rollback outcome.
                print('Deployment notification unavailable; inspect --status and local failure output.', file=sys.stderr)


if __name__ == '__main__':
    try: main()
    except (ValueError,OSError,KeyError,TypeError,subprocess.CalledProcessError) as exc:
        # Do not print remote stderr: SDK errors can contain credential-bearing URLs.
        print('DEPLOYMENT FAILED: '+(str(exc) if not isinstance(exc,subprocess.CalledProcessError) else 'command failed; inspect protected VPS diagnostics'),file=sys.stderr)
        sys.exit(1)
