#!/usr/bin/env python3
"""Separate committed-source packaging/staging and explicitly approved cutover.

No SSH, credentials, dataset copying, pruning, deployment by default or writes to
existing releases. Operator installs reviewed units/config outside this tool.
"""
import argparse
import hashlib
import io
import json
import os
import re
from pathlib import Path, PurePosixPath
import subprocess
import sys
import tarfile
import time
import urllib.request
from datetime import datetime
from zoneinfo import ZoneInfo

PATH_KEYS = ('COLLECTOR_DATA_ROOT','CONSTITUENTS_DATA_DIR','COLLECTOR_ENV_FILE',
             'NSE_HOLIDAY_FILE','COLLECTOR_LOCK_FILE')


def validate_plan(plan):
    revision = plan['revision']
    if len(revision) != 40 or any(c not in '0123456789abcdef' for c in revision): raise ValueError('Expected pinned Git revision')
    for key in PATH_KEYS:
        path = plan['paths'][key]
        if not re.fullmatch(r'/[A-Za-z0-9_./-]+',path) or '..' in PurePosixPath(path).parts or path == '/' or 'REPLACE' in path:
            raise ValueError('Unresolved or unsafe absolute path: '+key)
        if path != plan['baseline_paths'][key]: raise ValueError('Baseline path mismatch: '+key)
    envs = [plan[key] for key in ('collector_venv','terminal_venv','legacy_collector_venv','legacy_terminal_venv')]
    if envs[0] == envs[1] or any(e in envs[2:] for e in envs[:2]):
        raise ValueError('Candidate environments must be separate from each other and all rollback environments')
    for key in ('collector_venv','terminal_venv','collector_release','terminal_release','layout_manifest'):
        value = plan[key]
        if not re.fullmatch(r'/[A-Za-z0-9_./-]+',value) or '..' in PurePosixPath(value).parts or 'REPLACE' in value: raise ValueError('Invalid '+key)
    for role in ('collector','terminal'):
        if plan[role+'_venv'] != plan[role+'_release']+'/.venv-'+role:
            raise ValueError('Role venv must belong to its isolated staged release')
    if plan['collector_release'] == plan['terminal_release']: raise ValueError('Stage collector and terminal independently')
    services=[plan[k] for k in ('legacy_collector_service','legacy_terminal_service','constituents_service','collector_service','terminal_service')]
    if len(set(services)) != 5 or any(not s.endswith('.service') or not all(c.isalnum() or c in '_.@-' for c in s) for s in services):
        raise ValueError('Distinct explicit service names required')
    return plan


def allowed(name):
    parts = PurePosixPath(name).parts
    if any(p in {'data','state','logs','secrets','credentials','__pycache__','.venv','.venv-unified'} for p in parts): return False
    if name in {'VERSION','AGENTS.md','README.md','pytest.ini','collectors/.env.example','requirements-unified.lock','requirements-unified-dev.txt',
                'requirements-deploy.lock','requirements-replay.txt','deploy.sh'}: return True
    if name.startswith(('backend/','collectors/','tests/','tools/')):
        return name.endswith(('.py','.js')) or name == 'tests/fixtures/unified_collector_golden.json'
    return (name.startswith('frontend/') and name.endswith(('.html','.js','.css','.svg','.png','.webp'))) or (
        name.startswith('deploy/unified/') and name.endswith('.example')) or (
        name.startswith('docs/') and name.endswith('.md')) or name == 'docs/sdk/dhan_sdk_manifest.json'


def package(repo, output):
    repo, output = Path(repo), Path(output)
    def git(*args): return subprocess.check_output(['git','-C',str(repo),*args])
    if git('status','--porcelain','--untracked-files=normal').strip(): raise ValueError('Clean committed checkout required')
    revision=git('rev-parse','HEAD').decode().strip()
    files=[p for p in git('ls-tree','-rz','--name-only','HEAD').decode().split('\0') if allowed(p)]
    for required in ('collectors/dhan_depth_collector.py','collectors/local_ipc.py','backend/local_adapter.py',
                     'requirements-unified.lock','deploy/unified/terminal.env.example','docs/sdk/dhan_sdk_manifest.json'):
        if required not in files: raise ValueError('Incomplete unified source: '+required)
    output.mkdir(parents=True,exist_ok=True)
    archive=git('archive','--format=tar',revision,*files)
    with tarfile.open(fileobj=io.BytesIO(archive)) as tar:
        hashes={}
        for member in tar.getmembers():
            if member.isdir(): continue
            if not member.isfile(): raise ValueError('Only regular committed sources can be packaged')
            hashes[member.name]=hashlib.sha256(tar.extractfile(member).read()).hexdigest()
    # Two independently staged, self-contained source bundles. The terminal
    # requires collectors/local_ipc.py, while acceptance tests cover both roles.
    manifests=[]
    for role in ('collector','terminal'):
        path=output/f'{role}-{revision}.tar'
        if path.exists(): raise ValueError('Refusing to overwrite artifact')
        with path.open('xb') as stream: stream.write(archive)
        manifest={'role':role,'revision':revision,'archive':path.name,
                  'sha256':hashlib.sha256(archive).hexdigest(),'files':files,'file_sha256':hashes}
        path.with_suffix('.json').write_text(json.dumps(manifest,indent=2)+'\n')
        manifests.append(manifest)
    return manifests


def stage(archive, manifest, destination):
    archive, destination = Path(archive), Path(destination)
    if manifest.get('role') not in {'collector','terminal'}: raise ValueError('Unknown staged role')
    if not re.fullmatch('[0-9a-f]{40}',manifest.get('revision','')): raise ValueError('Unpinned staged revision')
    data=archive.read_bytes()
    if hashlib.sha256(data).hexdigest() != manifest['sha256']: raise ValueError('Artifact checksum mismatch')
    with tarfile.open(fileobj=io.BytesIO(data)) as tar:
        members=tar.getmembers()
        if len({m.name for m in members}) != len(members): raise ValueError('Duplicate archive members')
        names=[]
        for member in members:
            path=PurePosixPath(member.name)
            if path.is_absolute() or '..' in path.parts or '\\' in member.name or ':' in member.name or not (member.isdir() or member.isfile()): raise ValueError('Unsafe archive member')
            if member.size > 64*1024*1024: raise ValueError('Oversized release member')
            if member.isfile():
                if not allowed(member.name): raise ValueError('Unapproved release file')
                names.append(member.name)
        if set(names) != set(manifest['files']): raise ValueError('Artifact manifest mismatch')
        destination.mkdir(parents=False,exist_ok=False,mode=0o700)
        for member in members:
            target=destination/member.name
            if member.isdir(): target.mkdir(parents=True,exist_ok=True)
            else:
                target.parent.mkdir(parents=True,exist_ok=True)
                with target.open('xb') as stream: stream.write(tar.extractfile(member).read())
        (destination/'RELEASE.json').write_text(json.dumps(manifest,indent=2)+'\n')


def prepare_environment(release, python, quiet=False):
    release=Path(release)
    manifest=json.loads((release/'RELEASE.json').read_text())
    if manifest.get('role') not in {'collector','terminal'}: raise ValueError('Unknown release role')
    env=release/('.venv-'+manifest['role'])
    if env.exists(): raise ValueError('Never modify an existing environment')
    output=dict(stdout=subprocess.PIPE,stderr=subprocess.PIPE) if quiet else {}
    subprocess.run([python,'-m','venv',str(env)],check=True,**output)
    executable=env/'bin/python'
    subprocess.run([str(executable),'-m','pip','install','--no-deps','-r',str(release/'requirements-unified.lock')],check=True,**output)
    subprocess.run([str(executable),'-m','pip','check'],check=True,**output)


def render_units(plan, collector_env, terminal_env, output, source=None):
    validate_plan(plan)
    for path in (collector_env,terminal_env):
        if not re.fullmatch(r'/[A-Za-z0-9_./-]+',path) or '..' in PurePosixPath(path).parts or 'REPLACE' in path:
            raise ValueError('Resolved protected configuration path required')
    if collector_env == terminal_env: raise ValueError('Separate collector and credential-free terminal configuration required')
    output=Path(output); output.mkdir(parents=False,exist_ok=False,mode=0o700)
    source=Path(source or Path(__file__).resolve().parents[2]/'deploy/unified')
    for role, filename, environment in (('collector','dhan-unified-collector.service.example',collector_env),
                                        ('terminal','niftyflow-local.service.example',terminal_env)):
        lines=[]
        for line in (source/filename).read_text().splitlines():
            if line.startswith('WorkingDirectory='): line='WorkingDirectory='+plan[role+'_release']
            elif line.startswith('EnvironmentFile='): line='EnvironmentFile='+environment
            elif line.startswith('ExecStart='):
                env=plan[role+'_venv']
                line=('ExecStart='+env+'/bin/python -u '+plan[role+'_release']+'/collectors/dhan_depth_collector.py'
                      if role == 'collector' else 'ExecStart='+env+'/bin/uvicorn backend.app:app --host 127.0.0.1 --port 8090 --workers 1')
            elif line.startswith('After=network.target dhan-'): line='After=network.target '+plan['collector_service']
            lines.append(line)
        if role == 'collector':
            index=lines.index('[Service]')+1
            lines[index:index]=['Environment="'+k+'='+v+'"' for k,v in plan['paths'].items() if k in PATH_KEYS]
            lines.insert(index,'Environment="UNIFIED_LAYOUT_MANIFEST='+plan['layout_manifest']+'"')
        (output/plan[role+'_service']).write_text('\n'.join(lines)+'\n')


def verify_lock_identity(plan):
    lock=Path(plan['paths']['COLLECTOR_LOCK_FILE']).stat()
    if [lock.st_dev,lock.st_ino] != plan['baseline_lock_identity']: raise ValueError('Original singleton lock identity changed')


class SystemServices:
    def active(self, name):
        return subprocess.run(['systemctl','is-active','--quiet',name],capture_output=True,timeout=5).returncode == 0
    def action(self, action, name): subprocess.run(['systemctl',action,name],check=True,capture_output=True,timeout=120)
    def local_health(self):
        for _ in range(25):
            try:
                with urllib.request.urlopen('http://127.0.0.1:8090/health',timeout=1) as response:
                    payload=json.load(response)
                if payload.get('feed_source') == 'local': return True
            except (OSError,ValueError): pass
            time.sleep(.2)
        return False


def transition(plan, action, approval, journal, services=None):
    validate_plan(plan)
    if approval != f'{action}:{plan["revision"]}': raise ValueError('Explicit operator action:revision approval required')
    services=services or SystemServices()
    journal=Path(journal)
    keys=('legacy_collector_service','legacy_terminal_service','constituents_service','collector_service','terminal_service')
    def save(record):
        temp=journal.with_suffix('.tmp')
        with temp.open('w') as stream:
            stream.write(json.dumps(record,indent=2)+'\n'); stream.flush(); os.fsync(stream.fileno())
        os.chmod(temp,0o600); temp.replace(journal)
        if os.name=='posix':
            fd=os.open(str(journal.parent),os.O_RDONLY|os.O_DIRECTORY)
            try: os.fsync(fd)
            finally: os.close(fd)
    def restore(record):
        if record.get('installation_evidence') and hasattr(services,'installation_restore_precheck'):
            services.installation_restore_precheck(record)
        if record.get('emergency') and hasattr(services,'before_restore'): services.before_restore()
        stop_keys=('terminal_service','collector_service','legacy_terminal_service','constituents_service','legacy_collector_service') if record.get('installation_evidence') else ('terminal_service','collector_service')
        for key in stop_keys:
            if key == 'terminal_service' and record.get('keep_terminal'):
                services.verify_preserved_terminal(record)
                continue
            services.action('stop',plan[key])
            if services.active(plan[key]): raise RuntimeError('Candidate still active; refusing duplicate acquisition')
        if hasattr(services,'verify_stopped'): services.verify_stopped()
        if hasattr(services,'restore_configuration'): services.restore_configuration(record)
        for key in keys:
            desired=record['baseline'][plan[key]]
            if (record.get('emergency') or record.get('resume_acquisition') is False) and key in ('collector_service','legacy_collector_service','constituents_service'):
                desired=False  # Failed acquisition is never automatically restarted.
            if record.get('resume_acquisition') is False and key=='legacy_terminal_service': desired=False
            if desired: services.action('start',plan[key])
            elif services.active(plan[key]): services.action('stop',plan[key])
            if services.active(plan[key]) != desired:
                record['status']='rollback_failed'; save(record)
                raise RuntimeError('Baseline service state not restored: '+plan[key])
        degraded=record.get('emergency') or (record.get('resume_acquisition') is False and any(record['baseline'][plan[k]] for k in ('collector_service','legacy_collector_service','constituents_service')))
        record['status']='rolled_back_degraded' if degraded else 'rolled_back'; save(record)
    if action == 'rollback':
        record=json.loads(journal.read_text())
        if record['revision'] != plan['revision'] or record['plan'] != plan: raise ValueError('Rollback plan/journal mismatch')
        restore(record); return record
    emergency=action == 'emergency-recovery'
    if action != 'cutover' and not emergency: raise ValueError('Unknown transition')
    if journal.exists(): raise ValueError('Existing operation journal; inspect or rollback first')
    if not plan.get('linux_acceptance_passed') or (not emergency and not plan.get('after_market_approved')):
        raise ValueError('Linux acceptance and explicit after-market approval required')
    verify_staged_inputs(plan)
    if emergency:
        services.emergency_precheck()
    else:
        if not getattr(services,'live_installation',False): assert_after_market()
        if hasattr(services,'installation_evidence'): services.installation_precheck()
    # Exact lock identity is mandatory, not merely a matching string.
    verify_lock_identity(plan)
    baseline={plan[k]:services.active(plan[k]) for k in keys}
    upgrade = bool(plan.get('previous_release'))
    if emergency:
        inactive=getattr(services,'evidence',{}).get('inactive',False)
        if any(baseline[plan[k]] for k in keys[:3]) or baseline[plan['collector_service']]==inactive:
            raise ValueError('Emergency requires one known unified collector and no legacy owners')
    elif hasattr(services,'installation_evidence'):
        if any(baseline[plan[k]]!=(services.installation_evidence['pids'][plan[k]]>0) for k in keys):
            raise ValueError('Reviewed installation baseline changed')
    elif upgrade:
        if any(baseline[plan[k]] for k in keys[:3]) or not all(baseline[plan[k]] for k in keys[3:]):
            raise ValueError('Upgrade requires only both known-good unified services active')
    else:
        if not baseline[plan['legacy_collector_service']]: raise ValueError('Expected known-good collector active')
        if baseline[plan['collector_service']] or baseline[plan['terminal_service']]: raise ValueError('Candidate already active')
    record={'revision':plan['revision'],'plan':plan,'baseline':baseline,'status':'preparing'}
    if hasattr(services,'installation_evidence'):
        record.update(installation_evidence=services.installation_evidence,
                      resume_acquisition=services.installation_evidence['resume_acquisition'])
        if getattr(services,'live_installation',False):
            record.update(resume_acquisition=False,live_installation=True)
    if emergency:
        record.update(emergency=True,keep_terminal=services.keep_terminal,
                      emergency_evidence=getattr(services,'evidence',{}))
    save(record)
    if hasattr(services,'snapshot_configuration'):
        services.snapshot_configuration(record); save(record)
    try:
        if record.get('live_installation'):
            record['cutover_gap']={'interruption_started_ts':time.time(),'research_continuity':'PARTIAL',
                                   'kind':'conservative_interruption_window'}; save(record)
        for key in ('terminal_service','collector_service','legacy_terminal_service','constituents_service','legacy_collector_service'):
            if key == 'terminal_service' and record.get('keep_terminal'): continue
            if services.active(plan[key]): services.action('stop',plan[key])
            if services.active(plan[key]): raise RuntimeError('Old consumer remains active')
        if hasattr(services,'verify_stopped'): services.verify_stopped()
        if hasattr(services,'install_configuration'): services.install_configuration(record)
        services.action('start',plan['collector_service'])
        if not services.active(plan['collector_service']): raise RuntimeError('Candidate collector failed')
        if not record.get('keep_terminal'): services.action('start',plan['terminal_service'])
        if not services.active(plan['terminal_service']): raise RuntimeError('Candidate terminal failed')
        if not services.local_health(): raise RuntimeError('Terminal must expose feed_source=local')
        if record.get('live_installation'):
            record['acceptance']=services.live_evidence
            record['cutover_gap']['fresh_data_confirmed_ts']=time.time()
        record['status']='emergency_live_verified' if emergency else 'started_acceptance_pending'
        if emergency: record['acceptance']=getattr(services,'live_evidence',{})
        save(record)
    except BaseException:
        if record.get('live_installation'):
            record['acceptance']=getattr(services,'live_evidence',{})
            record['cutover_gap']['failure_ts']=time.time(); save(record)
        restore(record)
        raise
    return record


def assert_after_market():
    if market_collection_hours():
        raise ValueError('Automatic transitions are refused during market collection hours')


def market_collection_hours():
    now=datetime.now(ZoneInfo('Asia/Kolkata'))
    minutes=now.hour*60+now.minute
    return now.weekday()<5 and 9*60+15 <= minutes <= 15*60+40


def verify_staged_inputs(plan):
    report=json.loads(Path(plan['linux_report']).read_text())
    if report.get('status') != 'PASS' or report.get('broker_connections') != 0:
        raise ValueError('Passing credential-free Linux report required')
    for role in ('collector','terminal'):
        root=Path(plan[role+'_release'])
        manifest=json.loads((root/'RELEASE.json').read_text())
        if manifest['role'] != role or manifest['revision'] != plan['revision']:
            raise ValueError('Staged role/revision mismatch')
        hashes=manifest.get('file_sha256',{})
        if not hashes or set(hashes) != set(manifest['files']): raise ValueError('Incomplete staged source hashes')
        for name,expected in hashes.items():
            if not allowed(name) or '\\' in name or '..' in PurePosixPath(name).parts:
                raise ValueError('Unsafe staged source path')
            target=root/name
            if target.is_symlink() or hashlib.sha256(target.read_bytes()).hexdigest() != expected:
                raise ValueError('Staged source changed: '+name)
        if not (Path(plan[role+'_venv'])/'bin/python').is_file(): raise ValueError('Candidate venv not prepared')


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    commands=parser.add_subparsers(dest='command',required=True)
    p=commands.add_parser('package'); p.add_argument('--repo',default='.'); p.add_argument('--output',required=True)
    p=commands.add_parser('stage'); p.add_argument('--archive',required=True); p.add_argument('--manifest',required=True); p.add_argument('--destination',required=True)
    p=commands.add_parser('prepare-env'); p.add_argument('--release',required=True); p.add_argument('--python',required=True)
    p=commands.add_parser('render'); p.add_argument('--plan',required=True); p.add_argument('--collector-env',required=True); p.add_argument('--terminal-env',required=True); p.add_argument('--output',required=True)
    for action in ('cutover','rollback'):
        p=commands.add_parser(action); p.add_argument('--plan',required=True); p.add_argument('--journal',required=True); p.add_argument('--approve',required=True)
    args=parser.parse_args()
    if args.command == 'package': print(json.dumps(package(args.repo,args.output),indent=2))
    elif args.command == 'stage': stage(args.archive,json.loads(Path(args.manifest).read_text()),args.destination)
    elif args.command == 'prepare-env': prepare_environment(args.release,args.python)
    elif args.command == 'render': render_units(json.loads(Path(args.plan).read_text()),args.collector_env,args.terminal_env,args.output)
    else:
        if sys.platform != 'linux' or os.geteuid() != 0: raise SystemExit('Operator service transitions require local Linux root')
        transition(json.loads(Path(args.plan).read_text()),args.command,args.approve,args.journal)


if __name__ == '__main__': main()
