"""Trusted release controller sent over SSH stdin, run by Miniconda as root.

Never imports broker SDKs or reads credential-file contents. Tests inject all
system interactions. Only explicit entry() actions can mutate the host.
"""
import copy
from contextvars import ContextVar
try:
    import fcntl
    import grp
    import pwd
except ImportError:  # Allows offline Windows contract tests; entry refuses Windows.
    fcntl = grp = pwd = None
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time
import urllib.request

if 'release' not in globals():
    from tools.ops import unified_release as release

SERVICES = ('dhan-collector.service','niftyflow.service','nifty-constituents-collector.service',
            'dhan-unified-collector.service','niftyflow-local.service')
STAGING = '/home/ubuntu/trading-bot/unified-staging'
CONFIG_ROOT = Path('/etc/niftyflow-deploy')
UNIT_ROOT = Path('/etc/systemd/system')
HEALTH_STARTUP_SECONDS = 120
HEALTH_DEADLINE = ContextVar('health_deadline', default=None)


def io_timeout(normal):
    deadline=HEALTH_DEADLINE.get()
    if deadline is None: return normal
    remaining=deadline-time.monotonic()
    if remaining<=0: raise TimeoutError('Startup validation deadline expired')
    return min(normal,remaining)


def command(args, **kwargs):
    normal=kwargs.pop('timeout',120)
    if HEALTH_DEADLINE.get() is not None: normal=min(normal,5)
    timeout=io_timeout(normal)
    return subprocess.run(args,check=True,capture_output=True,text=True,timeout=timeout,**kwargs).stdout.strip()


def absolute(value):
    if not isinstance(value,str) or not re.fullmatch(r'/[A-Za-z0-9_./-]+',value) or '..' in Path(value).parts or 'REPLACE' in value or value == '/':
        raise ValueError('Resolved safe absolute path required')
    return Path(value)


def validate_settings(settings,plan):
    if settings.get('logging','legacy') not in ('legacy','journald'):
        raise ValueError('Unsupported logging configuration')
    persistent={'state','replay_cache'} if settings.get('logging')=='journald' else {'state','replay_cache','logs'}
    if set(settings['persistent_paths'])!=persistent:
        raise ValueError('Explicit existing persistent paths required; journald needs no logs directory')
    if set(settings['terminal_paths'])!={'PAPER_SIGNAL_JOURNAL_ROOT','NIFTY_DATA_ROOT','ANALYST_AMT_TRAIL_ROOT'}:
        raise ValueError('Explicit terminal persistence paths required')
    for path in [settings[k] for k in ('plan_template','collector_env','terminal_env','state_file')]+list(settings['persistent_paths'].values())+list(settings['terminal_paths'].values()):
        absolute(path)
    if settings['collector_env']!=plan['paths']['COLLECTOR_ENV_FILE']:
        raise ValueError('Collector must use the original protected environment')
    setup=settings.get('paper_journal_setup')
    if setup is not None:
        expected=absolute(plan['paths']['COLLECTOR_DATA_ROOT'])/'niftyflow'/'paper_journal'
        if setup.get('create_if_missing') is not True or absolute(settings['terminal_paths']['PAPER_SIGNAL_JOURNAL_ROOT'])!=expected:
            raise ValueError('Only the explicitly approved paper journal can be provisioned')
        roots=setup.get('legacy_roots')
        if not isinstance(roots,list) or len(roots)!=1 or absolute(roots[0])!=absolute(settings['terminal_paths']['NIFTY_DATA_ROOT'])/'paper_signals':
            raise ValueError('Original public journal root must be checked; no implicit relocation')
    return settings


def check_journal_setup(settings,plan):
    setup=settings.get('paper_journal_setup')
    if setup is None: return
    validate_settings(settings,plan)
    target=absolute(settings['terminal_paths']['PAPER_SIGNAL_JOURNAL_ROOT'])
    if not absolute(plan['paths']['COLLECTOR_DATA_ROOT']).is_dir():
        raise ValueError('Verified collector data root must already exist')
    for path in (absolute(plan['paths']['COLLECTOR_DATA_ROOT']),target.parent,target):
        if path.is_symlink(): raise ValueError('Paper journal path must not traverse symlinks')
        if path.exists() and not path.is_dir(): raise ValueError('Paper journal path must be a directory')
    for name in setup['legacy_roots']:
        legacy=absolute(name)
        if legacy!=target and (legacy.is_symlink() or (legacy.exists() and any(legacy.iterdir()))):
            raise ValueError('Existing legacy journal records require explicit reconciliation; nothing will be moved')


def provision_journal(settings,plan):
    check_journal_setup(settings,plan)
    if settings.get('paper_journal_setup') is None: return []
    target=absolute(settings['terminal_paths']['PAPER_SIGNAL_JOURNAL_ROOT'])
    created=[]
    for path in (target.parent,target):
        if not path.exists():
            path.mkdir(mode=0o750)
            os.chown(path,pwd.getpwnam('ubuntu').pw_uid,grp.getgrnam('niftyflow-feed').gr_gid)
            created.append(str(path))
    return created


def public_config(path):
    path=absolute(str(path)); info=path.stat()
    if path.is_symlink() or info.st_uid != 0 or info.st_mode & 0o022:
        raise ValueError('Deployment configuration must be root-owned and not group/world writable')
    return json.loads(path.read_text())


def save(path, obj):
    path=Path(path); temp=path.with_suffix('.new')
    if path.is_symlink() or temp.is_symlink(): raise ValueError('Refusing configuration symlink')
    with temp.open('w') as stream: json.dump(obj,stream,indent=2)
    temp.chmod(0o600); temp.replace(path)


def service_states():
    return {name:dict(active=command(['systemctl','show',name,'-p','ActiveState','--value']),
                      enabled=command(['systemctl','show',name,'-p','UnitFileState','--value'])) for name in SERVICES}


def as_user(code, *args):
    return command(['runuser','-u','ubuntu','-g','niftyflow-feed','--',sys.executable,'-c',code,*map(str,args)],timeout=5)


def check_process_owners():
    known={int(command(['systemctl','show',name,'-p','MainPID','--value']) or 0) for name in SERVICES}
    for proc in Path('/proc').iterdir():
        if not proc.name.isdigit(): continue
        try: args=(proc/'cmdline').read_bytes().split(b'\0')
        except FileNotFoundError: continue
        scripts={Path(os.fsdecode(arg)).name for arg in args if arg}
        if scripts & {'dhan_depth_collector.py','dhan_nifty_constituents_collector.py'} and int(proc.name) not in known:
            raise ValueError('Independent collector process detected; refusing duplicate upstream ownership')


def preflight(settings, plan):
    release.validate_plan(plan); release.verify_lock_identity(plan)
    validate_settings(settings,plan); check_journal_setup(settings,plan)
    if settings['collector_env'] != plan['paths']['COLLECTOR_ENV_FILE']:
        raise ValueError('Collector must use the original protected environment')
    if tuple(plan[k] for k in ('legacy_collector_service','legacy_terminal_service','constituents_service','collector_service','terminal_service')) != SERVICES:
        raise ValueError('Service identities must match the reviewed Oracle layout')
    for tool in ('systemctl','systemd-analyze','runuser','groupadd','usermod'):
        command(['/bin/sh','-c','command -v "$1"','check',tool])
    for name in SERVICES[3:]:
        if command(['systemctl','show',name,'-p','DropInPaths','--value']):
            raise ValueError('Existing unified unit drop-ins require explicit operator review')
        fragment=command(['systemctl','show',name,'-p','FragmentPath','--value'])
        if fragment and fragment != str(UNIT_ROOT/name): raise ValueError('Unexpected unified unit source')
    user=pwd.getpwnam('ubuntu'); group=grp.getgrnam('niftyflow-feed')
    if user.pw_gid != group.gr_gid and 'ubuntu' not in group.gr_mem:
        raise ValueError('ubuntu must belong to niftyflow-feed; run approved bootstrap')
    for name in ('collector_env','terminal_env','state_file'):
        absolute(settings[name])
    # Metadata only: never read original .env.
    for key,path in plan['paths'].items():
        info=absolute(path).stat()
        if key == 'COLLECTOR_ENV_FILE' and info.st_mode & 0o007:
            raise ValueError('Original credential file is world accessible')
    for path in [plan['paths']['COLLECTOR_DATA_ROOT'],plan['paths']['CONSTITUENTS_DATA_DIR'],*settings['persistent_paths'].values(),*settings['terminal_paths'].values()]:
        absolute(path)
        as_user('import os,sys; p=sys.argv[1]; assert os.path.isdir(p) and os.access(p,os.R_OK|os.W_OK|os.X_OK)',path)
    for name in ('collector_env','terminal_env'):
        as_user('import os,sys; assert os.access(sys.argv[1],os.R_OK)',settings[name])
    states=service_states()
    if any(s['enabled'] not in ('enabled','disabled','', 'not-found') for s in states.values()):
        raise ValueError('Masked/static/linked units require operator review')
    check_process_owners()
    return dict(state='PREFLIGHT_PASS',services=states,python=sys.executable)


def get_json(path):
    with urllib.request.urlopen('http://127.0.0.1:8090'+path,timeout=io_timeout(2)) as response:
        if response.status != 200: raise ValueError('Application endpoint failed')
        body=response.read(2*1024*1024+1)
        io_timeout(2)
        if len(body)>2*1024*1024: raise ValueError('Oversized application health response')
        return json.loads(body)


def validate_health(health):
    if health.get('feed_source') != 'local': raise ValueError('Terminal feed must be local')
    local=health.get('local_feed',{})
    if not local: raise ValueError('Missing local IPC health')
    if not 0 <= time.time()*1000-(local.get('upstream_ts_ms') or 0) <= 2500:
        raise ValueError('IPC heartbeat is missing/stale')
    if not health.get('market_open') and health.get('session') == 'closed':
        return 'MARKET_CLOSED'
    if not local.get('ready') or local.get('upstream_state') != 'RECEIVING':
        raise ValueError('Market-open feed is not ready/healthy')
    stamps=local.get('source_timestamps_ms',{})
    now=time.time()*1000
    if any(not 0 <= now-stamps.get(stream,0) <= 2500 for stream in ('depth','futures','spot')):
        raise ValueError('Feed freshness exceeded 2500ms')
    return 'RECEIVING'


def check_ipc():
    # Under the real service identity/group, negotiate hello only: no market SDK.
    return as_user('''import socket,struct,json,os,stat,grp,pwd
p='/run/niftyflow-feed/market.sock'
uid=pwd.getpwnam('ubuntu').pw_uid
gid=grp.getgrnam('niftyflow-feed').gr_gid
for path,mode in ((os.path.dirname(p),0o750),(p,0o660)):
    info=os.stat(path)
    assert info.st_uid==uid and info.st_gid==gid
    assert stat.S_IMODE(info.st_mode)==mode
assert stat.S_ISSOCK(os.stat(p).st_mode)
with socket.socket(socket.AF_UNIX) as sock:
    sock.settimeout(3)
    sock.connect(p)
    body=json.dumps({'schema_version':1,'event_type':'subscribe'}).encode()
    sock.sendall(struct.pack('!I',len(body))+body)
    with sock.makefile('rb') as stream:
        size=struct.unpack('!I',stream.read(4))[0]
        assert 0<size<=1048576
        hello=json.loads(stream.read(size))
        assert hello['event_type']=='hello' and hello['schema_version']==1
print('HANDSHAKE_PASS')''')


class ManagedServices(release.SystemServices):
    def __init__(self, plan, settings, rendered):
        self.plan,self.settings,self.rendered=plan,settings,Path(rendered)

    def active(self,name):
        return subprocess.run(['systemctl','is-active','--quiet',name],capture_output=True,timeout=io_timeout(5)).returncode==0

    def action(self,action,name):
        if action=='stop' and command(['systemctl','show',name,'-p','LoadState','--value'])=='not-found':
            state=command(['systemctl','show',name,'-p','ActiveState','--value'])
            pid=command(['systemctl','show',name,'-p','MainPID','--value'])
            if state!='inactive' or pid!='0': raise RuntimeError('Absent unit has ambiguous process state')
            return  # Failed first install: no unit/process exists to stop.
        return super().action(action,name)

    def snapshot_configuration(self, record):
        record['unit_backup']={name:(UNIT_ROOT/name).read_text() if (UNIT_ROOT/name).exists() else None for name in SERVICES[3:]}
        record['unit_metadata']={name:dict(mode=(UNIT_ROOT/name).stat().st_mode & 0o777,
                                          uid=(UNIT_ROOT/name).stat().st_uid,gid=(UNIT_ROOT/name).stat().st_gid)
                                 for name in SERVICES[3:] if (UNIT_ROOT/name).exists()}
        record['enabled_states']=service_states()

    def install_configuration(self, record):
        for name in SERVICES[3:]:
            target=UNIT_ROOT/name
            if target.is_symlink(): raise ValueError('Refusing unit symlink')
            target.write_text((self.rendered/name).read_text()); target.chmod(0o644)
        command(['systemctl','daemon-reload'])
        self.verify_units()
        for name in SERVICES[:3]: command(['systemctl','disable',name])
        for name in SERVICES[3:]: command(['systemctl','enable',name])

    def restore_configuration(self, record):
        for name in SERVICES[3:]:
            if (UNIT_ROOT/name).exists() or command(['systemctl','show',name,'-p','LoadState','--value'])!='not-found':
                command(['systemctl','disable',name])
        for name,content in record['unit_backup'].items():
            target=UNIT_ROOT/name
            if target.is_symlink(): raise ValueError('Refusing unit symlink')
            if content is None:
                if target.exists(): target.unlink()  # only newly installed unit, never data
            else:
                target.write_text(content)
                metadata=record.get('unit_metadata',{}).get(name,dict(mode=0o644,uid=0,gid=0))
                target.chmod(metadata['mode'])
                if os.name=='posix': os.chown(target,metadata['uid'],metadata['gid'])
        command(['systemctl','daemon-reload'])
        for name,expected in record['enabled_states'].items():
            if expected['enabled'] in ('enabled','disabled'):
                command(['systemctl','enable' if expected['enabled']=='enabled' else 'disable',name])
            actual=command(['systemctl','show',name,'-p','UnitFileState','--value'])
            if actual != expected['enabled']: raise ValueError('Enabled state changed: '+name)

    def verify_units(self):
        for role in ('collector','terminal'):
            name=self.plan[role+'_service']
            for key,expected in [('WorkingDirectory',self.plan[role+'_release']),('User','ubuntu'),('Group','niftyflow-feed')]:
                if command(['systemctl','show',name,'-p',key,'--value']) != expected: raise ValueError('Effective unit mismatch: '+key)
            execution=command(['systemctl','show',name,'-p','ExecStart','--value'])
            if self.plan[role+'_venv']+'/bin/' not in execution: raise ValueError('Wrong service interpreter')
            if role == 'terminal':
                env=command(['systemctl','show',name,'-p','Environment','--value'])
                if 'NIFTYFLOW_FEED_SOURCE=local' not in env: raise ValueError('Effective local mode missing')
                for key in ('Requires','PartOf','BindsTo'):
                    if self.plan['collector_service'] in command(['systemctl','show',name,'-p',key,'--value']): raise ValueError('Coupled collector lifecycle')
                if self.plan['collector_service'] not in command(['systemctl','show',name,'-p','After','--value']): raise ValueError('Missing service ordering')

    def local_health(self):
        # Isolate all probes in a disposable process. A trickling HTTP response
        # or blocked syscall cannot outlive the controller's startup allowance.
        deadline=time.monotonic()+HEALTH_STARTUP_SECONDS
        worker='''import sys,json
request=json.load(sys.stdin)
sys.path.insert(0,request['source'])
from tools.ops.unified_deploy_remote import ManagedServices
service=ManagedServices(request['plan'],request['settings'],request['rendered'])
accepted=service._health_loop(deadline=request['deadline'])
print(json.dumps(dict(accepted=accepted,feed=getattr(service,'feed_state',None))))
'''
        request=dict(source=self.plan['collector_release'],plan=self.plan,settings=self.settings,rendered=str(self.rendered),deadline=deadline)
        try:
            result=subprocess.run([sys.executable,'-B','-c',worker],input=json.dumps(request),capture_output=True,text=True,
                                  check=True,timeout=max(.001,deadline-time.monotonic()))
            payload=json.loads(result.stdout)
            if payload.get('accepted') is not True or time.monotonic()>=deadline: return False
            if payload.get('feed') not in ('MARKET_CLOSED','RECEIVING'): return False
            self.feed_state=payload['feed']
            return True
        except (OSError,ValueError,subprocess.SubprocessError): return False

    def _health_loop(self,deadline=None):
        deadline=deadline if deadline is not None else time.monotonic()+HEALTH_STARTUP_SECONDS
        token=HEALTH_DEADLINE.set(deadline)
        try:
            return self._health_until(deadline)
        finally:
            HEALTH_DEADLINE.reset(token)

    def _health_until(self,deadline):
        while time.monotonic()<deadline:
            try:
                for role in ('collector','terminal'):
                    name=self.plan[role+'_service']
                    pid=int(command(['systemctl','show',name,'-p','MainPID','--value']))
                    if not self.active(name) or pid <= 0 or Path('/proc/'+str(pid)+'/cwd').resolve() != Path(self.plan[role+'_release']): raise ValueError('Service process/path mismatch')
                check_ipc()
                check_process_owners()
                self.feed_state=validate_health(get_json('/health'))
                for endpoint in ('/api/market-state','/api/amt-context','/api/events'):
                    if not isinstance(get_json(endpoint),dict): raise ValueError('Browser API invalid')
                with urllib.request.urlopen('http://127.0.0.1:8090/',timeout=io_timeout(2)) as response:
                    if response.status != 200 or b'<html' not in response.read(4096).lower(): raise ValueError('Browser page unavailable')
                io_timeout(2)
                return True
            except (OSError,ValueError,subprocess.SubprocessError):
                time.sleep(min(.5,max(0,deadline-time.monotonic())))
        return False


def bootstrap(request):
    if request['approval'] != 'bootstrap:niftyflow-unified-v1': raise ValueError('Bootstrap approval required')
    settings,plan=request['settings'],request['plan']
    release.validate_plan(plan); release.verify_lock_identity(plan)
    validate_settings(settings,plan); check_journal_setup(settings,plan)
    config=absolute(request['config'])
    if config.exists(): raise ValueError('Bootstrap already exists; refusing overwrite')
    if config.parent != CONFIG_ROOT: raise ValueError('Unexpected protected configuration directory')
    if settings['plan_template'] != str(config.parent/'layout.json') or settings['state_file'] != str(config.parent/'state.json') or settings['terminal_env'] != str(config.parent/'terminal.env'):
        raise ValueError('Unexpected bootstrap config locations')
    if settings['collector_env'] != plan['paths']['COLLECTOR_ENV_FILE']: raise ValueError('Use original protected collector environment')
    # Do not overwrite any existing config, data or credential file.
    if config.parent.exists(): raise ValueError('Existing config directory requires operator review')
    for path in [*settings['persistent_paths'].values(),*settings['terminal_paths'].values()]:
        if settings.get('paper_journal_setup') and path==settings['terminal_paths']['PAPER_SIGNAL_JOURNAL_ROOT']:
            continue
        if not absolute(path).is_dir(): raise ValueError('Original persistent directory missing')
    try: grp.getgrnam('niftyflow-feed')
    except KeyError: command(['groupadd','--system','niftyflow-feed'])
    command(['usermod','-a','-G','niftyflow-feed','ubuntu'])
    created=provision_journal(settings,plan)
    config.parent.mkdir(mode=0o750); os.chown(config.parent,0,grp.getgrnam('niftyflow-feed').gr_gid)
    save(config,settings); save(settings['plan_template'],plan)
    terminal='NIFTYFLOW_FEED_SOURCE=local\nNIFTYFLOW_IPC_PATH=/run/niftyflow-feed/market.sock\n'
    for key,value in settings['terminal_paths'].items(): terminal+=key+'='+str(absolute(value))+'\n'
    path=Path(settings['terminal_env']); path.write_text(terminal); path.chmod(0o640); os.chown(path,0,grp.getgrnam('niftyflow-feed').gr_gid)
    Path(STAGING).mkdir(exist_ok=True,mode=0o700)
    return dict(state='BOOTSTRAPPED',services_modified=False,created_persistence_dirs=created,next='--preflight')


def uploaded_manifest(incoming,role,revision):
    manifest=json.loads((incoming/(role+'-'+revision+'.json')).read_text())
    if manifest['revision'] != revision or manifest['role'] != role or manifest['archive'] != role+'-'+revision+'.tar':
        raise ValueError('Upload version/role/archive mismatch')
    return manifest


def deploy(request, settings, template, state):
    revision=request['revision']
    if not re.fullmatch('[0-9a-f]{40}',revision) or request['approval'] != 'cutover:'+revision: raise ValueError('Pinned cutover approval required')
    release.assert_after_market(); preflight(settings,template)
    state['last_result']='STAGING'
    save(settings['state_file'],state)
    root=Path(STAGING)/revision
    root.mkdir(mode=0o700,exist_ok=False)
    plan=copy.deepcopy(template); plan['revision']=revision
    for role in ('collector','terminal'):
        destination=root/role; incoming=Path(STAGING)/('incoming-'+revision)
        manifest=uploaded_manifest(incoming,role,revision)
        release.stage(incoming/manifest['archive'],manifest,destination)
        plan[role+'_release']=str(destination); plan[role+'_venv']=str(destination/('.venv-'+role))
        release.prepare_environment(destination,sys.executable,quiet=True)
        for relative,original in settings['persistent_paths'].items():
            (destination/relative).symlink_to(absolute(original),target_is_directory=True)
        # Data stays at its original absolute path. Give service user traversal
        # and role ownership without modifying any existing runtime destination.
        uid=pwd.getpwnam('ubuntu').pw_uid; gid=grp.getgrnam('niftyflow-feed').gr_gid
        for folder,dirs,files in os.walk(destination,followlinks=False):
            os.chown(folder,uid,gid)
            for file in files:
                p=Path(folder)/file
                if not p.is_symlink(): os.chown(p,uid,gid)
        command([plan[role+'_venv']+'/bin/python','-c',
                 'import sys,importlib.metadata as m; assert sys.version_info[:2]==(3,14); '+
                 '[(None if m.version(n)==v else sys.exit("locked version mismatch")) for n,v in '+repr([line.split('==') for line in (destination/'requirements-unified.lock').read_text().splitlines() if line and not line.startswith('#')])+']'])
    # root and staging traversal: no access to other user's source required.
    root.chmod(0o750); os.chown(root,0,grp.getgrnam('niftyflow-feed').gr_gid)
    os.chmod(STAGING,0o750); os.chown(STAGING,0,grp.getgrnam('niftyflow-feed').gr_gid)
    plan['layout_manifest']=str(root/'collector'/'runtime-layout.json')
    plan['linux_report']=str(root/'linux.json')
    plan['linux_acceptance_passed']=True; plan['after_market_approved']=True
    if (state.get('deployment') or {}).get('status') == 'DEPLOYED_AWAITING_LIVE_VALIDATION':
        plan['previous_release']=state['deployment']['revision']
    verify=command([sys.executable,str(root/'collector/tools/ops/unified_linux_verify.py')])
    save(plan['linux_report'],json.loads(verify))
    save(plan['layout_manifest'],plan); os.chmod(plan['layout_manifest'],0o644)
    rendered=root/'units'
    release.render_units(plan,settings['collector_env'],settings['terminal_env'],rendered,root/'collector/deploy/unified')
    # Force transport mode/flags in unit Environment: no parsing of secret env.
    for role in ('collector','terminal'):
        path=rendered/plan[role+'_service']; text=path.read_text()
        forced=('Environment=UNIFIED_EQUITIES_ENABLED=1\nEnvironment=UNIFIED_IPC_ENABLED=1\n' if role=='collector' else 'Environment=NIFTYFLOW_FEED_SOURCE=local\n')
        override=root/role/'deploy-runtime.env'
        values={'NIFTYFLOW_IPC_PATH':'/run/niftyflow-feed/market.sock'}
        if role=='collector': values.update(plan['paths'],UNIFIED_EQUITIES_ENABLED='1',UNIFIED_IPC_ENABLED='1',UNIFIED_LAYOUT_MANIFEST=plan['layout_manifest'])
        else: values.update(settings.get('terminal_paths',{}),NIFTYFLOW_FEED_SOURCE='local')
        override.write_text(''.join(k+'='+v+'\n' for k,v in values.items())); override.chmod(0o644)
        text=text.replace('[Service]\n','[Service]\n'+forced+'Environment=NIFTYFLOW_IPC_PATH=/run/niftyflow-feed/market.sock\n')
        # EnvironmentFile overrides Environment even when listed earlier. This
        # final, credential-free file prevents legacy dotenv flags overriding us.
        original='EnvironmentFile='+settings[role+'_env']
        path.write_text(text.replace(original,original+'\nEnvironmentFile='+str(override)))
    command(['systemd-analyze','verify',*[str(rendered/plan[k]) for k in ('collector_service','terminal_service')]])
    journal=root/'transaction.json'; services=ManagedServices(plan,settings,rendered)
    state['pending']=dict(revision=revision,plan=plan,journal=str(journal),previous=copy.deepcopy(state.get('deployment')))
    state['last_result']='CUTOVER_PENDING'
    save(settings['state_file'],state)
    try:
        release.transition(plan,'cutover',request['approval'],journal,services)
    except Exception:
        transaction=json.loads(journal.read_text()) if journal.exists() else {}
        state['last_result']=('FAILED_PREVALIDATION' if not journal.exists() else
                              'FAILED_ROLLED_BACK' if transaction.get('status')=='rolled_back' else 'FAILED_SEE_TRANSACTION')
        save(settings['state_file'],state); raise
    state['deployment']=dict(revision=revision,status='DEPLOYED_AWAITING_LIVE_VALIDATION',feed=services.feed_state,plan=plan,journal=str(journal),previous=state.get('deployment'))
    state['last_result']='DEPLOYED_AWAITING_LIVE_VALIDATION'
    save(settings['state_file'],state)
    return dict(state=state['last_result'],revision=revision,feed=services.feed_state,ipc='HANDSHAKE_PASS',live_dhan_verified=False)


def require_controller():
    if os.geteuid()!=0 or sys.version_info[:2]!=(3,14) or not sys.executable.startswith('/home/ubuntu/miniconda/'):
        raise ValueError('Controller requires root via /home/ubuntu/miniconda/bin/python 3.14')


def rollback_target(state):
    if state.get('last_result') in ('CUTOVER_PENDING','FAILED_SEE_TRANSACTION'):
        return state.get('pending')
    return state.get('deployment')


def redact_logs(text):
    text=re.sub(r'https?://\S+','[URL REDACTED]',text)
    text=re.sub(r'(?i)(bearer\s+)\S+',r'\1[REDACTED]',text)
    return re.sub(r'''(?i)((?:access[_-]?token|token|client[_-]?id|pin|totp[_-]?secret|chat[_-]?id)["']?\s*[=:]\s*)[^\s,;]+''',r'\1[REDACTED]',text)


def public_error(error):
    if isinstance(error,subprocess.CalledProcessError):
        return 'Host prerequisite/service command failed (exit '+str(error.returncode)+'); inspect protected host diagnostics'
    if isinstance(error,(ValueError,OSError)):
        return redact_logs(str(error))
    return type(error).__name__+': controller failed; inspect transaction status before retrying'


def entry(request):
    require_controller()
    if request['staging'] != STAGING: raise ValueError('Unexpected staging root')
    if request['action']=='bootstrap': print(json.dumps(bootstrap(request))); return
    settings=public_config(request['config']); template=public_config(settings['plan_template'])
    state_path=Path(settings['state_file']); state=public_config(state_path) if state_path.exists() else {}
    action=request['action']
    if action=='preflight': result=preflight(settings,template)
    elif action=='status':
        try: health=get_json('/health')
        except (OSError,ValueError): health={'state':'UNAVAILABLE'}
        target=rollback_target(state)
        states=service_states()
        try:
            operational=validate_health(health)
            if any(states[name]['active']!='active' for name in SERVICES[3:]): operational='SERVICE_FAILURE'
        except ValueError: operational='UNHEALTHY_OR_UNAVAILABLE'
        result=dict(deployment=state.get('deployment'),application_state=operational,rollback_revision=target['revision'] if target else None,last_result=state.get('last_result','NOT_DEPLOYED'),services=states,health=health)
    elif action=='logs':
        result=dict(state='LOGS',logs=redact_logs(command(['journalctl','-u',SERVICES[3],'-u',SERVICES[4],'-n','100','--no-pager','--output=short-iso'])))
    else:
        # Global host transaction lock serializes uploads, activation and rollback.
        with open(Path(STAGING)/'deploy.lock','a') as lock:
            fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
            state=public_config(state_path) if state_path.exists() else {}
            if action in ('receive','deploy') and state.get('last_result') in ('CUTOVER_PENDING','FAILED_SEE_TRANSACTION'):
                raise ValueError('Unresolved transaction: inspect status and explicitly rollback before another deployment')
            if action=='receive':
                revision=request['revision']
                if not re.fullmatch('[0-9a-f]{40}',revision) or request['approval']!='cutover:'+revision: raise ValueError('Upload approval required')
                path=Path(STAGING)/('incoming-'+revision); path.mkdir(mode=0o700)
                os.chown(path,pwd.getpwnam('ubuntu').pw_uid,pwd.getpwnam('ubuntu').pw_gid)
                result={'incoming':str(path)}
            elif action=='deploy':
                try: result=deploy(request,settings,template,state)
                except Exception:
                    if state.get('last_result')=='STAGING':
                        state['last_result']='FAILED_STAGING'; save(state_path,state)
                    raise
            elif action=='rollback':
                release.assert_after_market()
                deployment=rollback_target(state)
                if not deployment: raise ValueError('No rollback transaction available')
                plan=deployment['plan']; journal=Path(deployment['journal'])
                services=ManagedServices(plan,settings,journal.parent/'units')
                release.transition(plan,'rollback',request['approval'],journal,services)
                state['deployment']=deployment.get('previous'); state['last_result']='ROLLED_BACK'
                save(state_path,state); result=dict(state='ROLLED_BACK',services=service_states())
            else: raise ValueError('Unknown operation')
    print(json.dumps(result))
