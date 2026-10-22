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
import math
import os
from pathlib import Path
import re
import secrets
import hashlib
import socket
import ipaddress
import signal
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
# Cold futures-only AMT preparation measured 125s on Oracle. This bounds
# initialization, not event freshness or analytical coverage requirements.
HEALTH_STARTUP_SECONDS = 300
HEALTH_WORKER_REPORT_SECONDS = 5
HEALTH_DEADLINE = ContextVar('health_deadline', default=None)
EMERGENCY_FAILURE_SECONDS = 60
EMERGENCY_ACCEPTANCE_SECONDS = 420
EMERGENCY_APPROVAL_SECONDS = 300
VALIDATION_REPORT_SECONDS = 5
IPC_OBSERVER_SECONDS = 5


def io_timeout(normal):
    deadline=HEALTH_DEADLINE.get()
    if deadline is None: return normal
    remaining=deadline-time.monotonic()
    if remaining<=0: raise TimeoutError('Startup validation deadline expired')
    return min(normal,remaining)


def command(args, **kwargs):
    isolated=kwargs.pop('isolated',False)
    normal=kwargs.pop('timeout',120)
    if HEALTH_DEADLINE.get() is not None: normal=min(normal,5)
    timeout=io_timeout(normal)
    if not isolated:
        return subprocess.run(args,check=True,capture_output=True,text=True,timeout=timeout,**kwargs).stdout.strip()
    # runuser has a Python child. Killing only runuser can orphan an observer
    # which retains its socket and output pipes during the next attempt.
    with subprocess.Popen(args,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True,
                          start_new_session=True,**kwargs) as process:
        try: out,err=process.communicate(timeout=timeout)
        except BaseException as exc:
            try: os.killpg(process.pid,signal.SIGKILL)
            except ProcessLookupError: pass
            out,err=process.communicate()
            if isinstance(exc,subprocess.TimeoutExpired):
                exc.stdout=out; exc.stderr=err
            raise
        if process.returncode: raise subprocess.CalledProcessError(process.returncode,args,out,err)
        return out.strip()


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
    with temp.open('w') as stream:
        json.dump(obj,stream,indent=2); stream.flush(); os.fsync(stream.fileno())
    temp.chmod(0o600); temp.replace(path)
    if os.name=='posix':
        fd=os.open(str(path.parent),os.O_RDONLY|os.O_DIRECTORY)
        try: os.fsync(fd)
        finally: os.close(fd)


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
        if scripts & {'dhan_depth_collector.py','dhan_nifty_constituents_collector.py',
                      'collectors.dhan_depth_collector','collectors.dhan_nifty_constituents_collector',
                      'backend.app:app','dhan_adapter.py'} and int(proc.name) not in known:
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
    initialization=health.get('terminal_initialization')
    if initialization is not None and initialization.get('status') != 'READY':
        raise ValueError('Terminal initialization incomplete: '+redact_logs(json.dumps(initialization)))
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


def validate_installation_health(health):
    """Closed-market installation needs live IPC control, not market packets."""
    feed=validate_health(health); local=health.get('local_feed',{})
    if local.get('collector_metrics_current') is not True:
        raise ValueError('Installation IPC control metrics are not current')
    bad={key:local.get(key,0) for key in ('slow_callbacks','invalid_events','callback_errors','processing_overflows','processing_discarded','unfinished_readers','unfinished_processing') if local.get(key,0)}
    maximum=local.get('max_callback_ms',0)
    if type(maximum) not in (int,float) or not 0<=maximum<=2500:
        bad['max_callback_ms']=maximum
    collector=local.get('collector',{})
    bad.update({'collector_'+key:collector.get(key,0) for key in ('publisher_drops','subscriber_drops','subscriber_send_timeouts','invalid_events','equity_writer_errors','equity_writer_drops') if collector.get(key,0)})
    if bad: raise ValueError('Installation IPC integrity failed: '+json.dumps(bad,separators=(',',':')))
    return feed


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
    body=json.dumps({'schema_version':1,'event_type':'inspect'}).encode()
    sock.sendall(struct.pack('!I',len(body))+body)
    with sock.makefile('rb') as stream:
        size=struct.unpack('!I',stream.read(4))[0]
        assert 0<size<=1048576
        hello=json.loads(stream.read(size))
        assert hello['event_type']=='hello' and hello['schema_version']==1
print('HANDSHAKE_PASS')''')


class ManagedServices(release.SystemServices):
    def installation_precheck(self):
        if not getattr(self,'live_installation',False): release.assert_after_market()
        current=installation_baseline(self.settings,self.plan,self.installation_previous)
        compare_installation_baseline(self.installation_evidence,current,'before service action')
        # Freshly verified sockets are shutdown evidence, not a deployment
        # invariant: accepted IPC connections and upstream sockets can rotate.
        self.installation_evidence=current
        if time.time()>=self.approval_expires: raise ValueError('Installation approval expired before service changes')
        if not getattr(self,'live_installation',False): release.assert_after_market()

    def installation_restore_precheck(self,record):
        self.installation_evidence=record['installation_evidence']
        check_process_owners(); release.verify_lock_identity(self.plan)
        allowed=[]
        for name in SERVICES:
            pid=int(command(['systemctl','show',name,'-p','MainPID','--value']))
            if not pid: continue
            cwd=Path('/proc/'+str(pid)+'/cwd').resolve(strict=True)
            baseline=self.installation_evidence['identities'].get(name,{})
            candidate=self.plan['collector_release' if name==SERVICES[3] else 'terminal_release'] if name in SERVICES[3:] else None
            if str(cwd) not in (baseline.get('cwd'),candidate): raise ValueError('Unrelated owner appeared during rollback')
            if name!=SERVICES[4]: allowed.append(pid)
        holders=singleton_holders(self.plan)
        if any(pid not in allowed for pid in holders): raise ValueError('Unknown singleton owner during rollback')
        no_dhan_socket_owner(allowed)

    def verify_stopped(self):
        if not hasattr(self,'installation_evidence'): return
        release.verify_lock_identity(self.plan); check_process_owners()
        for name in SERVICES:
            if self.active(name) or int(command(['systemctl','show',name,'-p','MainPID','--value'])):
                raise ValueError('Old service PID remains before installation: '+name)
        if singleton_holders(self.plan): raise ValueError('Singleton lock remains held')
        with open(self.plan['paths']['COLLECTOR_LOCK_FILE'],'r') as lock:
            fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB); fcntl.flock(lock,fcntl.LOCK_UN)
        if ipc_listeners(Path('/proc/net/unix').read_text()): raise ValueError('IPC listener remains after stop')
        old=set(self.installation_evidence['collector_sockets'])
        for proc in Path('/proc').iterdir():
            if not proc.name.isdigit(): continue
            try:
                if old.intersection(process_sockets(int(proc.name))): raise ValueError('Old upstream socket inherited by another process')
            except FileNotFoundError: pass
        no_dhan_socket_owner()
        if getattr(self,'live_installation',False):
            self.verify_writer_completion()

    def verify_writer_completion(self):
        old=getattr(self,'last_stopped_collector',0)
        if not old: return
        result=command(['systemctl','show',SERVICES[3],'-p','Result','--value'])
        logs=command(['journalctl','-u',SERVICES[3],'_PID='+str(old),'--since','@'+str(int(self.interruption_started)),
                      '--no-pager','-o','cat'])
        if (result!='success' or 'All core Parquet writers drained before singleton lock release' not in logs or
            'Equity writer shutdown: pending=0 drops=0 errors=0 alive=False' not in logs):
            raise ValueError('Graceful collector writer completion was not confirmed; refusing replacement')

    def __init__(self, plan, settings, rendered):
        self.plan,self.settings,self.rendered=plan,settings,Path(rendered)

    def active(self,name):
        return subprocess.run(['systemctl','is-active','--quiet',name],capture_output=True,timeout=io_timeout(5)).returncode==0

    def action(self,action,name):
        if action=='stop' and name==SERVICES[3] and getattr(self,'live_installation',False):
            pid=int(command(['systemctl','show',name,'-p','MainPID','--value']))
            if pid: self.last_stopped_collector=pid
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
        for name in SERVICES[:3]:
            if command(['systemctl','show',name,'-p','LoadState','--value'])!='not-found':
                command(['systemctl','disable',name])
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
        if getattr(self,'live_installation',False):
            validator=EmergencyServices(self.plan,self.settings,self.rendered,{'inactive':True})
            validator.started=self.interruption_started; validator.before=self.parquet_before
            accepted=validator.local_health()
            self.live_evidence=validator.live_evidence
            self.feed_state=getattr(validator,'feed_state',None)
            if not accepted: self.last_health_failure=self.live_evidence.get('failure','Strict live acceptance failed')
            return accepted
        # Isolate all probes in a disposable process. A trickling HTTP response
        # or blocked syscall cannot outlive the controller's startup allowance.
        deadline=time.monotonic()+HEALTH_STARTUP_SECONDS
        worker='''import sys,json
request=json.load(sys.stdin)
sys.path.insert(0,request['source'])
from tools.ops.unified_deploy_remote import ManagedServices
service=ManagedServices(request['plan'],request['settings'],request['rendered'])
service.installation_check=request.get('installation_check',False)
accepted=service._health_loop(deadline=request['deadline'])
print(json.dumps(dict(accepted=accepted,feed=getattr(service,'feed_state',None),failure=getattr(service,'last_health_failure',None))))
'''
        request=dict(source=self.plan['collector_release'],plan=self.plan,settings=self.settings,rendered=str(self.rendered),deadline=deadline,
                     installation_check=hasattr(self,'installation_evidence'))
        try:
            result=subprocess.run([sys.executable,'-B','-c',worker],input=json.dumps(request),capture_output=True,text=True,
                                  check=True,timeout=max(.001,deadline-time.monotonic())+HEALTH_WORKER_REPORT_SECONDS)
            payload=json.loads(result.stdout)
            self.last_health_failure=payload.get('failure')
            if payload.get('accepted') is not True or time.monotonic()>=deadline: return False
            if payload.get('feed') not in ('MARKET_CLOSED','RECEIVING'): return False
            self.feed_state=payload['feed']
            return True
        except subprocess.TimeoutExpired:
            self.last_health_failure=('Terminal startup validation worker exceeded '+str(HEALTH_STARTUP_SECONDS)+
                's initialization deadline plus '+str(HEALTH_WORKER_REPORT_SECONDS)+'s report allowance; '
                'inspect terminal_initialization and local_amt_preparation in /health and the terminal journal')
            return False
        except (OSError,ValueError,subprocess.SubprocessError) as exc:
            self.last_health_failure=public_error(exc); return False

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
                if getattr(self,'installation_check',False):
                    identity=collector_identity(self.plan,self.plan['revision'])
                    no_dhan_socket_owner(identity['pid'])
                    self.verify_units()
                health=get_json('/health')
                self.feed_state=(validate_installation_health if getattr(self,'installation_check',False) else validate_health)(health)
                for endpoint in ('/api/market-state','/api/amt-context','/api/events'):
                    if not isinstance(get_json(endpoint),dict): raise ValueError('Browser API invalid')
                with urllib.request.urlopen('http://127.0.0.1:8090/',timeout=io_timeout(2)) as response:
                    if response.status != 200 or b'<html' not in response.read(4096).lower(): raise ValueError('Browser page unavailable')
                io_timeout(2)
                return True
            except (OSError,ValueError,subprocess.SubprocessError) as exc:
                self.last_health_failure=public_error(exc)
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


def staging_check(root,check,operation,*args,**kwargs):
    """Retain failed prerequisite evidence before the staging ticket is closed."""
    try:
        return operation(*args,**kwargs)
    except Exception as exc:
        def safe(value):
            if isinstance(value,bytes): value=value.decode('utf-8',errors='replace')
            return redact_logs(str(value or ''))[-8000:]
        argv=getattr(exc,'cmd',[]) or []
        if isinstance(argv,(str,bytes)): argv=['[command string omitted]']
        # Inline Python can embed configuration. The named check identifies it
        # without copying source or arbitrary arguments from that source.
        argv=list(argv)
        if '-c' in argv: argv=argv[:argv.index('-c')+1]+['[inline check omitted]']
        record=dict(check=check,observed_at=time.time(),exception=type(exc).__name__,
                    command=[safe(arg) for arg in argv],exit_code=getattr(exc,'returncode',None),
                    timeout_seconds=getattr(exc,'timeout',None),stdout=safe(getattr(exc,'stdout','')),
                    stderr=safe(getattr(exc,'stderr','')),detail=public_error(exc))
        path=Path(root)/('staging-diagnostic-'+secrets.token_hex(8)+'.json')
        message='Staging check '+check+' failed ('+type(exc).__name__
        if record['exit_code'] is not None: message+=', exit '+str(record['exit_code'])
        message+='); '
        if isinstance(exc,(ValueError,OSError)): message+=record['detail']+'; '
        try:
            save(path,record)
            message+='redacted diagnostics: '+str(path)
        except OSError:
            message+='diagnostics could not be saved; check staging filesystem permissions/free space'
        message+='; no cutover performed. Inspect this check before retrying bash deploy.sh; preserve the failed staging directory.'
        exc.staging_message=message
        raise


def deploy(request, settings, template, state):
    revision=request['revision']
    emergency=request.get('action') == 'emergency-stage'
    installation=state.get('installation') if not emergency else None
    if not re.fullmatch('[0-9a-f]{40}',revision): raise ValueError('Pinned revision required')
    if not emergency:
        if not installation and request['approval'] != 'cutover:'+revision: raise ValueError('Pinned cutover approval required')
        if not installation: release.assert_after_market()
    preflight(settings,template)
    state['last_result']='STAGING'
    save(settings['state_file'],state)
    root=Path(installation['root']) if installation else Path(STAGING)/revision
    if not installation: root.mkdir(mode=0o700,exist_ok=False)
    plan=copy.deepcopy(template); plan['revision']=revision
    for role in ('collector','terminal'):
        destination=root/role; incoming=Path(installation['incoming']) if installation else Path(STAGING)/('incoming-'+revision)
        manifest=uploaded_manifest(incoming,role,revision)
        release.stage(incoming/manifest['archive'],manifest,destination)
        plan[role+'_release']=str(destination); plan[role+'_venv']=str(destination/('.venv-'+role))
        staging_check(root,role+'_environment',release.prepare_environment,destination,sys.executable,quiet=True)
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
        staging_check(root,role+'_locked_versions',command,[plan[role+'_venv']+'/bin/python','-c',
                 'import sys,importlib.metadata as m; assert sys.version_info[:2]==(3,14); '+
                 '[(None if m.version(n)==v else sys.exit("locked version mismatch")) for n,v in '+repr([line.split('==') for line in (destination/'requirements-unified.lock').read_text().splitlines() if line and not line.startswith('#')])+']'])
    # root and staging traversal: no access to other user's source required.
    root.chmod(0o750); os.chown(root,0,grp.getgrnam('niftyflow-feed').gr_gid)
    os.chmod(STAGING,0o750); os.chown(STAGING,0,grp.getgrnam('niftyflow-feed').gr_gid)
    plan['layout_manifest']=str(root/'collector'/'runtime-layout.json')
    plan['linux_report']=str(root/'linux.json')
    plan['linux_acceptance_passed']=True; plan['after_market_approved']=not emergency
    if (state.get('deployment') or {}).get('status') in ('DEPLOYED_AWAITING_LIVE_VALIDATION','EMERGENCY_LIVE_VERIFIED'):
        plan['previous_release']=state['deployment']['revision']
    verify=staging_check(root,'linux_ipc_acceptance',command,[sys.executable,str(root/'collector/tools/ops/unified_linux_verify.py')])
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
    staging_check(root,'rendered_systemd_units',command,['systemd-analyze','verify',*[str(rendered/plan[k]) for k in ('collector_service','terminal_service')]])
    if installation:
        installation.update(plan=plan,journal=str(root/'transaction.json'))
        return prevalidate_installation(settings,template,state)
    if emergency:
        release.verify_staged_inputs(plan)
        evidence=recovery_evidence(settings,template,state)
        state['emergency'].update(plan=plan,journal=str(root/'transaction.json'),evidence=evidence,
                                  nonce=secrets.token_hex(24),expires=time.time()+EMERGENCY_APPROVAL_SECONDS,
                                  status='PREVALIDATED',used=False)
        state['last_result']='EMERGENCY_PREVALIDATED'
        save(settings['state_file'],state)
        return dict(state=state['last_result'],revision=revision,nonce=state['emergency']['nonce'],
                    expires=state['emergency']['expires'],evidence=evidence)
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


def emergency_inventory(settings, state):
    """Read-only reconciliation: never remove abandoned uploads/releases."""
    folders=[]
    for path in Path(STAGING).iterdir():
        if path.is_dir() and re.fullmatch(r'(incoming-)?[0-9a-f]{40}(?:-[0-9a-f]{16})?',path.name):
            journal=path/'transaction.json'
            folders.append(dict(name=path.name,transaction=json.loads(journal.read_text()).get('status')
                                if journal.exists() else None))
    return dict(last_result=state.get('last_result'),pending=state.get('pending'),
                emergency=state.get('emergency'),installation=state.get('installation'),staging=folders)


def collector_identity(plan, expected_revision):
    release.verify_lock_identity(plan)
    check_process_owners()
    states=service_states()
    pids={name:int(command(['systemctl','show',name,'-p','MainPID','--value'])) for name in SERVICES}
    for name in SERVICES:
        if states[name]['active'] not in ('active','inactive','failed'):
            raise ValueError('Ambiguous service state: '+name)
        if states[name]['enabled'] not in ('enabled','disabled',''):
            raise ValueError('Ambiguous enabled state: '+name)
        if (states[name]['active']=='active') != (pids[name]>0):
            raise ValueError('Service PID/state mismatch: '+name)
    if any(pids[name] for name in SERVICES[:3]) or pids[SERVICES[3]]<=0:
        raise ValueError('Expected exactly one active unified acquisition owner')
    pid=pids[SERVICES[3]]
    cwd=Path('/proc/'+str(pid)+'/cwd').resolve(strict=True)
    manifest=json.loads((cwd/'RELEASE.json').read_text())
    if manifest.get('revision')!=expected_revision or manifest.get('role')!='collector':
        raise ValueError('Running collector revision differs from deployment state')
    holders=singleton_holders(plan)
    if holders != [pid]: raise ValueError('Singleton lock holder is unknown, missing or ambiguous')
    sockets=process_sockets(pid)
    unix=ipc_listeners(Path('/proc/net/unix').read_text())
    if len(unix)!=1 or 'socket:['+unix[0]+']' not in sockets:
        raise ValueError('IPC listener is not uniquely owned by the known collector')
    if command(['systemctl','show',SERVICES[3],'-p','WorkingDirectory','--value'])!=str(cwd):
        raise ValueError('Collector effective unit/runtime path mismatch')
    starts={name:Path('/proc/'+str(value)+'/stat').read_text().split(') ')[1].split()[19]
            for name,value in pids.items() if value}
    return dict(revision=expected_revision,pid=pid,start=Path('/proc/'+str(pid)+'/stat').read_text().split(') ')[1].split()[19],
                cwd=str(cwd),services=states,pids=pids,starts=starts,sockets=sockets,lock_holders=holders)


def ipc_listeners(table):
    return [fields[6] for line in table.splitlines()[1:] if len(fields:=line.split())>=8
            and fields[-1]=='/run/niftyflow-feed/market.sock' and int(fields[3],16)&0x10000]


def singleton_holders(plan):
    info=Path(plan['paths']['COLLECTOR_LOCK_FILE']).stat()
    key=(os.major(info.st_dev),os.minor(info.st_dev),info.st_ino)
    holders=[]
    for line in Path('/proc/locks').read_text().splitlines():
        fields=line.split()
        if len(fields)<6 or '->' in fields: continue
        parts=fields[5].split(':')
        if len(parts)==3 and (int(parts[0],16),int(parts[1],16),int(parts[2]))==key:
            if fields[1:4]!=['FLOCK','ADVISORY','WRITE']: raise ValueError('Unexpected singleton lock type')
            holders.append(int(fields[4]))
    return sorted(holders)


def process_sockets(pid):
    sockets=[]
    for fd in Path('/proc/'+str(pid)+'/fd').iterdir():
        try: target=os.readlink(fd)
        except FileNotFoundError: continue
        if target.startswith('socket:['): sockets.append(target)
    return sorted(sockets)


def established_tls(pid):
    owned=set(process_sockets(pid)); connections=set()
    for table in ('tcp','tcp6'):
        for line in Path('/proc/'+str(pid)+'/net/'+table).read_text().splitlines()[1:]:
            fields=line.split()
            if fields[3]=='01' and fields[2].split(':')[-1]=='01BB' and 'socket:['+fields[9]+']' in owned:
                connections.add(fields[9])
    return len(connections)


class IPCObservationError(ValueError):
    def __init__(self,sample):
        self.sample=sample
        super().__init__('IPC predicates failed: '+json.dumps(sample.get('failed_predicates',[]),separators=(',',':')))


def ipc_observation():
    """Observe real events independently of terminal HTTP. No broker imports."""
    remaining=(HEALTH_DEADLINE.get()-time.monotonic()) if HEALTH_DEADLINE.get() is not None else None
    if remaining is not None and remaining<IPC_OBSERVER_SECONDS:
        raise IPCObservationError(dict(phase='not_started_budget',counts={},failed_predicates=[dict(
            predicate='observer_budget',actual=max(0,remaining),required='at least 5 seconds remaining')]))
    code='''import os
os.nice(10)
import socket,struct,json,time,math,datetime
started=time.monotonic()
out=dict(counts={},stamps={},sides=[],equities=[],control={},ids={},predicates={},failed_predicates=[],phase='starting',pid=os.getpid())
class Rejected(Exception): pass
def report():
 out['reported_ts_ms']=int(time.time()*1000); out['elapsed_seconds']=time.monotonic()-started
 print(json.dumps(out,separators=(',',':')),flush=True)
def check(name,actual,required,valid):
 out['predicates'][name]=dict(actual=actual,required=required,passed=bool(valid))
 if not valid:
  out['failed_predicates'].append(dict(predicate=name,actual=actual,required=required)); raise Rejected()
report()
end=time.monotonic()+2
def read(s):
 def exact(n,body=False):
  b=b''
  while len(b)<n:
   s.settimeout(max(.001,end-time.monotonic()))
   try: v=s.recv(n-len(b))
   except TimeoutError:
    if b or body: check('frame_complete',len(b),n,False)
    raise
   if not v: check('frame_complete',len(b),n,False)
   b+=v
  return b
 n=struct.unpack('!I',exact(4))[0]
 check('frame_length',n,'1..1048576',0<n<=1048576)
 raw=exact(n,True)
 try: e=json.loads(raw)
 except (ValueError,UnicodeDecodeError): check('frame_json','invalid encoding/JSON','valid JSON object',False)
 check('event_object',type(e).__name__,'dict',isinstance(e,dict)); return e
try:
 with socket.socket(socket.AF_UNIX) as s:
  out['phase']='connecting'
  s.settimeout(2); s.connect('/run/niftyflow-feed/market.sock')
  b=json.dumps(dict(schema_version=1,event_type='subscribe',consumer='validation_observer')).encode()
  s.sendall(struct.pack('!I',len(b))+b)
  h=read(s); check('hello',[h.get('event_type'),h.get('schema_version')],['hello',1],h.get('event_type')=='hello' and h.get('schema_version')==1)
  check('hello_sequence',h.get('sequence'),'nonnegative integer',type(h.get('sequence'))==int and h['sequence']>=0)
  seq=h['sequence']; out['sequence']=seq; end=time.monotonic()+2; out['phase']='observing'; report(); last_report=time.monotonic()
  while time.monotonic()<end:
   try: e=read(s)
   except TimeoutError: break
   check('schema',e.get('schema_version'),1,e.get('schema_version')==1)
   check('epoch',e.get('epoch'),h.get('epoch'),bool(h.get('epoch')) and e.get('epoch')==h['epoch'])
   check('sequence',e.get('sequence'),seq+1,e.get('sequence')==seq+1); seq=e['sequence']; out['sequence']=seq
   k=e.get('stream'); p=e.get('payload',{})
   check('stream',k,'control/depth/futures/spot/equity_quote',k in ('control','depth','futures','spot','equity_quote'))
   check('payload',type(p).__name__,'dict',isinstance(p,dict))
   ts=e.get('received_ts_ms'); check('timestamp_type',type(ts).__name__,'finite number',type(ts) in (int,float) and math.isfinite(ts))
   age=time.time()*1000-ts; check('event_age_ms',age,'0..2500',0<=age<=2500)
   day=datetime.datetime.fromtimestamp(ts/1000,datetime.timezone(datetime.timedelta(seconds=19800))).date().isoformat()
   today=datetime.datetime.now(datetime.timezone(datetime.timedelta(seconds=19800))).date().isoformat()
   check('session_date',e.get('session_date'),today,e.get('session_date')==day==today)
   if k=='control': out['control']=p; out['control_ts_ms']=ts
   else:
    segment=dict(depth=2,futures=2,spot=0,equity_quote=1)[k]
    check('instrument',[e.get('security_id'),e.get('exchange_segment')],['numeric ID',segment],str(e.get('security_id','')).isdigit() and e.get('exchange_segment')==segment)
    out['counts'][k]=out['counts'].get(k,0)+1
    out['stamps'][k]=ts; out['ids'][k]=[e['security_id'],e['exchange_segment']]
    if k=='depth':
     rows=p.get('rows'); check('depth_side',p.get('side'),'bid/ask',p.get('side') in ('bid','ask'))
     check('depth_rows',len(rows) if isinstance(rows,list) else None,'1..200',isinstance(rows,list) and 1<=len(rows)<=200)
     valid=all(isinstance(r,dict) and all(type(r.get(f)) in (int,float) and math.isfinite(r[f]) and r[f]>=0 for f in ('price','quantity','orders')) for r in rows)
     check('depth_values',valid,'finite nonnegative price/quantity/orders',valid)
     nonempty=any(r['price']>0 and r['quantity']>0 for r in rows); check('depth_nonempty',nonempty,True,nonempty)
     if p['side'] not in out['sides']: out['sides'].append(p['side'])
    elif k in ('futures','spot'):
     try: px=float(p.get('LTP',p.get('ltp',0)))
     except (TypeError,ValueError): check('price_positive','unparseable','finite >0',False)
     check('price_positive',px,'finite >0',math.isfinite(px) and px>0)
    elif e['security_id'] not in out['equities']: out['equities'].append(e['security_id'])
   if time.monotonic()-last_report>=.5: report(); last_report=time.monotonic()
  out['phase']='complete'
except Rejected: out['phase']='rejected'
except Exception as exc:
 out['failed_predicates'].append(dict(predicate='observer_io_or_decode',actual=type(exc).__name__,required='complete valid frame')); out['phase']='rejected'
report()'''
    args=['runuser','-u','ubuntu','-g','niftyflow-feed','--',sys.executable,'-I','-S','-B','-c',code]
    started=time.monotonic()
    process=dict(command=args[:-1]+['[observer source sha256='+hashlib.sha256(code.encode()).hexdigest()+']'],
                 configured_timeout_seconds=IPC_OBSERVER_SECONDS,remaining_budget_seconds=remaining)
    try:
        raw=command(args,timeout=IPC_OBSERVER_SECONDS,isolated=True)
    except (subprocess.TimeoutExpired,subprocess.CalledProcessError) as exc:
        raw=getattr(exc,'stdout',None) or ''
        if isinstance(raw,bytes): raw=raw.decode('utf-8',errors='replace')
        sample=observer_result(raw)
        process.update(elapsed_seconds=time.monotonic()-started,actual_timeout_seconds=getattr(exc,'timeout',None),
            returncode=getattr(exc,'returncode',None),stderr=redact_logs(str(getattr(exc,'stderr','') or ''))[-2000:],
            cleanup='process_group_killed_launcher_reaped' if isinstance(exc,subprocess.TimeoutExpired) else 'launcher_reaped')
        sample['observer_process']=process
        timeout=getattr(exc,'timeout',IPC_OBSERVER_SECONDS)
        required='complete within '+str(timeout)+' seconds' if isinstance(exc,subprocess.TimeoutExpired) else 'exit 0'
        sample.setdefault('failed_predicates',[]).append(dict(predicate='observer_process',actual=type(exc).__name__,required=required))
        raise IPCObservationError(sample) from None
    sample=observer_result(raw)
    process.update(elapsed_seconds=time.monotonic()-started,returncode=0,cleanup='launcher_reaped')
    sample['observer_process']=process
    if sample.get('phase')!='complete' or sample.get('failed_predicates'): raise IPCObservationError(sample)
    return sample


def observer_result(raw):
    for line in reversed(raw.splitlines()):
        try:
            value=json.loads(line)
            if isinstance(value,dict): return value
        except ValueError: pass
    return dict(phase='no_report',failed_predicates=[dict(predicate='observer_report',actual='missing',required='structured JSON')])


def collector_errors(since):
    raw=command(['journalctl','-u',SERVICES[3],'--since','@'+str(int(since)),
                 '-n','500','--no-pager','--output=json'])
    result=dict(mapping_failures=0,auth_ok=False,resolved=False,retries=0)
    today=release.datetime.now(release.ZoneInfo('Asia/Kolkata')).date().isoformat()
    for line in raw.splitlines():
        row=json.loads(line); message=row.get('MESSAGE','')
        if not isinstance(message,str): continue
        if 'Expected unique NSE cash mapping' in message: result['mapping_failures']+=1
        if 'Daily Dhan authentication + Profile validation successful' in message and 'Session='+today in message:
            result['auth_ok']=True
        resolved=re.search(r'NIFTY nearest futures resolved: Security ID=(\d+) expiry=(\d{4}-\d{2}-\d{2})',message)
        if resolved and resolved[2]>=today:
            result.update(resolved=True,futures_id=resolved[1],expiry=resolved[2])
        if 'Unified feed retry:' in message or 'rate limit' in message.lower() or '429' in message: result['retries']+=1
    return result


def emergency_failure(settings, template, state):
    require_emergency_window()
    deployment=state.get('deployment') or {}
    if deployment.get('status') not in ('DEPLOYED_AWAITING_LIVE_VALIDATION','EMERGENCY_LIVE_VERIFIED'):
        raise ValueError('Known deployed unified revision required')
    first=collector_identity(template,deployment['revision'])
    check_ipc()
    start=time.time(); samples=[]
    deadline=time.monotonic()+EMERGENCY_FAILURE_SECONDS
    while True:
        sample=ipc_observation()
        if any(sample['counts'].get(k,0) for k in ('depth','futures','spot','equity_quote')):
            raise ValueError('Collector is making market-data progress; emergency refused regardless of UI health')
        if sample.get('control',{}).get('state')!='STALE':
            raise ValueError('Missing explicit stale collector heartbeat; failure evidence ambiguous')
        samples.append(sample)
        if time.monotonic()>=deadline: break
        time.sleep(min(10,max(0,deadline-time.monotonic())))
    last=collector_identity(template,deployment['revision'])
    for key in ('revision','pid','start','cwd','services','pids','starts','lock_holders'):
        if first[key]!=last[key]: raise ValueError('Collector identity/state changed during failure observation')
    errors=collector_errors(start-120)
    if not errors['mapping_failures']: raise ValueError('No recent confirmed instrument-resolution failure; operator diagnosis required')
    try:
        health=get_json('/health'); local=health.get('local_feed',{})
        terminal=dict(feed_source=health.get('feed_source'),ready=local.get('ready'),
                      source_timestamps_ms=local.get('source_timestamps_ms',{}),upstream_state=local.get('upstream_state'))
    except (OSError,ValueError): terminal=dict(state='UNAVAILABLE')
    return dict(identity=last,observed_seconds=time.time()-start,samples=len(samples),errors=errors,
                no_market_progress=True,observed_at=time.time(),terminal=terminal,
                last_ipc=dict(counts=sample['counts'],stamps=sample.get('stamps',{}),control_ts_ms=sample.get('control_ts_ms')))


def require_emergency_window():
    now=release.datetime.now(release.ZoneInfo('Asia/Kolkata'))
    # Reserve the complete acceptance allowance before the exchange closes.
    seconds=now.hour*3600+now.minute*60+now.second
    if now.weekday()>=5 or not 9*3600+15*60<=seconds<15*3600+30*60-EMERGENCY_ACCEPTANCE_SECONDS:
        raise ValueError('Emergency recovery requires a live-session window with at least seven minutes before 15:30 IST')


def tls_connections():
    """Socket evidence only: port 443 does not identify a Dhan connection."""
    connections={}
    def endpoint(value):
        address,port=value.split(':'); raw=bytes.fromhex(address)
        raw=b''.join(raw[i:i+4][::-1] for i in range(0,len(raw),4))
        address=ipaddress.ip_address(raw)
        return [str(getattr(address,'ipv4_mapped',None) or address),int(port,16)]
    for table in ('tcp','tcp6'):
        for line in Path('/proc/net/'+table).read_text().splitlines()[1:]:
            fields=line.split(); _,port=fields[2].split(':')
            if fields[3] not in ('01','02','03') or int(port,16)!=443: continue
            key=(table,fields[1],fields[2],fields[9])
            connections[key]=dict(local=endpoint(fields[1]),remote=endpoint(fields[2]),inode=fields[9],state=fields[3])
    return connections


def tls_process_owners(connections):
    owners={key:[] for key in connections}
    for proc in Path('/proc').iterdir():
        if not proc.name.isdigit(): continue
        try:
            sockets=set(process_sockets(int(proc.name)))
            matched=[key for key,row in connections.items() if 'socket:['+row['inode']+']' in sockets]
            if not matched: continue
            executable=(proc/'exe').resolve(strict=True)
            cgroup=(proc/'cgroup').read_text().strip()
            units=sorted(set(re.findall(r'([^/\n:]+\.service)(?:/|$)',cgroup,re.M)))
            # Metadata only: arguments may contain authenticated URLs. Inspect
            # intent locally but never return/print command lines or environment.
            args=(proc/'cmdline').read_bytes().split(b'\0')
            names=[Path(os.fsdecode(arg)).name.lower() for arg in args if arg]
            owner=dict(pid=int(proc.name),executable=str(executable),cgroup=cgroup,units=units)
            owner['acquisition_hint']=any('dhan' in name or 'niftyflow' in name or name=='backend.app:app' for name in names+units)
            # Positive identities of the platform daemons observed on this host,
            # not an IP allowlist or a blanket exemption for native executables.
            platform=((str(executable)=='/usr/sbin/tailscaled' and 'tailscaled.service' in units) or
                (re.fullmatch(r'/snap/oracle-cloud-agent/\d+/plugins/gomon/gomon',str(executable)) and
                 'snap.oracle-cloud-agent.oracle-cloud-agent.service' in units))
            info=executable.stat()
            owner['native_service']=bool(platform and info.st_uid==0 and not info.st_mode&0o022)
            for key in matched: owners[key].append(owner)
        except (FileNotFoundError,ProcessLookupError): continue  # Resolve against a fresh table below.
    return owners


def no_dhan_socket_owner(allowed_pid=None):
    """Verify acquisition ownership; tolerate vanished, unrelated TLS sockets."""
    allowed=set(allowed_pid) if isinstance(allowed_pid,(list,tuple,set)) else {allowed_pid}
    addresses=set()
    for host in ('api.dhan.co','auth.dhan.co','api-feed.dhan.co','depth-api-feed.dhan.co','full-depth-api.dhan.co'):
        try:
            for info in socket.getaddrinfo(host,443,type=socket.SOCK_STREAM):
                address=ipaddress.ip_address(info[4][0]); addresses.add(str(getattr(address,'ipv4_mapped',None) or address))
        except OSError: raise ValueError('Cannot resolve Dhan ownership endpoints: '+host+'; retry when DNS is available') from None
    for attempt in range(3):
        connections=tls_connections()
        try: owners=tls_process_owners(connections)
        except PermissionError:
            raise ValueError('Cannot inspect TLS process ownership as root; deployment refused') from None
        # The TCP table and fd scan are not atomic. A closed connection is not
        # an active acquisition owner. Only evaluate rows still present now.
        current=tls_connections()
        conflicts=[]
        for key,row in connections.items():
            if key not in current: continue
            evidence=owners[key]
            reason=None
            if not evidence: reason='persistent socket has no attributable process'
            for owner in evidence:
                if owner['pid'] in allowed: continue  # Independently verified service/lock identity.
                if row['remote'][0] in addresses: reason='untracked process connected to a resolved Dhan endpoint'
                elif owner['acquisition_hint'] or not owner['native_service']:
                    reason='untracked process could acquire Dhan data; positive non-acquisition identity required'
            if reason: conflicts.append(dict(reason=reason,**row,owners=evidence))
        # New rows also need attribution; do not declare a partial scan clean.
        if not conflicts and current.keys()<=connections.keys():
            return dict(tls_sockets=len(current),dhan_owners=0)
        if attempt==2:
            if not conflicts: conflicts=[dict(reason='socket appeared during ownership scan',**row,owners=[]) for key,row in current.items() if key not in connections]
            raise ValueError('Acquisition ownership unresolved. Activation is refused; preserve journals and inspect endpoint/inode/PID/unit evidence: '+json.dumps(conflicts[:16],separators=(',',':')))
        time.sleep(.05)


def degraded_record(state):
    ticket=state.get('emergency') or {}
    reference=ticket.get('reconciliation')
    if ticket.get('mode')=='inactive':
        archive=Path(ticket['reconciliation']['path']); raw=archive.read_bytes()
        if hashlib.sha256(raw).hexdigest()!=ticket['reconciliation']['sha256']:
            raise ValueError('Reconciliation evidence changed')
        state=json.loads(raw); ticket=state.get('emergency') or {}
    if (state.get('last_result')!='EMERGENCY_ROLLED_BACK_DEGRADED' or
        ticket.get('status')!='FAILED' or ticket.get('used') is not True):
        raise ValueError('Inactive recovery requires a completed degraded emergency rollback')
    path=Path(ticket['journal'])
    if path!=Path(STAGING)/ticket['revision']/'transaction.json':
        raise ValueError('Failed transaction journal path mismatch')
    record=json.loads(path.read_text())
    if (record.get('status')!='rolled_back_degraded' or not record.get('emergency') or
        record.get('plan')!=ticket['plan'] or record.get('revision')!=ticket['revision'] or
        not record.get('unit_backup')):
        raise ValueError('Failed transaction is unresolved or its journal is inconsistent')
    proof=ticket.get('evidence') or {}
    if (proof.get('no_market_progress') is not True or proof.get('observed_seconds',0)<EMERGENCY_FAILURE_SECONDS or
        proof.get('samples',0)<2 or not proof.get('errors',{}).get('mapping_failures') or
        record.get('emergency_evidence')!=proof):
        raise ValueError('Retained sustained-failure evidence is missing or inconsistent')
    # The outer ticket pins both immutable archive and original journal.
    if reference and hashlib.sha256(path.read_bytes()).hexdigest()!=reference['journal_sha256']:
        raise ValueError('Reconciled journal changed')
    return state,ticket,record


def inactive_failure(settings,template,state):
    require_emergency_window()
    prior,ticket,record=degraded_record(state)
    release.verify_lock_identity(template); check_process_owners()
    states=service_states()
    pids={name:int(command(['systemctl','show',name,'-p','MainPID','--value'])) for name in SERVICES}
    for name in SERVICES:
        if states[name]['enabled'] not in ('enabled','disabled','') or states[name]['active'] not in ('inactive','active'):
            raise ValueError('Ambiguous inactive recovery service state')
        if (states[name]['active']=='active')!=(pids[name]>0): raise ValueError('Service PID/state mismatch')
    if any(pids[name] for name in SERVICES[:4]) or not pids[SERVICES[4]]:
        raise ValueError('Inactive recovery requires zero acquisition owners and the retained local terminal')
    if any(states[name]['enabled']!='disabled' for name in SERVICES[:3]):
        raise ValueError('Legacy acquisition must remain disabled')
    pid=pids[SERVICES[4]]
    cwd=Path('/proc/'+str(pid)+'/cwd').resolve(strict=True)
    manifest=json.loads((cwd/'RELEASE.json').read_text())
    if (manifest.get('role')!='terminal' or manifest.get('revision')!=(prior.get('deployment') or {}).get('revision') or
        command(['systemctl','show',SERVICES[4],'-p','WorkingDirectory','--value'])!=str(cwd)):
        raise ValueError('Retained terminal runtime identity mismatch')
    if singleton_holders(template): raise ValueError('Singleton lock held; inactive recovery refused')
    with open(template['paths']['COLLECTOR_LOCK_FILE'],'r') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB); fcntl.flock(lock,fcntl.LOCK_UN)
    if ipc_listeners(Path('/proc/net/unix').read_text()): raise ValueError('Unknown IPC listener')
    sockets=no_dhan_socket_owner()
    # Require exactly the unit contents/metadata restored by the failed transaction.
    services=ManagedServices(template,settings,Path(STAGING))
    snapshot={}; services.snapshot_configuration(snapshot)
    if (snapshot['unit_backup']!=record['unit_backup'] or snapshot['unit_metadata']!=record.get('unit_metadata') or
        any(states[n]['enabled']!=record['enabled_states'][n]['enabled'] for n in SERVICES)):
        raise ValueError('Restored units differ from retained rollback snapshot')
    starts={name:Path('/proc/'+str(pid)+'/stat').read_text().split(') ')[1].split()[19]
            for name,pid in pids.items() if pid}
    old=ticket['evidence']['identity']
    return dict(inactive=True,no_market_progress=True,observed_at=time.time(),socket_audit=sockets,
                failed_revision=ticket['revision'],journal_sha256=hashlib.sha256(Path(ticket['journal']).read_bytes()).hexdigest(),
                identity=dict(revision=old['revision'],cwd=old['cwd'],pid=0,start=None,sockets=[],lock_holders=[],
                              services=states,pids=pids,starts=starts))


def recovery_evidence(settings,template,state):
    return (inactive_failure if (state.get('emergency') or {}).get('mode')=='inactive' else emergency_failure)(settings,template,state)


def prepare_inactive(request,settings,template,state):
    revision=request['revision']
    if not re.fullmatch('[0-9a-f]{40}',revision): raise ValueError('Pinned revision required')
    if (state.get('emergency') or {}).get('mode')=='inactive':
        raise ValueError('Existing inactive recovery must be inspected/resumed; no automatic repeat')
    preflight(settings,template)
    evidence=inactive_failure(settings,template,state)
    if revision in (evidence['failed_revision'],evidence['identity']['revision']):
        raise ValueError('Corrected target must differ from both failed revisions')
    root=Path(STAGING)
    if (root/revision).exists() or (root/('incoming-'+revision)).exists():
        raise ValueError('Target staging already exists; inspect without deleting it')
    archive=root/('reconciled-'+revision+'.json')
    if archive.exists(): raise ValueError('Existing reconciliation must be inspected')
    save(archive,state)
    reference=dict(path=str(archive),sha256=hashlib.sha256(archive.read_bytes()).hexdigest(),
                   journal_sha256=evidence['journal_sha256'])
    path=root/('incoming-'+revision); path.mkdir(mode=0o700)
    os.chown(path,pwd.getpwnam('ubuntu').pw_uid,pwd.getpwnam('ubuntu').pw_gid)
    state['emergency']=dict(revision=revision,status='UPLOADING',mode='inactive',
                           reconciliation=reference,evidence=evidence,used=False)
    state['last_result']='EMERGENCY_UPLOADING'; save(settings['state_file'],state)
    return dict(incoming=str(path),evidence=evidence)


def completed_transactions(state):
    """Reconcile completed operations without erasing their state or journals."""
    result={}
    pending=[state]; visited=set()
    while pending:
        current=pending.pop()
        for key in ('emergency','installation','pending','deployment'):
            item=current.get(key) or {}
            references=[]
            if item.get('reconciliation'): references.append(item['reconciliation'])
            if item.get('archive'): references.append(dict(path=item['archive'],sha256=item['archive_sha256']))
            for reference in references:
                archive=Path(reference['path'])
                if not archive.is_relative_to(Path(STAGING)): raise ValueError('Unexpected reconciliation path')
                raw=archive.read_bytes(); digest=hashlib.sha256(raw).hexdigest()
                if digest!=reference['sha256']: raise ValueError('Retained reconciliation evidence changed')
                result[str(archive)]=digest
                if str(archive) not in visited:
                    visited.add(str(archive)); prior=json.loads(raw)
                    if reference.get('journal_sha256'):
                        old=Path(prior['emergency']['journal'])
                        if hashlib.sha256(old.read_bytes()).hexdigest()!=reference['journal_sha256']:
                            raise ValueError('Reconciled journal changed')
                    pending.append(prior)
            if not item.get('journal'): continue
            path=Path(item['journal'])
            if not path.is_relative_to(Path(STAGING)) or path.name!='transaction.json':
                raise ValueError('Unexpected retained transaction path')
            if not path.exists():
                if key=='pending' and current.get('last_result') in ('CUTOVER_PENDING','FAILED_SEE_TRANSACTION'):
                    raise ValueError('Interrupted activation has no journal; refusing ambiguous service changes')
                continue
            record=json.loads(path.read_text())
            if record.get('revision')!=item['revision'] or record.get('plan')!=item['plan']:
                raise ValueError('Retained transaction identity mismatch')
            if record.get('status') not in ('rolled_back','rolled_back_degraded','emergency_live_verified','started_acceptance_pending'):
                raise ValueError('Unfinished transaction '+record.get('status','UNKNOWN')+'; no automatic replacement')
            result[str(path)]=hashlib.sha256(path.read_bytes()).hexdigest()
    return result


def compare_installation_baseline(expected,actual,phase):
    """Compare reviewed invariants only, after fresh ownership verification."""
    differences=[]
    def compare(a,b,path):
        if isinstance(a,dict) and isinstance(b,dict):
            for key in sorted(a.keys()|b.keys()):
                if not path and key=='collector_sockets': continue
                field=path+'.'+key if path else key
                if key not in a or key not in b: differences.append(field)
                else: compare(a[key],b[key],field)
        elif a!=b: differences.append(path)
    compare(expected,actual,'')
    if differences:
        raise ValueError('Installation baseline changed '+phase+': '+', '.join(differences[:64]))


def installation_baseline(settings,plan,state):
    """Read-only ordinary installation eligibility, including stopped acquisition."""
    release.verify_lock_identity(plan); check_process_owners()
    journals=completed_transactions(state)
    states=service_states()
    pids={n:int(command(['systemctl','show',n,'-p','MainPID','--value'])) for n in SERVICES}
    for n in SERVICES:
        if states[n]['active'] not in ('active','inactive','failed') or states[n]['enabled'] not in ('enabled','disabled','','not-found'):
            raise ValueError('Ambiguous service state: '+n)
        if (states[n]['active']=='active')!=(pids[n]>0): raise ValueError('Service PID/state mismatch: '+n)
    unified=pids[SERVICES[3]]; legacy=[pids[n] for n in SERVICES[:3] if pids[n]]
    if unified and legacy: raise ValueError('Competing unified and legacy owners; installation refused')
    known={item.get('revision') for item in (state.get('deployment') or {},state.get('pending') or {},state.get('emergency') or {})}
    known.add(((state.get('emergency') or {}).get('evidence') or {}).get('identity',{}).get('revision'))
    identities={}; owners=[]; sockets=[]
    for index,name in enumerate(SERVICES):
        pid=pids[name]
        if not pid: continue
        proc=Path('/proc')/str(pid); cwd=(proc/'cwd').resolve(strict=True)
        if command(['systemctl','show',name,'-p','WorkingDirectory','--value'])!=str(cwd):
            raise ValueError('Service working-directory identity mismatch: '+name)
        if proc.stat().st_uid!=pwd.getpwnam('ubuntu').pw_uid: raise ValueError('Unexpected service process user')
        identity=dict(pid=pid,start=(proc/'stat').read_text().split(') ')[1].split()[19],cwd=str(cwd))
        if index>=3:
            manifest=json.loads((cwd/'RELEASE.json').read_text())
            role='collector' if index==3 else 'terminal'
            if manifest.get('role')!=role or manifest.get('revision') not in known or not cwd.is_relative_to(Path(STAGING)):
                raise ValueError('Unknown running '+role+' revision')
            execution=command(['systemctl','show',name,'-p','ExecStart','--value'])
            entry=str(cwd/'collectors/dhan_depth_collector.py') if role=='collector' else 'backend.app:app'
            if str(cwd/('.venv-'+role)/'bin')+'/' not in execution or entry not in execution:
                raise ValueError('Unknown running '+role+' interpreter/entry point')
            identity['revision']=manifest['revision']
        else:
            original=Path(plan['paths']['COLLECTOR_ENV_FILE']).parent
            if not cwd.is_relative_to(original): raise ValueError('Unknown legacy service source')
            if index!=2:
                venv=plan['legacy_collector_venv' if index==0 else 'legacy_terminal_venv']
                if venv+'/bin/' not in command(['systemctl','show',name,'-p','ExecStart','--value']):
                    raise ValueError('Unknown legacy service interpreter')
        identities[name]=identity
        if index<4:
            owners.append(pid); sockets.extend(process_sockets(pid))
    holders=singleton_holders(plan)
    collector=unified or pids[SERVICES[0]]
    if holders!=([collector] if collector else []): raise ValueError('Unknown or missing collector singleton ownership')
    if not collector:
        if legacy: raise ValueError('Legacy upstream without its known collector; refusing ambiguous baseline')
        with open(plan['paths']['COLLECTOR_LOCK_FILE'],'r') as lock:
            fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB); fcntl.flock(lock,fcntl.LOCK_UN)
    listeners=ipc_listeners(Path('/proc/net/unix').read_text())
    if len(listeners)>1 or any('socket:['+inode+']' not in sockets for inode in listeners):
        raise ValueError('Unknown IPC listener owner')
    no_dhan_socket_owner(owners)
    units={n:hashlib.sha256((UNIT_ROOT/n).read_bytes()).hexdigest() if (UNIT_ROOT/n).exists() else None for n in SERVICES[3:]}
    deployment=state.get('deployment') or {}
    can_resume=bool(collector and deployment.get('revision') not in (
                    'bb602936c1c71ea9365ecc4c397b15b0598dc19e','04e93fa5bad883118c1e39d7e2ac52138aa2b1d8') and
                    deployment.get('status')=='EMERGENCY_LIVE_VERIFIED' and
                    identities.get(SERVICES[3],{}).get('revision')==deployment.get('revision'))
    kind=('active_unified' if unified else 'active_legacy' if collector else
          'inactive_collector' if pids[SERVICES[4]] else 'clean_installation')
    return dict(kind=kind,services=states,pids=pids,identities=identities,lock_holders=holders,
                collector_sockets=sockets,unit_sha256=units,journals=journals,resume_acquisition=can_resume)


def prepare_installation(request,settings,template,state):
    revision=request['revision']
    if not re.fullmatch('[0-9a-f]{40}',revision): raise ValueError('Pinned committed revision required')
    preflight(settings,template)
    current=state.get('installation') or {}
    if current.get('status')=='PREVALIDATED' and current.get('revision')==revision and not current.get('used'):
        return dict(incoming=current['incoming'],staged=True)
    if current.get('status')=='UPLOADING' and current.get('revision')==revision:
        if not any((Path(current['root'])/role).exists() for role in ('collector','terminal')):
            installation_previous(current)
            return dict(incoming=current['incoming'],staged=False)
        current={}  # Interrupted staging: preserve its tree, create a fresh attempt.
    if current.get('status') in ('UPLOADING','PREVALIDATED','ACTIVATING'):
        raise ValueError('Another installation is pending; exact revision must finish before a different deployment')
    proof=installation_baseline(settings,template,state)
    attempt=revision+'-'+secrets.token_hex(8)
    root=Path(STAGING)/attempt; root.mkdir(mode=0o700)
    archive=root/'prior-state.json'; save(archive,state)
    incoming=Path(STAGING)/('incoming-'+attempt); incoming.mkdir(mode=0o700)
    user=pwd.getpwnam('ubuntu'); os.chown(incoming,user.pw_uid,user.pw_gid)
    ticket=dict(status='UPLOADING',revision=revision,root=str(root),incoming=str(incoming),used=False,
                archive=str(archive),archive_sha256=hashlib.sha256(archive.read_bytes()).hexdigest(),baseline=proof)
    state['installation']=ticket; state['last_result']='UPLOADING'; save(settings['state_file'],state)
    return dict(incoming=str(incoming),staged=False,baseline=proof['kind'])


def installation_previous(ticket):
    raw=Path(ticket['archive']).read_bytes()
    if hashlib.sha256(raw).hexdigest()!=ticket['archive_sha256']: raise ValueError('Preserved installation evidence changed')
    return json.loads(raw)


def prevalidate_installation(settings,template,state):
    ticket=state['installation']; plan=ticket['plan']; root=Path(ticket['root'])
    if Path(ticket['journal']).exists() or any(plan[r+'_release']!=str(root/r) for r in ('collector','terminal')):
        raise ValueError('Prevalidated installation has an existing service transaction or mismatched role path')
    previous=installation_previous(ticket)
    proof=staging_check(root,'preapproval_ownership',installation_baseline,settings,template,previous)
    compare_installation_baseline(ticket['baseline'],proof,'before approval; no service changed')
    release.verify_staged_inputs(plan)
    report=json.loads(staging_check(root,'preapproval_linux_ipc_acceptance',command,[sys.executable,str(root/'collector/tools/ops/unified_linux_verify.py')]))
    if report.get('status')!='PASS' or report.get('broker_connections')!=0: raise ValueError('Fresh Linux IPC acceptance failed')
    staging_check(root,'preapproval_systemd_units',command,['systemd-analyze','verify',*[str(root/'units'/plan[k]) for k in ('collector_service','terminal_service')]])
    ticket.update(status='PREVALIDATED',nonce=secrets.token_hex(24),expires=time.time()+300,used=False,
                  interruption=release.market_collection_hours())
    state['last_result']='INSTALLATION_PREVALIDATED'; save(settings['state_file'],state)
    return dict(state='INSTALLATION_PREVALIDATED',revision=plan['revision'],nonce=ticket['nonce'],
                expires=ticket['expires'],baseline=proof['kind'],services_modified=False,
                interruption=ticket['interruption'])


def activate_installation(request,settings,template,state):
    ticket=state.get('installation') or {}; revision=request.get('revision')
    live=bool(ticket.get('interruption'))
    if (release.market_collection_hours() and not live) or (live and request.get('interrupt_live') is not True):
        raise ValueError('Trading-session interruption requires a fresh staged warning and INTERRUPT-LIVE approval')
    if (ticket.get('status')!='PREVALIDATED' or ticket.get('used') or ticket.get('revision')!=revision or
        request.get('approval')!='cutover:'+str(revision)+(' INTERRUPT-LIVE' if live else '') or time.time()>=ticket.get('expires',0) or
        not secrets.compare_digest(str(request.get('nonce','')),str(ticket.get('nonce','missing')))):
        raise ValueError('Fresh single-use cutover:revision approval and nonce required')
    ticket.update(status='ACTIVATING',used=True); save(settings['state_file'],state)
    previous=installation_previous(ticket); plan=ticket['plan']; journal=Path(ticket['journal'])
    services=ManagedServices(plan,settings,journal.parent/'units')
    services.installation_evidence=ticket['baseline']; services.installation_previous=previous
    services.approval_expires=ticket['expires']
    services.live_installation=live
    if live:
        services.interruption_started=time.time(); services.parquet_before=parquet_inventory(settings)
    state['pending']=dict(revision=revision,plan=plan,journal=str(journal),previous=copy.deepcopy(previous.get('deployment')))
    state['last_result']='CUTOVER_PENDING'; save(settings['state_file'],state)
    try:
        release.transition(plan,'cutover','cutover:'+revision,journal,services)
    except BaseException as exc:
        record=json.loads(journal.read_text()) if journal.exists() else {}
        reason=getattr(services,'last_health_failure',None) or (redact_logs(str(exc)) if isinstance(exc,RuntimeError) else public_error(exc))
        ticket.update(status='FAILED',failure=reason,health_failure=getattr(services,'last_health_failure',None))
        state['last_result']=('FAILED_PREVALIDATION' if not record else
                              'FAILED_ROLLED_BACK' if record.get('status') in ('rolled_back','rolled_back_degraded') else 'FAILED_SEE_TRANSACTION')
        save(settings['state_file'],state)
        if isinstance(exc,Exception): raise ValueError('Installation '+state['last_result']+': '+reason+
            '; preserve journals. Inspect bash deploy.sh --status and --logs; retry a reviewed fix with bash deploy.sh and fresh approval. Do not restart the broken collector.') from None
        raise
    ticket['status']='INSTALLED'
    status='DEPLOYED_LIVE_VERIFIED' if live else 'DEPLOYED_AWAITING_LIVE_VALIDATION'
    state['deployment']=dict(revision=revision,status=status,feed=services.feed_state,
                             plan=plan,journal=str(journal),previous=previous.get('deployment'))
    state['last_result']=status; save(settings['state_file'],state)
    return dict(state=state['last_result'],revision=revision,feed=services.feed_state,ipc='HANDSHAKE_PASS',
                installation_verified=True,live_dhan_verified=live)


def parquet_inventory(settings):
    day=release.datetime.now(release.ZoneInfo('Asia/Kolkata')).strftime('%Y/%m/%d')
    root=absolute(settings['terminal_paths']['NIFTY_DATA_ROOT'])
    result={}
    for kind,prefix in (('depth_200','depth200_'),('futures_full','futures_'),('spot','spot_')):
        files={}
        for path in (root/kind/day).glob(prefix+'*.parquet'):
            info=path.stat()
            files[str(path)]=[info.st_ino,info.st_size,info.st_mtime_ns]
        if len(files)>10000: raise ValueError('Unexpected daily Parquet file count')
        result[kind]=files
    return result


def parquet_advanced(before, after):
    for kind,files in before.items():
        for path,info in files.items():
            current=after[kind].get(path)
            if current is None or current[0]!=info[0] or current[1]<info[1]:
                raise ValueError('Historical Parquet disappeared, replaced or truncated')
    return all(any(path not in before[kind] and info[1]>0 for path,info in files.items())
               for kind,files in after.items())


class EmergencyServices(ManagedServices):
    def __init__(self,plan,settings,rendered,evidence,keep_terminal=False):
        super().__init__(plan,settings,rendered)
        self.evidence=evidence; self.keep_terminal=keep_terminal
        self.started=time.time(); self.before=parquet_inventory(settings)
        self.progress_path=self.rendered.parent/'live-validation-progress.json'

    def validation_progress(self,phase,**details):
        self.live_evidence.update(phase=phase,observed_at=time.time(),**details)
        path=getattr(self,'progress_path',None)
        if path is not None:
            save(path,dict(revision=self.plan['revision'],**self.live_evidence))

    def retained_validation_progress(self):
        path=getattr(self,'progress_path',None)
        if path is not None and path.exists():
            try:
                if path.stat().st_size>2*1024*1024: return {}
                result=json.loads(path.read_text())
                if result.get('revision')==self.plan['revision']: return result
            except (OSError,ValueError): pass
        return {}

    def emergency_precheck(self):
        require_emergency_window()
        if self.evidence.get('inactive'):
            current=inactive_failure(self.settings,self.plan,self.recovery_state)
            if current['journal_sha256']!=self.evidence['journal_sha256']: raise ValueError('Prior journal changed')
            identity=current['identity']
        else:
            identity=collector_identity(self.plan,self.evidence['identity']['revision'])
        for key in ('pid','start','revision','services','pids','lock_holders','starts','cwd'):
            if identity[key]!=self.evidence['identity'][key]: raise ValueError('Emergency baseline changed')
        if not self.evidence['no_market_progress'] or time.time()-self.evidence['observed_at']>10:
            raise ValueError('Stale or invalid emergency evidence')

    def verify_preserved_terminal(self,record):
        pid=int(command(['systemctl','show',SERVICES[4],'-p','MainPID','--value']))
        if pid!=self.evidence['identity']['pids'][SERVICES[4]] or not self.active(SERVICES[4]):
            raise ValueError('Preserved terminal identity changed')
        start=Path('/proc/'+str(pid)+'/stat').read_text().split(') ')[1].split()[19]
        if start!=self.evidence['identity']['starts'][SERVICES[4]]:
            raise ValueError('Preserved terminal PID was reused')

    def before_restore(self):
        check_process_owners(); release.verify_lock_identity(self.plan)
        if any(int(command(['systemctl','show',name,'-p','MainPID','--value'])) for name in SERVICES[:3]):
            raise ValueError('Legacy owner appeared during rollback')
        pid=int(command(['systemctl','show',SERVICES[3],'-p','MainPID','--value']))
        if pid:
            root=Path('/proc/'+str(pid)+'/cwd').resolve(strict=True)
            manifest=json.loads((root/'RELEASE.json').read_text()); revision=manifest['revision']
            if revision not in (self.plan['revision'],self.evidence['identity']['revision']):
                raise ValueError('Unrelated running collector; rollback refused')
            expected=self.plan['collector_release'] if revision==self.plan['revision'] else self.evidence['identity']['cwd']
            if manifest.get('role')!='collector' or root!=Path(expected) or singleton_holders(self.plan) not in ([],[pid]):
                raise ValueError('Rollback acquisition identity/lock mismatch')
            start=Path('/proc/'+str(pid)+'/stat').read_text().split(') ')[1].split()[19]
            if revision!=self.plan['revision'] and (pid,start)!=(self.evidence['identity']['pid'],self.evidence['identity']['start']):
                raise ValueError('Baseline collector changed; rollback refused')
        elif singleton_holders(self.plan):
            raise ValueError('Unknown singleton owner during rollback')

    def verify_stopped(self):
        release.verify_lock_identity(self.plan); check_process_owners()
        for name in (SERVICES[0],SERVICES[2],SERVICES[3]):
            if int(command(['systemctl','show',name,'-p','MainPID','--value'])) or self.active(name):
                raise ValueError('Collector PID still present')
        old=self.evidence['identity']
        if old['pid'] and Path('/proc/'+str(old['pid'])).exists(): raise ValueError('Old collector PID has not exited')
        if singleton_holders(self.plan): raise ValueError('Singleton lock is still held')
        with open(self.plan['paths']['COLLECTOR_LOCK_FILE'],'r') as lock:
            fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
            fcntl.flock(lock,fcntl.LOCK_UN)
        # Detect inherited sockets retained by any other process.
        for proc in Path('/proc').iterdir():
            if not proc.name.isdigit(): continue
            try:
                if set(process_sockets(int(proc.name))) & set(old['sockets']):
                    raise ValueError('Old collector socket retained by another process')
            except FileNotFoundError: pass
        if self.evidence.get('inactive'): no_dhan_socket_owner()

    def local_health(self):
        deadline=time.monotonic()+EMERGENCY_ACCEPTANCE_SECONDS
        worker='''import sys,json
r=json.load(sys.stdin); sys.path.insert(0,r['plan']['collector_release'])
from tools.ops.unified_deploy_remote import EmergencyServices
s=EmergencyServices(r['plan'],r['settings'],r['rendered'],r['evidence'],r['keep_terminal'])
s.started=r['started']; s.before=r['before']
ok=s._live_until(r['deadline'])
print(json.dumps(dict(accepted=ok,evidence=getattr(s,'live_evidence',{}))))
'''
        request=dict(plan=self.plan,settings=self.settings,rendered=str(self.rendered),evidence=self.evidence,
                     keep_terminal=self.keep_terminal,started=self.started,before=self.before,
                     deadline=deadline-VALIDATION_REPORT_SECONDS)
        try:
            response=subprocess.run([sys.executable,'-B','-c',worker],input=json.dumps(request),
                capture_output=True,text=True,check=True,timeout=max(.001,deadline-time.monotonic()))
            result=json.loads(response.stdout); self.live_evidence=result['evidence']
            if result.get('accepted') is True and time.monotonic()<deadline:
                self.feed_state='RECEIVING'; return True
            if result.get('accepted') is True:
                self.live_evidence.update(failure='Validation result arrived after hard deadline',failure_kind='late_result')
        except subprocess.TimeoutExpired:
            self.live_evidence=self.retained_validation_progress()
            self.live_evidence.update(failure='Live validation worker exceeded hard deadline',failure_kind='hard_timeout',
                                     timeout_seconds=EMERGENCY_ACCEPTANCE_SECONDS)
        except subprocess.CalledProcessError as exc:
            self.live_evidence=self.retained_validation_progress()
            self.live_evidence.update(failure='Live validation worker exited unsuccessfully',failure_kind='worker_exit',
                worker_exit_code=exc.returncode,worker_stderr=redact_logs(str(exc.stderr or ''))[-1000:],
                timeout_seconds=EMERGENCY_ACCEPTANCE_SECONDS)
        except (OSError,ValueError,KeyError,TypeError) as exc:
            self.live_evidence=self.retained_validation_progress()
            self.live_evidence.update(failure=public_error(exc),failure_kind='worker_protocol',
                                     timeout_seconds=EMERGENCY_ACCEPTANCE_SECONDS)
        return False

    def _live_until(self,deadline):
        token=HEALTH_DEADLINE.set(deadline)
        last_error='No live acceptance sample'
        self.live_evidence=dict(attempts=0,timeout_seconds=EMERGENCY_ACCEPTANCE_SECONDS)
        try:
            while time.monotonic()<deadline:
                try:
                    self.live_evidence['attempts']+=1
                    self.validation_progress('collector_identity')
                    current=collector_identity(self.plan,self.plan['revision'])
                    if self.evidence.get('inactive'): no_dhan_socket_owner(current['pid'])
                    self.validation_progress('upstream_connections')
                    connections=established_tls(current['pid'])
                    if connections<2: raise ValueError('Both acquisition connections are not established')
                    if self.keep_terminal: self.verify_preserved_terminal({})
                    self.validation_progress('ipc_observation')
                    sample=ipc_observation()
                    self.live_evidence['ipc_probe']=sample
                    self.validation_progress('terminal_health',acquisition=dict(observed_at=time.time(),counts=sample.get('counts',{}),
                        stamps=sample.get('stamps',{}),control_state=sample.get('control',{}).get('state'),
                        counters=sample.get('control',{}).get('collector',{})))
                    health=get_json('/health')
                    local=health.get('local_feed',{})
                    self.validation_progress('terminal_market_state',terminal=dict(observed_at=time.time(),ready=local.get('ready'),
                        upstream_state=local.get('upstream_state'),source_timestamps_ms=local.get('source_timestamps_ms'),
                        slow_callbacks=local.get('slow_callbacks',0),max_callback_ms=local.get('max_callback_ms',0),
                        invalid_events=local.get('invalid_events',0),upstream_gated_events=local.get('upstream_gated_events',0),
                        diagnostics={k:v for k,v in local.items() if k.startswith(('invalid_','wire_','callback_','upstream_gated_','processing_','startup_','received_','delivered_','unfinished_')) or
                                     k in ('last_rejection','last_processing_failure','last_wire_error','first_upstream_gate_ts_ms','last_upstream_gate_ts_ms','gaps','reconnects','last_lag_ms')}))
                    self.live_evidence['live_predicates']=validate_live_sample(sample,health,get_json('/api/market-state'))
                    self.validation_progress('authentication_and_contract')
                    logs=collector_errors(self.started)
                    if not logs['auth_ok'] or not logs['resolved'] or logs['retries']>3:
                        raise ValueError('Daily auth/resolution not confirmed or reconnect/rate-limit loop')
                    if sample['ids']['futures']!=[logs['futures_id'],2]:
                        raise ValueError('Live futures ID differs from resolved active contract')
                    self.validation_progress('parquet_progress')
                    after=parquet_inventory(self.settings)
                    if not parquet_advanced(self.before,after): raise ValueError('Waiting for new depth/futures/spot Parquet parts')
                    new_files=[next(path for path in files if path not in self.before[kind]) for kind,files in after.items()]
                    command(['runuser','-u','ubuntu','-g','niftyflow-feed','--',self.plan['collector_venv']+'/bin/python','-c',
                             'import sys,pyarrow.parquet as p; assert all(p.ParquetFile(f).metadata.num_rows>0 for f in sys.argv[1:])',*new_files],timeout=5)
                    self.validation_progress('final_freshness')
                    sample=ipc_observation()
                    self.live_evidence['ipc_probe']=sample
                    self.live_evidence['live_predicates']=validate_live_sample(sample,get_json('/health'),get_json('/api/market-state'))
                    if sample['ids']['futures']!=[logs['futures_id'],2] or time.monotonic()>=deadline:
                        raise ValueError('Final live contract/deadline check failed')
                    for key in ('failure','failure_kind','rejected_phase','failed_predicates'):
                        self.live_evidence.pop(key,None)
                    self.validation_progress('accepted',ipc=sample,logs=logs,pid=current['pid'],parquet_new_parts=True,
                                             established_tls_connections=connections)
                    self.feed_state='RECEIVING'
                    return True
                except (OSError,ValueError,subprocess.SubprocessError) as exc:
                    if isinstance(exc,IPCObservationError) and exc.sample.get('phase')=='not_started_budget':
                        # Preserve the actual previous data-quality rejection;
                        # a shortened final probe cannot overturn that evidence.
                        self.validation_progress('deadline',failure=last_error,failure_kind='predicate_deadline',
                                                 observer_budget=exc.sample)
                        return False
                    last_error=public_error(exc)
                    if isinstance(exc,IPCObservationError):
                        self.live_evidence['ipc_probe']=exc.sample
                        self.live_evidence['failed_predicates']=exc.sample.get('failed_predicates',[])
                    if isinstance(exc,LivePredicateError):
                        self.live_evidence['live_predicates']=exc.predicates
                        self.live_evidence['failed_predicates']=exc.failed
                    rejections=self.live_evidence.setdefault('rejections',[])
                    rejections.append(dict(attempt=self.live_evidence['attempts'],phase=self.live_evidence.get('phase'),
                        observed_at=time.time(),failed_predicates=self.live_evidence.get('failed_predicates',[]),failure=last_error))
                    del rejections[:-128]
                    self.validation_progress('rejected',failure=last_error,failure_kind='predicate_rejection',
                                             rejected_phase=self.live_evidence.get('phase'))
                    time.sleep(min(2,max(0,deadline-time.monotonic())))
            self.validation_progress('deadline',failure=last_error,failure_kind='predicate_deadline')
            return False
        finally: HEALTH_DEADLINE.reset(token)


def live_predicates(sample,health,market):
    """Evaluate every gate, retaining actual values rather than first-failure text."""
    checks=[]; local=health.get('local_feed',{}); control=sample.get('control',{})
    metrics=control.get('collector',{}); now=time.time()*1000
    def check(name,value,required,passed):
        checks.append(dict(predicate=name,actual=value,required=required,passed=bool(passed)))
    def fresh(name,stamp):
        age=now-stamp if type(stamp) in (int,float) else None
        check(name,age,'0..2500 ms',age is not None and math.isfinite(age) and 0<=age<=2500)
    if 'terminal_initialization' in health:
        status=health['terminal_initialization'].get('status')
        check('terminal_initialization',status,'READY',status=='READY')
    for name,value,required in [('feed_source',health.get('feed_source'),'local'),
        ('market_open',health.get('market_open'),True),('terminal_ready',local.get('ready'),True),
        ('terminal_upstream',local.get('upstream_state'),'RECEIVING'),('collector_control',control.get('state'),'RECEIVING')]:
        check(name,value,required,value is required if isinstance(required,bool) else value==required)
    fresh('terminal_heartbeat_age_ms',local.get('upstream_ts_ms'))
    for stream in ('depth','futures','spot'):
        count=sample.get('counts',{}).get(stream,0)
        check(stream+'_observations',count,'>=2',type(count)==int and count>=2)
        fresh('terminal_'+stream+'_age_ms',local.get('source_timestamps_ms',{}).get(stream))
        fresh('ipc_'+stream+'_age_ms',sample.get('stamps',{}).get(stream))
    check('depth_sides',sample.get('sides'),['bid','ask'],set(sample.get('sides',[]))=={'bid','ask'})
    for key in ('gaps','slow_callbacks','invalid_events','callback_errors','subscriber_drops','processing_overflows','processing_discarded','unfinished_readers','unfinished_processing'):
        check('terminal_'+key,local.get(key,0),0,local.get(key,0)==0)
    maximum=local.get('max_callback_ms',0)
    check('terminal_max_callback_ms',maximum,'0..2500',type(maximum) in (int,float) and 0<=maximum<=2500)
    for key in ('publisher_drops','invalid_events','subscriber_drops','subscriber_send_timeouts','equity_writer_errors','equity_writer_drops'):
        check('collector_'+key,metrics.get(key,0),0,metrics.get(key,0)==0)
    check('constituent_fresh_count',metrics.get('equity_fresh_count'),50,metrics.get('equity_fresh_count')==50)
    ages=metrics.get('equity_ages_ms',{})
    check('constituent_age_count',len(ages),50,len(ages)==50)
    valid=all(type(age) in (int,float) and math.isfinite(age) and 0<=age<=120000 for age in ages.values())
    check('constituent_ages_ms',ages,'all 0..120000',valid)
    count=sample.get('counts',{}).get('equity_quote',0)
    check('constituent_observations',count,'>=1',type(count)==int and count>=1)
    ids=sample.get('ids',{})
    check('spot_identity',ids.get('spot'),['13',0],ids.get('spot')==['13',0])
    check('depth_futures_identity',ids.get('depth'),ids.get('futures'),bool(ids.get('depth')) and ids.get('depth')==ids.get('futures'))
    fresh('market_state_age_ms',market.get('timestamp_ms') if isinstance(market,dict) else None)
    return checks


class LivePredicateError(ValueError):
    def __init__(self,predicates):
        self.predicates=predicates
        self.failed=[p for p in predicates if not p['passed']]
        super().__init__('Live data loss / callback budget / readiness predicates: '+json.dumps(self.failed,separators=(',',':')))


def validate_live_sample(sample,health,market):
    predicates=live_predicates(sample,health,market)
    if any(not p['passed'] for p in predicates): raise LivePredicateError(predicates)
    return predicates


def preserve_terminal(plan, evidence):
    pid=evidence['identity']['pids'][SERVICES[4]]
    if not pid: return False
    try:
        if get_json('/health').get('feed_source')!='local': return False
    except (OSError,ValueError): return False
    old=Path('/proc/'+str(pid)+'/cwd').resolve(strict=True)
    original=json.loads((old/'RELEASE.json').read_text())['file_sha256']
    candidate=json.loads((Path(plan['terminal_release'])/'RELEASE.json').read_text())['file_sha256']
    paths={p for p in set(original)|set(candidate) if p.startswith(('backend/','frontend/')) or
           p in ('collectors/local_ipc.py','requirements-unified.lock')}
    return bool(paths) and all(original.get(p)==candidate.get(p) for p in paths)


def resume_emergency(request,settings,template,state):
    """Revalidate an unused staged operation; never stage/stop/start on resume."""
    ticket=state.get('emergency') or {}; revision=request.get('revision','')
    if (not re.fullmatch('[0-9a-f]{40}',revision) or ticket.get('revision')!=revision or
        ticket.get('status')!='PREVALIDATED' or ticket.get('used') is not False or
        state.get('last_result')!='EMERGENCY_PREVALIDATED'):
        raise ValueError('Resume requires the exact unused PREVALIDATED emergency revision')
    plan=ticket['plan']; journal=Path(ticket['journal'])
    root=Path(STAGING)/revision
    if (plan['revision']!=revision or journal!=root/'transaction.json' or journal.exists() or
        any(plan[role+'_release']!=str(root/role) for role in ('collector','terminal'))):
        raise ValueError('Staged plan mismatch or existing service transaction; inspect before resume')
    preflight(settings,template)
    release.verify_staged_inputs(plan)
    report=json.loads(command([sys.executable,str(root/'collector/tools/ops/unified_linux_verify.py')]))
    if report.get('status')!='PASS' or report.get('broker_connections')!=0:
        raise ValueError('Fresh Linux IPC acceptance required before resume')
    command(['systemd-analyze','verify',*[str(root/'units'/plan[k]) for k in ('collector_service','terminal_service')]])
    evidence=recovery_evidence(settings,template,state)
    # Retain a usable unused nonce. Rotate expired/near-expiry challenges only
    # after all validation; old nonce approvals then fail against protected state.
    refreshed=time.time()+EMERGENCY_FAILURE_SECONDS+60>=ticket.get('expires',0)
    if refreshed:
        ticket.update(nonce=secrets.token_hex(24),expires=time.time()+EMERGENCY_APPROVAL_SECONDS)
    ticket['evidence']=evidence
    save(settings['state_file'],state)
    return dict(state='EMERGENCY_PREVALIDATED',revision=revision,nonce=ticket['nonce'],
                expires=ticket['expires'],nonce_refreshed=refreshed,evidence=evidence,services_modified=False)


def activate_emergency(request,settings,template,state):
    ticket=state.get('emergency') or {}
    revision=request.get('revision')
    if (ticket.get('status')!='PREVALIDATED' or ticket.get('used') or ticket.get('revision')!=revision
        or request.get('approval')!='emergency-recovery:'+str(revision)
        or not secrets.compare_digest(str(request.get('nonce','')),str(ticket.get('nonce','missing')))
        or not time.time()<ticket.get('expires',0)):
        raise ValueError('Fresh single-use emergency-recovery:revision approval and challenge required')
    # Burn approval durably before any re-observation or service action.
    ticket.update(used=True,status='ACTIVATING'); state['last_result']='EMERGENCY_RECHECK'
    save(settings['state_file'],state)
    evidence=recovery_evidence(settings,template,state)
    if time.time()>=ticket['expires']:
        ticket['status']='EXPIRED'; save(settings['state_file'],state)
        raise ValueError('Emergency approval expired during re-observation; no service changed')
    plan=ticket['plan']; journal=Path(ticket['journal'])
    services=EmergencyServices(plan,settings,journal.parent/'units',evidence,
                               False if evidence.get('inactive') else preserve_terminal(plan,evidence))
    services.recovery_state=state
    ticket.update(evidence=evidence,keep_terminal=services.keep_terminal)
    state['pending']=dict(revision=revision,plan=plan,journal=str(journal),previous=copy.deepcopy(state.get('deployment')))
    state['last_result']='CUTOVER_PENDING'; save(settings['state_file'],state)
    try:
        record=release.transition(plan,'emergency-recovery',request['approval'],journal,services)
    except BaseException as exc:
        record=json.loads(journal.read_text()) if journal.exists() else {}
        ticket['status']='FAILED'; ticket['acceptance']=getattr(services,'live_evidence',{})
        state['last_result']=('EMERGENCY_ABORTED_NO_SERVICE_CHANGES' if not journal.exists() else
                              'EMERGENCY_ROLLED_BACK_DEGRADED' if record.get('status')=='rolled_back_degraded' else 'FAILED_SEE_TRANSACTION')
        save(settings['state_file'],state)
        if isinstance(exc,Exception):
            detail=ticket['acceptance'].get('failure') or public_error(exc)
            raise ValueError('Emergency recovery outcome '+state['last_result']+': '+redact_logs(detail)+
                             '; inspect --recovery-status before any further action') from None
        raise
    ticket.update(status='LIVE_VERIFIED',acceptance=services.live_evidence)
    state['deployment']=dict(revision=revision,status='EMERGENCY_LIVE_VERIFIED',feed='RECEIVING',
                             plan=plan,journal=str(journal),previous=state.get('deployment'))
    state['last_result']='EMERGENCY_LIVE_VERIFIED'; save(settings['state_file'],state)
    return dict(state=state['last_result'],revision=revision,live_dhan_verified=True,
                terminal_preserved=services.keep_terminal,evidence=services.live_evidence)


def redact_logs(text):
    text=re.sub(r'(?:https?|wss?)://\S+','[URL REDACTED]',text)
    text=re.sub(r'(?i)(bearer\s+)\S+',r'\1[REDACTED]',text)
    return re.sub(r'''(?i)((?:access[_-]?token|token|client[_-]?id|pin|totp[_-]?secret|chat[_-]?id|password|api[_-]?key|nonce)["']?\s*[=:]\s*)[^\s,;]+''',r'\1[REDACTED]',text)


def public_error(error):
    if getattr(error,'staging_message',None): return error.staging_message
    if isinstance(error,subprocess.CalledProcessError):
        return 'Host prerequisite/service command failed (exit '+str(error.returncode)+'); inspect protected host diagnostics'
    if isinstance(error,(ValueError,OSError)):
        return redact_logs(str(error))
    return type(error).__name__+': controller failed; inspect transaction status before retrying'


def notify_deployment_outcome(request, settings, template, state, state_path):
    attempt=request['attempt_id']; revision=request['revision']
    if not re.fullmatch('[0-9a-f]{32}',attempt) or not re.fullmatch('[0-9a-f]{40}',revision):
        raise ValueError('Invalid deployment notification identity')
    ledger=state.setdefault('deployment_notifications',{})
    if attempt in ledger: return dict(notification=ledger[attempt]['delivery'])
    outcome=request.get('outcome','FAILED')
    successful=outcome in ('DEPLOYED_LIVE_VERIFIED','DEPLOYED_AWAITING_LIVE_VALIDATION')
    deployment=state.get('deployment') or {}
    if successful and (state.get('last_result')!=outcome or deployment.get('revision')!=revision):
        outcome='UNCONFIRMED: release verification not recorded'
    try: statuses=service_states()
    except Exception: statuses='UNAVAILABLE'
    text='DEPLOYMENT '+outcome+'\nRevision: '+revision+'\nReason: '+redact_logs(str(request.get('failure') or outcome))[:500]
    text+='\nServices: '+json.dumps(statuses)+'\nAttempt: '+attempt
    ledger[attempt]=dict(delivery='ATTEMPTED',revision=revision,outcome=outcome)
    save(state_path,state)
    # The existing collector environment owns Telegram credentials. The isolated
    # child returns no credential contents, URL, response body or exception text.
    sender='''import sys,json
from dotenv import dotenv_values
import requests
try:
    cfg=dotenv_values(sys.argv[1])
    token=cfg.get('TELEGRAM_BOT_TOKEN'); chat=cfg.get('TELEGRAM_CHAT_ID')
    if not token or not chat: sys.exit(2)
    r=requests.post('https://api.telegram.org/bot'+token+'/sendMessage',json={'chat_id':chat,'text':sys.stdin.read()},timeout=10)
    sys.exit(0 if r.ok and r.json().get('ok') else 2)
except Exception: sys.exit(2)
'''
    try:
        sender_plan=deployment.get('plan') or template
        sent=subprocess.run([sender_plan['collector_venv']+'/bin/python','-c',sender,settings['collector_env']],
                            input=text,text=True,capture_output=True,timeout=15).returncode==0
    except Exception: sent=False
    ledger[attempt]['delivery']='SENT' if sent else 'DELIVERY_UNCONFIRMED'
    save(state_path,state)
    return dict(notification=ledger[attempt]['delivery'])


def entry(request):
    require_controller()
    if request['staging'] != STAGING: raise ValueError('Unexpected staging root')
    if request['action']=='bootstrap': print(json.dumps(bootstrap(request))); return
    settings=public_config(request['config']); template=public_config(settings['plan_template'])
    state_path=Path(settings['state_file']); state=public_config(state_path) if state_path.exists() else {}
    action=request['action']
    if action=='notify-outcome':
        with open(Path(STAGING)/'deploy.lock','a') as lock:
            fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
            state=public_config(state_path) if state_path.exists() else {}
            result=notify_deployment_outcome(request,settings,template,state,state_path)
    elif action=='preflight':
        result=preflight(settings,template)
        result['installation_baseline']=installation_baseline(settings,template,state)
    elif action=='emergency-inspect':
        preflight(settings,template)
        result=dict(state='EMERGENCY_ELIGIBLE',evidence=emergency_failure(settings,template,state),services_modified=False)
    elif action=='inactive-recovery-inspect':
        preflight(settings,template)
        result=dict(state='INACTIVE_RECOVERY_ELIGIBLE',evidence=inactive_failure(settings,template,state),services_modified=False)
    elif action=='recovery-status':
        result=emergency_inventory(settings,state)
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
            if action=='emergency-prepare' and (
                state.get('last_result') in ('CUTOVER_PENDING','FAILED_SEE_TRANSACTION') or
                (state.get('emergency') or {}).get('status') not in (None,'LIVE_VERIFIED')):
                raise ValueError('Unresolved transaction: inspect status and explicitly rollback before another deployment')
            if action=='inactive-recovery-prepare':
                result=prepare_inactive(request,settings,template,state)
            elif action=='emergency-prepare':
                revision=request['revision']
                if not re.fullmatch('[0-9a-f]{40}',revision): raise ValueError('Pinned revision required')
                preflight(settings,template)
                evidence=emergency_failure(settings,template,state)
                if revision==evidence['identity']['revision']: raise ValueError('Target must differ from failed deployed revision')
                path=Path(STAGING)/('incoming-'+revision); path.mkdir(mode=0o700)
                os.chown(path,pwd.getpwnam('ubuntu').pw_uid,pwd.getpwnam('ubuntu').pw_gid)
                state['emergency']=dict(revision=revision,status='UPLOADING',evidence=evidence,used=False)
                state['last_result']='EMERGENCY_UPLOADING'; save(state_path,state)
                result=dict(incoming=str(path),evidence=evidence)
            elif action=='emergency-stage':
                ticket=state.get('emergency') or {}
                if ticket.get('status')!='UPLOADING' or ticket['revision']!=request['revision']:
                    raise ValueError('Matching emergency upload transaction required')
                try: result=deploy(request,settings,template,state)
                except BaseException:
                    ticket['status']='STAGING_FAILED'; state['last_result']='FAILED_STAGING'
                    save(state_path,state); raise
            elif action=='emergency-resume':
                result=resume_emergency(request,settings,template,state)
            elif action=='emergency-activate':
                result=activate_emergency(request,settings,template,state)
            elif action=='emergency-rollback-prepare':
                ticket=state.get('emergency') or {}
                if not ticket.get('journal') or not Path(ticket['journal']).exists():
                    raise ValueError('No emergency service transaction; staging-only artifacts require operator review')
                ticket['rollback_nonce']=secrets.token_hex(24); ticket['rollback_expires']=time.time()+300
                save(state_path,state)
                result=dict(revision=ticket['revision'],nonce=ticket['rollback_nonce'],expires=ticket['rollback_expires'])
            elif action=='emergency-rollback':
                ticket=state.get('emergency') or {}
                revision=ticket.get('revision')
                if (request.get('approval')!='emergency-rollback:'+str(revision) or
                    not ticket.get('rollback_nonce') or request.get('nonce')!=ticket['rollback_nonce'] or
                    time.time()>=ticket.get('rollback_expires',0)):
                    raise ValueError('Fresh emergency rollback approval required')
                ticket['rollback_nonce']=None; save(state_path,state)
                plan=ticket['plan']; journal=Path(ticket['journal'])
                record=json.loads(journal.read_text())
                if not record.get('emergency') or record.get('plan')!=plan:
                    raise ValueError('Emergency rollback journal identity mismatch')
                services=EmergencyServices(plan,settings,journal.parent/'units',ticket['evidence'],ticket.get('keep_terminal',False))
                if 'unit_backup' not in record:
                    # Journal precedes the saved snapshot; no service mutation is
                    # possible before that snapshot is persisted by transition.
                    current=(recovery_evidence(settings,template,state)['identity'] if ticket.get('mode')=='inactive' else
                             collector_identity(plan,ticket['evidence']['identity']['revision']))
                    if current['pid']!=ticket['evidence']['identity']['pid']:
                        raise ValueError('Pre-mutation baseline changed; inspect manually')
                    ticket['status']='ABORTED_NO_SERVICE_CHANGES'; state['last_result']='EMERGENCY_ABORTED_NO_SERVICE_CHANGES'
                    save(state_path,state)
                    result=dict(state=state['last_result'],services=service_states(),collector_restarted=False)
                    print(json.dumps(result)); return
                else:
                    release.transition(plan,'rollback','rollback:'+revision,journal,services)
                ticket['status']='ROLLED_BACK_DEGRADED'; state['last_result']='EMERGENCY_ROLLED_BACK_DEGRADED'
                save(state_path,state)
                result=dict(state=state['last_result'],services=service_states(),collector_restarted=False)
            elif action=='receive':
                result=prepare_installation(request,settings,template,state)
            elif action=='deploy':
                ticket=state.get('installation') or {}
                if ticket.get('revision')!=request['revision']: raise ValueError('Matching ordinary installation required')
                if request.get('approval'):
                    result=activate_installation(request,settings,template,state)
                else:
                    try:
                        if ticket.get('status')=='PREVALIDATED' and not ticket.get('used'):
                            result=prevalidate_installation(settings,template,state)
                        elif ticket.get('status')=='UPLOADING':
                            result=deploy(request,settings,template,state)
                        else: raise ValueError('Installation is not awaiting staging or approval')
                    except BaseException:
                        ticket['status']='FAILED_STAGING'; state['last_result']='FAILED_STAGING'
                        save(state_path,state); raise
            elif action=='rollback':
                release.assert_after_market()
                deployment=rollback_target(state)
                if not deployment: raise ValueError('No rollback transaction available')
                plan=deployment['plan']; journal=Path(deployment['journal'])
                if json.loads(journal.read_text()).get('emergency'):
                    raise ValueError('Use --emergency-rollback; failed collectors must remain stopped')
                services=ManagedServices(plan,settings,journal.parent/'units')
                release.transition(plan,'rollback',request['approval'],journal,services)
                state['deployment']=deployment.get('previous'); state['last_result']='ROLLED_BACK'
                save(state_path,state); result=dict(state='ROLLED_BACK',services=service_states())
            else: raise ValueError('Unknown operation')
    print(json.dumps(result))
