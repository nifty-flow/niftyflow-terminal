import json
import logging
import threading
import time
from datetime import datetime, timedelta
from pathlib import Path
from queue import Queue, Empty
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from collectors.session_operations import (IST, Operations, session_for, FlushBarrier,
                                          parquet_evidence, report_status)
from tests.unified_reliability_test import definitions


def at(day='2026-10-21', hour=10, minute=0):
    return datetime.fromisoformat(f'{day}T{hour:02}:{minute:02}:00').replace(tzinfo=IST)


@pytest.mark.parametrize('day,status', [('2026-10-20','CLOSED'), ('2026-10-24','CLOSED'),
                                       ('2026-10-21','TRADING'), ('2027-10-21','UNKNOWN')])
def test_stale_legacy_calendar_cannot_reopen_holiday_or_unknown_year(tmp_path, day, status):
    calendar=tmp_path/'calendar.json'; calendar.write_text('{}')
    assert session_for(at(day), calendar)['status']==status


@pytest.mark.parametrize('contents', [None, 'bad json', '[]', '{"not-a-date":"closed"}'])
def test_calendar_unavailable_fails_closed(tmp_path, contents):
    calendar=tmp_path/'calendar.json'
    if contents is not None: calendar.write_text(contents)
    assert session_for(at(), calendar)['status']=='UNKNOWN'


def test_special_session_has_own_auth_open_report_close(tmp_path):
    calendar=tmp_path/'calendar.json'
    calendar.write_text(json.dumps(dict(years=[2026,2027],holidays={},special_sessions={
        '2026-11-08':dict(open='18:00',close='19:00')})))
    session=session_for(at('2026-11-08'),calendar)
    assert session['status']=='TRADING'
    assert [session[k].strftime('%H:%M') for k in ('auth','open','report','close')]==['17:35','18:00','18:05','19:00']
    assert session_for(at('2027-10-21'),calendar)['status']=='TRADING'


@pytest.mark.parametrize('day,status',[('2026-10-20','CLOSED'),('2026-10-21','TRADING'),('2027-10-21','UNKNOWN')])
def test_installed_year_month_day_calendar_schema(tmp_path,day,status):
    # Sanitized shape observed read-only on Oracle: year -> MM-DD -> holiday name.
    calendar=tmp_path/'calendar.json'
    calendar.write_text(json.dumps({'2026':{'01-26':'Republic Day','10-20':'Dussehra'}}))
    assert session_for(at(day),calendar)['status']==status


def test_closed_session_never_authenticates_or_opens_feeds(tmp_path):
    calendar=tmp_path/'calendar.json'; calendar.write_text('{}')
    forbidden=Mock(side_effect=AssertionError('closed-session operation'))
    ns=dict(now_ist=lambda:at('2026-10-20'),session_for=session_for,NSE_HOLIDAY_FILE=calendar,
            wait_for_authenticated_session=forbidden,start_session_feed_threads=forbidden)
    definitions({'run_one_trading_session'},ns)
    ns['run_one_trading_session']()
    forbidden.assert_not_called()


def test_incidents_startup_persistence_progress_and_restart(tmp_path):
    sent=[]; path=tmp_path/'ops.json'
    sender=lambda text:sent.append(text) or True
    ops=Operations(path,sender)
    for now in (0,5,30): ops.observe('day','depth',False,now)
    ops.observe('day','depth',True,31,progress=1)
    assert sent==[]  # first readiness is not RECOVERED
    for now in (60,90,300,600): ops.observe('day','depth',False,now)
    assert len(sent)==1
    ops=Operations(path,sender)
    ops.observe('day','depth',False,610)
    for now in (620,630,640): ops.observe('day','depth',True,now,progress=1)
    assert len(sent)==1  # a cached packet / connection is not recovery
    ops.observe('day','depth',True,650,progress=2)
    assert len(sent)==2 and sent[-1].startswith('RECOVERED')
    ops.observe('day','depth',False,700)
    ops.observe('day','depth',False,740)
    assert len(sent)==3
    ops.observe('day','spot',False,740,grace=0,persistence=0)
    assert len(sent)==4  # distinct critical component remains alertable
    ops.observe('holiday','depth',False,1000,active=False)
    assert len(sent)==4


def test_reports_restart_idempotent_and_failed_delivery_retained(tmp_path):
    sender=Mock(return_value=True); path=tmp_path/'ops.json'
    for _ in range(3):
        ops=Operations(path,sender)
        for key in ('auth-result','opening','eod'): ops.once('2026-10-21',key,key)
    assert sender.call_count==3
    sender.return_value=False
    ops.once('2026-10-21','failure','failure')
    Operations(path,sender).once('2026-10-21','failure','failure')
    assert sender.call_count==4
    assert json.loads(path.read_text())['sessions']['2026-10-21']['reports']['failure']=='DELIVERY_UNCONFIRMED'


def test_readable_persistence_not_received_counters_and_no_historical_overwrite(tmp_path):
    from tests.unified_golden_test import contracts, AT
    ns=contracts(); directory=tmp_path/'depth'
    rows=[dict(received_at=AT,market='NIFTY',price=100)]
    ns['write_rows_to_chunk'](rows,directory,'depth')
    original=next(directory.rglob('*.parquet')); content=original.read_bytes()
    original.rename(original.with_name(original.name.replace('part0','part7')))
    abandoned=original.with_name(original.name.replace('part0','part8')).with_suffix('.parquet.tmp')
    abandoned.write_bytes(b'preserve incomplete evidence')
    ns['write_rows_to_chunk'](rows,directory,'depth')
    assert original.with_name(original.name.replace('part0','part7')).read_bytes()==content
    assert original.with_name(original.name.replace('part0','part9')).exists()
    assert abandoned.read_bytes()==b'preserve incomplete evidence'
    evidence=parquet_evidence({'depth':directory},'2026-10-15')['depth']
    assert evidence['rows']==2 and evidence['files']==2 and evidence['unreadable']==0
    (original.parent/'corrupt.parquet').write_bytes(b'bad')
    assert parquet_evidence({'depth':directory},'2026-10-15')['depth']['unreadable']==1


def test_report_gate_requires_core_persistence_and_valid_data():
    feeds={k:dict(valid_fresh=True) for k in ('depth','futures','spot','options')}
    persisted={k:dict(rows=20,unreadable=0,temporary=0) for k in feeds}
    assert report_status(feeds,persisted,True,{'drops':0})=='PASS'
    assert report_status(feeds,persisted,False,{'drops':0})=='FAIL'
    persisted['spot']['rows']=0
    assert report_status(feeds,persisted,True,{'drops':0})=='FAIL'
    persisted['spot']['rows']=20; feeds['depth']['valid_fresh']=False
    assert report_status(feeds,persisted,True,{'drops':0})=='FAIL'
    feeds['depth']['valid_fresh']=True
    assert report_status(feeds,persisted,True,{'drops':None})=='DEGRADED'


@pytest.mark.parametrize('failed',[False,True])
def test_fifo_flush_acknowledges_persistence_or_failure(tmp_path,failed):
    from tests.unified_golden_test import contracts, AT
    ns=contracts(); queue=Queue(); barrier=FlushBarrier(); errors=[]
    ns.update(FlushBarrier=FlushBarrier,Empty=Empty,logger=logging.getLogger('test'),
        STATE_LOCK=threading.Lock(),STATE={'depth_rows':0},MARKET_STATE={'NIFTY':{'depth_rows':0}},
        market_data_dir=lambda *a:tmp_path,should_force_flush=lambda:False,
        send_throttled_error=lambda *a:errors.append(a))
    definitions({'_multi_market_writer'},ns)
    if failed: ns['write_rows_to_chunk']=Mock(side_effect=IOError('disk full'))
    queue.put([dict(received_at=AT,market='NIFTY',price=100)])
    queue.put(barrier); queue.put(None)
    thread=threading.Thread(target=ns['_multi_market_writer'],args=(queue,'depth','depth','depth_rows','depth_writer'))
    thread.start(); thread.join(5)
    assert not thread.is_alive() and barrier.done.is_set()
    assert barrier.ok is not failed
    assert ns['STATE']['depth_rows']==(0 if failed else 1)
    if failed: assert ns['write_rows_to_chunk'].call_count==1  # no ambiguous partial retry


def test_deploy_notification_requires_verified_outcome_and_deduplicates(tmp_path,monkeypatch):
    from tools.ops import unified_deploy_remote as remote
    state={}; path=tmp_path/'state.json'; runner=Mock(return_value=SimpleNamespace(returncode=0))
    monkeypatch.setattr(remote.subprocess,'run',runner)
    monkeypatch.setattr(remote,'service_states',lambda:{'collector':'active'})
    request=dict(attempt_id='a'*32,revision='b'*40,outcome='DEPLOYED_LIVE_VERIFIED')
    settings={'collector_env':'/protected/mock'}; template={'collector_venv':'/mock'}
    remote.notify_deployment_outcome(request,settings,template,state,path)
    assert 'UNCONFIRMED' in runner.call_args.kwargs['input']
    remote.notify_deployment_outcome(request,settings,template,state,path)
    assert runner.call_count==1
    state.update(last_result='DEPLOYED_LIVE_VERIFIED',deployment={'revision':'b'*40})
    request['attempt_id']='c'*32
    remote.notify_deployment_outcome(request,settings,template,state,path)
    assert runner.call_args.kwargs['input'].startswith('DEPLOYMENT DEPLOYED_LIVE_VERIFIED')


@pytest.mark.parametrize('failure',[False,True])
def test_local_deploy_outcome_only_after_completion(monkeypatch,failure):
    from tools.ops import unified_deploy as local
    calls=[]
    def deployment(argv,attempt):
        attempt.update(config={},revision='b'*40)
        calls.append('verification')
        if failure: raise ValueError('verification failed')
        attempt['result']={'state':'DEPLOYED_AWAITING_LIVE_VALIDATION'}
    def notify(*a,**kw):
        assert calls==['verification']; calls.append(kw['outcome']); return {'notification':'SENT'}
    monkeypatch.setattr(local,'_main',deployment); monkeypatch.setattr(local,'remote',notify)
    if failure:
        with pytest.raises(ValueError): local.main([])
    else: local.main([])
    assert calls[-1]==('FAILED' if failure else 'DEPLOYED_AWAITING_LIVE_VALIDATION')


@pytest.mark.parametrize('special',[False,True])
def test_scheduler_auth_target_is_0850_or_special_session_offset(tmp_path,special):
    calendar=tmp_path/'calendar.json'
    calendar.write_text(json.dumps(dict(years=[2026],holidays={},special_sessions={
        '2026-11-08':dict(open='18:00',close='19:00')})))
    current=[at('2026-11-08',17,34) if special else at(hour=8,minute=49)]
    stop=SimpleNamespace(is_set=lambda:False,wait=lambda seconds:current.__setitem__(0,current[0]+timedelta(seconds=seconds)))
    ns=dict(now_ist=lambda:current[0],session_for=session_for,NSE_HOLIDAY_FILE=calendar,
            OPERATIONS=None,STOP_EVENT=stop)
    definitions({'wait_until_next_daily_auth'},ns)
    assert ns['wait_until_next_daily_auth']()
    assert current[0].strftime('%H:%M')==('17:35' if special else '08:50')
    assert ns['MARKET_CLOSE'].strftime('%H:%M')==('19:00' if special else '15:40')


@pytest.mark.parametrize('validation', [True, False, 'unavailable', 'retry'])
def test_auth_report_requires_real_profile_validation(tmp_path,validation):
    sent=[]; ops=Operations(tmp_path/'ops.json',lambda text:sent.append(text) or True)
    validator=Mock(return_value=(validation,{}))
    if validation=='unavailable': validator.side_effect=RuntimeError('profile unavailable')
    if validation=='retry': validator.side_effect=[RuntimeError('temporary outage'),(True,{})]
    ns=dict(now_ist=lambda:at(hour=8,minute=50),trading_day_status=lambda:(True,'Trading'),
        TOKEN_LOCK=threading.RLock(),DHAN_ACCESS_TOKEN=None,TOKEN_GENERATION=0,TOKEN_EXPIRY=None,
        AUTHENTICATED_SESSION_DATE=None,AUTH_RETRY_ATTEMPTS=2 if validation=='retry' else 1,
        AUTH_RETRY_DELAY_SECONDS=0,OPERATIONS=ops,time=time,
        _wait_for_totp_window=lambda:None,generate_access_token=lambda:('synthetic','today'),
        validate_access_token=validator,reset_session_state=lambda d:None,
        logger=logging.getLogger('test'),send_telegram=lambda m, **kw:None)
    definitions({'authenticate_for_trading_day'},ns)
    if validation is True or validation=='retry':
        assert ns['authenticate_for_trading_day']()
        assert len(sent)==1 and 'SUCCESS' in sent[0] and 'synthetic' not in sent[0]
        assert ns['authenticate_for_trading_day']() is False
    else:
        with pytest.raises(RuntimeError): ns['authenticate_for_trading_day']()
        assert not sent and ns['AUTHENTICATED_SESSION_DATE'] is None


def test_regular_session_reports_opening_then_eod_only_after_flush(tmp_path):
    calendar=tmp_path/'calendar.json'; calendar.write_text('{}')
    current=[at(hour=9,minute=15)]; calls=[]
    active=threading.Event()
    def wait(seconds):
        current[0]=at(hour=9,minute=20) if current[0].hour==9 and current[0].minute==15 else at(hour=15,minute=40)
    ns=dict(now_ist=lambda:current[0],session_for=session_for,NSE_HOLIDAY_FILE=calendar,
        wait_for_authenticated_session=lambda:True,_wait_for_session_start=lambda:True,
        reset_session_state=lambda day:None,ensure_access_token_valid=lambda why:True,
        SESSION_ACTIVE=active,OPERATIONS=None,STOP_EVENT=SimpleNamespace(is_set=lambda:False,wait=wait),
        STATE_LOCK=threading.Lock(),STATE={'last_health_report_date':None},MARKET_CLOSE=at(hour=15,minute=40).time(),
        timedelta=timedelta,logger=logging.getLogger('test'),send_telegram=lambda message, **kw:None,
        start_session_feed_threads=lambda:calls.append('start'),stop_session_feeds=lambda:(calls.append('stop'),active.clear()),
        send_health_report=lambda:calls.append('opening'),session_feed_metrics=lambda now:({},None,None),
        flush_session_writers=lambda:calls.append('flush') or True,
        operational_report=lambda kind,**kwargs:calls.append(kind))
    definitions({'run_one_trading_session'},ns)
    ns['run_one_trading_session']()
    assert calls==['start','opening','stop','flush','eod']


def test_connected_socket_without_valid_data_is_not_recovery():
    from websockets.protocol import State
    ns=dict(STATE_LOCK=threading.Lock(),FEED_OBJECTS_LOCK=threading.Lock(),
        MARKET_STATE={'NIFTY':dict(depth_integrity_status='NOT_CHECKED')},
        FEED_OBJECTS={k:SimpleNamespace(ws=SimpleNamespace(state=State.OPEN)) for k in ('depth_nifty','combined_market')},
        calculate_age=lambda now,ts:None,STALE_AFTER_SECONDS=30,OPTION_STALE_AFTER_SECONDS=90)
    definitions({'session_feed_metrics'},ns)
    feeds,_,connections=ns['session_feed_metrics'](at())
    assert all(connections.values()) and not any(v['valid_fresh'] for v in feeds.values())


def test_opening_sample_can_be_negative_when_feed_advances_after_caller_clock():
    """Same-host clock ordering suffices; do not relax the negative-age gate."""
    from websockets.protocol import State
    current=at()
    snapshot=dict(last_depth=current+timedelta(microseconds=224087),
        last_spot=current+timedelta(microseconds=2282),last_futures=current,
        last_options=current,depth_integrity_status='HEALTHY',depth_integrity_checked_at=current)
    ns=dict(STATE_LOCK=threading.Lock(),FEED_OBJECTS_LOCK=threading.Lock(),
        MARKET_STATE={'NIFTY':snapshot},to_ist=lambda value:value,
        FEED_OBJECTS={k:SimpleNamespace(ws=SimpleNamespace(state=State.OPEN)) for k in ('depth_nifty','combined_market')},
        STALE_AFTER_SECONDS=30,OPTION_STALE_AFTER_SECONDS=90)
    definitions({'calculate_age','session_feed_metrics'},ns)
    feeds,_,_=ns['session_feed_metrics'](current)
    assert feeds['depth']['age_seconds']==pytest.approx(-.224087)
    assert feeds['spot']['age_seconds']==pytest.approx(-.002282)
    assert not feeds['depth']['valid_fresh'] and not feeds['spot']['valid_fresh']
    persisted={k:dict(rows=1,unreadable=0,temporary=0) for k in feeds}
    assert report_status(feeds,persisted,True,dict(publisher_drops=0,subscriber_drops=0))=='FAIL'
    # Advancing only the caller's sample illustrates the ordering artifact;
    # it does not change timestamps or the actual implementation's semantics.
    later,_,_=ns['session_feed_metrics'](current+timedelta(seconds=1))
    assert all(v['valid_fresh'] for v in later.values())


def test_eod_readable_primary_counts_with_unknown_publisher_and_subscriber_loss_is_degraded(tmp_path):
    ops=Operations(tmp_path/'ops.json',Mock(return_value=True));calendar=tmp_path/'calendar.json'
    calendar.write_text('{}')
    feeds={k:dict(valid_fresh=True,age_seconds=0,progress=1) for k in ('depth','futures','spot','options')}
    counts={'depth':31457200,'futures':27194,'spot':226536,'options':1}
    ns=dict(OPERATIONS=ops,STATE_LOCK=threading.Lock(),RECEIVED_ROWS={},now_ist=at,
        session_for=session_for,NSE_HOLIDAY_FILE=calendar,
        session_feed_metrics=lambda current:(feeds,dict(depth_integrity_status='HEALTHY'),{}),
        parquet_evidence=lambda *a:{k:dict(files=1,rows=v,unreadable=0,temporary=0) for k,v in counts.items()},
        MARKET_DIRS={'NIFTY':{k:tmp_path/k for k in feeds}},
        IPC_PUBLISHER=SimpleNamespace(health=lambda:dict(subscriber_drops=17,subscriber_drops_terminal=17)),
        WRITER_ERRORS={},EQUITY_WRITER=SimpleNamespace(errors=0,drops=0),report_status=report_status,time=time,json=json)
    definitions({'operational_report','checkpoint_received'},ns)
    ns['operational_report']('eod',feeds=feeds,flush_ok=dict.fromkeys(feeds,True))
    payload=json.loads(ops.sender.call_args.args[0].split(' ',1)[1])
    assert payload['outcome']=='DEGRADED' and payload['writer_errors']=={}
    assert payload['drops']['publisher_drops']=='UNAVAILABLE'
    assert payload['drops']['subscriber_drops']==17
    assert {k:v['rows'] for k,v in payload['persisted'].items()}==counts
    assert 'crash tail UNAVAILABLE' in payload['collection_totals']


def test_concurrent_report_attempts_are_serialized(tmp_path):
    sender=Mock(return_value=True)
    ops=Operations(tmp_path/'ops.json',sender)
    threads=[threading.Thread(target=ops.once,args=('day','opening','OPENING')) for _ in range(12)]
    for thread in threads: thread.start()
    for thread in threads: thread.join(5)
    assert sender.call_count==1
    assert Operations(tmp_path/'ops.json',sender).day('day')['reports']['opening']=='SENT'


def test_report_retains_received_checkpoints_and_marks_missing_ipc_unavailable(tmp_path):
    ops=Operations(tmp_path/'ops.json',Mock(return_value=True))
    calendar=tmp_path/'calendar.json'; calendar.write_text('{}')
    feeds={k:dict(valid_fresh=True,progress=1,age_seconds=0) for k in ('depth','futures','spot','options')}
    ns=dict(OPERATIONS=ops,STATE_LOCK=threading.Lock(),RECEIVED_ROWS={'depth':123},
        now_ist=at,session_for=session_for,NSE_HOLIDAY_FILE=calendar,
        session_feed_metrics=lambda current:(feeds,{'depth_integrity_status':'HEALTHY'},{}),
        parquet_evidence=lambda *a:{k:dict(files=1,rows=20,unreadable=0,temporary=0) for k in feeds},
        MARKET_DIRS={'NIFTY':{k:tmp_path/k for k in feeds}},IPC_PUBLISHER=None,WRITER_ERRORS={},
        EQUITY_WRITER=SimpleNamespace(errors=0,drops=0),report_status=report_status,time=time,json=json)
    definitions({'operational_report','checkpoint_received'},ns)
    ns['operational_report']('opening')
    text=ops.sender.call_args.args[0]
    assert 'UNAVAILABLE' in text and 'DEGRADED' in text
    assert json.loads(text.split(' ',1)[1])['collected_rows_checkpoint_lower_bound']=={'depth':123}
    assert Operations(tmp_path/'ops.json',lambda text:True).day('2026-10-21')['received']=={'depth':123}
    ns['operational_report']('opening')
    assert ops.sender.call_count==1


def test_auth_failure_is_one_scheduled_result_not_two_alerts(tmp_path):
    sender=Mock(return_value=True); path=tmp_path/'ops.json'
    ns=dict(OPERATIONS=Operations(path,sender),now_ist=at,time=time,WRITER_ERRORS={},
            logger=logging.getLogger('test'),safe_error=str)
    definitions({'send_throttled_error'},ns)
    ns['send_throttled_error']('dhan_daily_auth','Profile failed')
    ns['OPERATIONS']=Operations(path,sender)
    ns['send_throttled_error']('dhan_daily_auth','Profile failed')
    assert sender.call_count==1
    assert ns['OPERATIONS'].day('2026-10-21')['reports']['auth-result']=='SENT'


@pytest.mark.parametrize('producer_alive',[False,True])
def test_session_flush_cannot_claim_completion_while_producer_lives(producer_alive):
    def complete(barrier,timeout):
        barrier.ok=True; barrier.done.set()
    queue=SimpleNamespace(put=complete)
    ns=dict(SESSION_FEED_THREADS_LOCK=threading.Lock(),
        SESSION_FEED_THREADS=[SimpleNamespace(is_alive=lambda:producer_alive)],
        time=time,FlushBarrier=FlushBarrier,Full=__import__('queue').Full,
        depth_queue=queue,futures_queue=queue,spot_queue=queue,options_queue=queue)
    definitions({'flush_session_writers'},ns)
    assert ns['flush_session_writers']()=={k:not producer_alive for k in ('depth','futures','spot','options')}


def test_calendar_reads_are_bounded_and_configuration_reloads(tmp_path,monkeypatch):
    import collectors.session_operations as operations
    current=[100.0]; monkeypatch.setattr(operations.clock,'monotonic',lambda:current[0])
    calendar=tmp_path/'calendar.json'; calendar.write_text('{}')
    assert session_for(at(),calendar)['status']=='TRADING'
    calendar.write_text('{"2026-10-21":"closure"}')
    for _ in range(100): assert session_for(at(),calendar)['status']=='TRADING'
    current[0]=131
    assert session_for(at(),calendar)['status']=='CLOSED'


def test_critical_notifications_survive_suppression_and_restart(tmp_path):
    sent=[]; path=tmp_path/'ops.json'
    ns=dict(OPERATIONS=Operations(path,lambda m:sent.append(m) or True), now_ist=at,
            logger=logging.getLogger('test'),safe_error=str)
    definitions({'send_telegram'},ns)
    ns['send_telegram']('service online',routine=True)
    for key in ('option-chain-disabled','depth-integrity-failed',None):
        ns['send_telegram']('critical failure',key=key)
        ns['send_telegram']('critical failure',key=key)
    assert len(sent)==3
    ns['OPERATIONS']=Operations(path,lambda m:sent.append(m) or True)
    ns['send_telegram']('critical failure',key='depth-integrity-failed')
    assert len(sent)==3


def test_all_legacy_notification_callers_are_explicitly_classified():
    import ast
    tree=ast.parse(Path('collectors/dhan_depth_collector.py').read_text(encoding='utf-8'))
    calls=[]
    for fn in tree.body:
        if not isinstance(fn,ast.FunctionDef): continue
        for node in ast.walk(fn):
            if isinstance(node,ast.Call) and isinstance(node.func,ast.Name) and node.func.id=='send_telegram':
                calls.append((fn.name,node))
                if fn.name=='send_telegram_error': continue # safe critical default
                assert any(k.arg in ('routine','key') for k in node.keywords),fn.name
                text=ast.get_source_segment(Path('collectors/dhan_depth_collector.py').read_text(encoding='utf-8'),node)
                if 'INTEGRITY FAILED' in text or fn.name=='pause_or_disable_option_chain':
                    assert not any(k.arg=='routine' for k in node.keywords)
    assert len(calls)==9


def test_auth_failure_retries_recovery_and_restart(tmp_path):
    sent=[]; path=tmp_path/'ops.json'; sender=lambda m:sent.append(m) or True
    ops=Operations(path,sender)
    ns=dict(OPERATIONS=ops,now_ist=at,time=time,WRITER_ERRORS={},logger=logging.getLogger('test'),safe_error=str)
    definitions({'send_throttled_error'},ns)
    for _ in range(3): ns['send_throttled_error']('dhan_daily_auth','failed')
    assert len(sent)==1 and 'FAILED auth' in sent[0]
    # A single real Profile validation closes auth immediately, before feeds exist.
    ops.authentication_validated('2026-10-21',time.time())
    assert len(sent)==2 and 'RECOVERED auth' in sent[-1]
    ops=Operations(path,sender); ns['OPERATIONS']=ops
    ops.authentication_validated('2026-10-21',time.time())
    assert len(sent)==2
    for _ in range(3): ns['send_throttled_error']('dhan_daily_auth','failed again')
    assert len(sent)==3
    assert ops.day('2026-10-21')['incidents']['auth']['open']
    ops.authentication_validated('2026-10-21',time.time())
    assert len(sent)==4


@pytest.mark.parametrize('valid',[True,False,'unavailable'])
def test_rotation_never_marks_unvalidated_token_authenticated(tmp_path,valid):
    sent=[]; ops=Operations(tmp_path/'ops.json',lambda m:sent.append(m) or True)
    validator=Mock(return_value=(valid,{}))
    if valid=='unavailable': validator.side_effect=RuntimeError('unavailable')
    active=threading.Event(); active.set()
    ns=dict(OPERATIONS=ops,now_ist=at,time=time,TOKEN_RECOVERY_LOCK=threading.Lock(),
        TOKEN_LOCK=threading.RLock(),LAST_TOKEN_RECOVERY_MONOTONIC=0,TOKEN_RECOVERY_COOLDOWN_SECONDS=0,
        DHAN_ACCESS_TOKEN='old',TOKEN_EXPIRY=None,TOKEN_GENERATION=1,AUTHENTICATED_SESSION_DATE=at().date(),
        SESSION_ACTIVE=active,STOP_EVENT=threading.Event(),publish_local=Mock(),close_active_feeds=Mock(),
        generate_access_token=lambda:('synthetic','today'),validate_access_token=validator,
        logger=logging.getLogger('test'),send_telegram=Mock())
    definitions({'rotate_access_token_for_recovery'},ns)
    if valid is True:
        assert ns['rotate_access_token_for_recovery']('rejected')
        assert ns['AUTHENTICATED_SESSION_DATE']==at().date()
        assert len(sent)==2 and 'RECOVERED auth' in sent[-1]
    else:
        with pytest.raises(RuntimeError): ns['rotate_access_token_for_recovery']('rejected')
        assert ns['AUTHENTICATED_SESSION_DATE'] is None
        assert len(sent)==1 and 'FAILED auth' in sent[0]
