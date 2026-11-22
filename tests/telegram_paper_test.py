"""Synthetic, credential-free paper workflow; no Telegram network or broker API."""
import json
import time
from datetime import datetime
from zoneinfo import ZoneInfo

import pytest

from backend.amt_absorption_strategy import StrategyEngineV1
from backend.telegram_paper import PaperCoordinator, PaperJournal, format_plan, validate_breakout_acceptance
from backend.amt_absorption_strategy import classify_regime
from backend.amt_context_engine import AMTContextEngineV1

IST = ZoneInfo('Asia/Kolkata')
T = int(datetime(2026, 11, 23, 11, 0, tzinfo=IST).timestamp()*1000)
CONTRACT = {'security_id':'61471','exchange_segment':2,'tick':.1,'expiry':'2026-11-23','symbol':'NIFTY-FUT'}


def strategy_plan(direction):
    engine = StrategyEngineV1(research_only=True, research_mode='LIVE_PAPER_RESEARCH')
    amt = dict(session_coverage='PARTIAL',volume_status='UNKNOWN',
               profile_evaluation_mode='LIVE_PAPER_RESEARCH',
               profile_quality='LIVE_PAPER_APPROXIMATE_PARTIAL',price_coverage_ok=True,
               vah=22500,val=22400,vpoc=22450,previous_session_usable=False,
               previous_high=None,previous_low=None,ib_high=22520,ib_low=22380,
               value_migration='NEUTRAL',recent_completed_bars=[
                   dict(high=22465,low=22415,close=22450),
                   dict(high=22460,low=22410,close=22440),
                   dict(high=22462,low=22412,close=22445)])
    sign = 1 if direction == 'LONG' else -1
    level = 22400 if sign == 1 else 22500
    test = level+sign
    def state(ts, price, bar_end, close, low, high, event=None):
        row = dict(timestamp_ms=ts,amt_5m=amt,futures=price,absorption=event or {},
                   execution_1m={'last_completed_bar':dict(end_ts_ms=bar_end,closed=True,
                       close=close,low=low,high=high)})
        if event: row['latest_event']={'event_id':event['event_id'],'event_price':test}
        return row
    engine.on_market_state(state(T, test,T-60_000,22445,22410,22465))
    engine.on_market_state(state(T+1_000,test,T-60_000,22445,22410,22465,
        dict(evidence_status='CANDIDATE',direction='SELL' if sign==1 else 'BUY',
             event_id=f'E-{direction}',available_at_ms=T+1_000)))
    close = level+10*sign
    result = engine.on_market_state(state(T+60_000,close,T+60_000,close,
        level if sign==1 else close-1,close+1 if sign==1 else level))
    plan = result['new_plan']
    plan['futures_identity']={'security_id':'61471','exchange_segment':2}
    plan['futures_source_ref']={'epoch':'test-epoch','sequence':1}
    return plan


def market(plan, *, option=True):
    ts=plan['timestamp_ms']+500
    side='CE' if plan['direction']=='LONG' else 'PE'
    strike=22400 if side=='CE' else 22500
    return dict(futures={'security_id':'61471','price':plan['entry_reference_price'],'ts_ms':ts,
                         'source_generation':1},
                spot={'price':22450,'ts_ms':ts,'source_generation':1,
                      'source_ref':f'IPC:SPOT:{ts}'},
                options=[dict(type=side,underlying='NIFTY',expiry='2026-11-23',
                    security_id='9001' if side=='CE' else '9002',metadata_ref='dated-test',
                    segment=2,symbol=f'NIFTY-23NOV-{strike}-{side}',strike=strike,lot_size=50,
                    tick_size=.05,bid=100,ask=100.5,bid_qty=75,ask_qty=75,
                    iv=18.0,delta=.6,gamma=.001,theta=-.1,vega=.2,
                    quote_ts_ms=ts,chain_ts_ms=ts,quote_source='DHAN_FULL_PACKET_RECEIVE',
                    quote_time_kind='COLLECTOR_PACKET_RECEIVE',source_generation=1,
                    source_ref={'epoch':'test-epoch','sequence':3})] if option else [])


def quote(plan):
    entry=plan['entry_reference_price']
    return dict(ts=plan['timestamp_ms']+500,ltp=entry,
                bid=round(entry-.2,1),ask=round(entry+.2,1),
                security_id='61471',exchange_segment=2,
                source_ref={'epoch':'test-epoch','sequence':2})


@pytest.mark.parametrize('direction,option_type', [('LONG','CE'),('SHORT','PE')])
def test_full_plan_option_outbox_manual_journal_restart(tmp_path,direction,option_type):
    plan=strategy_plan(direction)
    data=market(plan)
    messages=[]
    store=PaperJournal(tmp_path/'paper.sqlite3')
    worker=PaperCoordinator(store,lambda:data,lambda _market,_plan:(CONTRACT,None),
                            sender=messages.append,alerts_enabled=True)
    oid=worker.process_plan(plan)
    assert oid and store.plan(plan['plan_id'])['state']=='PAPER_CANDIDATE'
    worker.process_quote(quote(plan))
    saved=store.plan(plan['plan_id'])
    assert saved['state']=='ENTRY_QUALITY_PASS'
    assert json.loads(saved['gate_json'])['evaluation_mode']=='LIVE_PAPER_RESEARCH'
    option=json.loads(saved['option_json'])
    assert option['status']=='PAPER_PLAN_READY' and option['option_type']==option_type
    assert option['premium_estimate_status']=='OPTION_PLAN_READY_WITH_ESTIMATES'
    assert set(option['premium_scenarios']['primary']['levels'])=={'sl','tp1','tp2'}
    assert option['futures_plan_id']==plan['plan_id']
    assert option['quantity']==50 and option['capital_required']<=10_000
    worker.send_pending()
    assert len(messages)==1 and plan['plan_id'] in messages[0]
    assert 'MODELED OPTION PREMIUMS' in messages[0]
    assert 'PAPER ONLY — NO BROKER ORDER PLACED' in messages[0]
    duplicate={**plan,'plan_id':plan['plan_id']+'-REPEAT','timestamp_ms':plan['timestamp_ms']+750}
    assert worker.process_plan(duplicate)==oid
    worker.send_pending()
    assert len(messages)==1
    at=plan['timestamp_ms']+2_000
    store.manual(plan['plan_id'],'entry',at_ms=at,premium=101.0,quantity=50)
    store.manual(plan['plan_id'],'exit',at_ms=at+60_000,premium=105.0,reason='MANUAL')
    assert store.summary(plan['session_date'])['declared_pnl']==200.0
    assert store.export(plan['session_date'],tmp_path/'journal.csv')==2
    restored=PaperJournal(tmp_path/'paper.sqlite3')
    assert json.loads(restored.plan(plan['plan_id'])['option_json'])==option
    restored.enqueue_summary(plan['session_date'])
    worker.send_pending()
    assert len(messages)==2 and 'Declared gross paper P&L (manual premiums; costs unavailable): 200.0' in messages[1]


def test_missing_quote_and_timeout_are_explicit(tmp_path):
    plan=strategy_plan('LONG')
    data=market(plan,option=False)
    store=PaperJournal(tmp_path/'paper.sqlite3')
    worker=PaperCoordinator(store,lambda:data,lambda _market,_plan:(CONTRACT,None),
                            sender=lambda _body: (_ for _ in ()).throw(TimeoutError()),alerts_enabled=True)
    worker.process_plan(plan)
    worker.process_quote(quote(plan))
    option=json.loads(store.plan(plan['plan_id'])['option_json'])
    assert option['status']=='OPTION_CONVERSION_BLOCKED'
    assert option['reasons']==['OPTION_CHAIN_UNAVAILABLE_AT_SIGNAL_TIME']
    worker.send_pending()
    with store.connect() as db:
        states=[r['state'] for r in db.execute('SELECT * FROM outbox')]
    assert states==['UNCERTAIN']
    assert not worker.send_pending()
    bad={**plan,'plan_id':'HISTORICAL','evaluation_mode':'REPLAY_RESEARCH_ONLY'}
    with pytest.raises(ValueError,match='NOT_CAUSAL'):
        store.add_plan(bad,CONTRACT)


def test_journal_failure_prevents_notification(tmp_path,monkeypatch):
    plan=strategy_plan('LONG')
    store=PaperJournal(tmp_path/'paper.sqlite3')
    worker=PaperCoordinator(store,lambda:market(plan),lambda _market,_plan:(CONTRACT,None),
                            sender=lambda _body:pytest.fail('must not send'),alerts_enabled=True)
    def fail(*_args): raise OSError('disk unavailable')
    monkeypatch.setattr(store,'add_plan',fail)
    with pytest.raises(OSError):worker.process_plan(plan)
    with store.connect() as db:
        assert db.execute('SELECT count(*) FROM outbox').fetchone()[0]==0


def test_option_quote_arrives_after_futures_alert_once(tmp_path):
    plan=strategy_plan('LONG')
    data=market(plan,option=False)
    sent=[]
    store=PaperJournal(tmp_path/'paper.sqlite3')
    worker=PaperCoordinator(store,lambda:data,lambda _m,_p:(CONTRACT,None),
                            sender=sent.append,alerts_enabled=True)
    worker.process_plan(plan)
    worker.process_quote(quote(plan))
    worker.send_pending()
    assert len(sent)==1 and 'OPTION_CONVERSION_BLOCKED' in sent[0]
    later=plan['timestamp_ms']+1_000
    data.update(market(plan))
    data['futures']['ts_ms']=later
    data['spot']['ts_ms']=later
    data['options'][0].update(quote_ts_ms=later,chain_ts_ms=later)
    worker.poll(later)
    with store.connect() as db:
        kinds=[r['kind'] for r in db.execute('SELECT kind FROM outbox ORDER BY rowid')]
        update_body=db.execute("SELECT body FROM outbox WHERE kind='OPTIONS_READY'").fetchone()[0]
    assert kinds.count('FUTURES')==1 and kinds.count('OPTIONS_READY')==1
    assert 'NIFTYFLOW OPTIONS_READY UPDATE' in update_body
    assert 'MODELED OPTION PREMIUMS' in update_body and plan['plan_id'] in update_body
    assert json.loads(store.plan(plan['plan_id'])['option_json'])['status']=='PAPER_PLAN_READY'
    assert 'MODELED OPTION PREMIUMS' in format_plan(plan,
        json.loads(store.plan(plan['plan_id'])['gate_json']),
        json.loads(store.plan(plan['plan_id'])['option_json']),
        store.plan(plan['plan_id'])['opportunity_id'], CONTRACT)
    worker.poll(later+100)
    with store.connect() as db:
        assert db.execute("SELECT count(*) FROM outbox WHERE kind='OPTIONS_READY'").fetchone()[0]==1


def test_missing_iv_can_be_completed_later_without_overwriting_first_quote(tmp_path):
    plan=strategy_plan('LONG')
    data=market(plan)
    data['options'][0]['iv']=None
    store=PaperJournal(tmp_path/'paper.sqlite3')
    worker=PaperCoordinator(store,lambda:data,lambda _m,_p:(CONTRACT,None))
    worker.process_plan(plan)
    worker.process_quote(quote(plan))
    original=json.loads(store.plan(plan['plan_id'])['option_json'])
    assert original['premium_estimate_status']=='OPTION_PLAN_READY_ESTIMATES_UNAVAILABLE'
    later=plan['timestamp_ms']+1_000
    data['futures']['ts_ms']=data['spot']['ts_ms']=later
    data['options'][0].update(iv=18.0,quote_ts_ms=later,chain_ts_ms=later)
    worker.poll(later)
    updated=json.loads(store.plan(plan['plan_id'])['option_json'])
    assert updated['premium_estimate_status']=='OPTION_PLAN_READY_WITH_ESTIMATES'
    assert updated['initial_option_plan']==original
    assert updated['pricing_calculated_at_ms']==later
    with store.connect() as db:
        assert db.execute("SELECT count(*) FROM outbox WHERE kind='OPTIONS_READY'").fetchone()[0]==1
    worker.poll(later+100)
    with store.connect() as db:
        assert db.execute("SELECT count(*) FROM outbox WHERE kind='OPTIONS_READY'").fetchone()[0]==1


def test_no_late_estimate_after_structural_invalidation(tmp_path):
    plan=strategy_plan('LONG')
    data=market(plan)
    data['options'][0]['iv']=None
    store=PaperJournal(tmp_path/'paper.sqlite3')
    worker=PaperCoordinator(store,lambda:data,lambda _m,_p:(CONTRACT,None))
    worker.process_plan(plan)
    worker.process_quote(quote(plan))
    original=json.loads(store.plan(plan['plan_id'])['option_json'])
    adverse=quote(plan)
    adverse.update(ts=adverse['ts']+200,ltp=plan['stop_loss'])
    worker.process_quote(adverse)
    data['options'][0]['iv']=18.0
    worker.poll(adverse['ts']+100)
    assert json.loads(store.plan(plan['plan_id'])['option_json'])==original
    with store.connect() as db:
        assert db.execute("SELECT count(*) FROM outbox WHERE kind='OPTIONS_READY'").fetchone()[0]==0


@pytest.mark.parametrize('change,reason', [
    (lambda m:m['options'][0].update(expiry='2026-11-24'),'OPTION_EXPIRY_AFTER_FUTURES_EXPIRY'),
    (lambda m:m['options'][0].update(source_ref={'epoch':'other','sequence':3}),'OPTION_FUTURES_GENERATION_MISMATCH'),
    (lambda m:m['options'][0].update(bid=100.03),'OPTION_QUOTE_OFF_DATED_TICK'),
    (lambda m:m['options'][0].update(quote_ts_ms=T),'QUOTE_STALE_OR_UNTIMED'),
    (lambda m:m['options'][0].update(ask=150.0),'SPREAD_TOO_WIDE'),
    (lambda m:m['options'][0].update(bid=249.5,ask=250.0),'FULL_PREMIUM_RISK_EXCEEDS_BUDGET'),
])
def test_option_conversion_rejection_reasons(tmp_path,change,reason):
    plan=strategy_plan('LONG')
    data=market(plan)
    change(data)
    store=PaperJournal(tmp_path/'paper.sqlite3')
    worker=PaperCoordinator(store,lambda:data,lambda _m,_p:(CONTRACT,None))
    worker.process_plan(plan)
    worker.process_quote(quote(plan))
    result=json.loads(store.plan(plan['plan_id'])['option_json'])
    assert result['status']=='OPTION_CONVERSION_BLOCKED'
    assert reason in result['reasons']


def test_option_metadata_and_generation_are_current(tmp_path):
    plan=strategy_plan('LONG')
    data=market(plan)
    data['provenance']={'metadata_path':'new-dated-master'}
    data['futures']['source_generation']=2
    store=PaperJournal(tmp_path/'paper.sqlite3')
    worker=PaperCoordinator(store,lambda:data,lambda _m,_p:(CONTRACT,None))
    worker.process_plan(plan)
    worker.process_quote(quote(plan))
    assert 'SPOT_FUTURES_LINEAGE_MISMATCH' in json.loads(store.plan(plan['plan_id'])['option_json'])['reasons']

    other={**plan,'plan_id':plan['plan_id']+'-metadata',
           'auction_references':{**plan['auction_references'],'defended':{'val':22410}}}
    data['futures']['source_generation']=1
    worker.process_plan(other)
    worker.process_quote(quote(other))
    assert 'OPTION_METADATA_PROVENANCE_MISMATCH' in json.loads(store.plan(other['plan_id'])['option_json'])['reasons']


def test_option_full_subscription_generation_is_distinct_from_terminal_generation(tmp_path):
    plan=strategy_plan('LONG')
    data=market(plan)
    data['options'][0]['source_generation']=7  # Collector's optional Full cycle, not terminal reset count.
    data['futures']['ipc_epoch']=data['spot']['ipc_epoch']='test-epoch'
    store=PaperJournal(tmp_path/'paper.sqlite3')
    worker=PaperCoordinator(store,lambda:data,lambda _m,_p:(CONTRACT,None))
    worker.process_plan(plan)
    worker.process_quote(quote(plan))
    option=json.loads(store.plan(plan['plan_id'])['option_json'])
    assert option['status']=='PAPER_PLAN_READY'
    assert option['premium_estimate_status']=='OPTION_PLAN_READY_WITH_ESTIMATES'
    assert option['option_source_generation']==7


def test_spot_futures_ipc_epoch_must_match_for_scenario(tmp_path):
    plan=strategy_plan('LONG')
    data=market(plan)
    data['futures']['ipc_epoch']='test-epoch'
    data['spot']['ipc_epoch']='other-epoch'
    store=PaperJournal(tmp_path/'paper.sqlite3')
    worker=PaperCoordinator(store,lambda:data,lambda _m,_p:(CONTRACT,None))
    worker.process_plan(plan)
    worker.process_quote(quote(plan))
    assert 'SPOT_FUTURES_LINEAGE_MISMATCH' in json.loads(store.plan(plan['plan_id'])['option_json'])['reasons']


def test_reset_and_missing_source_fail_closed(tmp_path):
    plan=strategy_plan('LONG')
    data=market(plan)
    store=PaperJournal(tmp_path/'paper.sqlite3')
    worker=PaperCoordinator(store,lambda:data,lambda _m,_p:(CONTRACT,None))
    worker.process_plan(plan)
    worker.reset('reconnect')
    assert store.plan(plan['plan_id'])['state']=='BLOCKED_DATA'
    assert store.opportunity(store.plan(plan['plan_id'])['opportunity_id'])['path_uncertain']
    other={**plan,'plan_id':'NEXT','timestamp_ms':plan['timestamp_ms']+1_000,
           'auction_references':{**plan['auction_references'],'defended':{'val':22410}}}
    worker.process_plan(other)
    invalid=quote(other);invalid['source_ref']=None
    worker.process_quote(invalid)
    assert 'FUTURES_SOURCE_LINEAGE_UNAVAILABLE' in json.loads(store.plan(other['plan_id'])['gate_json'])['reasons']


def test_reconnect_epoch_cannot_supply_later_entry_quote(tmp_path):
    plan=strategy_plan('LONG')
    store=PaperJournal(tmp_path/'paper.sqlite3')
    worker=PaperCoordinator(store,lambda:market(plan),lambda _m,_p:(CONTRACT,None))
    worker.process_plan(plan)
    changed=quote(plan)
    changed['source_ref']={'epoch':'different-reconnect','sequence':3}
    worker.process_quote(changed)
    row=store.plan(plan['plan_id'])
    assert row['state']=='BLOCKED_DATA'
    assert 'FUTURES_SOURCE_LINEAGE_MISMATCH' in json.loads(row['gate_json'])['reasons']


def test_live_guard_does_not_send_old_or_future_alerts(tmp_path,monkeypatch):
    from backend import telegram_paper
    plan=strategy_plan('LONG')
    store=PaperJournal(tmp_path/'paper.sqlite3')
    messages=[]
    worker=PaperCoordinator(store,lambda:market(plan),lambda _m,_p:(CONTRACT,None),
                            sender=messages.append,alerts_enabled=True,live_clock_guard=True)
    monkeypatch.setattr(telegram_paper,'_now',lambda:T-60_000)
    with pytest.raises(ValueError,match='NOT_CURRENT_LIVE_OBSERVATION'):
        worker.process_plan(plan)
    assert store.plan(plan['plan_id']) is None
    monkeypatch.setattr(telegram_paper,'_now',lambda:T+61_000)
    worker.process_plan(plan)
    worker.process_quote(quote(plan))
    monkeypatch.setattr(telegram_paper,'_now',lambda:T+86_400_000)
    worker.send_pending()
    assert not messages
    with store.connect() as db:
        assert db.execute('SELECT state FROM outbox').fetchone()[0]=='EXPIRED'


def test_entry_quote_at_option_deadline_expires_plan(tmp_path):
    from backend.telegram_paper import _deadline
    plan=strategy_plan('LONG')
    plan['timestamp_ms']=_deadline(plan['session_date'])-500
    data=market(plan)
    store=PaperJournal(tmp_path/'paper.sqlite3')
    worker=PaperCoordinator(store,lambda:data,lambda _m,_p:(CONTRACT,None))
    worker.process_plan(plan)
    worker.process_quote(quote(plan))
    row=store.plan(plan['plan_id'])
    assert row['state']=='EXPIRED'
    assert 'ENTRY_AFTER_SESSION_DEADLINE' in json.loads(row['gate_json'])['reasons']


def test_configured_notification_types_are_durable_and_suppressed(tmp_path):
    plan=strategy_plan('LONG')
    data=market(plan)
    messages=[]
    store=PaperJournal(tmp_path/'paper.sqlite3')
    worker=PaperCoordinator(store,lambda:data,lambda _m,_p:(CONTRACT,None),
                            sender=messages.append,alerts_enabled=True,allowed_types=('EOD',))
    worker.process_plan(plan)
    worker.process_quote(quote(plan))
    worker.send_pending()
    assert messages==[]
    with store.connect() as db:
        assert db.execute("SELECT state FROM outbox WHERE kind='FUTURES'").fetchone()[0]=='SUPPRESSED'


def test_manual_cancel_and_unknown_outcome_preserve_unverified_status(tmp_path):
    plan=strategy_plan('LONG')
    data=market(plan)
    store=PaperJournal(tmp_path/'paper.sqlite3')
    worker=PaperCoordinator(store,lambda:data,lambda _m,_p:(CONTRACT,None))
    worker.process_plan(plan)
    worker.process_quote(quote(plan))
    store.manual(plan['plan_id'],'entry',at_ms=plan['timestamp_ms']+2_000,premium=101,quantity=50)
    summary=store.manual(plan['plan_id'],'unknown',notes='Quote evidence lost')
    assert summary['open_unknown']==1 and summary['declared_pnl'] is None
    other={**plan,'plan_id':plan['plan_id']+'-cancel',
           'auction_references':{**plan['auction_references'],'defended':{'val':22410}}}
    worker.process_plan(other)
    summary=store.manual(other['plan_id'],'cancel',notes='Owner chose not to act')
    assert summary['cancelled']==1


def test_feed_outage_and_recovery_notices_are_deduplicated(tmp_path,monkeypatch):
    from backend import telegram_paper
    plan=strategy_plan('LONG')
    store=PaperJournal(tmp_path/'paper.sqlite3')
    worker=PaperCoordinator(store,lambda:{},lambda _m,_p:(None,'NO'))
    monkeypatch.setattr(telegram_paper,'_now',lambda:T+60_000)
    worker.reset('reconnect')
    worker.reset('reconnect')
    worker.process_quote(quote(plan))
    worker.process_quote(quote(plan))
    with store.connect() as db:
        kinds=[r['kind'] for r in db.execute('SELECT kind FROM outbox')]
    assert kinds.count('FEED_OUTAGE')==1 and kinds.count('FEED_RECOVERY')==1


def test_restart_send_uncertainty_and_nonblocking_admission(tmp_path,monkeypatch):
    plan=strategy_plan('LONG')
    store=PaperJournal(tmp_path/'paper.sqlite3')
    worker=PaperCoordinator(store,lambda:market(plan),lambda _m,_p:(CONTRACT,None))
    worker.process_plan(plan)
    worker.process_quote(quote(plan))
    with store.connect() as db:
        db.execute("UPDATE outbox SET state='SENDING'")
    restored=PaperJournal(tmp_path/'paper.sqlite3')
    restored.recover_runtime()
    with restored.connect() as db:
        assert db.execute('SELECT state FROM outbox').fetchone()[0]=='UNCERTAIN'
    monkeypatch.setattr(restored,'add_plan',lambda *_:pytest.fail('callback must not write'))
    admitted=PaperCoordinator(restored,lambda:{},lambda _m,_p:(None,'NONE'))
    assert admitted.submit('plan',plan)
    assert admitted.queue.qsize()==1


def test_worker_start_stop_and_market_callback_admission(tmp_path,monkeypatch):
    plan=strategy_plan('LONG')
    data=market(plan)
    store=PaperJournal(tmp_path/'paper.sqlite3')
    worker=PaperCoordinator(store,lambda:data,lambda _m,_p:(CONTRACT,None))
    original=store.add_plan
    def slow_journal(*args):
        time.sleep(.15)
        return original(*args)
    monkeypatch.setattr(store,'add_plan',slow_journal)
    worker.start()
    start=time.perf_counter()
    assert worker.submit('plan',plan)
    assert worker.submit('quote',quote(plan))
    admission_ms=(time.perf_counter()-start)*1000
    assert admission_ms<50  # no SQLite or network on the callback path
    deadline=time.monotonic()+3
    while time.monotonic()<deadline:
        row=store.plan(plan['plan_id'])
        if row and row['state']=='ENTRY_QUALITY_PASS': break
        time.sleep(.02)
    worker.stop()
    assert row and row['state']=='ENTRY_QUALITY_PASS'
    assert not worker.thread.is_alive()
    assert worker.stats['worker_errors']==0


def test_live_research_mode_is_distinct_and_acceptance_is_causal():
    engine=AMTContextEngineV1(approximate_profile=True,evaluation_mode='LIVE_PAPER_RESEARCH')
    opening=int(datetime(2026,11,23,9,15,tzinfo=IST).timestamp()*1000)
    engine.on_trade(dict(ts=opening,ltp=22400,eligible_volume_delta=0))
    context=engine.on_trade(dict(ts=opening+1_000,ltp=22401,eligible_volume_delta=10,
                                 volume_status='UNKNOWN',volume_reasons=['VOLUME_OBSERVATION_GAP']))
    assert context['profile_evaluation_mode']=='LIVE_PAPER_RESEARCH'
    assert context['profile_quality']=='LIVE_PAPER_APPROXIMATE_PARTIAL'
    assert context['profile_volume']==10
    amt=dict(session_coverage='PARTIAL',volume_status='UNKNOWN',
             profile_evaluation_mode='LIVE_PAPER_RESEARCH',
             profile_quality='LIVE_PAPER_APPROXIMATE_PARTIAL',price_coverage_ok=True,
             vah=22500,val=22400,vpoc=22450,recent_completed_bars=[
                 dict(high=22465,low=22415,close=22450),dict(high=22460,low=22410,close=22440),
                 dict(high=22462,low=22412,close=22445)])
    assert classify_regime(amt)['regime']=='UNKNOWN'
    assert classify_regime(amt,allow_replay_approximate=True)['regime']=='UNKNOWN'
    assert classify_regime(amt,allow_live_paper_research=True)['regime']=='BALANCED'
    plan=strategy_plan('LONG')
    plan.update(setup_type='BREAKOUT_ACCEPTANCE_RETEST')
    plan['auction_references'].update(defended={'ib_high':22520},accepted_at_ms=T-120_000)
    accepted={(1,'ib_high'):{'at':T-120_000,'level':22520}}
    bars=[{'end_ts_ms':T-60_000,'close':22525},
          {'end_ts_ms':T,'close':22526},
          {'end_ts_ms':T+60_000,'close':22527}]
    assert validate_breakout_acceptance(plan,accepted,bars)['status']=='PASS'
    assert validate_breakout_acceptance(plan,{(1,'ib_high'):{'at':T-60_000,'level':22520}},bars)['reason']=='ACCEPTANCE_SNAPSHOT_UNAVAILABLE'
    assert validate_breakout_acceptance(plan,{**accepted,(1,'vah'):{'at':T-30_000,'level':22510}},bars)['reason']=='NEWER_ACCEPTANCE_EPISODE_SUPERSEDES'
    invalid=[bars[0],{'end_ts_ms':T,'close':22500},
             {'end_ts_ms':T+60_000,'close':22499}]
    assert validate_breakout_acceptance(plan,accepted,invalid)['reason']=='ACCEPTANCE_STRUCTURALLY_INVALIDATED'
    assert validate_breakout_acceptance(plan,accepted,bars[1:])['reason']=='ACCEPTANCE_BAR_CONTINUITY_UNAVAILABLE'
    zone={**plan,'auction_references':{**plan['auction_references'],
          'defended':{'LIQUIDITY_ZONE':22550}}}
    assert validate_breakout_acceptance(zone,accepted,bars)['reason']=='DEFENDED_LEVEL_NOT_ACCEPTED_BOUNDARY'
