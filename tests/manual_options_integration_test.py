"""Offline API, IPC and demo workflow. No feed or broker connection."""
import importlib
import sys
from copy import deepcopy
from datetime import datetime, timedelta

from fastapi.testclient import TestClient

from collectors.local_ipc import Subscriber, IST
from backend.local_adapter import LocalAdapter


def test_option_chain_ipc_is_optional_and_does_not_bootstrap_or_reset(tmp_path):
    got=[];resets=[]
    sub=Subscriber(str(tmp_path/'unused.sock'), got.append, resets.append, lambda _:None)
    ts=1795053600000
    base=dict(schema_version=1,epoch='test',event_type='update',session_date=datetime.fromtimestamp(ts/1000,IST).date().isoformat(),source_ts_ms=None,received_ts_ms=ts)
    def event(seq,stream,payload,sid,segment):
        return dict(base,sequence=seq,stream=stream,payload=payload,security_id=sid,exchange_segment=segment)
    sub.consume(dict(schema_version=1,event_type='hello',epoch='test',sequence=-1))
    sub.consume(event(0,'control',{'state':'RECEIVING'},None,None),ts)
    resets.clear()
    sub.consume(event(1,'option_chain',{'market':'NIFTY','rows':[]},'13',0),ts)
    assert not sub.ready and not got
    book=lambda p:[{'price':p,'quantity':1,'orders':1}]
    for frame in (event(2,'depth',{'side':'bid','rows':book(100)},'99',2),
                  event(3,'depth',{'side':'ask','rows':book(101)},'99',2),
                  event(4,'futures',{'LTP':100.5},'99',2),
                  event(5,'spot',{'LTP':100.5},'13',0)):
        sub.consume(frame,ts)
    assert sub.ready and not resets
    sub.consume(event(6,'option_chain',{'market':'NIFTY','rows':[]},'13',0),ts)
    assert got[-1]['stream']=='option_chain'
    adapter=LocalAdapter(lambda *a:None,lambda *a:None,lambda *a:None,lambda *a:None,lambda *a:None,got.append)
    adapter.on_event(got[-1])
    assert got[-1]['__local_received_ts_ms']==ts


def test_option_full_ipc_validation_and_no_cross_generation_reuse(tmp_path):
    got=[]
    sub=Subscriber(str(tmp_path/'unused.sock'), got.append, lambda _:None, lambda _:None)
    ts=1795053600000
    base=dict(schema_version=1,epoch='epoch-one',event_type='update',session_date=datetime.fromtimestamp(ts/1000,IST).date().isoformat(),
              source_ts_ms=None,received_ts_ms=ts)
    def event(seq,stream,payload,sid,segment):
        return dict(base,sequence=seq,stream=stream,payload=payload,security_id=sid,exchange_segment=segment)
    sub.consume(dict(schema_version=1,event_type='hello',epoch='epoch-one',sequence=-1))
    sub.consume(event(0,'control',{'state':'RECEIVING'},None,None),ts)
    book=lambda p:[{'price':p,'quantity':1,'orders':1}]
    for frame in (event(1,'depth',{'side':'bid','rows':book(100)},'99',2),
                  event(2,'depth',{'side':'ask','rows':book(101)},'99',2),
                  event(3,'futures',{'LTP':100.5},'99',2),
                  event(4,'spot',{'LTP':100.5},'13',0)):
        sub.consume(frame,ts)
    assert sub.ready
    boundary=dict(market='NIFTY',quality='BOUNDARY',source_generation=1)
    sub.consume(event(5,'option_quote',boundary,'99',2),ts)
    valid=dict(market='NIFTY',quality='VALID',source_generation=1,security_id='900001',
               metadata_ref='master#900001',quote_time_kind='COLLECTOR_PACKET_RECEIVE',
               source_quote_ts_ms=None,quote_receive_ts_ms=ts,bid=148.0,ask=148.5,bid_qty=50,ask_qty=50)
    sub.consume(event(6,'option_quote',valid,'900001',2),ts)
    assert got[-1]['stream']=='option_quote'
    adapter=LocalAdapter(lambda *a:None,lambda *a:None,lambda *a:None,lambda *a:None,lambda *a:None,got.append)
    adapter.on_event(got[-1]); assert got[-1]['__local_ipc_ref']=={'epoch':'epoch-one','sequence':6}
    bad=dict(valid,quote_receive_ts_ms=ts+1)
    try: sub.consume(event(7,'option_quote',bad,'900001',2),ts)
    except ValueError as exc: assert 'top-of-book' in str(exc)
    else: raise AssertionError('Mismatched packet/IPC receive time was accepted')


def test_chain_full_join_blocks_missing_packet_and_reconnect(tmp_path, monkeypatch):
    monkeypatch.setenv('NIFTYFLOW_FEED_SOURCE','local')
    monkeypatch.setenv('NIFTYFLOW_MANUAL_OPTIONS_ROOT',str(tmp_path/'manual'))
    monkeypatch.setenv('NIFTY_DATA_ROOT',str(tmp_path/'nifty'))
    monkeypatch.setenv('PAPER_SIGNAL_JOURNAL_ROOT',str(tmp_path/'paper'))
    sys.modules.pop('backend.app',None)
    appmod=importlib.import_module('backend.app')
    from backend.manual_options_planner import preview, synthetic_demo_market
    now=int(datetime(2026,11,19,10,0,tzinfo=IST).timestamp()*1000)
    synthetic=synthetic_demo_market(now)
    row=deepcopy(synthetic['options'][0]);row['metadata_ref']='master#900001'
    row.update(quote_ts_ms=None,quote_source=None)
    with appmod.manual_market_lock:
        appmod.manual_live_market.clear()
        appmod.manual_live_market.update(futures_contract=synthetic['futures_contract'],
            futures=synthetic['futures'],spot=synthetic['spot'],options=[])
        appmod.manual_option_quotes.clear()
        appmod.manual_option_generation=None
    setup=dict(futures_contract=synthetic['futures_contract'],
        external_contract={'underlying':'NIFTY','instrument':'FUTIDX','symbol':'NIFTY-DEMO-FUT','expiry':synthetic['futures_contract']['expiry']},
        direction='LONG',entry=24520,sl=24480,tp1=24580,
        setup_at=datetime.fromtimestamp(now/1000,IST).isoformat(),
        valid_until=datetime.fromtimestamp((now+45*60000)/1000,IST).isoformat(),
        max_hold_minutes=15,max_rupee_risk=10000,max_premium_allocation=15000,max_lots=1,expiry_policy='NEAREST')
    chain=dict(__local_stream='option_chain',__local_received_ts_ms=now,
               __local_ipc_ref={'epoch':'one','sequence':5},rows=[row],
               futures_contract=synthetic['futures_contract'],provenance={'status':'VERIFIED'})
    appmod.on_options(chain)
    assert preview(setup,dict(appmod.manual_live_market),now)['status']=='BLOCKED_DATA'
    quote=dict(__local_stream='option_quote',__local_received_ts_ms=now,
               __local_ipc_ref={'epoch':'one','sequence':6},market='NIFTY',quality='VALID',
               source_generation=1,security_id='900001',metadata_ref='master#900001',
               bid=148.0,ask=148.5,bid_qty=50,ask_qty=50)
    appmod.on_options(quote)  # First packet starts a generation after IPC bootstrap.
    ready=preview(setup,dict(appmod.manual_live_market),now)
    assert ready['status']=='PREVIEW_READY' and ready['selected']['quote_source']=='DHAN_FULL_PACKET_RECEIVE'
    appmod.on_options(dict(quote,quality='BOUNDARY',source_generation=2))
    assert preview(setup,dict(appmod.manual_live_market),now)['status']=='BLOCKED_DATA'
    appmod.on_options(quote)  # Late old-generation quote cannot restore it.
    assert preview(setup,dict(appmod.manual_live_market),now)['status']=='BLOCKED_DATA'


def test_synthetic_http_preview_save_monitor_reload(tmp_path,monkeypatch):
    monkeypatch.setenv('NIFTYFLOW_FEED_SOURCE','local')
    monkeypatch.setenv('NIFTYFLOW_MANUAL_OPTIONS_DEMO','1')
    monkeypatch.setenv('NIFTYFLOW_MANUAL_OPTIONS_ROOT',str(tmp_path/'manual'))
    monkeypatch.setenv('NIFTY_DATA_ROOT',str(tmp_path/'nifty'))
    monkeypatch.setenv('PAPER_SIGNAL_JOURNAL_ROOT',str(tmp_path/'paper'))
    sys.modules.pop('backend.app',None)
    appmod=importlib.import_module('backend.app')
    client=TestClient(appmod.app)
    context=client.get('/api/manual-options/context').json()
    assert context['demo_available'] and context['live_quote_limitation']
    now=context['demo_now_ms']; day=datetime.fromtimestamp(now/1000,appmod.IST)
    setup=dict(futures_contract=context['demo_contract'],
        external_contract={'underlying':'NIFTY','instrument':'FUTIDX','symbol':'NIFTY-DEMO-FUT','expiry':context['demo_contract']['expiry']},
        direction='LONG',entry=24520,sl=24480,tp1=24580,
        setup_at=day.isoformat(),valid_until=(day+timedelta(minutes=45)).isoformat(),max_hold_minutes=15,
        max_rupee_risk=10000,max_premium_allocation=15000,max_lots=1,expiry_policy='NEAREST')
    preview=client.post('/api/manual-options/preview',json={'demo':True,'setup':setup})
    assert preview.status_code==200,preview.text
    row=preview.json(); assert row['status']=='PREVIEW_READY' and row['selected']['type']=='CE'
    saved=client.post('/api/manual-options/save',json={'preview_token':row['preview_token']})
    assert saved.status_code==200,saved.text
    sid=saved.json()['plan_id']
    assert client.post('/api/manual-options/save',json={'preview_token':row['preview_token']}).status_code==409
    observation=client.post('/api/manual-options/demo/observe',json={'ts_ms':now+1000,'futures_price':24520})
    assert observation.status_code==200
    assert client.get('/api/manual-options/plans').json()['plans'][0]['state']=='ENTRY_TRIGGER_OBSERVED'
    assert appmod.ManualPlanner(tmp_path/'manual').store.get(sid)['original']['selected']==row['selected']
    assert client.get('/manual-options.js').status_code==200


def test_save_returns_refreshed_preview_and_requires_second_click(tmp_path, monkeypatch):
    monkeypatch.setenv('NIFTYFLOW_FEED_SOURCE','local')
    monkeypatch.setenv('NIFTYFLOW_MANUAL_OPTIONS_DEMO','1')
    monkeypatch.setenv('NIFTYFLOW_MANUAL_OPTIONS_ROOT',str(tmp_path/'manual'))
    monkeypatch.setenv('NIFTY_DATA_ROOT',str(tmp_path/'nifty'))
    monkeypatch.setenv('PAPER_SIGNAL_JOURNAL_ROOT',str(tmp_path/'paper'))
    sys.modules.pop('backend.app',None)
    appmod=importlib.import_module('backend.app')
    client=TestClient(appmod.app)
    context=client.get('/api/manual-options/context').json()
    now=context['demo_now_ms']; day=datetime.fromtimestamp(now/1000,appmod.IST)
    setup=dict(futures_contract=context['demo_contract'],
        external_contract={'underlying':'NIFTY','instrument':'FUTIDX','symbol':'NIFTY-DEMO-FUT','expiry':context['demo_contract']['expiry']},
        direction='LONG',entry=24520,sl=24480,tp1=24580,
        setup_at=day.isoformat(),valid_until=(day+timedelta(minutes=45)).isoformat(),max_hold_minutes=15,
        max_rupee_risk=10000,max_premium_allocation=15000,max_lots=1,expiry_policy='NEAREST')
    result=client.post('/api/manual-options/preview',json={'demo':True,'setup':setup}).json()
    original_market=appmod.synthetic_demo_market
    def changed_market(ts):
        market=original_market(ts)
        market['futures']['price']=24511
        return market
    monkeypatch.setattr(appmod,'synthetic_demo_market',changed_market)
    save=client.post('/api/manual-options/save',json={'preview_token':result['preview_token']})
    assert save.status_code==409 and save.json()['detail']['refreshed_preview']['status']=='PREVIEW_READY'
    assert client.get('/api/manual-options/plans').json()['plans']==[]
    refreshed=save.json()['detail']['refreshed_preview']
    accepted=client.post('/api/manual-options/save',json={'preview_token':refreshed['preview_token']})
    assert accepted.status_code==200,accepted.text
    original=accepted.json()
    assert original['market_refs']['futures']['price']==24511
    assert original['save_time_evidence']['market_refs']['futures']['price']==24511
    assert original['selected']==refreshed['selected']
