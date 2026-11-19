"""Offline API, IPC and demo workflow. No feed or broker connection."""
import importlib
import sys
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


def test_save_rejects_changed_market_and_retains_no_original(tmp_path, monkeypatch):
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
        market['futures']['price']=24520
        return market
    monkeypatch.setattr(appmod,'synthetic_demo_market',changed_market)
    save=client.post('/api/manual-options/save',json={'preview_token':result['preview_token']})
    assert save.status_code==409 and 'MISSED_ENTRY_REVIEW' in save.text
    assert client.get('/api/manual-options/plans').json()['plans']==[]
