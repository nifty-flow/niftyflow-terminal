"""Causal research capture uses existing event outputs, never analytical decisions."""
import ast
import asyncio
from copy import deepcopy
import json
from pathlib import Path
from typing import Any

import pytest

from backend.event_research import EventResearchCapture, SIGNIFICANT
from backend.replay_engine import ReplayEngineV1, JsonlWriter
from tests.event_availability_test import candidate, ANCHOR
from tests.depth_callback_test import callback_harness


def event(i=1, at=ANCHOR+5000, family='ABSORPTION_CANDIDATE'):
    return dict(engine_event_id=i, anchor_timestamp_ms=at-5000,
                finalized_timestamp_ms=at, logical_completion_timestamp_ms=at-3000,
                classification=family, direction='BUY', quantity_confidence='HIGH',
                causal_window_complete=True, ui_payload=dict(type='event', event_id=i))


def snapshot(ts):
    return dict(timestamp_ms=ts, futures=25000, best_bid=24999.5, best_ask=25000,
                amt_5m=dict(timestamp_ms=ts-100, available=True, status='AVAILABLE', vah=25010,
                            session_coverage='OPEN_ANCHORED'),
                major_liquidity=dict(timestamp_ms=ts-100, available=True, status='AVAILABLE',
                                     regions=[dict(side='ASK', lower=25010, upper=25011)]),
                execution_1m=dict(timestamp_ms=ts-100, status='AVAILABLE', available=True,
                                  data_quality=dict(flags=['BOOK_STALE_OR_MISSING'], suitable_for_setup_research=False)),
                flow_imbalance_status='READY', flow_window_direction='BUY',
                flow_features=dict(distinct_directional_timestamps=5),
                source_timestamps_ms=dict(book=ts-100, flow=ts-100),
                data_quality=dict(source_status=dict(book='FRESH',flow='FRESH')))


@pytest.mark.parametrize('family', sorted(SIGNIFICANT))
def test_actual_emission_snapshot_is_frozen_and_deduplicated(family):
    cap=EventResearchCapture(True);state=snapshot(ANCHOR+5000);calls=[]
    def get(ts): calls.append(ts);return state
    e=event(family=family);saved=deepcopy(e)
    r=cap.capture(e,get,replay_order=(1005000123456,1,7));frozen=deepcopy(r)
    assert calls==[ANCHOR+5000]
    assert r['available_timestamp_ms']==ANCHOR+5000
    assert r['logical_completion_timestamp_ms']==ANCHOR+2000
    assert r['replay_order']==[1005000123456,1,7]
    state['major_liquidity']['regions'][0]['lower']=99999
    assert r==frozen and e==saved
    assert cap.capture(e,get) is None and len(calls)==1


def test_disabled_and_insignificant_never_request_snapshot():
    def forbidden(ts):raise AssertionError('snapshot requested')
    cap=EventResearchCapture()
    assert cap.capture(event(),forbidden) is None
    assert cap.health()['budget_used']==0
    assert EventResearchCapture(True).capture(event(family='NO_EVENT'),forbidden) is None


def test_missing_stale_and_future_are_explicit():
    cap=EventResearchCapture(True);s=snapshot(ANCHOR+5000)
    s['amt_5m']={};s['execution_1m']['timestamp_ms']=ANCHOR-1000
    s['major_liquidity']['timestamp_ms']=ANCHOR+5001
    r=cap.capture(event(),lambda ts:s)
    assert r['context']['amt_5m']['status']=='MISSING'
    assert r['context']['execution_1m']['status']=='STALE'
    assert r['context']['execution_1m']['payload']['data_quality']['suitable_for_setup_research'] is False
    assert r['context']['major_liquidity']['status']=='FUTURE_REJECTED'
    assert r['context']['major_liquidity']['payload'] is None


def test_budget_is_bounded_and_renews_only_on_later_session():
    cap=EventResearchCapture(True,max_records=1)
    assert cap.capture(event(),snapshot)
    assert cap.capture(event(2),snapshot) is None
    assert cap.health()['capacity_skipped']==1
    assert cap.capture(event(3,at=ANCHOR+86400000),snapshot)
    assert cap.capture(event(4),snapshot) is None
    assert cap.health()['earlier_day_skipped']==1
    assert cap.health()['budget_used']==1


def test_truncation_and_serialized_size_are_explicit():
    cap=EventResearchCapture(True);s=snapshot(ANCHOR+5000)
    s['major_liquidity']['regions']=[dict(side='ASK',lower=i) for i in range(100)]
    r=cap.capture(event(),lambda ts:s)
    assert r['status']=='PARTIAL'
    assert 'major_liquidity.regions' in r['omitted_paths']
    s['major_liquidity']['regions']=[{str(j):'x'*512 for j in range(64)} for i in range(64)]
    r=cap.capture(event(2),lambda ts:s)
    assert r['status']=='SIZE_LIMIT' and r['context']=={}
    assert len(json.dumps(r,separators=(',',':')).encode())<=32768


def test_capture_error_cannot_abort_ingestion_and_is_not_retried():
    cap=EventResearchCapture(True)
    def fail(ts):raise OSError('synthetic failure')
    r=cap.capture(event(),fail)
    assert r['status']=='CAPTURE_ERROR' and 'synthetic failure' not in json.dumps(r)
    assert cap.capture(event(),fail) is None
    assert cap.health()['capture_errors']==1
    assert cap.capture(event(2),lambda ts:dict(timestamp_ms=ts+1))['status']=='CAPTURE_ERROR'


def test_live_batch_reuses_snapshot_and_existing_export():
    ns=callback_harness();ns['event_research_capture']=EventResearchCapture(True)
    calls=[];original=ns['feature_engine'].snapshot
    def observe(ts=None,**kwargs):
        calls.append((ts,kwargs));return original(ts,**kwargs)
    ns['feature_engine'].snapshot=observe
    ns['handle_engine_outputs']([event(i) for i in range(10)])
    assert sum(kw.get('record') is False for ts,kw in calls)==1
    assert len(ns['ui_events'])==10
    assert all('research_evidence' not in row for row in ns['ui_events'])
    source=ast.parse(Path('backend/app.py').read_text(encoding='utf-8'))
    fn=next(n for n in source.body if isinstance(n,ast.AsyncFunctionDef) and n.name=='api_events')
    fn.decorator_list=[]
    ns['Any']=Any
    exec(compile(ast.Module(body=[fn],type_ignores=[]),'backend/app.py','exec'),ns)
    assert len(asyncio.run(ns['api_events'](research=True))['events'])==10
    assert all('research_evidence' not in r for r in asyncio.run(ns['api_events']())['events'])
    assert asyncio.run(ns['api_events'](research=True))['retention']['restart_durable'] is False


def test_replay_delayed_availability_existing_jsonl_and_no_decision_changes(tmp_path):
    outputs=candidate().flush(ANCHOR+5000)
    assert outputs and outputs[0]['finalized_timestamp_ms']==ANCHOR+5000
    # Synthetic significant classification; use the real engine availability payload.
    outputs[0]['classification']='ABSORPTION_CANDIDATE'
    old,new=ReplayEngineV1(),ReplayEngineV1(capture_event_research=True)
    for replay in (old,new):
        replay._active_replay_order=(1005000123456,1,7)
        replay._record_events(deepcopy(outputs))
        replay._record_events(deepcopy(outputs))
    assert len(old._event_records)==len(new._event_records)==1
    record=deepcopy(new._event_records[0]);evidence=record.pop('research_evidence')
    assert record==old._event_records[0]
    assert old.feature_engine.snapshot(ANCHOR+5000,record=False)==new.feature_engine.snapshot(ANCHOR+5000,record=False)
    assert evidence['available_timestamp_ms']==ANCHOR+5000
    writer=JsonlWriter(tmp_path/'events.jsonl')
    writer.write(new._event_records[0]);writer.close()
    assert json.loads((tmp_path/'events.jsonl').read_text())['research_evidence']==evidence
    before=deepcopy(evidence)
    new.feature_engine.update_context(amt_5m=snapshot(ANCHOR+10000)['amt_5m'])
    assert new._event_records[0]['research_evidence']==before


def test_live_mass_finalization_bounds_capture_not_market_processing():
    old,new=callback_harness(),callback_harness()
    new['event_research_capture']=EventResearchCapture(True)
    outputs=[event(i) for i in range(2000)]
    for ns in (old,new):ns['handle_engine_outputs'](deepcopy(outputs))
    health=new['event_research_capture'].health()
    assert health['captured']==16 and health['batch_skipped']==1984
    assert old['ui_events']==new['ui_events'] and len(new['ui_events'])==2000
    assert old['feature_engine'].snapshot(ANCHOR+5000,record=False)==new['feature_engine'].snapshot(ANCHOR+5000,record=False)
    assert new['feature_engine'].health()['stats']['events_received']==2000
    assert len(new['event_history'])==100
