"""Synthetic source/queue/writer receipts. No broker connections or archives."""
from copy import deepcopy
from datetime import timedelta
import hashlib
import json
from pathlib import Path
from queue import Queue, Full, Empty
import threading
import uuid
from types import SimpleNamespace
from unittest.mock import Mock

import pyarrow.parquet as pq
import pytest

import collectors.source_receipt as module
from collectors.source_receipt import SourceReceipt, TrackedBatch, review_receipt, daily_plan, DAILY_POLICY
from collectors.session_operations import FlushBarrier, Operations, session_for
from collectors.instrument_provenance import review_provenance
from tests.unified_golden_test import AT, contracts
from tests.unified_reliability_test import definitions


def plan():
    expected = {'depth':['99',2], 'futures':['99',2], 'spot':['13',0]}
    return dict(start=AT.replace(minute=0).isoformat(), end=AT.replace(minute=5).isoformat(),
                expected=expected, references=dict(collector_sha256='a'*64, sdk_manifest_sha256='b'*64,
                    instrument_mapping_sha256=hashlib.sha256(json.dumps(expected,sort_keys=True).encode()).hexdigest()))


def receipt(tmp_path, **kw):
    r = SourceReceipt(tmp_path,plan(),**kw)
    r.boundary(module.STREAMS,'generation_start',AT.replace(minute=0),generation=True)
    return r


def depth(ns, side='Bid', at=AT, sid=99):
    return ns['normalize_depth_response'](dict(type=side, security_id=sid, exchange_segment=2,
        depth=[dict(price=100-i*.01 if side=='Bid' else 101+i*.01,quantity=10,orders=1) for i in range(200)]),at,'NIFTY')


def quote(at=AT, sid='99', seg=2, volume=100):
    return dict(market='NIFTY',received_at=at,security_id=sid,exchange_segment=seg,volume=volume)


def queue_input(r, s, value, *, observed=None):
    row = value[0] if isinstance(value,list) else value
    identity = observed or (row['security_id'], 2 if s=='depth' else row['exchange_segment'])
    r.track(s,value,row['received_at'],*identity)
    item = r.wrap(value,'depth_nifty' if s=='depth' else s)
    r.admitted(item)
    return item


def write(ns, r, s, items):
    ns.update(SOURCE_RECEIPT=r)
    definitions({'source_receipt_call'},ns)
    rows, spans = [], []
    for item in items:
        value, token = r.unwrap(item)
        values = value if isinstance(value,list) else [value]
        for i,row in enumerate(values):
            r.append_span(spans,len(rows),token,i);rows.append(row)
    ns['write_rows_to_chunk'](rows,r.root/module.DIRECTORIES[s],
                             'depth200' if s=='depth' else s,receipt_spans=spans)
    return rows


def seal(r, **kw):
    r.checkpoint(producers_stopped=True,at=AT.replace(minute=5),**kw)
    return review_receipt(r.path,r.root)


def daily_startup(tmp_path, at=AT):
    source=tmp_path/'collectors'/'dhan_depth_collector.py';source.parent.mkdir(parents=True);source.write_text('synthetic source')
    sdk=tmp_path/'docs'/'sdk'/'dhan_sdk_manifest.json';sdk.parent.mkdir(parents=True);sdk.write_text('{}')
    calendar=tmp_path/'calendar.json';calendar.write_text('{}')
    operations=Operations(tmp_path/'operations.json',Mock(return_value=True))
    ns=dict(SOURCE_RECEIPT=None,OPERATIONS=operations,uuid=uuid,os=SimpleNamespace(getenv=lambda _:None),
        json=json,Path=Path,UNIFIED_ACTIVE=True,MARKETS={'NIFTY':dict(futures_security_id='99',index_security_id='13')},
        MARKET_DIRS={'NIFTY':{'root':tmp_path/'data'}},BASE_DIR=source.parent,__file__=str(source),
        hashlib=hashlib,datetime=type(AT),now_ist=lambda:at,SourceReceipt=SourceReceipt,logger=Mock(),
        daily_plan=daily_plan,DAILY_POLICY=DAILY_POLICY,session_for=session_for,NSE_HOLIDAY_FILE=calendar,
        review_provenance=review_provenance)
    definitions({'start_source_receipt','source_receipt_call','report_source_receipt'},ns)
    return ns


def test_tied_quotes_and_depth_ids_reconcile_without_primary_or_ipc_changes(tmp_path):
    ns=contracts();r=receipt(tmp_path/'actual')
    b,a=depth(ns),depth(ns,'Ask')
    primary=write(ns,r,'depth',[queue_input(r,'depth',v) for v in (b,a)])
    qs=[quote(volume=100),quote(volume=101)]
    write(ns,r,'futures',[queue_input(r,'futures',v) for v in qs])
    sp=quote(sid='13',seg=0);write(ns,r,'spot',[queue_input(r,'spot',sp)])
    result=seal(r,downstream={'subscriber_drops':17,'publisher_drops':None})
    assert result['status']=='MAPPED' and result['source_qualified'] is False
    assert result['counts']['depth']['accepted']==2
    assert result['counts']['futures']['accepted']==2
    f=next(p for p in result['parts'] if p['path'].startswith('futures_full'))
    assert f['spans'][0]['first']==1 and f['spans'][0]['last']==2
    assert result['downstream_ipc_cumulative']==dict(publisher_drops=None,subscriber_drops=17,subscriber_drops_terminal=None)
    baseline=contracts();baseline['write_rows_to_chunk'](primary,tmp_path/'expected','depth200')
    x=pq.read_table(next((r.root/'depth_200').rglob('*.parquet')))
    y=pq.read_table(next((tmp_path/'expected').rglob('*.parquet')))
    assert x.schema==y.schema and x.to_pylist()==y.to_pylist()==primary
    assert all(not any(k in row for k in ('ordinal','generation','receipt')) for row in primary)


@pytest.mark.parametrize('reason',['reconnect','token_rotation','source_error'])
def test_boundary_between_sides_is_not_a_joinable_continuity_range(tmp_path,reason):
    ns=contracts();r=receipt(tmp_path)
    bid=queue_input(r,'depth',depth(ns))
    r.boundary(('depth',),reason,AT+timedelta(microseconds=1))
    if reason!='source_error':r.boundary(('depth',),'generation_start',AT+timedelta(microseconds=1),generation=True)
    ask=queue_input(r,'depth',depth(ns,'Ask',AT+timedelta(microseconds=2)))
    write(ns,r,'depth',[bid,ask]);result=seal(r)
    assert result['status']=='MAPPED'
    spans=result['parts'][0]['spans'];assert len(spans)==2
    assert spans[0]['boundary']!=spans[1]['boundary']
    # Existing strict pairing rejects a continuity change even at adjacent sides.
    from backend.replay_engine import pair_depth_side_packets
    packets=[dict(timestamp_ms=1,source_timestamp_ns=i,security_id='99',snapshot_id=i,
        side=side,levels={price:10},orders={price:1},generation=str(span['boundary']))
        for i,(span,side,price) in enumerate(zip(spans,('BID','ASK'),(100,101)),1)]
    with pytest.raises(ValueError,match='boundary'):
        list(pair_depth_side_packets(packets,mode='atomic'))


@pytest.mark.parametrize('observed',[('100',2),('99',1),(None,None)])
def test_identity_mismatch_never_gets_expected_identity_substitution(tmp_path,observed):
    ns=contracts();r=receipt(tmp_path)
    rows=depth(ns,sid=int(observed[0] or 99));original=deepcopy(rows)
    item=queue_input(r,'depth',rows,observed=observed)
    write(ns,r,'depth',[item]);result=seal(r)
    assert rows==original
    if observed[0] is None:
        assert result['status']=='UNKNOWN'  # primary configured fallback is not source identity proof
    else:
        assert result['status']=='MAPPED'
        assert result['parts'][0]['spans'][0]['identity_valid'] is False
        boundary=next(x for x in result['boundaries']['depth'] if x['reason']=='identity_mismatch')
        assert boundary['observed']==list(observed) and boundary['expected']==['99',2]


def test_actual_queue_rejection_is_acquisition_loss_not_subscriber_loss(tmp_path):
    r=receipt(tmp_path);row=quote();r.track('futures',row,AT,'99',2)
    ns=dict(SOURCE_RECEIPT=r,Full=Full,send_throttled_error=Mock(),OPERATIONS=None)
    definitions({'safe_queue_put','source_receipt_call'},ns)
    queue=Mock();queue.put.side_effect=Full
    original=deepcopy(row);ns['safe_queue_put'](queue,row,'futures')
    result=seal(r,downstream=dict(publisher_drops=0,subscriber_drops=17))
    assert row==original and result['status']=='MAPPED'
    c=result['counts']['futures'];assert c['observed']==c['rejected']==1 and c['accepted']==0
    b=result['boundaries']['futures'][-1]
    assert b['reason']=='acquisition_queue_full' and b['loss_scope']=='acquisition'


def test_file_split_keeps_exact_input_offsets_and_original_side_ids(tmp_path):
    ns=contracts();ns['MAX_ROWS_PER_PART']=137;r=receipt(tmp_path)
    write(ns,r,'depth',[queue_input(r,'depth',depth(ns)),queue_input(r,'depth',depth(ns,'Ask'))])
    result=seal(r);assert result['status']=='MAPPED' and len(result['parts'])==3
    assert [p['rows'] for p in result['parts']]==[137,137,126]
    assert result['parts'][1]['spans'][0]['input_offset']==137
    assert result['counts']['depth']['persisted_inputs']==2


def test_side_id_reuse_and_old_run_tickets_fail_closed(tmp_path):
    ns=contracts();r=receipt(tmp_path/'one',run_id='one')
    rows=depth(ns);item=queue_input(r,'depth',rows)
    write(ns,r,'depth',[item]);r.track('depth',rows,AT,99,2)
    assert seal(r)['status']=='UNKNOWN' and r.failed=='SIDE_ID_REUSE_OR_UNKNOWN'
    r2=receipt(tmp_path/'two',run_id='two');r2.admitted(item)
    assert seal(r2)['status']=='UNKNOWN' and r2.failed=='FOREIGN_RUN'


def test_writer_io_failure_marks_receipt_unknown_and_preserves_existing_failure_policy(tmp_path):
    r=receipt(tmp_path);ns=contracts();q=Queue();item=queue_input(r,'futures',quote());q.put(item);q.put(None)
    ns.update(SOURCE_RECEIPT=r,Empty=Empty,STATE_LOCK=threading.Lock(),STATE={'rows':0},
        MARKET_STATE={'NIFTY':{'rows':0}},MARKETS={'NIFTY':{}},should_force_flush=lambda:False,
        market_data_dir=lambda *a:tmp_path/'futures_full',logger=Mock(),send_throttled_error=Mock(),
        write_parquet_atomic=Mock(side_effect=OSError('synthetic disk failure')))
    definitions({'source_receipt_call','_multi_market_writer'},ns)
    ns['_multi_market_writer'](q,'futures','futures','rows','futures_writer')
    assert ns['STATE']['rows']==0 and seal(r)['status']=='UNKNOWN'
    assert r.failed=='PRIMARY_WRITER_FAILED'


@pytest.mark.parametrize('fault',['missing','truncated','unsealed','sequence','hash','counts','span','generation','extra_part','implementation','mapping','uncommitted','receive_bounds'])
def test_inconsistent_or_missing_evidence_is_unknown(tmp_path,fault):
    ns=contracts();r=receipt(tmp_path);row=quote();write(ns,r,'futures',[queue_input(r,'futures',row)])
    assert seal(r)['status']=='MAPPED'
    doc=json.loads(r.path.read_text())
    if fault=='missing':r.path.unlink()
    elif fault=='truncated':r.path.write_text('{')
    elif fault=='unsealed':doc['state']='OPEN'
    elif fault=='sequence':doc['records'][1]['sequence']=100
    elif fault=='hash':next(x for x in doc['records'] if x['type']=='PART_COMMIT')['sha256']='0'*64
    elif fault=='counts':doc['records'][-1]['counts']['futures']['accepted']+=1
    elif fault=='span':next(x for x in doc['records'] if x['type']=='PART_COMMIT')['spans'][0]['start']=1
    elif fault=='generation':next(x for x in doc['records'] if x['type']=='PART_COMMIT')['spans'][0]['generation']=99
    elif fault=='implementation':doc['records'][0]['implementation_sha256']='unknown'
    elif fault=='mapping':doc['records'][0]['expected']['futures']=['100',2]
    elif fault=='uncommitted':doc['records'][-1]['uncommitted']['futures']['inputs']=1
    elif fault=='receive_bounds':next(x for x in doc['records'] if x['type']=='PART_COMMIT')['last_received_ns']+=1
    else:
        ns['SOURCE_RECEIPT']=None
        ns['write_rows_to_chunk']([row],tmp_path/'futures_full','futures')
    if fault not in ('missing','truncated','extra_part'):r.path.write_text(json.dumps(doc))
    assert review_receipt(r.path,tmp_path)['status']=='UNKNOWN'


def test_uncommitted_tail_early_stop_and_crash_are_unknown(tmp_path):
    r=receipt(tmp_path/'tail');queue_input(r,'futures',quote())
    assert seal(r)['status']=='UNKNOWN' and r.failed=='UNCOMMITTED_TAIL'
    r=receipt(tmp_path/'early');r.checkpoint(producers_stopped=True,at=AT)
    assert review_receipt(r.path,r.root)['status']=='UNKNOWN' and r.failed=='EARLY_SOURCE_STOP'
    r=receipt(tmp_path/'crash');r.checkpoint()
    assert review_receipt(r.path,r.root)['status']=='UNKNOWN'


def test_callback_metadata_never_persists_and_disk_failure_does_not_drop_primary(tmp_path,monkeypatch):
    r=receipt(tmp_path);ns=contracts()
    forbidden=Mock(side_effect=OSError('receipt disk unavailable'))
    monkeypatch.setattr(module,'write_durable_json',forbidden)
    rows=depth(ns);item=queue_input(r,'depth',rows);forbidden.assert_not_called()
    write(ns,r,'depth',[item])
    assert r.failed=='RECEIPT_PERSISTENCE_FAILED'
    assert pq.read_table(next((tmp_path/'depth_200').rglob('*.parquet'))).to_pylist()==rows
    # Receipt failure cannot change the next admitted primary item.
    next_rows=depth(ns,'Ask');assert r.wrap(next_rows,'depth_nifty') is next_rows


@pytest.mark.parametrize('limit',['records','bytes','pending'])
def test_bounded_receipt_exhaustion_does_not_interrupt_acquisition(tmp_path,monkeypatch,limit):
    r=receipt(tmp_path)
    if limit=='records':monkeypatch.setattr(module,'MAX_RECORDS',6)
    if limit=='bytes':monkeypatch.setattr(module,'MAX_BYTES',9000)
    if limit=='pending':monkeypatch.setattr(module,'MAX_PENDING',1)
    for i in range(15):
        if limit=='pending':queue_input(r,'futures',quote(at=AT+timedelta(microseconds=i)))
        else:r.boundary(('depth',),'token_rotation',AT)
    r.checkpoint(producers_stopped=True,at=AT.replace(minute=5))
    assert r.failed and r.path.stat().st_size<=module.MAX_BYTES
    doc=json.loads(r.path.read_text());assert len(doc['records'])<=module.MAX_RECORDS
    assert review_receipt(r.path,r.root)['status']=='UNKNOWN'


def test_checkpoint_io_does_not_hold_callback_lock(tmp_path,monkeypatch):
    r=receipt(tmp_path);entered=threading.Event();release=threading.Event()
    real=module.write_durable_json
    def blocked(*a):entered.set();assert release.wait(5);real(*a)
    monkeypatch.setattr(module,'write_durable_json',blocked)
    thread=threading.Thread(target=r.checkpoint);thread.start();assert entered.wait(5)
    assert r.lock.acquire(timeout=.2)
    r.lock.release();queue_input(r,'futures',quote());release.set();thread.join(5)
    assert not thread.is_alive()


@pytest.mark.parametrize('rotate',[False,True])
def test_real_collector_generation_hooks_preserve_primary_and_ipc(tmp_path,rotate):
    from tests.atomic_depth_generation_test import session,B1,A1,B2,A2
    messages=[[B1+A1], [A1,B2,A2]] if rotate else [[B1,ConnectionError('synthetic')],[A1,B2,A2]]
    baseline,ipc,_=session(messages,rotate=rotate)
    # The real loop must establish its own generations before any input; do not
    # use receipt()'s synthetic generation starts in this integration regression.
    r=SourceReceipt(tmp_path,plan());queued=[]
    actual,actual_ipc,_=session(messages,rotate=rotate,receipt=r,queued_observer=queued.append)
    assert actual==baseline and actual_ipc==ipc
    assert all(isinstance(x,TrackedBatch) for x in queued)
    write(contracts(),r,'depth',queued);result=seal(r)
    assert result['status']=='MAPPED'
    generations={s['generation'] for p in result['parts'] for s in p['spans']}
    assert generations=={1,2}
    assert r.counts['depth']['accepted']==len(actual)


def test_real_collector_persists_observed_wrong_segment_without_publishing_it(tmp_path):
    from tests.atomic_depth_generation_test import session,wire,A1
    r=SourceReceipt(tmp_path,plan());queued=[]
    actual,ipc,_=session([[wire(41,1001,segment=1),A1]],receipt=r,queued_observer=queued.append)
    assert not any(p[0]=='depth' and p[1]['side']=='bid' for p in ipc)
    write(contracts(),r,'depth',queued);result=seal(r)
    assert result['status']=='MAPPED'
    span=result['parts'][0]['spans'][0]
    assert span['segment']==1 and span['identity_valid'] is False
    assert pq.read_table(next((tmp_path/'depth_200').rglob('*.parquet'))).to_pylist()==[v for side in actual for v in side]


def test_actual_combined_loop_tracks_futures_spot_and_rejected_identity_without_changing_ipc(tmp_path):
    from collectors.unified_market import market_route,source_timestamp,futures_ltt_raw_epoch
    incoming=[dict(type='Full Data',security_id=99,exchange_segment=2,LTP='100',LTQ=1,LTT='04:32:00',volume=100),
              dict(type='Previous Close',security_id=99,exchange_segment=2,prev_close=99),
              dict(type='Ticker Data',security_id=13,exchange_segment=0,LTP='99',LTT='04:32:00'),
              dict(type='Full Data',security_id=99,exchange_segment=1,LTP='100',volume=101)]
    def run(r):
        ns=contracts();ns['MARKETS']['NIFTY']['index_security_id']='13'
        active,stop=threading.Event(),threading.Event();active.set()
        outputs,published=[],[];stream=iter(deepcopy(incoming));n=[0]
        def get():
            value=next(stream);n[0]+=1
            if n[0]==len(incoming):stop.set()
            return value
        def enqueue(q,value,label):
            wrapped=r.wrap(value,label) if r is not None else value
            if r is not None:r.admitted(wrapped)
            outputs.append((label,deepcopy(value),wrapped))
        ns.update(SOURCE_RECEIPT=r,UNIFIED_ACTIVE=True,UNIFIED_EQUITIES=False,
            MarketFeed=SimpleNamespace(NSE_FNO=2,IDX=0,Full=8,Ticker=2),
            ResilientMarketFeed=lambda *a:SimpleNamespace(run_forever=lambda:None,get_data=get),
            EQUITY_QUOTES=None,SESSION_ACTIVE=active,STOP_EVENT=stop,SESSION_STOP_EVENT=threading.Event(),
            ensure_access_token_valid=Mock(),TOKEN_LOCK=threading.Lock(),DHAN_ACCESS_TOKEN='SYNTHETIC',
            TOKEN_GENERATION=1,CLIENT_ID='SYNTHETIC',DhanContext=Mock(),_register_feed=Mock(),_unregister_feed=Mock(),
            force_close_feed=Mock(),_token_rotated=lambda _:False,logger=Mock(),
            time=SimpleNamespace(monotonic=lambda:0),now_ist=lambda:AT+timedelta(microseconds=n[0]),
            is_trading_session=lambda _:True,market_route=market_route,source_timestamp=source_timestamp,
            futures_ltt_raw_epoch=futures_ltt_raw_epoch,safe_queue_put=enqueue,futures_queue=object(),spot_queue=object(),
            STATE_LOCK=threading.Lock(),STATE={},MARKET_STATE={'NIFTY':{}},note_feed_success=Mock(),
            publish_local=lambda *a:published.append(deepcopy(a)))
        definitions({'combined_market_collector','source_receipt_call'},ns)
        ns['combined_market_collector']();return outputs,published
    baseline,ipc=run(None);r=SourceReceipt(tmp_path,plan());actual,actual_ipc=run(r)
    assert actual_ipc==ipc and [v[:2] for v in actual]==[v[:2] for v in baseline]
    ns=contracts()
    for kind in ('futures','spot'):write(ns,r,kind,[v[2] for v in actual if v[0]==kind])
    result=seal(r);assert result['status']=='MAPPED'
    assert result['counts']['futures']['observed']==2 and result['counts']['futures']['rejected']==1
    assert result['counts']['spot']['accepted']==1
    assert result['boundaries']['futures'][-2]['observed']==['99',1]
    assert result['boundaries']['futures'][-1]['reason']=='routing_rejected'


def test_partial_primary_write_keeps_successful_part_but_never_seals_tail(tmp_path):
    r=receipt(tmp_path);ns=contracts();ns['MAX_ROWS_PER_PART']=137
    item=queue_input(r,'depth',depth(ns));q=Queue();q.put(item);q.put(None)
    real=ns['write_parquet_atomic'];calls=[]
    def fail_second(rows,path):
        calls.append(path)
        if len(calls)==2:raise OSError('synthetic second-part failure')
        real(rows,path)
    ns.update(SOURCE_RECEIPT=r,Empty=Empty,STATE_LOCK=threading.Lock(),STATE={'rows':0},
        MARKET_STATE={'NIFTY':{'rows':0}},MARKETS={'NIFTY':{}},should_force_flush=lambda:False,
        market_data_dir=lambda *a:tmp_path/'depth_200',logger=Mock(),send_throttled_error=Mock(),
        write_parquet_atomic=fail_second)
    definitions({'source_receipt_call','_multi_market_writer'},ns)
    ns['_multi_market_writer'](q,'depth','depth200','rows','depth_writer')
    first=list((tmp_path/'depth_200').rglob('*.parquet'));assert len(first)==1
    assert pq.read_metadata(first[0]).num_rows==137
    assert seal(r)['status']=='UNKNOWN'
    doc=json.loads(r.path.read_text())
    assert next(x for x in doc['records'] if x['type']=='PART_COMMIT')['rows']==137
    assert doc['records'][-1]['uncommitted']['depth']['rows']==63


def test_malformed_watermark_cannot_claim_later_part_already_durable(tmp_path):
    ns=contracts();ns['MAX_ROWS_PER_PART']=1;r=receipt(tmp_path)
    write(ns,r,'futures',[queue_input(r,'futures',quote()),queue_input(r,'futures',quote(volume=101))])
    assert seal(r)['status']=='MAPPED'
    doc=json.loads(r.path.read_text());parts=[x for x in doc['records'] if x['type']=='PART_COMMIT']
    parts[0]['accounted_through']['futures']=2
    r.path.write_text(json.dumps(doc))
    assert review_receipt(r.path,tmp_path)['status']=='UNKNOWN'


@pytest.mark.parametrize('fault',[None,'mapping','source','date','malformed'])
def test_opt_in_startup_pins_reviewed_plan_and_failure_never_interrupts_primary(tmp_path,fault):
    ns=daily_startup(tmp_path)
    p=daily_plan(AT,plan()['expected'],ns['__file__'],tmp_path/'docs/sdk/dhan_sdk_manifest.json',
                 session_for(AT,ns['NSE_HOLIDAY_FILE']))
    if fault=='mapping':p['expected']['depth']=['100',2]
    if fault=='source':p['references']['collector_sha256']='0'*64
    if fault=='date':p['start']=p['start'].replace('10-15','10-16')
    p['unrelated_secret']='SYNTHETIC-MUST-NOT-BE-RETAINED'
    file=tmp_path/'plan.json';file.write_text('{' if fault=='malformed' else json.dumps(p))
    ns['os']=SimpleNamespace(getenv=lambda _:str(file))
    ns['start_source_receipt']()
    if fault:
        assert ns['SOURCE_RECEIPT'] is None and ns['logger'].error.call_count==1
        assert 'SYNTHETIC-MUST-NOT-BE-RETAINED' not in str(ns['logger'].error.call_args)
    else:
        r=ns['SOURCE_RECEIPT'];assert r and r.path.exists()
        assert 'SYNTHETIC-MUST-NOT-BE-RETAINED' not in r.path.read_text()
        assert review_receipt(r.path,r.root)['status']=='UNKNOWN'


def test_untracked_row_inside_committed_file_cannot_be_hidden(tmp_path):
    ns=contracts();r=receipt(tmp_path);known=queue_input(r,'futures',quote())
    write(ns,r,'futures',[known,quote(volume=101)])
    assert seal(r)['status']=='UNKNOWN'


@pytest.mark.parametrize('kind',['depth','futures','spot'])
@pytest.mark.parametrize('transition',['enabled','disabled','invalid','rollover','failed_startup','replaced','hook_error'])
@pytest.mark.parametrize('drain',['sentinel','barrier'])
def test_queued_primary_survives_receipt_transition_and_drain(tmp_path,kind,transition,drain):
    ns=contracts();r=receipt(tmp_path/'actual')
    values=([depth(ns),depth(ns,'Ask')] if kind=='depth' else
            [quote(sid='13' if kind=='spot' else '99',seg=0 if kind=='spot' else 2,volume=v) for v in (100,101)])
    originals=deepcopy(values)
    ns.update(SOURCE_RECEIPT=r,TrackedBatch=TrackedBatch,Full=Full,Empty=Empty,
        OPERATIONS=None,send_throttled_error=Mock(),STATE_LOCK=threading.Lock(),
        STATE={'rows':0},MARKET_STATE={'NIFTY':{'rows':0}},MARKETS={'NIFTY':{}},
        should_force_flush=lambda:False,market_data_dir=lambda *a:r.root/module.DIRECTORIES[kind],
        logger=Mock(),FlushBarrier=FlushBarrier,os=SimpleNamespace(getenv=lambda _:None))
    definitions({'safe_queue_put','source_receipt_call','start_source_receipt','_multi_market_writer'},ns)
    class TransitionQueue(Queue):
        reads=0
        def get(self,*a,**kw):
            item=super().get(*a,**kw);self.reads+=1
            if self.reads==2:
                if transition=='disabled':ns['SOURCE_RECEIPT']=None
                elif transition=='invalid':r.fail('SYNTHETIC_RECEIPT_FAILURE')
                elif transition=='hook_error':r.unwrap=Mock(side_effect=RuntimeError('synthetic accounting failure'))
                elif transition in ('rollover','failed_startup','replaced'):
                    startup=daily_startup(tmp_path/'startup',AT+timedelta(days=1))
                    startup.update(SOURCE_RECEIPT=r,MARKET_DIRS={'NIFTY':{'root':r.root}})
                    ns.update({key:value for key,value in startup.items() if key not in ('start_source_receipt','source_receipt_call','report_source_receipt')})
                    if transition=='failed_startup':
                        broken=tmp_path/'broken-plan.json';broken.write_text('{')
                        ns.update(UNIFIED_ACTIVE=True,os=SimpleNamespace(getenv=lambda _:str(broken)))
                    ns['start_source_receipt']()
            return item
    q=TransitionQueue()
    for value in values:
        r.track(kind,value,AT,'13' if kind=='spot' else '99',0 if kind=='spot' else 2)
        ns['safe_queue_put'](q,value,'depth_nifty' if kind=='depth' else kind)
    barrier=FlushBarrier()
    if drain=='barrier':q.put(barrier)
    q.put(None)
    ns['_multi_market_writer'](q,kind,kind,'rows',kind+'_writer')
    expected=[row for value in originals for row in (value if isinstance(value,list) else [value])]
    files=list((r.root/module.DIRECTORIES[kind]).rglob('*.parquet'))
    assert len(files)==1 and ns['STATE']['rows']==len(expected),ns['send_throttled_error'].call_args_list
    baseline=tmp_path/'baseline.parquet';ns['write_parquet_atomic'](expected,baseline)
    actual,wanted=pq.read_table(files[0]),pq.read_table(baseline)
    assert actual.schema==wanted.schema and actual.to_pylist()==wanted.to_pylist()==expected
    assert values==originals and ns['send_throttled_error'].call_count==0
    if drain=='barrier':assert barrier.done.is_set() and barrier.ok
    if transition=='enabled':assert seal(r)['status']=='MAPPED'
    else:
        if transition in ('rollover','failed_startup','replaced'):
            assert r.failed=='RECEIPT_DEACTIVATED'
            assert json.loads(r.path.read_text())['state']=='INCOMPLETE'
        if transition in ('rollover','replaced'):assert review_receipt(ns['SOURCE_RECEIPT'].path,r.root)['status']=='UNKNOWN'
        assert seal(r)['status']=='UNKNOWN'


def test_combined_pending_occupancy_is_enforced_before_allocation(tmp_path,monkeypatch):
    r=receipt(tmp_path);monkeypatch.setattr(module,'MAX_PENDING',3)
    first=queue_input(r,'futures',quote())
    # Reject before admission, as safe_queue_put does on Full.
    row=quote();r.track('futures',row,AT,'99',2)
    r.reject(r.wrap(row,'futures'),'acquisition_queue_full')
    queue_input(r,'futures',quote())
    assert len(r.active)+sum(map(len,r.done.values()))==3
    next_row=quote();r.track('futures',next_row,AT,'99',2)
    assert r.failed=='PENDING_LIMIT'
    assert r.ordinals['futures']==3
    assert len(r.active)+sum(map(len,r.done.values()))<=module.MAX_PENDING
    assert r.wrap(next_row,'futures') is next_row
    # Old queued payloads and new ordinary payloads still write after exhaustion.
    write(contracts(),r,'futures',[first,next_row])
    assert sum(pq.read_metadata(p).num_rows for p in tmp_path.rglob('*.parquet'))==2
    assert seal(r)['status']=='UNKNOWN'


def test_automatic_daily_plan_rollover_and_expiry_without_environment_changes(tmp_path):
    ns=daily_startup(tmp_path);ns['start_source_receipt']();first=ns['SOURCE_RECEIPT']
    assert first.status()['state']=='OPEN'
    state=ns['OPERATIONS'].day(AT.date().isoformat())['source_receipt']
    assert state['mode']=='AUTOMATIC' and state['policy']==DAILY_POLICY
    assert state['plan']['start'].endswith('T09:15:00+05:30')
    assert state['plan']['end'].endswith('T10:30:00+05:30')
    assert state['plan']['references']['collector_sha256']==hashlib.sha256(Path(ns['__file__']).read_bytes()).hexdigest()
    ns['start_source_receipt']();assert ns['SOURCE_RECEIPT'] is first
    assert len(list(first.path.parent.glob('*.json')))==1
    ns['now_ist']=lambda:AT+timedelta(days=1)
    ns['MARKETS']['NIFTY']['futures_security_id']='100'  # normal expiry resolution
    ns['start_source_receipt']();second=ns['SOURCE_RECEIPT']
    assert second.run_id!=first.run_id and second.day!=first.day
    assert second.expected=={'depth':['100',2],'futures':['100',2],'spot':['13',0]}
    assert second.records[0]['references']['instrument_mapping_sha256']!=first.records[0]['references']['instrument_mapping_sha256']
    assert not any(second.generations.values()) and not any(second.ordinals.values())
    assert json.loads(first.path.read_text())['state']=='INCOMPLETE'
    assert second.status()['state']=='OPEN'


@pytest.mark.parametrize('identity',[None,'','0','bad'])
def test_daily_invalid_identity_is_unknown_without_fallback_or_retries(tmp_path,identity):
    ns=daily_startup(tmp_path);ns['MARKETS']['NIFTY']['futures_security_id']=identity
    ns['start_source_receipt']()
    record=ns['OPERATIONS'].day(AT.date().isoformat())['source_receipt']
    assert record['state']=='UNKNOWN' and record['reason']=='RECEIPT_IDENTITY_UNKNOWN'
    assert ns['SOURCE_RECEIPT'] is None
    ns['MARKETS']['NIFTY']['futures_security_id']='99'
    ns['start_source_receipt']()
    assert ns['SOURCE_RECEIPT'] is None and not list((tmp_path/'data').rglob('*.json'))
    assert record['reason']=='RECEIPT_IDENTITY_UNKNOWN'


def test_interrupted_daily_recording_is_not_resumed_or_replaced(tmp_path):
    ns=daily_startup(tmp_path);ns['start_source_receipt']();r=ns['SOURCE_RECEIPT']
    raw=r.path.read_bytes()
    ns['SOURCE_RECEIPT']=None
    ns['OPERATIONS']=Operations(ns['OPERATIONS'].path,Mock(return_value=True))
    ns['start_source_receipt']();ns['report_source_receipt']()
    record=ns['OPERATIONS'].day(r.day)['source_receipt']
    assert record['state']=='UNKNOWN' and record['reason']=='INTERRUPTED_RECEIPT_RUN'
    assert len(list(r.path.parent.glob('*.json')))==1 and r.path.read_bytes()==raw
    assert review_receipt(r.path,r.root)['status']=='UNKNOWN'
    assert 'INTERRUPTED_RECEIPT_RUN' in ns['OPERATIONS'].sender.call_args.args[0]


def test_existing_unregistered_receipt_is_preserved_without_second_daily_run(tmp_path):
    ns=daily_startup(tmp_path);root=ns['MARKET_DIRS']['NIFTY']['root'];old=receipt(root);old.checkpoint()
    before=old.path.read_bytes();ns['start_source_receipt']()
    assert ns['SOURCE_RECEIPT'] is None and old.path.read_bytes()==before
    assert ns['OPERATIONS'].day(old.day)['source_receipt']['reason']=='EXISTING_RECEIPT_EVIDENCE'


@pytest.mark.parametrize('failure',['operations','receipt'])
def test_daily_durability_failure_does_not_raise_into_session_startup(tmp_path,monkeypatch,failure):
    ns=daily_startup(tmp_path)
    if failure=='operations':ns['OPERATIONS'].save=Mock(side_effect=OSError('synthetic unavailable ledger'))
    else:monkeypatch.setattr(module,'write_durable_json',Mock(side_effect=OSError('synthetic receipt disk failure')))
    ns['start_source_receipt']()
    record=ns['OPERATIONS'].day(AT.date().isoformat())['source_receipt']
    assert record['state']=='UNKNOWN'
    assert ns['SOURCE_RECEIPT'] is None or ns['SOURCE_RECEIPT'].status()['state']=='UNKNOWN'
    assert not list((tmp_path/'data').rglob('*.parquet'))


def test_daily_monitor_announces_start_and_durable_completion_once(tmp_path):
    ns=daily_startup(tmp_path);ns['start_source_receipt']();r=ns['SOURCE_RECEIPT']
    ns['report_source_receipt']();ns['report_source_receipt']()
    assert ns['OPERATIONS'].sender.call_count==1
    end=AT.replace(hour=10,minute=30)
    for s in module.STREAMS:r.track(s,[],end,*r.expected[s])
    ns.update(STOP_EVENT=SimpleNamespace(wait=Mock(side_effect=[False,True])),
        now_ist=lambda:end,IPC_PUBLISHER=None,SESSION_ACTIVE=threading.Event(),operational_report=Mock())
    definitions({'monitor_stale_feeds'},ns);ns['monitor_stale_feeds']()
    assert r.status()['state']=='SEAL'
    assert ns['OPERATIONS'].day(r.day)['source_receipt']['state']=='COMPLETED'
    assert ns['OPERATIONS'].sender.call_count==2
    assert 'independent reconciliation/qualification pending' in ns['OPERATIONS'].sender.call_args.args[0]
    ns['report_source_receipt']();assert ns['OPERATIONS'].sender.call_count==2


def test_completion_notification_waits_for_receipt_durability(tmp_path,monkeypatch):
    ns=daily_startup(tmp_path);ns['start_source_receipt']();r=ns['SOURCE_RECEIPT']
    entered,release=threading.Event(),threading.Event();real=module.write_durable_json
    def blocked(*args):entered.set();assert release.wait(5);real(*args)
    monkeypatch.setattr(module,'write_durable_json',blocked)
    worker=threading.Thread(target=r.checkpoint,kwargs=dict(producers_stopped=True,at=AT.replace(hour=10,minute=30)))
    worker.start();assert entered.wait(5)
    try:
        assert r.sealed and r.status()['state']=='OPEN'
        ns['report_source_receipt']()
        assert ns['OPERATIONS'].sender.call_count==1 and 'STARTED' in ns['OPERATIONS'].sender.call_args.args[0]
    finally:release.set();worker.join(5)
    ns['report_source_receipt']();assert 'COMPLETED' in ns['OPERATIONS'].sender.call_args.args[0]


def test_failed_seal_and_failed_notification_never_claim_completion_or_retry_send(tmp_path,monkeypatch):
    ns=daily_startup(tmp_path);ns['start_source_receipt']();r=ns['SOURCE_RECEIPT']
    ns['OPERATIONS'].sender.return_value=False
    ns['report_source_receipt']();ns['report_source_receipt']()
    assert ns['OPERATIONS'].sender.call_count==1
    monkeypatch.setattr(module,'write_durable_json',Mock(side_effect=OSError('synthetic disk failure')))
    r.checkpoint(producers_stopped=True,at=AT.replace(hour=10,minute=30))
    ns['report_source_receipt']();ns['report_source_receipt']()
    assert r.status()['state']=='UNKNOWN' and ns['OPERATIONS'].sender.call_count==2
    assert all('COMPLETED' not in c.args[0] for c in ns['OPERATIONS'].sender.call_args_list)
    assert 'RECEIPT_PERSISTENCE_FAILED' in ns['OPERATIONS'].sender.call_args.args[0]


def test_automatic_receipt_precedes_actual_session_source_start(tmp_path):
    import time
    ns=daily_startup(tmp_path);stop,active=threading.Event(),threading.Event()
    def sources():
        assert ns['SOURCE_RECEIPT'].status()['state']=='OPEN'
        assert active.is_set()
        stop.set()
    ns.update(wait_for_authenticated_session=lambda:True,_wait_for_session_start=lambda:True,
        reset_session_state=lambda _:None,ensure_access_token_valid=lambda _:True,SESSION_ACTIVE=active,
        time=time,STOP_EVENT=stop,start_session_feed_threads=sources,send_telegram=Mock(),
        session_feed_metrics=lambda _:({},None,None),stop_session_feeds=active.clear,flush_session_writers=Mock(),
        MARKET_CLOSE=AT.replace(hour=15,minute=40).time())
    definitions({'run_one_trading_session'},ns);ns['run_one_trading_session']()
    assert ns['SOURCE_RECEIPT'] and ns['flush_session_writers'].call_count==1


def test_completed_daily_receipt_survives_restart_without_duplicate_or_rewrite(tmp_path):
    ns=daily_startup(tmp_path);ns['start_source_receipt']();r=ns['SOURCE_RECEIPT']
    r.checkpoint(producers_stopped=True,at=AT.replace(hour=10,minute=30))
    ns['report_source_receipt']();before=r.path.read_bytes()
    ns['SOURCE_RECEIPT']=None
    ns['OPERATIONS']=Operations(ns['OPERATIONS'].path,Mock(return_value=True))
    ns['start_source_receipt']();ns['report_source_receipt']()
    assert ns['SOURCE_RECEIPT'] is None and r.path.read_bytes()==before
    assert ns['OPERATIONS'].day(r.day)['source_receipt']['state']=='COMPLETED'
    assert not ns['OPERATIONS'].sender.called and len(list(r.path.parent.glob('*.json')))==1


@pytest.mark.parametrize('setting',['closed','short','legacy','elapsed'])
def test_ineligible_daily_configuration_does_not_shift_the_window(tmp_path,setting):
    ns=daily_startup(tmp_path)
    if setting=='legacy':ns['UNIFIED_ACTIVE']=False
    elif setting=='elapsed':ns['now_ist']=lambda:AT.replace(hour=11)
    else:
        session=session_for(AT,ns['NSE_HOLIDAY_FILE'])
        if setting=='closed':session['status']='CLOSED'
        else:session['close']=AT.replace(hour=10,minute=0)
        ns['session_for']=lambda *args:session
    ns['start_source_receipt']();ns['report_source_receipt']()
    assert ns['SOURCE_RECEIPT'] is None
    assert ns['OPERATIONS'].day(AT.date().isoformat())['source_receipt']['state']=='UNKNOWN'
    assert 'UNKNOWN' in ns['OPERATIONS'].sender.call_args.args[0]
