"""Synthetic only: real SDK parser and AST-extracted collector; no live config."""
import asyncio
from datetime import datetime, timezone, timedelta
from itertools import count
import json
from pathlib import Path
from queue import Full
import struct
import threading
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from dhanhq import FullDepth

from collectors.depth_provenance import DepthProvenance, Limits, restore
from collectors.unified_market import validate_depth_frame
from tests.unified_reliability_test import definitions
from tests.unified_golden_test import contracts
from tools.research.depth_provenance_compare import compare, equal

AT = datetime(2026, 10, 25, 9, 20, tzinfo=timezone(timedelta(hours=5, minutes=30)))


def packet(side='Bid', values=None, sid=99):
    values = values or [(100-i*.1 if side == 'Bid' else 101+i*.1, 10, 1) for i in range(200)]
    body = b''.join(struct.pack('<dII', *row) for row in values)
    return struct.pack('<hBBiI', 12+len(body), 41 if side == 'Bid' else 51, 2, sid, len(values))+body


def capture(tmp_path, **kwargs):
    return DepthProvenance(tmp_path/'diagnostic', 99, enabled=True, **kwargs).start()


def harness(observer=None):
    primary = []
    class Queue:
        def put(self, item, timeout):
            primary.append(item)
    ns = dict(FullDepth=FullDepth, UNIFIED_ACTIVE=True, validate_depth_frame=validate_depth_frame,
              asyncio=asyncio, FEED_RECEIVE_TIMEOUT_SECONDS=.1,
              # Deterministic budget clock for correctness; benchmark uses real time.
              time=SimpleNamespace(monotonic_ns=lambda:0),
              DEPTH_PROVENANCE=observer, Full=Full, send_throttled_error=lambda *a:None)
    definitions({'SilentFullDepth', 'depth_provenance_call', 'safe_queue_put'}, ns)
    feed = object.__new__(ns['SilentFullDepth'])
    feed.depth_level = 200
    feed.loop = asyncio.new_event_loop()
    feed.ws = SimpleNamespace(recv=AsyncMock(return_value=packet()+packet('Ask')))
    normalizer = contracts()
    return ns, feed, normalizer, Queue(), primary


def step(h, received=AT, queue=None):
    ns, feed, normalizer, primary_queue, primary = h
    update = feed.get_data()
    token = getattr(feed, '_depth_provenance_packet', None)
    ns['depth_provenance_call']('normalizing', token, received, 'NIFTY', 99)
    rows = normalizer['normalize_depth_response'](update, received, 'NIFTY')
    ns['depth_provenance_call']('normalized', token, rows)
    ns['safe_queue_put'](queue or primary_queue, rows, 'depth_nifty')
    return update, rows


def bundle(observer):
    assert observer.close()
    return [restore(json.loads(l)) for l in (observer.output_dir/'capture.jsonl').read_text().splitlines()]


def test_default_off_no_io_no_thread_or_activation(tmp_path):
    observer = DepthProvenance(tmp_path/'unused')
    assert observer.start() is observer and observer.thread is None and not observer.active
    assert not (tmp_path/'unused').exists()
    h = harness()
    try:
        update, rows = step(h)
        assert update['type'] == 'Bid' and len(rows) == 200
        assert not hasattr(h[1], '_depth_provenance_frame')
    finally:
        h[1].loop.close()
    import ast
    tree = ast.parse(Path('collectors/dhan_depth_collector.py').read_text(encoding='utf-8'))
    assert not any(isinstance(n, ast.Call) and isinstance(n.func, ast.Name) and n.func.id == 'arm_depth_provenance'
                   for n in ast.walk(tree))


def test_real_sdk_stacked_sides_keep_message_offset_and_receipt(tmp_path):
    observer = capture(tmp_path)
    h = harness(observer)
    try:
        before = packet()+packet('Ask')
        h[1].ws.recv = AsyncMock(return_value=before)
        first, rows1 = step(h)
        time.sleep(.003)
        second, rows2 = step(h, AT+timedelta(microseconds=1234))
        assert h[1].ws.recv.await_count == 1
        assert first['type'] == 'Bid' and second['type'] == 'Ask'
        assert rows1[0]['received_at'] == AT
        assert rows2[0]['received_at'] == AT+timedelta(microseconds=1234)
        records = bundle(observer)
        sides = [r for r in records if r['kind'] == 'side']
        assert len(sides) == 2
        assert sides[0]['message_id'] == sides[1]['message_id']
        assert [r['offset'] for r in sides] == [0, len(packet())]
        assert sides[1]['decode_start_ns'] > sides[0]['decode_end_ns']
        assert all(r['queue_outcome'] == 'ACCEPTED' for r in sides)
        assert before == packet()+packet('Ask')
    finally:
        h[1].loop.close()


def test_separate_messages_and_default_primary_rows_equal(tmp_path):
    enabled = harness(capture(tmp_path)); disabled = harness()
    try:
        for h in (disabled, enabled):
            h[1].ws.recv = AsyncMock(side_effect=[packet(),packet('Ask')])
            step(h); step(h)
        assert enabled[4] == disabled[4]
        records = bundle(enabled[0]['DEPTH_PROVENANCE'])
        assert len([r for r in records if r['kind'] == 'message']) == 2
    finally:
        enabled[1].loop.close();disabled[1].loop.close()


def test_original_parquet_contract_and_split_packet_roundtrip(tmp_path):
    observer = capture(tmp_path);h = harness(observer)
    try:
        _, rows = step(h)
        bundle(observer)
        import pandas as pd
        a,b = tmp_path/'a.parquet',tmp_path/'b.parquet'
        pd.DataFrame(rows[:77]).to_parquet(a,index=False)
        pd.DataFrame(rows[77:]).to_parquet(b,index=False)
        result = compare(observer.output_dir/'capture.jsonl',[a,b],flushed=True)
        side = result['sides'][0]
        assert side['websocket_to_sdk'] == side['sdk_to_normalizer'] == side['persistence'] == 'MATCH'
        assert not result['capture_complete']  # manual stop and unread buffered ASK
        assert result['source_qualification'] == 'NOT_GRANTED'
        wrong = compare(observer.output_dir/'capture.jsonl',[b,a],flushed=True)
        assert wrong['sides'][0]['persistence'] == 'QUEUE_OR_PERSISTENCE_DIFFERENCE'
    finally:h[1].loop.close()


def test_duplicates_and_zero_quantity_preserved_at_every_stage(tmp_path):
    vals=[(100-i*.1,10,1) for i in range(200)]
    vals[1]=vals[0];vals[199]=(80.1,0,1)
    observer=capture(tmp_path);h=harness(observer)
    try:
        h[1].ws.recv=AsyncMock(return_value=packet(values=vals))
        _,rows=step(h);bundle(observer)
        target=tmp_path/'primary';h[2]['write_rows_to_chunk'](rows,target,'depth200')
        report=compare(observer.output_dir/'capture.jsonl',list(target.rglob('*.parquet')),flushed=True)
        side=report['sides'][0]
        assert side['persistence']=='MATCH' and side['websocket_to_sdk']=='MATCH'
        assert set(side['intrinsic'])=={'DUPLICATE_POSITIVE_PRICE','PRICE_ORDER_VIOLATION','INVALID_LEVEL_VALUES'}
        assert rows[0]['price']==rows[1]['price'] and rows[-1]['quantity']==0
    finally:h[1].loop.close()


@pytest.mark.parametrize('kind', ['FULL','ERROR'])
def test_primary_queue_outcomes_recorded_without_changing_exceptions(tmp_path,kind):
    class BadQueue:
        def put(self,*a,**kw):
            if kind=='FULL':raise Full()
            raise RuntimeError('synthetic')
    observer=capture(tmp_path);h=harness(observer)
    try:
        if kind=='ERROR':
            with pytest.raises(RuntimeError):step(h,queue=BadQueue())
        else:step(h,queue=BadQueue())
        records=bundle(observer)
        assert next(r for r in records if r['kind']=='side')['queue_outcome']==kind
        assert compare(observer.output_dir/'capture.jsonl')['sides'][0]['persistence']=='NOT_ENQUEUED'
    finally:h[1].loop.close()


def test_worker_failure_isolated_and_no_exception_text_captured(tmp_path,monkeypatch):
    def fail(*args,**kwargs):raise IOError('token=SECRET')
    monkeypatch.setattr(DepthProvenance,'_write',fail)
    observer=capture(tmp_path)
    assert observer.done.wait(1) and observer.error=='DIAGNOSTIC_WORKER_ERROR'
    h=harness(observer)
    try:
        _,rows=step(h)
        assert len(rows)==200 and len(h[4])==1
        assert b'SECRET' not in (observer.output_dir/'capture.jsonl').read_bytes()
        assert observer.held==0
    finally:h[1].loop.close()


def test_callback_does_not_encode_hash_or_write(tmp_path,monkeypatch):
    observer=capture(tmp_path);h=harness(observer)
    import collectors.depth_provenance as mod
    original=mod.json.dumps
    def checked(value,**kwargs):
        assert threading.current_thread() is not threading.main_thread()
        return original(value,**kwargs)
    monkeypatch.setattr(mod.json,'dumps',checked)
    try:
        step(h);bundle(observer)
        assert observer.error is None
    finally:h[1].loop.close()


def test_redaction_and_raw_payload_allowlist(tmp_path):
    observer=capture(tmp_path);h=harness(observer)
    original=h[1].process_data
    def parse(data):
        r=original(data);r['access_token']='SECRET';r['account']={'id':'SECRET'};return r
    h[1].process_data=parse
    try:
        step(h);bundle(observer)
        assert b'SECRET' not in (observer.output_dir/'capture.jsonl').read_bytes()
        observer.stop('token=SECRET')
    finally:h[1].loop.close()


@pytest.mark.parametrize('data',[b'token=SECRET and non-market bytes',packet(sid=123),packet()+b'bad'])
def test_unrecognized_payload_never_retained(tmp_path,data):
    observer=capture(tmp_path)
    assert observer.received(data,object()) is None
    bundle(observer)
    body=(observer.output_dir/'capture.jsonl').read_bytes()
    assert b'SECRET' not in body and not any(r['kind']=='message' for r in map(json.loads,body.splitlines()))


def test_reconnect_and_one_shot(tmp_path):
    observer=capture(tmp_path)
    assert observer.received(packet(),object()) is not None
    assert observer.received(packet(),object()) is None
    assert observer.reason=='RECONNECT'
    bundle(observer)
    with pytest.raises(ValueError):observer.start()


def test_mid_buffer_origin_is_unknown_not_fabricated(tmp_path):
    observer=capture(tmp_path);h=harness(observer)
    try:
        h[1]._remaining_data=packet('Ask')
        update,rows=step(h)
        assert len(rows)==200 and update['type']=='Ask'
        assert observer.reason=='BUFFER_ORIGIN_MISSING'
        bundle(observer)
    finally:h[1].loop.close()


def test_side_cap_finishes_last_side_queue_outcome(tmp_path):
    observer=capture(tmp_path,limits=Limits(sides=1));h=harness(observer)
    try:
        step(h);records=bundle(observer)
        assert observer.reason=='SIDE_CAP' and observer.sides==1
        assert next(r for r in records if r['kind']=='side')['queue_outcome']=='ACCEPTED'
        step(h);assert observer.sides==1 and len(h[4])==2
    finally:h[1].loop.close()


def test_record_cap_counts_header_footer(tmp_path):
    observer=capture(tmp_path,limits=Limits(records=3));h=harness(observer)
    try:
        step(h);records=bundle(observer)
        assert observer.reason=='RECORD_CAP' and len(records)<=3
    finally:h[1].loop.close()


@pytest.mark.parametrize('field,value',[('output_bytes',4096),('record_bytes',2048),('message_bytes',100)])
def test_byte_and_payload_caps_do_not_change_primary(tmp_path,field,value):
    observer=capture(tmp_path,limits=Limits(**{field:value}));h=harness(observer)
    try:
        _,rows=step(h);bundle(observer)
        assert len(rows)==200 and observer.reason in ('OUTPUT_CAP','MESSAGE_SIZE_OR_TYPE','INFLIGHT_OUTPUT_CAP')
        assert (observer.output_dir/'capture.jsonl').stat().st_size<=observer.limits.output_bytes
    finally:h[1].loop.close()


def test_bounded_queue_including_worker_reservations(tmp_path,monkeypatch):
    release=threading.Event();entered=threading.Event();write=DepthProvenance._write
    def blocked(self,stream,record,**kw):
        if record['kind']=='header':entered.set();release.wait(1)
        return write(self,stream,record,**kw)
    monkeypatch.setattr(DepthProvenance,'_write',blocked)
    observer=capture(tmp_path,limits=Limits(slots=1));assert entered.wait(1)
    h=harness(observer)
    try:
        step(h)
        assert observer.reason=='DIAGNOSTIC_QUEUE_FULL' and observer.high_water==1
    finally:
        release.set();bundle(observer);h[1].loop.close()
    assert observer.held==0


def test_timer_stops_even_without_new_market_callbacks(tmp_path):
    observer=capture(tmp_path,limits=Limits(seconds=.02))
    assert observer.done.wait(1)
    assert not observer.active and observer.reason=='WINDOW_COMPLETE'
    assert (observer.output_dir/'capture.jsonl').stat().st_size<observer.limits.output_bytes


def test_bounds_cannot_be_increased_and_primary_roots_forbidden(tmp_path):
    for field,value in [('seconds',601),('sides',6001),('slots',33),('records',20001),('output_bytes',128*1024**2+1)]:
        with pytest.raises(ValueError):Limits(**{field:value})
    with pytest.raises(ValueError):DepthProvenance(tmp_path/'data'/'capture',99,enabled=True,forbidden_roots=[tmp_path/'data']).start()


def test_nonfinite_float_snapshot_is_lossless_and_not_json_nan(tmp_path):
    observer=capture(tmp_path);h=harness(observer)
    values=[(float('nan'),10,1)]
    try:
        h[1].ws.recv=AsyncMock(return_value=packet(values=values))
        step(h);bundle(observer)
        text=(observer.output_dir/'capture.jsonl').read_text()
        assert 'NaN' not in text and 'f64_bits' in text
        report=compare(observer.output_dir/'capture.jsonl')
        assert report['sides'][0]['websocket_to_sdk']=='MATCH'
    finally:h[1].loop.close()


def test_missing_parquet_is_pending_unless_normal_flush_established(tmp_path):
    observer=capture(tmp_path);h=harness(observer)
    try:
        step(h);bundle(observer)
        path=observer.output_dir/'capture.jsonl'
        assert compare(path)['sides'][0]['persistence']=='PENDING_OR_UNRESOLVED'
        assert compare(path,flushed=True)['sides'][0]['persistence']=='MISSING_AFTER_REPORTED_FLUSH'
    finally:h[1].loop.close()


def test_sdk_and_collector_mutations_are_separate_boundaries(tmp_path):
    observer=capture(tmp_path);h=harness(observer)
    original=h[1].process_data
    def changed(data):
        r=original(data);r['depth'][0]['quantity']=123;return r
    h[1].process_data=changed
    try:
        step(h);bundle(observer)
        report=compare(observer.output_dir/'capture.jsonl')
        assert report['sides'][0]['first_transform_difference']=='SDK_OR_WRAPPER'
        assert report['sides'][0]['sdk_to_normalizer']=='MATCH'
    finally:h[1].loop.close()


def test_diagnostic_hook_exception_cannot_escape_primary(tmp_path):
    observer=capture(tmp_path);h=harness(observer)
    def fail(*args):raise RuntimeError('SECRET')
    observer.normalizing=fail
    try:
        _,rows=step(h);bundle(observer)
        assert len(rows)==200 and observer.reason.startswith('INFLIGHT_HOOK_ERROR')
        assert b'SECRET' not in (observer.output_dir/'capture.jsonl').read_bytes()
    finally:h[1].loop.close()


def test_hook_budget_disarms_without_altering_primary(tmp_path):
    observer=capture(tmp_path);h=harness(observer)
    ticks=iter((0,3_000_000))
    h[0]['time']=SimpleNamespace(monotonic_ns=lambda:next(ticks))
    try:
        _,rows=step(h)
        bundle(observer)
        assert len(rows)==200 and observer.reason=='HOOK_BUDGET'
    finally:h[1].loop.close()


def test_collector_transformation_difference_is_not_an_sdk_difference(tmp_path):
    observer=capture(tmp_path);h=harness(observer)
    original=h[2]['normalize_depth_response']
    def changed(*a):
        rows=original(*a);rows[0]['quantity']+=1;return rows
    h[2]['normalize_depth_response']=changed
    try:
        step(h);bundle(observer)
        r=compare(observer.output_dir/'capture.jsonl')['sides'][0]
        assert r['websocket_to_sdk']=='MATCH' and r['first_transform_difference']=='COLLECTOR_NORMALIZATION'
    finally:h[1].loop.close()


def test_sdk_missing_identity_is_retained_then_disarmed(tmp_path):
    observer=capture(tmp_path);h=harness(observer);original=h[1].process_data
    def changed(data):
        r=original(data);r['security_id']=None;return r
    h[1].process_data=changed
    try:
        step(h);bundle(observer)
        assert observer.reason=='COLLECTOR_IDENTITY'
        side=compare(observer.output_dir/'capture.jsonl')['sides'][0]
        assert side['first_transform_difference']=='SDK_OR_WRAPPER'
    finally:h[1].loop.close()


def test_message_packet_limit_is_passive(tmp_path):
    observer=capture(tmp_path)
    assert observer.received(packet(values=[(100,10,1)])*33,object()) is None
    assert observer.reason=='MESSAGE_PACKET_CAP'
    bundle(observer)


def test_unsupported_sdk_value_redacted_without_repr(tmp_path):
    observer=capture(tmp_path);h=harness(observer);original=h[1].process_data
    def changed(data):
        r=original(data);r['depth'][0]['price']='token=SECRET';return r
    h[1].process_data=changed
    try:
        step(h);bundle(observer)
        assert 'HOOK_ERROR' in observer.reason
        assert b'SECRET' not in (observer.output_dir/'capture.jsonl').read_bytes()
    finally:h[1].loop.close()


def test_thread_start_failure_is_an_inert_diagnostic(tmp_path,monkeypatch):
    def fail(*args):raise RuntimeError('SECRET')
    monkeypatch.setattr(threading.Thread,'start',fail)
    observer=capture(tmp_path)
    assert observer.error=='DIAGNOSTIC_WORKER_START_ERROR' and not observer.active
    assert observer.close() and observer.thread is None
    h=harness(observer)
    try:
        _,rows=step(h)
        assert len(rows)==200 and len(h[4])==1
    finally:h[1].loop.close()


def test_configure_default_off_and_no_process_rearm(tmp_path):
    ns=dict(__package__='collectors',DEPTH_PROVENANCE=None,DEPTH_PROVENANCE_USED=False,
            DATA_ROOT=tmp_path/'primary',BASE_DIR=tmp_path)
    definitions({'arm_depth_provenance'},ns)
    assert ns['arm_depth_provenance']() is None and not ns['DEPTH_PROVENANCE_USED']
    observer=ns['arm_depth_provenance'](tmp_path/'capture',99,enabled=True)
    assert observer.active and ns['DEPTH_PROVENANCE'] is observer
    observer.close()
    with pytest.raises(ValueError):ns['arm_depth_provenance'](tmp_path/'again',99,enabled=True)
    assert not (tmp_path/'again').exists()


def test_finite_encoder_does_not_prescan_vectors(monkeypatch):
    import io
    import collectors.depth_provenance as module
    def forbidden(*args):raise AssertionError('Unnecessary finite-vector scan')
    monkeypatch.setattr(module.math,'isfinite',forbidden)
    record=dict(kind='side',received_at=AT,normalized_header=None,
                sdk_vector=((100.0,10,1),(100.0,0,0)),normalized_vector=((1,100.0,10,1),))
    stream=io.BytesIO();observer=DepthProvenance()
    assert observer._write(stream,record)
    expected=dict(record,received_at=AT.isoformat())
    assert stream.getvalue()==(json.dumps(expected,allow_nan=False,separators=(',',':'))+'\n').encode()
    assert record['received_at'] is AT  # worker formatting does not mutate the snapshot


@pytest.mark.parametrize('bits',['010000000000f87f','000000000000f07f','000000000000f0ff'])
def test_encoder_fallback_preserves_exact_nonfinite_bits(bits):
    import io
    from collectors.depth_provenance import _json_value
    number=struct.unpack('<d',bytes.fromhex(bits))[0]
    record=dict(kind='side',received_at=AT,normalized_header=('NIFTY',1,AT,99,'Bid'),
                sdk_vector=((number,0,1),),normalized_vector=((1,number,0,1),))
    stream=io.BytesIO();observer=DepthProvenance()
    assert observer._write(stream,record)
    assert stream.getvalue()==(json.dumps(_json_value(record),allow_nan=False,separators=(',',':'))+'\n').encode()
    restored=restore(json.loads(stream.getvalue()))
    assert struct.pack('<d',restored['sdk_vector'][0][0]).hex()==bits


def test_paired_benchmark_has_equal_samples_and_bounded_primary_audit(tmp_path,monkeypatch):
    from tools.research import depth_provenance_benchmark as benchmark
    # Correctness fixture only: OS preemption must not make the expected pair
    # count random. Real benchmark commands keep the unchanged wall watchdog.
    monkeypatch.setattr(benchmark,'time',SimpleNamespace(monotonic_ns=lambda:0,
        perf_counter_ns=time.perf_counter_ns,thread_time_ns=time.thread_time_ns,sleep=time.sleep))
    result=benchmark.run(tmp_path/'paired',samples=4,pause_s=0)
    samples=json.loads((tmp_path/'paired/samples.json').read_text())['pairs']
    assert sorted(p['order'] for p in samples)==['DE','DE','ED','ED']
    assert result['disabled']['wall']['n']==result['enabled']['wall']['n']==4
    assert result['rows_equal'] and result['updates_equal'] and result['audit_parquet_identical']
    assert result['ws_receives_per_arm']=={'False':2,'True':2}
    assert result['primary_rows_per_arm']==800 and result['audit_rows_per_arm']==400
    assert result['requested_not_retained']==4-result['retained_side_records']
    assert not result['capture_complete']  # manual end is not a session certificate
    assert result['memory']['before']['rss']>0


NORMALIZER_ORDER=('safe_float','safe_int','json_safe','extract_dict','get_first','normalize_depth_response')


def normalizer_fixture(order=NORMALIZER_ORDER,style='block'):
    if style=='inline':return '\n'.join(f'def {name}(value=None): return value' for name in order)+'\n'
    if style=='multiline':return '\n'.join(f'def {name}(\n    value=None,\n):\n    return value\n'for name in order)
    indent='\t' if style=='tabs'else'    '
    return '\n'.join(f'def {name}(value=None):\n{indent}return value\n'for name in order)


@pytest.mark.parametrize('style',['block','inline','multiline','tabs','crlf','noise','nested'])
def test_runtime_digest_matches_independent_reference(style):
    from collectors.depth_provenance import runtime_normalizer_digest,normalizer_digest
    source=normalizer_fixture(style=style)
    if style=='crlf':source=source.replace('\n','\r\n')
    if style=='noise':source='"""def safe_float(fake): pass\n"""\n# def safe_int(fake): pass\n'+source
    if style=='nested':source=source.replace('    return value','    @wrapper\n    def inner():\n        return "def safe_int(fake): pass"\n    return value',1)
    assert runtime_normalizer_digest(source)==normalizer_digest(source)


def test_runtime_digest_current_source_order_and_body_changes():
    from collectors.depth_provenance import runtime_normalizer_digest,normalizer_digest
    source=Path('collectors/dhan_depth_collector.py').read_text(encoding='utf-8')
    original=normalizer_digest(source)
    assert runtime_normalizer_digest(source)==original
    modified=source.replace('return float(value)','return float(value) + 1',1)
    assert modified!=source
    assert runtime_normalizer_digest(modified)==normalizer_digest(modified)!=original
    ordered=normalizer_fixture();reversed_source=normalizer_fixture(tuple(reversed(NORMALIZER_ORDER)))
    assert runtime_normalizer_digest(reversed_source)==normalizer_digest(reversed_source)
    assert runtime_normalizer_digest(ordered)!=runtime_normalizer_digest(reversed_source)


@pytest.mark.parametrize('change',[
    lambda s:s.replace('def safe_float','@decorator\ndef safe_float',1),
    lambda s:s.replace('def safe_float','async def safe_float',1),
    lambda s:s+'\ndef safe_float(value): return value\n',
    lambda s:s.replace('def safe_float','def safe_int',1),
    lambda s:s.replace('def safe_float','@wrapper(\n    flag=True,\n)\ndef safe_float',1),
    lambda s:s.replace('def safe_float','def renamed',1),
    lambda s:s.replace('def safe_float(value=None):\n    return value',
        'if enabled:\n    def safe_float(value=None):\n        return value',1),
    lambda s:s+'\nclass Holder:\n    def safe_float(self): pass\n',
    lambda s:s+'\nclass safe_float: pass\n',
    lambda s:s+'\nsafe_float = replacement\n',
    lambda s:s.replace('def safe_float(value=None):','def safe_float(:',1),
    lambda s:s+'\n"""unterminated',
])
def test_runtime_digest_rejects_unsupported_or_ambiguous_definitions(change):
    from collectors.depth_provenance import runtime_normalizer_digest
    with pytest.raises(ValueError):runtime_normalizer_digest(change(normalizer_fixture()))


def test_runtime_extraction_bounds_and_no_whole_module_ast(monkeypatch):
    import collectors.depth_provenance as module
    source=Path('collectors/dhan_depth_collector.py').read_text(encoding='utf-8')
    expected=module.normalizer_digest(source)
    original=module.ast.parse;lengths=[]
    def small_only(fragment,*args,**kwargs):
        lengths.append(len(fragment));assert len(fragment)<=module.FINGERPRINT_TEXT_CHARS
        return original(fragment,*args,**kwargs)
    def forbidden(*args):raise AssertionError('Runtime used full-module reference')
    with monkeypatch.context() as patch:
        patch.setattr(module.ast,'parse',small_only)
        patch.setattr(module,'normalizer_tree',forbidden)
        patch.setattr(module,'normalizer_digest',forbidden)
        assert module.runtime_normalizer_digest(source)==expected
    assert len(lengths)==6
    assert module.normalizer_digest(source)==expected  # reference remains independent
    with pytest.raises(ValueError):module.runtime_normalizer_digest('x'*(module.FINGERPRINT_SOURCE_BYTES+1))
    huge=normalizer_fixture().replace('return value','return '+repr('x'*module.FINGERPRINT_TEXT_CHARS),1)
    with pytest.raises(ValueError):module.runtime_normalizer_digest(huge)
    tokens=normalizer_fixture().replace('return value','return '+('value+'*3000)+'value',1)
    with pytest.raises(ValueError):module.runtime_normalizer_digest(tokens)


def test_start_records_reference_digest_and_original_file_hashes(tmp_path):
    import hashlib,inspect,importlib.metadata
    import collectors.depth_provenance as module
    observer=capture(tmp_path)
    records=bundle(observer);header=records[0]
    collector=Path('collectors/dhan_depth_collector.py').read_bytes()
    assert header['normalizer_sha256']==module.normalizer_digest(collector.decode('utf-8'))
    assert header['collector_sha256']==hashlib.sha256(collector).hexdigest()
    assert header['diagnostic_sha256']==hashlib.sha256(Path(module.__file__).read_bytes()).hexdigest()
    assert header['fulldepth_sha256']==hashlib.sha256(Path(inspect.getfile(FullDepth)).read_bytes()).hexdigest()
    assert header['sdk_version']==importlib.metadata.version('dhanhq')


def test_fingerprint_failure_never_arms_or_changes_primary(tmp_path,monkeypatch):
    import collectors.depth_provenance as module
    def fail(*args):raise ValueError('Invalid fingerprint')
    monkeypatch.setattr(module,'runtime_normalizer_digest',fail)
    observer=DepthProvenance(tmp_path/'failed',99,enabled=True)
    with pytest.raises(ValueError):observer.start()
    assert not observer.active and observer.thread is None and observer.used
    assert not (observer.output_dir/'capture.jsonl').exists()
    h=harness(observer)
    try:
        _,rows=step(h)
        assert len(rows)==200 and len(h[4])==1
    finally:h[1].loop.close()


def test_start_bounds_source_read_before_parsing(tmp_path,monkeypatch):
    import collectors.depth_provenance as module
    (tmp_path/'dhan_depth_collector.py').write_bytes(b'x'*(module.FINGERPRINT_SOURCE_BYTES+1))
    monkeypatch.setattr(module,'__file__',str(tmp_path/'depth_provenance.py'))
    observer=DepthProvenance(tmp_path/'oversized',99,enabled=True)
    with pytest.raises(ValueError):observer.start()
    assert not observer.active and observer.thread is None


def test_cold_memory_fixture_refuses_a_warm_diagnostic_module(tmp_path):
    from tools.research.depth_provenance_benchmark import memory_pressure
    with pytest.raises(ValueError,match='fresh process'):memory_pressure(tmp_path/'warm')
    assert not (tmp_path/'warm').exists()


@pytest.mark.parametrize('nonfinite',[False,True])
def test_memory_fixture_vectors_match_real_sdk(nonfinite):
    from tools.research.depth_provenance_benchmark import _memory_packet
    raw,expected=_memory_packet(nonfinite=nonfinite)
    h=harness()
    try:
        h[1].ws.recv=AsyncMock(return_value=raw)
        actual=h[1].get_data()
        assert actual['security_id']==expected['security_id']
        assert actual['exchange_segment']==expected['exchange_segment']
        assert actual['type']==expected['type']
        assert all(equal([r['price'],r['quantity'],r['orders']],
                         [e['price'],e['quantity'],e['orders']])for r,e in zip(actual['depth'],expected['depth']))
        assert len(actual['depth'])==len(expected['depth'])==200
    finally:h[1].loop.close()
