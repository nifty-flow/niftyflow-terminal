"""Synthetic counter/state regressions; no archives, credentials or services."""
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

import pytest

from backend.engine import TradeEngine
from backend.amt_context_engine import AMTContextEngineV1
from backend.amt_session_recovery import restore_current_session
from backend.local_amt_recovery import recover_local_amt
from backend.replay_engine import normalize_futures_packet, ReplayEngineV1
from backend.feature_engine import UnifiedFeatureEngineV1
from backend.setup_engine import SetupEngineV1

BASE = int(datetime(2030, 1, 7, 9, 15, tzinfo=timezone(timedelta(hours=5, minutes=30))).timestamp()*1000)


def packet(volume, offset=0, **extra):
    return dict(ltp=100.5, ltq=15, ltt=1, volume=volume,
                best_bid_price=100, best_ask_price=100.5,
                security_id='99', exchange_segment=2,
                __replay_timestamp_ms=BASE+offset, **extra)


def test_monotone_and_repeated_ltq_do_not_invent_executions():
    engine = TradeEngine()
    rows = [engine.apply(packet(v, i*100)) for i,v in enumerate([100,100,115])]
    assert [r['volume_delta'] for r in rows] == [0,0,15]
    assert all(r['volume_status'] == 'CONSISTENT' for r in rows)
    assert engine.cvd == 15


@pytest.mark.parametrize('middle', [None, 'bad', -1, float('nan'), float('inf')])
def test_missing_counter_does_not_become_zero_or_recover(middle):
    engine = TradeEngine()
    engine.apply(packet(100))
    bad = engine.apply(packet(middle, 100))
    final = engine.apply(packet(110, 200))
    assert bad['volume'] is None and bad['volume_delta'] is None
    assert final['volume_delta'] == 10  # Diagnostic difference, not qualified activity.
    assert final['volume_status'] == 'UNKNOWN'
    assert engine.last_flow_event is None and engine.cvd == 0


def test_decrease_excludes_crossing_packet_then_recovers_local_flow():
    engine = TradeEngine(); amt = AMTContextEngineV1()
    rows = [engine.apply(packet(v,i*100)) for i,v in enumerate([100,90,105,120])]
    for row in rows: amt.on_trade(row)
    assert [r['volume_delta'] for r in rows] == [0,0,15,15]
    assert rows[-1]['volume_status'] == 'UNKNOWN'
    assert rows[1]['flow_segment_boundary'] is True
    assert rows[1]['eligible_volume_delta'] == 0
    assert rows[2]['flow_segment_status'] == 'BASELINE'
    assert rows[2]['eligible_volume_delta'] == 0
    assert rows[3]['flow_segment_status'] == 'ELIGIBLE'
    assert engine.last_flow_event is not None and engine.cvd == 15
    context = amt.context()
    assert context['volume_status'] == 'UNKNOWN'
    assert context['session_coverage'] != 'OPEN_ANCHORED'
    assert context['vpoc'] is None and context['vwap'] is None


def test_gap_crossing_increment_is_unallocated_and_multiple_segments_recover():
    engine = TradeEngine()
    rows = [engine.apply(packet(v, offset)) for offset, v in
            [(0, 100), (3000, 150), (3100, 165), (6200, 200), (6300, 215)]]
    assert [r['eligible_volume_delta'] for r in rows] == [0, 0, 15, 0, 15]
    assert rows[-1]['unallocated_volume'] == 85
    assert rows[-1]['volume_gap_count'] == 2
    assert rows[-1]['volume_status'] == 'UNKNOWN'
    assert rows[-1]['flow_segment_status'] == 'ELIGIBLE'
    assert engine.estimated_buy == 30


def test_repeated_counter_decreases_never_reuse_anomalous_increment():
    engine = TradeEngine()
    rows = [engine.apply(packet(v, i*100)) for i,v in
            enumerate([100, 90, 105, 95, 110, 125])]
    assert [r['eligible_volume_delta'] for r in rows] == [0, 0, 0, 0, 0, 15]
    assert rows[-1]['counter_decrease_count'] == 2
    assert rows[-1]['flow_segment_id'] == 5
    assert rows[-1]['volume_status'] == 'UNKNOWN'


def test_replay_approximate_profile_keeps_strict_levels_unavailable():
    trade = TradeEngine()
    strict = AMTContextEngineV1()
    approximate = AMTContextEngineV1(approximate_profile=True)
    for offset, volume, price in [(0, 100, 100.5), (3000, 150, 100.5),
                                  (3100, 165, 101.0), (3200, 180, 101.0)]:
        row = trade.apply({**packet(volume, offset), 'ltp':price,
                           'best_ask_price':price})
        strict_context = strict.on_trade(row)
        approximate_context = approximate.on_trade(row)
    strict_context = strict.context(BASE+6000)
    approximate_context = approximate.context(BASE+6000)
    assert strict_context['vah'] is None and strict_context['vpoc'] is None
    assert approximate_context['profile_quality'] == 'REPLAY_APPROXIMATE_PARTIAL'
    assert approximate_context['volume_status'] == 'UNKNOWN'
    assert approximate_context['profile_volume'] == 30
    assert approximate_context['unallocated_volume'] == 50
    assert all(approximate_context[k] is not None for k in ('vah','val','vpoc','vwap'))


def test_feature_quality_keeps_session_and_segment_separate():
    trade=TradeEngine(); feature=UnifiedFeatureEngineV1(); amt=AMTContextEngineV1()
    for offset, volume in [(0,100),(3000,150),(3100,165),(3200,180)]:
        row=trade.apply(packet(volume,offset))
        feature.on_trade(row)
        feature.update_context(amt_5m=amt.on_trade(row))
    strict=feature.snapshot(BASE+3200,record=False)
    segment=feature.snapshot(BASE+3200,record=False,segment_evidence=True)
    assert strict['data_quality']['volume_status']=='UNKNOWN'
    assert segment['data_quality']['volume_status']=='UNKNOWN'
    assert segment['data_quality']['flow_segment_status']=='ELIGIBLE'
    assert segment['data_quality']['unallocated_volume']==50
    assert strict['availability']['flow'] is False
    assert segment['delta']==15


def test_normalizer_preserves_missing_counter():
    row = dict(received_at=BASE, ltp=100.5, ltq=15, volume=None)
    assert normalize_futures_packet(row,Counter())[1]['volume'] is None


def test_unknown_quantity_reaches_feature_and_setup_consumers():
    trade = TradeEngine(); feature = UnifiedFeatureEngineV1()
    for i,v in enumerate([100,90,105]):
        feature.on_trade(trade.apply(packet(v,i*100)))
    state = feature.snapshot(BASE+200,record=False)
    assert state['data_quality']['volume_status'] == 'UNKNOWN'
    assert state['data_quality']['source_status']['flow'] == 'UNKNOWN'
    assert not state['availability']['flow']
    assert state['flow_imbalance'] is None
    assert state['flow_features']['latest_packet']['status'] == 'VOLUME_LINEAGE_UNKNOWN'
    assert 'VOLUME_LINEAGE_UNKNOWN' in SetupEngineV1().on_market_state(state)['blocking_reasons']


def test_reversed_observation_taints_without_rewinding_dependent_state():
    trade = TradeEngine(); feature = UnifiedFeatureEngineV1(); amt = AMTContextEngineV1()
    for offset,v in [(0,100),(200,115),(100,120)]:
        row = trade.apply(packet(v,offset))
        feature.on_trade(row); amt.on_trade(row)
    state = feature.snapshot(BASE+200,record=False)
    assert state['data_quality']['volume_status'] == 'UNKNOWN'
    assert state['source_timestamps_ms']['flow'] == BASE+200
    assert amt.context()['volume_status'] == 'UNKNOWN'


@pytest.mark.parametrize('boundary', ['gap','session','identity'])
def test_unreset_boundary_never_produces_qualified_flow(boundary):
    engine = TradeEngine(); engine.apply(packet(100))
    row = packet(150,{'gap':2501,'session':86400000,'identity':100}[boundary])
    if boundary == 'identity': row['security_id'] = '100'
    result = engine.apply(row)
    assert result['volume_delta'] == 50
    assert result['volume_status'] == 'UNKNOWN'
    assert engine.last_flow_event is None


def test_november_20_observed_gap_keeps_unallocated_volume_out_of_profile():
    # 09:15:31.683 -> 09:15:35.247 IST: the recorded counter rose by 3,575
    # across a 3,564 ms receive gap. Its price distribution is not observed.
    start = int(datetime(2026, 11, 20, 9, 15, 31, 683000,
                         tzinfo=timezone(timedelta(hours=5, minutes=30))).timestamp() * 1000)
    trade = TradeEngine(); amt = AMTContextEngineV1()
    first = packet(84890); first['__replay_timestamp_ms'] = start
    second = packet(88465); second['__replay_timestamp_ms'] = start + 3564
    amt.on_trade(trade.apply(first))
    result = trade.apply(second)
    context = amt.on_trade(result)
    assert result['volume_delta'] == 3575  # Diagnostic arithmetic only.
    assert result['volume_status'] == 'UNKNOWN'
    assert 'VOLUME_OBSERVATION_GAP_OR_REVERSAL' in result['volume_reasons']
    assert trade.last_flow_event is None
    assert context['vpoc'] is None and context['vah'] is None and context['val'] is None
    assert context['vwap'] is None and context['volume_status'] == 'UNKNOWN'


def test_unknown_profile_status_survives_checkpoint(tmp_path):
    path = tmp_path/'amt.json'
    engine = AMTContextEngineV1(state_path=path)
    engine.on_trade(dict(ts=BASE,ltp=100.5,volume_delta=0))
    engine.mark_volume_unknown('UNRECONCILED_TRANSPORT_RESET')
    engine.finalize_session(BASE+100)
    # finalize_session may not persist until the ordinary persistence boundary.
    engine._persist()
    restored = AMTContextEngineV1(state_path=path)
    assert restored.context()['volume_status'] == 'UNKNOWN'


def test_legacy_checkpoint_cannot_silently_supply_clean_volume(tmp_path):
    import json
    path = tmp_path/'amt.json'
    engine = AMTContextEngineV1(state_path=path)
    engine.on_trade(dict(ts=BASE,ltp=100.5,volume_delta=10))
    engine._persist()
    legacy = json.loads(path.read_text())
    del legacy['current_session']['volume_reasons']
    path.write_text(json.dumps(legacy))
    restored = AMTContextEngineV1(state_path=path)
    assert restored.context()['volume_status'] == 'UNKNOWN'
    assert restored.context()['vpoc'] is None


@pytest.mark.parametrize('has_current', [False, True])
@pytest.mark.parametrize('lineage,usable', [
    ({}, False),
    ({'volume_status': 'CONSISTENT'}, False),
    ({'volume_reasons': []}, False),
    ({'volume_status': 'UNKNOWN', 'volume_reasons': []}, False),
    ({'volume_status': 'CONSISTENT', 'volume_reasons': ['SOURCE_ORDER_REVERSAL']}, False),
    ({'volume_status': 'CONSISTENT', 'volume_reasons': None}, False),
    ({'volume_status': 'CONSISTENT', 'volume_reasons': ''}, False),
    ({'volume_status': 'CONSISTENT', 'volume_reasons': {}}, False),
    ({'volume_status': 'CONSISTENT', 'volume_reasons': []}, True),
])
def test_previous_checkpoint_lineage_is_independent_of_current(tmp_path, has_current, lineage, usable):
    import json
    path = tmp_path/'amt.json'
    engine = AMTContextEngineV1(state_path=path)
    if has_current:
        trade = TradeEngine()
        for i, v in enumerate([100, 115, 130]):
            engine.on_trade(trade.apply(packet(v, i*100)))
    previous = dict(session_date='2030-01-04', coverage_status='COMPLETE',
                    vpoc=100, vah=101, val=99, session_high=105, session_low=95,
                    session_close=100, **lineage)
    checkpoint = engine._serializable_state()
    checkpoint['previous_session'] = previous
    path.write_text(json.dumps(checkpoint))
    restored = AMTContextEngineV1(state_path=path)
    if not has_current:
        trade = TradeEngine()
        for i, v in enumerate([100, 115, 130]):
            restored.on_trade(trade.apply(packet(v, i*100)))
    context = restored.context(BASE+1200)  # Allow the ordinary profile refresh.
    assert context['previous_session'] == previous  # Diagnostics remain untouched.
    assert context['previous_session_usable'] is usable
    for field in ('vpoc', 'vah', 'val'):
        assert context['previous_'+field] == (previous[field] if usable else None)
    assert context['opening_location'] == ('IN_VALUE' if usable else 'UNKNOWN')
    if not usable:
        assert context['value_migration'] == 'UNKNOWN'
        assert 'PREVIOUS_SESSION_VOLUME_LINEAGE_UNKNOWN' in context['data_quality']['flags']
    assert context['volume_status'] == 'CONSISTENT'
    assert context['session_coverage'] == 'OPEN_ANCHORED'
    assert context['profile_volume'] == 30
    assert all(context[field] is not None for field in ('vpoc', 'vah', 'val', 'vwap'))
    feature = UnifiedFeatureEngineV1()
    feature.update_context(amt_5m=context)
    state = feature.snapshot(BASE+1200, record=False)
    assert state['amt_5m']['previous_session_usable'] is usable
    assert state['data_quality']['volume_status'] == 'CONSISTENT'
    restored._persist()
    reloaded = AMTContextEngineV1(state_path=path).context(BASE+1200)
    assert reloaded['previous_session'] == previous
    assert reloaded['previous_session_usable'] is usable


def test_seeded_legacy_prior_cannot_drive_auction_or_migration():
    engine = AMTContextEngineV1()
    engine.seed_previous_session(dict(session_date='2030-01-04', coverage_status='COMPLETE',
                                     vpoc=90, vah=100, val=80))
    # Continuous, independently unchanged current state closes two bars above
    # the legacy VAH. It must not manufacture prior-value acceptance/migration.
    for offset in range(0, 600001, 2000):
        context = engine.on_trade(dict(ts=BASE+offset, ltp=101, volume_delta=1,
                                      volume_status='CONSISTENT'))
    assert context['previous_session_usable'] is False
    assert context['value_migration'] == 'UNKNOWN'
    assert context['auction_state'] != 'VALUE_ACCEPTANCE'
    assert context['session_coverage'] == 'OPEN_ANCHORED'


def test_replay_uses_same_quantity_validity_and_labels_event_exports():
    live = TradeEngine(); replay = ReplayEngineV1()
    for i,v in enumerate([100,None,110]):
        raw = packet(v,i*100)
        expected = live.apply(raw)
        replay._process_futures(raw,BASE+i*100,evaluation_start_ms=None)
        assert replay.latest_trade_payload == expected
    state = replay.feature_engine.snapshot(BASE+200,record=False)
    assert state['data_quality']['volume_status'] == 'UNKNOWN'
    replay._record_events([dict(engine_event_id=1,anchor_timestamp_ms=BASE,
        finalized_timestamp_ms=BASE+200,classification='UNKNOWN',ui_payload={})])
    assert replay._event_records[-1]['volume_status'] == 'UNKNOWN'
    assert replay._event_records[-1]['ui_payload']['volume_status'] == 'UNKNOWN'


def test_live_callback_labels_volume_dependent_liquidity_and_event_views():
    from tests.depth_callback_test import callback_harness, rows
    live = callback_harness(); published = []
    live['schedule_broadcast'] = published.append
    for i,v in enumerate([100,90,105]):
        trade = live['state'].trade.apply(packet(v,i*100))
        live['feature_engine'].on_trade(trade)
    live['on_depth']('bid',rows('bid'),BASE+200)
    live['on_depth']('ask',rows('ask'),BASE+201)
    assert any(p.get('volume_status') == 'UNKNOWN' and 'zones' in p for p in published)
    live['handle_engine_outputs']([dict(engine_event_id=1,anchor_timestamp_ms=BASE,
        finalized_timestamp_ms=BASE+201,classification='UNKNOWN',ui_payload={'type':'event'})])
    assert live['event_history'][-1]['volume_status'] == 'UNKNOWN'


def test_old_ui_cache_is_preserved_and_rejected(tmp_path):
    import json
    from backend.replay_timeline import ReplayTimelineBuilderV1, CACHE_VERSION
    from backend.replay_engine import ReplayConfig
    path = tmp_path/'legacy.sqlite'
    builder = ReplayTimelineBuilderV1(path)
    connection = builder._init_db()
    legacy_version = CACHE_VERSION.replace('V1.13-', 'V1.12-').replace('-SegmentFlowV1-ReplayApproxProfileV1', '')
    assert legacy_version != CACHE_VERSION
    connection.execute('INSERT INTO meta VALUES(?,?)',('cache_version',json.dumps(legacy_version)))
    connection.commit(); connection.close()
    before = path.read_bytes()
    with pytest.raises(ValueError,match='Incompatible cache preserved'):
        builder.build(ReplayConfig(date='2030-01-07',depth_dir=tmp_path/'unused',futures_dir=tmp_path/'unused'))
    assert path.read_bytes() == before


@pytest.mark.parametrize('side',['bid','ask'])
def test_existing_positive_price_zero_quantity_mask_applies_live_and_strict(tmp_path,side):
    from backend.engine import OrderBookEngine
    from backend.replay_engine import iter_depth_books
    from tests.replay_depth_reader_test import _write_timestamp_tie_fixture
    import pandas as pd
    path = _write_timestamp_tie_fixture(tmp_path)
    frame = pd.read_parquet(path).iloc[:400].copy()
    frame.loc[10 if side=='bid' else 210,'quantity'] = 0
    frame.to_parquet(path,index=False)
    before = path.read_bytes()
    with pytest.raises(ValueError,match='positive-price'):
        list(iter_depth_books([path],Counter(),mode='atomic',continuity_generation='synthetic'))
    assert path.read_bytes() == before
    book = OrderBookEngine(99)
    if side=='ask':book.apply_side('bid',[dict(price=100,quantity=1,orders=1)],BASE)
    with pytest.raises(ValueError,match='positive-price'):
        book.apply_side(side,[dict(price=101 if side=='ask' else 100,quantity=1,orders=1),
                              dict(price=102 if side=='ask' else 99,quantity=0,orders=1)],BASE+1)
    assert book.normalized_book() is None


def test_locked_book_is_not_normal_execution_quality():
    feature = UnifiedFeatureEngineV1()
    feature.on_book(dict(timestamp_ms=BASE,bids={100:10},asks={100:10}))
    state = feature.snapshot(BASE,record=False)
    assert state['spread_status'] == 'LOCKED'
    assert 'LOCKED_BOOK' in state['data_quality']['quality_flags']


def test_same_day_amt_preservation_is_not_volume_recovery():
    trade = TradeEngine(); old = AMTContextEngineV1()
    old.on_trade(trade.apply(packet(100)))
    old.on_trade(trade.apply(packet(110,100)))
    restored,_ = recover_local_amt(old.config,Path('unused'),BASE+200,old,allow_archive=False)
    context = restored.on_trade(TradeEngine().apply(packet(130,200)))
    assert context['volume_status'] == 'UNKNOWN'
    assert context['session_coverage'] != 'OPEN_ANCHORED'
    assert context['vah'] is None


def test_recovery_rejects_original_order_reversal_without_sorting():
    rows = [dict(received_at=BASE+t,ltp=100.5,volume=v) for t,v in [(0,100),(200,90),(100,110)]]
    amt = AMTContextEngineV1()
    with patch('backend.amt_session_recovery.list_parquet_files',return_value=[Path('mock.parquet')]), \
         patch('backend.amt_session_recovery.dataframe_records',side_effect=lambda _:iter(rows)):
        result = restore_current_session(amt,Path('unused'),'2030-01-07',cutoff_ms=BASE+300)
    assert result['status'] == 'NOT_RESTORED'
    assert result['reason'] == 'SOURCE_ORDER_REVERSAL'
    assert amt.context()['volume_status'] == 'UNKNOWN'
