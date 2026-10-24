"""Existing V1 units/availability behavior; no strategy recalibration."""
from copy import deepcopy

import pytest

from backend.event_engine import EventEngineConfig
from backend.feature_engine import FeatureEngineConfig, UnifiedFeatureEngineV1
from backend.major_liquidity_engine import MajorLiquidityConfig, MajorLiquidityZoneEngineV1
from backend.setup_engine import SetupConfig, SetupEngineV1
from tests.event_availability_test import candidate
from tests.phase7_setup_engine_test import T, fixture


def finalized_event(available_at):
    return {
        'engine_event_id': 'contract-event',
        'anchor_timestamp_ms': available_at - 2000,
        'logical_completion_timestamp_ms': available_at,
        'finalized_timestamp_ms': available_at,
        'classification': 'ABSORPTION_CANDIDATE',
        'direction': 'SELL', 'event_side': 'BID', 'event_price': 101,
        'causal_window_complete': True,
    }


def market_state_with_event(age, feature_limit=10_000):
    """Use an actual Feature snapshot with fresh synthetic non-event contexts."""
    features = UnifiedFeatureEngineV1(FeatureEngineConfig(max_event_age_ms=feature_limit))
    contexts = fixture()
    features.on_book({'timestamp_ms': T, 'bids': {100.95: 10, 99.4: 20}, 'asks': {101.05: 10}})
    for offset in (4000, 3000, 2000, 1000, 0):
        features.on_trade({'ts': T - offset, 'ltp': 101, 'classification': 'buy', 'volume_delta': 10})
    features.on_liquidity({'timestamp_ms': T, 'zones': []})
    features.update_context(amt_5m=contexts['amt_5m'], execution_1m=contexts['execution_1m'],
                            major_liquidity=contexts['major_liquidity'])
    features.on_event(finalized_event(T - age))
    return features.snapshot(T, record=False)


@pytest.mark.parametrize('age,visible', [(9999, True), (10_000, True), (10_001, False)])
def test_feature_exact_default_visibility_boundary(age, visible):
    state = market_state_with_event(age)
    assert (state['latest_event'] is not None) is visible
    assert state['availability']['event_evidence'] is visible
    if visible:
        assert state['latest_event']['available_at_ms'] == T - age


@pytest.mark.parametrize('age,eligible', [(19_999, True), (20_000, True), (20_001, False), (-1, False)])
def test_setup_independent_availability_age_boundary(age, eligible):
    state = fixture()
    state['latest_event']['available_at_ms'] = T - age
    result = SetupEngineV1().on_market_state(state)
    assert result['checks']['EVENT_FAMILY_AND_SIDE'] is eligible
    assert result['status'] == ('SETUP_CANDIDATE' if eligible else 'WATCH')


@pytest.mark.parametrize('feature_limit,setup_limit,age', [
    (10_000, 20_000, 9999), (10_000, 20_000, 10_000), (10_000, 20_000, 10_001),
    (10_000, 20_000, 20_000), (10_000, 20_000, 20_001),
    # Synthetic constructor overrides prove composition, without changing defaults/configuration.
    (20_000, 10_000, 10_000), (20_000, 10_000, 10_001),
])
def test_feature_to_setup_uses_minimum_age_limit(feature_limit, setup_limit, age):
    state = market_state_with_event(age, feature_limit)
    result = SetupEngineV1(SetupConfig(max_event_age_ms=setup_limit)).on_market_state(state)
    eligible = age <= min(feature_limit, setup_limit)
    assert result['checks']['EVENT_FAMILY_AND_SIDE'] is eligible
    assert result['status'] == ('SETUP_CANDIDATE' if eligible else 'WATCH')
    if not eligible:
        assert result['blocking_reasons'] == (
            ['EVENT_FAMILY_AND_SIDE'] if state['latest_event'] else
            ['EVENT_AT_TRIGGER_LOCATION', 'EVENT_FAMILY_AND_SIDE'])


@pytest.mark.parametrize('ui_only', [False, True])
def test_visibility_age_starts_at_actual_emission_and_never_rewrites_frames(ui_only):
    anchor = T - 5000
    producer = candidate(anchor)
    features = UnifiedFeatureEngineV1()
    captured = features.snapshot(anchor + 3000, record=False)
    saved = deepcopy(captured)
    event = producer.flush(T)[0]
    assert event['logical_completion_timestamp_ms'] == anchor + 2000
    assert event['finalized_timestamp_ms'] == T
    features.on_event(event['ui_payload'] if ui_only else event)
    assert features.snapshot(T - 1, record=False)['latest_event'] is None
    assert features.snapshot(T, record=False)['latest_event']['available_at_ms'] == T
    assert features.snapshot(T + 10_000, record=False)['latest_event'] is not None
    assert features.snapshot(T + 10_001, record=False)['latest_event'] is None
    assert features.snapshot(anchor + 3000, record=False)['latest_event'] is None
    assert captured == saved


def test_current_analytical_scale_is_shared_default_not_exchange_metadata():
    assert {config.tick_size for config in (
        EventEngineConfig(), FeatureEngineConfig(), MajorLiquidityConfig(), SetupConfig())} == {0.05}


@pytest.mark.parametrize('spread,status', [(0.45, 'NORMAL'), (0.5, 'WIDE'), (0.95, 'WIDE'), (1.0, 'VERY_WIDE')])
def test_default_spread_boundaries_in_points(spread, status):
    features = UnifiedFeatureEngineV1()
    features.on_book({'timestamp_ms': T, 'bids': {100: 10}, 'asks': {100 + spread: 10}})
    state = features.snapshot(T, record=False)
    assert state['spread'] == pytest.approx(spread)
    assert state['spread_status'] == status


@pytest.mark.parametrize('region_upper,eligible', [(96.0, True), (95.95, False)])
def test_setup_major_proximity_is_four_points(region_upper, eligible):
    state = fixture()
    state['execution_1m']['last_completed_bar']['low'] = 100.0
    region = state['major_liquidity']['setup_candidate_regions'][0]
    region.update(lower_price=region_upper - .2, upper_price=region_upper)
    result = SetupEngineV1().on_market_state(state)
    assert result['checks']['MAJOR_REGION_PROXIMITY'] is eligible


@pytest.mark.parametrize('event_price,eligible', [(105.0, True), (105.05, False)])
def test_setup_event_location_is_five_points(event_price, eligible):
    state = fixture()
    state['latest_event']['price'] = event_price
    assert SetupEngineV1().on_market_state(state)['checks']['EVENT_AT_TRIGGER_LOCATION'] is eligible


@pytest.mark.parametrize('prices,expected_bounds', [
    ([100, 100.5], [(100, 100.5)]),
    ([100, 100.55], [(100, 100), (100.55, 100.55)]),
    ([100, 100.5, 101, 101.5, 102], [(100, 101.5), (102, 102)]),
])
def test_major_aggregation_point_gap_and_span(prices, expected_bounds):
    rows = [dict(zone_id=i, side='BID', price=p, current_qty=1000, score=85, state='STRONG')
            for i, p in enumerate(prices)]
    result = MajorLiquidityZoneEngineV1().update(rows, timestamp_ms=T, reference_price=100, source_complete=True)
    assert sorted((r['lower_price'], r['upper_price']) for r in result['regions']) == expected_bounds
