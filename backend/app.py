from __future__ import annotations

import asyncio
import json
import logging
import math
import os
import threading
import time
import uuid
from collections import deque
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo
from datetime import datetime

from dotenv import load_dotenv
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException
from fastapi.responses import FileResponse

from .local_adapter import create_adapter
from .local_amt_recovery import recover_local_amt
from .live_broadcast import BoundedBroadcaster
from datetime import time as dt_time
MARKET_OPEN, MARKET_CLOSE = dt_time(9, 15), dt_time(15, 40)
from .amt_context_engine import AMTContextConfig, AMTContextEngineV1
from .engine import LiveState, OrderBookEngine, TradeEngine, safe_float
from .event_engine import EventEngineConfig, NIFTYFlowEventEngineV1
from .feature_engine import FeatureEngineConfig, UnifiedFeatureEngineV1
from .liquidity_zone_engine import LiquidityZoneEngineConfig, LiquidityZoneEngineV1
from .replay_api import register_replay_routes
from .replay_engine import ReplayConfig
from .replay_timeline import _seed_previous_session_amt
from .amt_session_recovery import restore_current_session
from .execution_context_engine import ExecutionContextEngineV1
from .major_liquidity_engine import MajorLiquidityConfig, MajorLiquidityZoneEngineV1
from .setup_engine import SetupEngineV1, SetupConfig
from .signal_engine import SignalEngineV1, SignalConfig
from .paper_signal_journal import PaperSignalJournal
from .event_research import EventResearchCapture
from .paper_plan_integration import PaperPlanIntegration, evaluate_signal
from .amt_absorption_strategy import StrategyEngineV1, StrategyConfig, StrategyPlanJournal
from .manual_options_planner import ManualPlanner, SaveRefreshRequired, synthetic_demo_market, preview as manual_plan_preview, validate_save_time, reviewed_options_cost_policy, planner_policy_file
from .analyst_level_trail import AnalystLevelTrail
from .telegram_paper import PaperJournal, PaperCoordinator, telegram_sender, validate_breakout_acceptance
from collectors.instrument_provenance import review_provenance
import copy

BASE_DIR = Path(__file__).resolve().parent.parent
if os.getenv("NIFTYFLOW_FEED_SOURCE", "dhan") != "local":
    load_dotenv(BASE_DIR / ".env")
FEED_SOURCE = os.getenv("NIFTYFLOW_FEED_SOURCE", "dhan")
LIVE_PAPER_RESEARCH = os.getenv('NIFTYFLOW_LIVE_PAPER_RESEARCH', '0') == '1' and FEED_SOURCE == 'local'
PAPER_RESEARCH_DISABLED_REASON = ('LOCAL_IPC_REQUIRED' if
    os.getenv('NIFTYFLOW_LIVE_PAPER_RESEARCH', '0') == '1' and FEED_SOURCE != 'local' else None)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("niftyflow.app")

SECURITY_ID = int(os.getenv("NIFTY_FUTURES_SECURITY_ID", "0"))
IST = ZoneInfo("Asia/Kolkata")


def market_is_open() -> bool:
    now = datetime.now(IST)
    if now.weekday() >= 5:
        return False
    return MARKET_OPEN <= now.time() < MARKET_CLOSE


def env_float(name: str, default: float) -> float:
    try:
        return float(os.getenv(name, str(default)))
    except (TypeError, ValueError):
        return default


def env_int(name: str, default: int) -> int:
    try:
        return int(os.getenv(name, str(default)))
    except (TypeError, ValueError):
        return default


state = LiveState(
    orderbook=OrderBookEngine(
        security_id=SECURITY_ID,
        history_size=env_int("HEATMAP_SNAPSHOTS", 160),
        heatmap_levels=env_int("HEATMAP_LEVELS", 80),
        dom_levels=env_int("DOM_LEVELS", 12),
    ),
    trade=TradeEngine(),
)

# Event Engine V1 uses the same frozen research thresholds by default, but all
# values are configurable from .env for controlled experiments.
event_engine = NIFTYFlowEventEngineV1(
    EventEngineConfig(
        tick_size=env_float("EVENT_ENGINE_TICK_SIZE", 0.05),
        direct_window_ms=env_float("EVENT_ENGINE_DIRECT_WINDOW_MS", 2000.0),
        max_book_age_ms=env_float("EVENT_ENGINE_MAX_BOOK_AGE_MS", 500.0),
        min_flow_anchor_ratio=env_float("EVENT_ENGINE_MIN_FLOW_ANCHOR_RATIO", 0.50),
        strong_flow_anchor_ratio=env_float("EVENT_ENGINE_STRONG_FLOW_ANCHOR_RATIO", 1.00),
        absorption_max_2s_progress_ticks=env_float("EVENT_ENGINE_ABSORPTION_MAX_2S_TICKS", 3.0),
        continuation_min_2s_progress_ticks=env_float("EVENT_ENGINE_CONTINUATION_MIN_2S_TICKS", 4.0),
        exhaustion_min_1s_extension_ticks=env_float("EVENT_ENGINE_EXHAUSTION_MIN_1S_TICKS", 4.0),
        exhaustion_min_2s_extension_ticks=env_float("EVENT_ENGINE_EXHAUSTION_MIN_2S_TICKS", 4.0),
        exhaustion_max_2s_increment_ticks=env_float("EVENT_ENGINE_EXHAUSTION_MAX_2S_INCREMENT_TICKS", 2.0),
        min_reduction_anchor_ratio=env_float("EVENT_ENGINE_MIN_REDUCTION_ANCHOR_RATIO", 0.25),
        min_replenishment_anchor_ratio=env_float("EVENT_ENGINE_MIN_REPLENISHMENT_ANCHOR_RATIO", 0.25),
        min_persistent_books=env_int("EVENT_ENGINE_MIN_PERSISTENT_BOOKS", 2),
        min_evidence_score=env_int("EVENT_ENGINE_MIN_EVIDENCE_SCORE", 6),
        mixed_score_margin=env_int("EVENT_ENGINE_MIXED_SCORE_MARGIN", 1),
        max_pending_events=env_int("EVENT_ENGINE_MAX_PENDING_EVENTS", 2000),
        duplicate_flow_suppression_ms=env_float("EVENT_ENGINE_DUPLICATE_SUPPRESSION_MS", 0.0),
    )
)

event_engine_lock = threading.RLock()

liquidity_zone_engine = LiquidityZoneEngineV1(
    LiquidityZoneEngineConfig(
        tick_size=env_float("LIQUIDITY_ZONE_TICK_SIZE", 0.05),
        min_size_percentile=env_float("LIQUIDITY_ZONE_MIN_SIZE_PERCENTILE", 85.0),
        strong_score=env_float("LIQUIDITY_ZONE_STRONG_SCORE", 70.0),
        developing_score=env_float("LIQUIDITY_ZONE_DEVELOPING_SCORE", 45.0),
        max_zones=env_int("LIQUIDITY_ZONE_MAX_ZONES", 12),
        interaction_ticks=env_float("LIQUIDITY_ZONE_INTERACTION_TICKS", 1.5),
        cross_confirm_ticks=env_float("LIQUIDITY_ZONE_CROSS_CONFIRM_TICKS", 1.0),
        removal_missing_books=env_int("LIQUIDITY_ZONE_REMOVAL_MISSING_BOOKS", 2),
        max_zone_age_ms=env_float("LIQUIDITY_ZONE_MAX_ZONE_AGE_MS", 120000.0),
        persistence_full_ms=env_float("LIQUIDITY_ZONE_PERSISTENCE_FULL_MS", 30000.0),
        persistence_full_books=env_int("LIQUIDITY_ZONE_PERSISTENCE_FULL_BOOKS", 20),
        replenishment_full_cycles=env_int("LIQUIDITY_ZONE_REPLENISHMENT_FULL_CYCLES", 4),
        interaction_full_count=env_int("LIQUIDITY_ZONE_INTERACTION_FULL_COUNT", 8),
        survival_full_reduction_events=env_int("LIQUIDITY_ZONE_SURVIVAL_FULL_REDUCTION_EVENTS", 5),
        proximity_full_ticks=env_float("LIQUIDITY_ZONE_PROXIMITY_FULL_TICKS", 20.0),
        max_tracked_zones=env_int("LIQUIDITY_ZONE_MAX_TRACKED_ZONES", 1000),
    )
)
liquidity_zone_lock = threading.RLock()
event_history: deque[dict[str, Any]] = deque(
    maxlen=env_int("EVENT_HISTORY_SIZE", 100)
)
event_history_lock = threading.RLock()
event_display_sequence = 0  # Presentation identity; never supplied to analytical engines.
event_research_capture = EventResearchCapture(
    enabled=os.getenv('NIFTYFLOW_EVENT_RESEARCH_CAPTURE', '0') == '1')

# Phase 4: live 5-minute AMT context. State is checkpointed at closed 5m bars
# so a service restart can retain the previous-session reference without touching
# raw Parquet data. Historical replay uses an isolated, non-persistent instance.
amt_context_engine = AMTContextEngineV1(
    AMTContextConfig(
        tick_size=env_float("AMT_TICK_SIZE", 0.05),
        bar_interval_minutes=env_int("AMT_BAR_INTERVAL_MINUTES", 5),
        profile_bin_size_points=env_float("AMT_PROFILE_BIN_SIZE_POINTS", 0.25),
        value_area_fraction=env_float("AMT_VALUE_AREA_FRACTION", 0.70),
        initial_balance_minutes=env_int("AMT_INITIAL_BALANCE_MINUTES", 60),
        opening_drive_minutes=env_int("AMT_OPENING_DRIVE_MINUTES", 30),
        acceptance_bars=env_int("AMT_ACCEPTANCE_BARS", 2),
        session_open=os.getenv("AMT_SESSION_OPEN", "09:15"),
        session_close=os.getenv("AMT_SESSION_CLOSE", "15:30"),
        profile_refresh_ms=env_int("AMT_PROFILE_REFRESH_MS", 1000),
    ),
    state_path=Path(os.getenv("AMT_STATE_PATH", str(BASE_DIR / "state" / "amt_context_v1.json"))) if FEED_SOURCE != "local" else None,
)
paper_research_amt = (AMTContextEngineV1(amt_context_engine.config, approximate_profile=True,
    evaluation_mode='LIVE_PAPER_RESEARCH') if LIVE_PAPER_RESEARCH else None)


def _seed_live_amt_previous_session() -> None:
    """Best-effort prior-session AMT warm start from the local Parquet archive."""
    today = datetime.now(IST).date()
    live_health = amt_context_engine.health()
    # Always seed the nearest archived previous session, even if the checkpoint
    # still holds a stale date. Recovery will replace that checkpoint's current
    # session before subscriptions; a stale checkpoint must not become prior.

    data_root = Path(os.getenv(
        "NIFTY_DATA_ROOT",
        str(BASE_DIR.parent / "data" / "nifty"),
    )).expanduser()
    futures_root = Path(os.getenv(
        "AMT_HISTORICAL_FUTURES_ROOT",
        str(data_root / "futures_full"),
    )).expanduser()
    current_dir = futures_root / today.strftime("%Y") / today.strftime("%m") / today.strftime("%d")
    config = ReplayConfig(
        date=today.isoformat(),
        depth_dir=data_root / "depth_200" / today.strftime("%Y") / today.strftime("%m") / today.strftime("%d"),
        futures_dir=current_dir,
    )
    try:
        result = _seed_previous_session_amt(config, amt_engine=amt_context_engine)
        if result.get("status") == "SEEDED":
            logger.info(
                "AMT prior-session reference seeded: date=%s packets=%s coverage=%s",
                result.get("session_date"), result.get("packets"), result.get("coverage_status"),
            )
        else:
            logger.warning("AMT prior-session reference unavailable/partial: %s", result)
    except Exception:
        logger.exception("AMT prior-session warm start failed; current-session metrics remain available")


if FEED_SOURCE != "local":
    _seed_live_amt_previous_session()

# Replay the CURRENT day's recorded futures before live subscriptions begin.
# Never attach the historical backfill to TradeEngine/Event/Liquidity engines.
def _restore_live_amt_current_session() -> None:
    now = datetime.now(IST)
    root = Path(os.getenv("AMT_HISTORICAL_FUTURES_ROOT", str(Path(os.getenv(
        "NIFTY_DATA_ROOT", str(BASE_DIR.parent / "data" / "nifty"))) / "futures_full"))).expanduser()
    day = now.date()
    directory = root / day.strftime("%Y") / day.strftime("%m") / day.strftime("%d")
    try:
        result = restore_current_session(amt_context_engine, directory, day.isoformat(),
                                         cutoff_ms=int(now.timestamp() * 1000))
        logger.info("AMT current-session recovery: %s", result)
    except Exception:
        logger.exception("AMT current-session recovery failed; live context will be partial")

if FEED_SOURCE != "local":
    _restore_live_amt_current_session()

# Phase 10.2: sampled AMT trails share one read-only in-memory session cache.
# Recovery provides true closed-5m checkpoints only (not invented 1m history).
analyst_amt_trail = AnalystLevelTrail(
    interval_ms=env_int("ANALYST_AMT_TRAIL_SAMPLE_MS", 15_000),
    storage_dir=Path(os.getenv("ANALYST_AMT_TRAIL_ROOT", str(Path(os.getenv(
        "NIFTY_DATA_ROOT", str(BASE_DIR.parent / "data" / "nifty"))) / "analyst_amt_trails"))))
try:
    trail_restored = analyst_amt_trail.load_day(datetime.now(IST).date().isoformat()) if FEED_SOURCE != "local" else 0
    logger.info("Analyst AMT observed trail journal restored: %s samples", trail_restored)
    recovered_bars = amt_context_engine.chart_bars(limit=100)["bars"]
    recovered_day = amt_context_engine.chart_bars(limit=1)["session_date"]
    if recovered_day:
        analyst_amt_trail.seed_completed_bars(recovered_bars, recovered_day)
except Exception:
    logger.exception("Analyst AMT trail closed-bar warm-start unavailable")

# Phase 3: standardized feature/state contract over the existing engines.
feature_engine = UnifiedFeatureEngineV1(
    FeatureEngineConfig(
        tick_size=env_float("FEATURE_ENGINE_TICK_SIZE", 0.05),
        top_depth_levels=env_int("FEATURE_ENGINE_TOP_DEPTH_LEVELS", 10),
        flow_window_ms=env_int("FEATURE_ENGINE_FLOW_WINDOW_MS", 10_000),
        max_price_reference_lag_ms=env_int("FEATURE_ENGINE_PRICE_REFERENCE_LAG_MS", 2_000),
        max_book_age_ms=env_int("FEATURE_ENGINE_MAX_BOOK_AGE_MS", 1_500),
        max_flow_age_ms=env_int("FEATURE_ENGINE_MAX_FLOW_AGE_MS", 2_500),
        max_spot_age_ms=env_int("FEATURE_ENGINE_MAX_SPOT_AGE_MS", 5_000),
        max_liquidity_age_ms=env_int("FEATURE_ENGINE_MAX_LIQUIDITY_AGE_MS", 2_000),
        max_event_age_ms=env_int("FEATURE_ENGINE_MAX_EVENT_AGE_MS", 10_000),
        max_amt_context_age_ms=env_int("FEATURE_ENGINE_MAX_AMT_CONTEXT_AGE_MS", 15_000),
        min_directional_observations=env_int("FEATURE_ENGINE_MIN_DIRECTIONAL_OBSERVATIONS", 5),
        spread_warning_ticks=env_float("FEATURE_ENGINE_SPREAD_WARNING_TICKS", 10.0),
        spread_critical_ticks=env_float("FEATURE_ENGINE_SPREAD_CRITICAL_TICKS", 20.0),
    )
)
execution_context_engine = ExecutionContextEngineV1()
major_liquidity_engine = MajorLiquidityZoneEngineV1(MajorLiquidityConfig(
    tick_size=env_float("MAJOR_ZONE_TICK_SIZE", 0.05),
    merge_gap_ticks=env_int("MAJOR_ZONE_MERGE_GAP_TICKS", 10),
    max_span_ticks=env_int("MAJOR_ZONE_MAX_SPAN_TICKS", 30),
    min_major_members=env_int("MAJOR_ZONE_MIN_MEMBERS", 2),
    min_major_score=env_float("MAJOR_ZONE_MIN_SCORE", 70.0),
))

setup_engine = SetupEngineV1(SetupConfig(
    tick_size=env_float("SETUP_TICK_SIZE", 0.05),
    region_proximity_ticks=env_float("SETUP_REGION_PROXIMITY_TICKS", 80),
    minimum_flow_imbalance=env_float("SETUP_MIN_FLOW_IMBALANCE", 0.20),
))


signal_engine = SignalEngineV1(SignalConfig(
    tick_size=env_float("SIGNAL_TICK_SIZE", 0.05),
    max_reference_drift_ticks=env_float("SIGNAL_MAX_REFERENCE_DRIFT_TICKS", 80),
    cooldown_ms=env_int("SIGNAL_PAPER_COOLDOWN_MS", 180000),
    max_paper_signals_per_day=env_int("SIGNAL_MAX_PAPER_OBSERVATIONS_PER_DAY", 6),
))


paper_plans = PaperPlanIntegration(os.getenv('NIFTYFLOW_PAPER_EVIDENCE_PATH') or None)
amt_absorption_strategy = StrategyEngineV1(StrategyConfig(
    boundary_proximity_points=env_float('AMTABS_BOUNDARY_PROXIMITY_POINTS', 8),
    minimum_response_points=env_float('AMTABS_MIN_RESPONSE_POINTS', 2),
    maximum_rupee_risk=env_float('AMTABS_MAX_RUPEE_RISK', 10000)))
amt_absorption_journal = StrategyPlanJournal(Path(os.getenv('NIFTY_DATA_ROOT',
    str(BASE_DIR.parent / 'data' / 'nifty'))) / 'amt_absorption_plans')
amt_absorption_strategy.restore(datetime.now(IST).date().isoformat(),
    amt_absorption_journal.load(datetime.now(IST).date().isoformat()))
paper_research_strategy = (StrategyEngineV1(amt_absorption_strategy.config, research_only=True,
    research_mode='LIVE_PAPER_RESEARCH') if LIVE_PAPER_RESEARCH else None)
paper_signal_journal = PaperSignalJournal(
    Path(os.getenv("PAPER_SIGNAL_JOURNAL_ROOT", str(Path(os.getenv(
        "NIFTY_DATA_ROOT", str(BASE_DIR.parent / "data" / "nifty"))) / "paper_signals"))))
manual_options = ManualPlanner(os.getenv('NIFTYFLOW_MANUAL_OPTIONS_ROOT') or
    str(Path(os.getenv('NIFTY_DATA_ROOT', str(BASE_DIR.parent / 'data' / 'nifty'))) / 'manual_options'))
manual_options_demo = os.getenv('NIFTYFLOW_MANUAL_OPTIONS_DEMO', '0') == '1'
manual_market_lock = threading.RLock()
manual_live_market = {'source': 'LIVE_UNVERIFIED', 'options': []}
_paper_contract_cache = {}

def _paper_market_snapshot():
    with manual_market_lock:
        return copy.deepcopy(manual_live_market)

def _paper_contract_resolver(market, plan):
    observed = market.get('futures_contract') or {}
    identity = plan.get('futures_identity') or {}
    day = plan['session_date']
    sid = str(identity.get('security_id') or observed.get('security_id') or '')
    if (not sid.isdigit() or str(identity.get('exchange_segment')) != '2' or
            str(observed.get('security_id')) != sid or str(observed.get('segment')) != '2'):
        return None, 'FUTURES_CONTRACT_IDENTITY_UNAVAILABLE_OR_MISMATCHED'
    source = plan.get('futures_source_ref') or {}
    if not isinstance(source, dict) or not source.get('epoch') or not isinstance(source.get('sequence'), int):
        return None, 'FUTURES_SOURCE_LINEAGE_UNAVAILABLE'
    root = Path(os.getenv('NIFTY_DATA_ROOT', str(BASE_DIR.parent/'data'/'nifty')))
    provenance = market.get('provenance') or {}
    cache_key = (day, sid, provenance.get('metadata_sha256'))
    evidence = _paper_contract_cache.get(cache_key)
    if evidence is None:
        evidence = review_provenance(root, provenance, day, sid)
        if evidence.get('status') == 'VERIFIED':
            _paper_contract_cache[cache_key] = evidence
    if evidence.get('status') != 'VERIFIED':
        return None, 'DATED_FUTURES_PROVENANCE_UNAVAILABLE'
    dated = evidence['contract']
    if (str(dated['expiry'])[:10] != observed.get('expiry') or
            observed.get('metadata_ref') != market['provenance'].get('metadata_path')):
        return None, 'FUTURES_EXPIRY_OR_METADATA_MISMATCH'
    try: tick = float(dated['normalized_tick_size_inr'])
    except (ValueError, TypeError, KeyError): return None, 'DATED_FUTURES_TICK_UNAVAILABLE'
    if tick <= 0: return None, 'DATED_FUTURES_TICK_UNAVAILABLE'
    return {'security_id':sid,'exchange_segment':2,'tick':tick,'expiry':observed['expiry'],
            'symbol':dated['symbol'],'metadata_ref':observed['metadata_ref']}, None

_paper_alert_flag = os.getenv('NIFTYFLOW_PAPER_ALERTS_ENABLED', '0') == '1'
_paper_token = os.getenv('NIFTYFLOW_PAPER_BOT_TOKEN')
_paper_chat = os.getenv('NIFTYFLOW_PAPER_CHAT_ID')
paper_coordinator = (PaperCoordinator(
    PaperJournal(Path(os.getenv('NIFTY_DATA_ROOT', str(BASE_DIR.parent/'data'/'nifty')))/
                 'telegram_paper'/'paper.sqlite3'),
    _paper_market_snapshot, _paper_contract_resolver,
    sender=telegram_sender(_paper_token,_paper_chat) if _paper_alert_flag and _paper_token and _paper_chat else None,
    alerts_enabled=bool(_paper_alert_flag and _paper_token and _paper_chat),
    live_clock_guard=True,
    allowed_types=[kind.strip().upper() for kind in
                   os.getenv('NIFTYFLOW_PAPER_ALERT_TYPES','READINESS,FUTURES,OPTIONS_READY,FEED_OUTAGE,FEED_RECOVERY,EOD,TEST').split(',')
                   if kind.strip()]) if LIVE_PAPER_RESEARCH else None)
manual_option_quotes = {}
manual_option_generation = None
manual_market_generation = 0
manual_previews = {}
try:
    manual_cost_policy = {**planner_policy_file(os.getenv('NIFTYFLOW_MANUAL_OPTIONS_POLICY')),
                          **reviewed_options_cost_policy(os.getenv('NIFTYFLOW_MANUAL_OPTIONS_COST_POLICY'))}
    manual_cost_policy_error = None
except (OSError, ValueError, TypeError, json.JSONDecodeError) as exc:
    manual_cost_policy = {}
    manual_cost_policy_error = type(exc).__name__
if paper_coordinator is not None:
    # Automatic selection retains its existing DEFAULT_POLICY gates. Only a
    # separately reviewed tariff is shared with its modeled economics.
    paper_coordinator.pricing_policy = {key:manual_cost_policy[key] for key in
        ('cost_per_lot_roundtrip','options_cost_policy_ref','options_cost_policy_sha256')
        if key in manual_cost_policy}
local_journal_ready = True
try:
    session_day = datetime.now(IST).date().isoformat()
    restored = signal_engine.restore_paper_observations(
        session_day, paper_signal_journal.load_day(session_day))
    paper_plans.restore_observations(paper_signal_journal.load_observations(session_day))
    logger.info("Phase 8 live paper journal restored: %d observations", restored)
except Exception:
    local_journal_ready = False
    logger.exception("Phase 8 paper journal recovery failed; NO_TRADE is the safe default until evaluated")


def refresh_major_liquidity(ts: int, reference_price: float | None = None) -> dict[str, Any]:
    # Caller holds liquidity_zone_lock so grouping observes one coherent engine state.
    source_ts = liquidity_zone_engine.last_book_ts_ms
    source_fresh = source_ts is not None and 0 <= int(ts) - int(source_ts) <= 2500
    result = major_liquidity_engine.update(
        liquidity_zone_engine.active_zone_rows(), timestamp_ms=int(ts),
        reference_price=reference_price if reference_price is not None else liquidity_zone_engine.reference_price,
        source_complete=source_fresh,
    )
    feature_engine.update_context(major_liquidity=result)
    return result

feature_publish_lock = threading.Lock()
last_feature_publish_monotonic = 0.0

# Combined Dhan Live Market Feed (Futures Full + Spot Ticker) observability.
with state.lock:
    state.health.update({
        "spot_connected": False,
        "spot_updates": 0,
        "last_spot_ms": 0,
        "spot_state": "closed",
        "market_feed_connected": False,
        "market_feed_state": "closed",
    })

clients: set[WebSocket] = set()
clients_lock = asyncio.Lock()
main_loop: asyncio.AbstractEventLoop | None = None
adapter: Any = None
broadcaster: Any = None
local_amt_previous_engine = None
local_amt_needs_recovery = True


def reset_local_state(reason: str) -> None:
    """Conservative warm-up after transport loss; never bridge missing flow.

    Keep configuration and persisted paper dedup/cooldowns. Local AMT restarts
    partial, without loading potentially later historical values or old bars.
    """
    global event_engine, liquidity_zone_engine, feature_engine, amt_context_engine
    global execution_context_engine, major_liquidity_engine, setup_engine, signal_engine
    global analyst_amt_trail
    global local_journal_ready
    global local_amt_previous_engine, local_amt_needs_recovery, paper_research_amt, paper_research_strategy
    with state.lock, event_engine_lock, liquidity_zone_lock, event_history_lock:
        book = state.orderbook
        state.orderbook = OrderBookEngine(book.security_id, book.history_size, book.heatmap_levels, book.dom_levels)
        state.trade = TradeEngine()
        event_engine = NIFTYFlowEventEngineV1(event_engine.config)
        liquidity_zone_engine = LiquidityZoneEngineV1(liquidity_zone_engine.config)
        feature_engine = UnifiedFeatureEngineV1(feature_engine.config)
        if (amt_context_engine.chart_bars().get('last_input_ts_ms') is not None or
                amt_context_engine.health().get('previous_session_available')):
            local_amt_previous_engine = amt_context_engine
        amt_context_engine = AMTContextEngineV1(amt_context_engine.config)
        if paper_research_amt is not None:
            paper_research_amt = AMTContextEngineV1(paper_research_amt.config, approximate_profile=True,
                evaluation_mode='LIVE_PAPER_RESEARCH')
            paper_research_strategy = StrategyEngineV1(paper_research_strategy.config, research_only=True,
                research_mode='LIVE_PAPER_RESEARCH')
            paper_coordinator.submit('reset', reason)
        local_amt_needs_recovery = True
        execution_context_engine = ExecutionContextEngineV1(execution_context_engine.config)
        major_liquidity_engine = MajorLiquidityZoneEngineV1(major_liquidity_engine.config)
        setup_engine = SetupEngineV1(setup_engine.config)
        signal_engine = SignalEngineV1(signal_engine.config)
        day = datetime.now(IST).date().isoformat()
        try:
            signal_engine.restore_paper_observations(day, paper_signal_journal.load_day(day))
            paper_plans.restore_observations(paper_signal_journal.load_observations(day))
            local_journal_ready = True
        except Exception:
            local_journal_ready = False
            logger.exception("Local paper journal recovery failed; paper emission blocked")
        if reason == 'session':
            event_history.clear()
        analyst_amt_trail = AnalystLevelTrail(interval_ms=analyst_amt_trail.interval_ms,
                                             max_points=analyst_amt_trail.points.maxlen)
        for key in ("last_depth_ms", "last_futures_ms", "last_spot_ms"):
            state.health[key] = 0
        state.health["spot_ltp"] = None
        state.health["local_reset_reason"] = reason
    schedule_broadcast({"type": "feed_reset", "reason": reason})
    planner = globals().get('manual_options')
    market_lock = globals().get('manual_market_lock')
    market = globals().get('manual_live_market')
    if planner is not None and market_lock is not None and market is not None:
        with market_lock:
            globals()['manual_market_generation'] = globals().get('manual_market_generation', 0) + 1
            market.clear()
            market.update(source='LIVE_INTERRUPTED', options=[])
            globals().get('manual_option_quotes', {}).clear()
            globals()['manual_option_generation'] = None
            globals().get('manual_previews', {}).clear()
        # Monitoring cannot bridge this interruption; no historical fill is inferred.
        planner.enqueue_future(None, 0, int(time.time()*1000), False)


async def broadcast(payload: dict[str, Any]) -> None:
    message = json.dumps(payload, separators=(",", ":"), default=str)
    dead: list[WebSocket] = []
    async with clients_lock:
        current = list(clients)
    async def send(ws):
        try: await asyncio.wait_for(ws.send_text(message), timeout=.5)
        except Exception: dead.append(ws)
    await asyncio.gather(*(send(ws) for ws in current))
    async with clients_lock:
        for ws in dead:
            clients.discard(ws)
    async def close(ws):
        try: await asyncio.wait_for(ws.close(code=1013, reason='Slow UI consumer; reconnect'), .5)
        except Exception: pass
    await asyncio.gather(*(close(ws) for ws in dead))


async def resync_ui_clients():
    async with clients_lock:
        current = list(clients)
        clients.clear()
    async def close(ws):
        try: await asyncio.wait_for(ws.close(code=1013, reason='UI backlog; reconnect for fresh state'), .5)
        except Exception: pass
    await asyncio.gather(*(close(ws) for ws in current))


def schedule_broadcast(payload: dict[str, Any]) -> None:
    if broadcaster is None or main_loop is None or main_loop.is_closed():
        return
    try:
        broadcaster.submit(payload)
    except RuntimeError:
        pass


def combined_health_snapshot() -> dict[str, Any]:
    base = state.health_snapshot()
    with event_engine_lock:
        engine_health = event_engine.health()
    base["event_engine"] = engine_health
    with event_history_lock:
        base["event_history_size"] = len(event_history)
    with liquidity_zone_lock:
        base["liquidity_zones"] = liquidity_zone_engine.health()
    base["feature_engine"] = feature_engine.health()
    base["amt_context"] = amt_context_engine.health()
    paper_enabled = globals().get('LIVE_PAPER_RESEARCH', False)
    paper_worker = globals().get('paper_coordinator')
    base['live_paper_research'] = {'enabled':paper_enabled,
        'alerts_enabled':bool(paper_worker and paper_worker.alerts_enabled),
        'disabled_reason':globals().get('PAPER_RESEARCH_DISABLED_REASON'),
        'worker':dict(paper_worker.stats) if paper_worker else None}
    base["execution_context"] = execution_context_engine.health()
    base["major_liquidity"] = major_liquidity_engine.health()
    base["setup_engine"] = setup_engine.health()
    base["signal_engine"] = signal_engine.health()
    base["feed_source"] = FEED_SOURCE
    if FEED_SOURCE == "local" and adapter is not None:
        sub = adapter.subscriber
        base["local_feed"] = dict(sub.counters, ready=sub.ready and base.get('terminal_initialization',{}).get('status','READY') == 'READY', session_date=sub.session,
                                  upstream_state=sub.upstream_state, upstream_ts_ms=sub.upstream_ts,
                                  source_timestamps_ms=dict(sub.freshness), collector=adapter.collector_health)
        observed=getattr(adapter,'collector_health_ts_ms',None)
        base['local_feed'].update(collector_observed_ts_ms=observed,
            collector_metrics_current=observed is not None and sub.upstream_ts==observed and
                                      0<=time.time()*1000-observed<=sub.max_lag_ms)
    return base


def publish_market_state(*, force: bool = False) -> None:
    """Rate-limit websocket publication only; never throttle feature ingestion."""
    global last_feature_publish_monotonic
    now_mono = time.monotonic()
    with feature_publish_lock:
        if not force and now_mono - last_feature_publish_monotonic < 0.25:
            return
        last_feature_publish_monotonic = now_mono
    schedule_broadcast(feature_engine.snapshot())


def volume_evidence(payload):
    """Analytical metadata only; never changes primary observations."""
    reasons = set(state.trade.volume_reasons) | set(amt_context_engine.volume_reasons)
    result = dict(payload)
    if state.trade.flow_segment_id:
        result.update(flow_segment_id=state.trade.flow_segment_id,
                      flow_segment_status='INELIGIBLE' if state.trade.flow_segment_blocked else 'ELIGIBLE')
    if not reasons:
        return result
    result.update(volume_status='UNKNOWN', volume_reasons=sorted(reasons))
    if isinstance(result.get('ui_payload'), dict):
        result['ui_payload'] = {**result['ui_payload'], 'volume_status': 'UNKNOWN'}
    return result


def handle_engine_outputs(outputs: list[dict[str, Any]]) -> None:
    global event_display_sequence
    published_event = False
    batch_budget = [16]
    snapshots = {}
    def snapshot_at(ts):
        if ts not in snapshots:
            snapshots[ts] = feature_engine.snapshot(ts, record=False)
        return snapshots[ts]
    for result in outputs:
        if isinstance(result, dict):
            result = volume_evidence(result)
            feature_engine.on_event(result)
        ui_payload = result.get("ui_payload")
        if not isinstance(ui_payload, dict):
            continue

        evidence = event_research_capture.capture(result, snapshot_at, batch_budget=batch_budget)
        if evidence is not None:
            result = {**result, 'research_evidence': evidence}

        with event_history_lock:
            event_display_sequence += 1
            ui_payload = {**ui_payload, 'display_history_id': f'live:{event_display_sequence}'}
            result = {**result, 'ui_payload': ui_payload}
            event_history.append(result)

        # Only the compact UI payload is broadcast in the hot path. The full
        # event is available from GET /api/events for diagnostics/research.
        schedule_broadcast(ui_payload)
        published_event = True
    # One engine callback can finalize a batch. Ingest and retain every event,
    # but build the aggregate UI snapshot only after that batch is complete.
    # Rebuilding the entire rolling-feature window per event stalls ingestion.
    if published_event:
        publish_market_state(force=True)


def on_feed_status(
    feed_name: str,
    status: str,
    error: str | None = None,
) -> None:
    """Publish feed state without hiding a recent rate-limit/error condition."""
    with state.lock:
        if feed_name == "depth":
            state.health["depth_connected"] = status in {"connected", "receiving"}
            state.health["depth_state"] = status
        elif feed_name == "market":
            connected = status in {"connected", "receiving"}
            state.health["market_feed_connected"] = connected
            state.health["market_feed_state"] = status
            # The combined socket carries both logical streams. Keep the
            # individual status fields aligned with the socket lifecycle.
            state.health["futures_connected"] = connected
            state.health["futures_state"] = status
            state.health["spot_connected"] = connected
            state.health["spot_state"] = status
        else:
            key = f"{feed_name}_connected"
            state_key = f"{feed_name}_state"
            state.health[key] = status == "connected"
            state.health[state_key] = status

        if error:
            state.health["last_error"] = error
        elif status == "connected":
            state.health["last_error"] = None

    schedule_broadcast(combined_health_snapshot())


def on_depth(
    side: str,
    rows: list[dict[str, Any]],
    received_ms: int,
) -> None:
    with state.lock:
        state.health["depth_connected"] = True
        state.health["depth_updates"] += 1
        state.health["last_depth_ms"] = received_ms
        state.health["last_error"] = None

    payload = state.orderbook.apply_side(
        side,
        rows,
        received_ms,
    )

    if payload:
        # Only a complete paired book is sent to the market engines.
        book = state.orderbook.normalized_book()
        if book is not None and int(book["timestamp_ms"]) == int(payload["ts"]):
            with liquidity_zone_lock:
                zones_payload = liquidity_zone_engine.on_book(book)
                refresh_major_liquidity(int(book["timestamp_ms"]))
            feature_engine.on_book(book)
            zones_payload = volume_evidence(zones_payload)
            feature_engine.on_liquidity(zones_payload)
            schedule_broadcast(zones_payload)

            with event_engine_lock:
                emitted = event_engine.on_book(book)
            handle_engine_outputs(emitted)
            publish_market_state()
        schedule_broadcast(payload)

    schedule_broadcast(combined_health_snapshot())


def on_futures(response: dict[str, Any]) -> None:
    global amt_context_engine, local_amt_needs_recovery
    if FEED_SOURCE == "local":
        response = dict(response)
        response["__replay_timestamp_ms"] = response.pop("__local_received_ts_ms")
        if local_amt_needs_recovery:
            root = Path(os.getenv("AMT_HISTORICAL_FUTURES_ROOT", str(Path(os.getenv(
                "NIFTY_DATA_ROOT", str(BASE_DIR.parent / "data" / "nifty")))/"futures_full")))
            amt_context_engine, recovery = recover_local_amt(amt_context_engine.config, root,
                int(response["__replay_timestamp_ms"]), local_amt_previous_engine, allow_archive=False)
            local_amt_needs_recovery = False
            with state.lock:
                state.health['local_amt_recovery'] = recovery
    with state.lock:
        state.health["futures_connected"] = True
        state.health["futures_updates"] += 1
        state.health["last_futures_ms"] = response.get("__replay_timestamp_ms", int(time.time() * 1000)) if FEED_SOURCE == "local" else int(time.time() * 1000)
        state.health["last_error"] = None

    planner = globals().get('manual_options')
    market_lock = globals().get('manual_market_lock')
    market = globals().get('manual_live_market')
    if planner is not None and market_lock is not None and market is not None:
        identity = response.get('__local_futures_identity') or {}
        sid = str(identity.get('security_id') or '')
        ts_manual = response.get('__replay_timestamp_ms')
        price_manual = safe_float(response.get('LTP', response.get('ltp')))
        if sid and ts_manual is not None and price_manual is not None:
            with market_lock:
                market['futures'] = {'price': price_manual, 'ts_ms': int(ts_manual),
                                     'security_id': sid, 'source_ref': f'IPC:FUT:{ts_manual}',
                                     'source_generation':manual_market_generation,
                                     'ipc_epoch':(response.get('__local_ipc_ref') or {}).get('epoch'),
                                     'ipc_sequence':(response.get('__local_ipc_ref') or {}).get('sequence')}
            planner.enqueue_future(sid, price_manual, int(ts_manual), True, response.get('__local_ipc_ref'))

    payload = state.trade.apply(response)
    if payload.get('flow_segment_boundary'):
        with event_engine_lock:
            event_engine.discard_pending_at_discontinuity()
    feature_engine.on_trade(payload)
    amt_context = amt_context_engine.on_trade(payload)
    research_amt = globals().get('paper_research_amt')
    paper_amt_context = research_amt.on_trade(payload) if research_amt is not None else None
    feature_engine.update_context(amt_5m=amt_context)
    analyst_amt_trail.observe(amt_context, int(payload["ts"]))

    # Keep Liquidity Zone proximity/cross state aligned with the live futures LTP.
    ltp = payload.get("ltp")
    if ltp is not None:
        with liquidity_zone_lock:
            zone_price_payload = liquidity_zone_engine.on_price({
                "timestamp_ms": payload["ts"],
                "ltp": ltp,
            })
            refresh_major_liquidity(int(payload["ts"]), float(ltp))
        zone_price_payload = volume_evidence(zone_price_payload)
        feature_engine.on_liquidity(zone_price_payload)

    # Every futures packet updates the pending Event Engine price path. This
    # is separate from whether the packet qualifies as a directional flow event.
    ltp = payload.get("ltp")
    if ltp is not None:
        with event_engine_lock:
            emitted = event_engine.on_price({
                "timestamp_ms": payload["ts"],
                "ltp": ltp,
            })
        handle_engine_outputs(emitted)

    # Start a new flow candidate only when the conservative live TradeEngine
    # has an eligible quote-aware flow event and a causal DOM book exists.
    flow_event = state.trade.last_flow_event
    if flow_event is not None:
        with liquidity_zone_lock:
            zones_payload = liquidity_zone_engine.on_flow(flow_event)
            refresh_major_liquidity(int(flow_event["timestamp_ms"]), safe_float(ltp))
        zones_payload = volume_evidence(zones_payload)
        feature_engine.on_liquidity(zones_payload)
        schedule_broadcast(zones_payload)

        flow_ts = int(flow_event["timestamp_ms"])
        causal_book = state.orderbook.causal_book(flow_ts)
        if causal_book is not None:
            with event_engine_lock:
                emitted = event_engine.on_flow(
                    flow_event,
                    causal_book,
                )
            handle_engine_outputs(emitted)

    execution_context = execution_context_engine.on_market_state(feature_engine.snapshot(payload["ts"], record=False))
    feature_engine.update_context(execution_1m=execution_context)
    setup_context = setup_engine.on_market_state(feature_engine.snapshot(payload["ts"], record=False))
    feature_engine.update_context(setup_v1=setup_context)
    if FEED_SOURCE == "local" and not local_journal_ready:
        signal_context = SignalEngineV1._no_trade(int(payload["ts"]), datetime.now(IST).date().isoformat(),
                                                 ["LOCAL_JOURNAL_RECOVERY_FAILED"])
    else:
        decision_state = feature_engine.snapshot(payload["ts"], record=False)
        observed = response.get('__local_futures_identity') if FEED_SOURCE == 'local' else None
        paper_observations = []
        signal_context = evaluate_signal(signal_engine, decision_state, observed, paper_plans,
                                          on_observation=paper_observations.append)
    if signal_context.get("status") == "PAPER_SIGNAL":
        try:
            if paper_observations:
                paper_signal_journal.append_observation(signal_context["session_date"], paper_observations[0])
            else:
                paper_signal_journal.append(signal_context["session_date"], signal_context["paper_signal"])
        except Exception:
            logger.exception("Phase 8 paper observation journal write failed")
            paper_plans.discard_unpersisted(signal_context["signal_id"])
            paper_observations.clear()
        if paper_observations:
            schedule_broadcast(paper_observations[0])
    feature_engine.update_context(signal_v1=signal_context)
    strategy = globals().get('amt_absorption_strategy')
    if strategy is not None:
        lock = globals().get('manual_market_lock')
        if lock is not None:
            with lock:
                strategy_market = dict(manual_live_market)
        else:
            strategy_market = None
        strategy_context = strategy.on_market_state(
            feature_engine.snapshot(payload['ts'], record=False), strategy_market,
            persist=amt_absorption_journal.append)
        feature_engine.update_context(amt_absorption_v1=strategy_context)
    research_strategy = globals().get('paper_research_strategy')
    paper_worker = globals().get('paper_coordinator')
    if research_strategy is not None and paper_worker is not None:
        research_state = feature_engine.snapshot(payload['ts'], record=False)
        research_state['amt_5m'] = paper_amt_context
        research_result = research_strategy.on_market_state(research_state)
        with state.lock:
            state.health['paper_research_context'] = {
                'regime':research_result.get('regime'),
                'reason':research_result.get('reason'),
                'profile_quality':paper_amt_context.get('profile_quality') if paper_amt_context else None,
                'profile_mode':paper_amt_context.get('profile_evaluation_mode') if paper_amt_context else None,
                'absorption_status':research_result.get('absorption_status'),
                'timestamp_ms':payload['ts']}
        new_plan = research_result.get('new_plan')
        identity = response.get('__local_futures_identity') or {}
        pending = research_strategy.pending
        if (research_result.get('absorption_status')=='ABSORPTION_CANDIDATE' and pending and
                pending.get('event_ts')==payload['ts']):
            paper_worker.submit('shadow', {'shadow_id':f"SHADOW:{research_result['session_date']}:{pending['event_id']}",
                'session_date':research_result['session_date'],'event_id':pending['event_id'],
                'observed_ms':int(payload['ts']),'evaluation_mode':'LIVE_PAPER_RESEARCH',
                'defended':dict(pending['level']),'direction':'LONG' if pending['sign']==1 else 'SHORT',
                'bid':payload.get('best_bid'),'ask':payload.get('best_ask'),
                'source_ref':response.get('__local_ipc_ref'),
                'note':'Unconfirmed earlier-entry observation; no fill, SL, target or alert'})
        if new_plan is not None:
            paper_plan = dict(new_plan, futures_identity=dict(identity),
                              futures_source_ref=response.get('__local_ipc_ref'),
                              evidence_label='LIVE_PAPER_RESEARCH / APPROXIMATE_PROFILE / UNVERIFIED_EDGE',
                              acceptance_validation=validate_breakout_acceptance(
                                  new_plan, research_strategy.accepted,
                                  research_strategy.acceptance_validation_bars,
                                  proximity=research_strategy.config.boundary_proximity_points))
            paper_worker.submit('plan', paper_plan)
        paper_worker.submit('quote', {'ts':int(payload['ts']), 'ltp':payload.get('ltp'),
            'bid':payload.get('best_bid'), 'ask':payload.get('best_ask'),
            'security_id':str(identity.get('security_id') or ''),
            'exchange_segment':identity.get('exchange_segment'),
            'source_ref':response.get('__local_ipc_ref')})
    publish_market_state()
    schedule_broadcast(payload)
    schedule_broadcast(combined_health_snapshot())


def on_spot(response: dict[str, Any]) -> None:
    """Receive NIFTY index Ticker packets from the combined market feed."""
    ltp = safe_float(
        response.get(
            "LTP",
            response.get("ltp", response.get("last_price")),
        )
    )
    ts = int(response["__local_received_ts_ms"]) if FEED_SOURCE == "local" else int(time.time() * 1000)
    with state.lock:
        state.health["spot_connected"] = True
        state.health["spot_state"] = "connected"
        state.health["spot_updates"] += 1
        state.health["last_spot_ms"] = ts
        state.health["market_feed_connected"] = True
        state.health["market_feed_state"] = "connected"
        if ltp is not None:
            state.health["spot_ltp"] = ltp
        state.health["last_error"] = None
    market_lock = globals().get('manual_market_lock')
    market = globals().get('manual_live_market')
    if ltp is not None and market_lock is not None and market is not None:
        with market_lock:
            market['spot'] = {'price':ltp,'ts_ms':ts,'source_ref':f'IPC:SPOT:{ts}',
                              'source_generation':manual_market_generation,
                              'ipc_epoch':(response.get('__local_ipc_ref') or {}).get('epoch')}

    feature_engine.on_spot({"timestamp_ms": ts, "ltp": ltp})
    publish_market_state()
    schedule_broadcast({
        "type": "spot",
        "ts": ts,
        "ltp": ltp,
    })
    schedule_broadcast(combined_health_snapshot())


def on_options(payload: dict[str, Any]) -> None:
    # Only an individual Full packet's receive time may refresh a quote.
    # Chain HTTP receipt time supplies model age, never quote age.
    global manual_option_generation
    with manual_market_lock:
        if payload.get('__local_stream') == 'option_quote':
            generation = payload.get('source_generation')
            if payload.get('quality') == 'BOUNDARY':
                manual_option_generation = generation
                manual_option_quotes.clear()
                manual_live_market['options'] = [dict(row, quote_ts_ms=None, quote_source=None)
                                                 for row in manual_live_market.get('options', [])]
                manual_live_market['source'] = 'DHAN_CHAIN_OPTION_FULL_AWAITING_PACKET'
                return
            if manual_option_generation is None:
                # A late terminal may miss the startup boundary while IPC bootstraps.
                # Its first packet starts a fresh optional quote generation.
                manual_option_generation = generation
            elif generation != manual_option_generation:
                return  # Missing generation boundary; no cross-reconnect quote.
            sid = str(payload.get('security_id'))
            rows = manual_live_market.get('options', [])
            matching = [row for row in rows if str(row.get('security_id')) == sid and
                        row.get('metadata_ref') == payload.get('metadata_ref')]
            if payload.get('quality') != 'VALID':
                manual_option_quotes.pop(sid, None)
                manual_live_market['options'] = [dict(row, bid=None, ask=None, quote_ts_ms=None,
                                                     quote_source=None) if row in matching else row for row in rows]
                return
            if not matching: return
            quote = dict(bid=payload['bid'], ask=payload['ask'], bid_qty=payload['bid_qty'],
                         ask_qty=payload['ask_qty'], quote_ts_ms=payload['__local_received_ts_ms'],
                         quote_source='DHAN_FULL_PACKET_RECEIVE', quote_time_kind='COLLECTOR_PACKET_RECEIVE',
                         source_generation=generation, source_ref=payload.get('__local_ipc_ref'))
            manual_option_quotes[sid] = {'metadata_ref':payload['metadata_ref'],
                                         'ipc_epoch':(payload.get('__local_ipc_ref') or {}).get('epoch'),
                                         'quote':quote}
            manual_live_market['options'] = [dict(row, **quote) if row in matching else row for row in rows]
            manual_live_market['source'] = 'DHAN_CHAIN_PLUS_OPTION_FULL_RECEIVE'
            return
        if payload.get('__local_stream') != 'option_chain': return
        epoch = (payload.get('__local_ipc_ref') or {}).get('epoch')
        rows = []
        for original in payload.get('rows', []):
            row = dict(original)
            cached = manual_option_quotes.get(str(row.get('security_id')))
            if (cached and epoch is not None and cached['ipc_epoch'] == epoch and
                    cached['metadata_ref'] == row.get('metadata_ref')):
                row.update(cached['quote'])
            rows.append(row)
        manual_live_market['options'] = rows
        manual_live_market['chain_snapshot_id'] = f"IPC:CHAIN:{payload.get('__local_received_ts_ms')}"
        manual_live_market['source'] = ('DHAN_CHAIN_PLUS_OPTION_FULL_RECEIVE' if any(row.get('quote_ts_ms') for row in rows)
                                        else 'DHAN_CHAIN_SNAPSHOT_NOT_EXECUTABLE')
        manual_live_market['provenance'] = payload.get('provenance')
        manual_live_market['futures_contract'] = payload.get('futures_contract')


def prepare_local_amt():
    """Build isolated AMT state; the async owner installs it before subscribing."""
    cutoff_ms=int(time.time()*1000)
    started=time.monotonic()
    root=Path(os.getenv('AMT_HISTORICAL_FUTURES_ROOT',str(Path(os.getenv(
        'NIFTY_DATA_ROOT',str(BASE_DIR.parent/'data'/'nifty')))/'futures_full')))
    try:
        prepared,recovery=recover_local_amt(amt_context_engine.config,root,cutoff_ms,
                                                      local_amt_previous_engine)
    except Exception as exc:
        prepared=None
        recovery={'status':'FAILED','reason':type(exc).__name__,'cutoff_ms':cutoff_ms}
        logger.exception('Local AMT preparation failed; terminal initialization cannot complete')
    recovery['elapsed_ms']=int((time.monotonic()-started)*1000)
    return prepared,recovery


async def start_live_adapter():
    global adapter, amt_context_engine, local_amt_previous_engine
    try:
        if FEED_SOURCE == 'local':
            prepared,recovery = await asyncio.to_thread(prepare_local_amt)
            # Publish only on this task after completion. Cancellation during
            # shutdown cannot install a late worker result or open IPC.
            if prepared is None:
                with state.lock:
                    state.health['local_amt_preparation'] = recovery
                raise RuntimeError('Local AMT preparation failed: '+recovery['reason'])
            amt_context_engine = local_amt_previous_engine = prepared
            with state.lock:
                state.health['local_amt_recovery'] = recovery
                state.health['local_amt_preparation'] = recovery
            logger.info('Local AMT preparation before IPC subscription: %s', recovery)
        adapter = create_adapter(
            source=FEED_SOURCE,
            on_depth=on_depth,
            on_futures=on_futures,
            on_spot=on_spot,
            on_options=on_options,
            on_status=on_feed_status,
            on_reset=reset_local_state,
        )
        adapter.start()
        with state.lock:
            state.health['terminal_initialization'] = {'status':'READY'}
        logger.info("NIFTYFlow live adapter started")
        logger.info(
            "NIFTYFlow Event Engine V1 enabled: direct_window=%.0fms max_book_age=%.0fms",
            event_engine.config.direct_window_ms,
            event_engine.config.max_book_age_ms,
        )
        logger.info(
            "NIFTYFlow Liquidity Zone Engine V1.1 lifecycle hardening enabled: min_size_pct=%.1f developing=%.1f strong=%.1f",
            liquidity_zone_engine.config.min_size_percentile,
            liquidity_zone_engine.config.developing_score,
            liquidity_zone_engine.config.strong_score,
        )
        logger.info(
            "NIFTYFlow Unified Feature Engine V1 enabled: tick_size=%.2f top_depth_levels=%d flow_window_ms=%d",
            feature_engine.config.tick_size,
            feature_engine.config.top_depth_levels,
            feature_engine.config.flow_window_ms,
        )
        logger.info(
            "NIFTYFlow AMT 5M Context Engine enabled: bar=%dm profile_bin=%.2f value_area=%.0f%% IB=%dm",
            amt_context_engine.config.bar_interval_minutes,
            amt_context_engine.config.profile_bin_size_points,
            amt_context_engine.config.value_area_fraction * 100,
            amt_context_engine.config.initial_balance_minutes,
        )
    except Exception as exc:
        logger.exception("Live adapter did not start: %s", exc)
        with state.lock:
            state.health["last_error"] = str(exc)
            state.health['terminal_initialization'] = {'status':'FAILED','reason':type(exc).__name__}


@asynccontextmanager
async def lifespan(app: FastAPI):
    global main_loop, adapter, broadcaster

    main_loop = asyncio.get_running_loop()
    manual_options.start()
    if paper_coordinator is not None:
        paper_coordinator.start()
    broadcaster = BoundedBroadcaster(main_loop, broadcast, resync_ui_clients)
    is_open = market_is_open()

    with state.lock:
        state.health["market_open"] = is_open
        state.health["session"] = "open" if is_open else "closed"
        state.health["market_open_time"] = MARKET_OPEN.strftime("%H:%M")
        state.health["market_close_time"] = MARKET_CLOSE.strftime("%H:%M")

    with state.lock:
        state.health['terminal_initialization'] = {'status':'PREPARING','started_ts_ms':int(time.time()*1000)}
    # Serve diagnostic HTTP while historical preparation runs. No market
    # subscription/engine callbacks exist until the prepared state is installed.
    startup = asyncio.create_task(start_live_adapter())
    if FEED_SOURCE != 'local':
        await startup  # Preserve legacy/direct adapter startup behavior.

    try:
        yield
    finally:
        if not startup.done():
            startup.cancel()
        await asyncio.gather(startup, return_exceptions=True)

        if adapter:
            adapter.stop()
        manual_options.stop()
        if paper_coordinator is not None:
            paper_coordinator.stop()
        await broadcaster.stop()

        # Cleanly finalize any still-pending events for shutdown diagnostics. These
        # events are not broadcast because the market session is ending.
        with event_engine_lock:
            event_engine.finalize_all()

        logger.info("NIFTYFlow stopped")


app = FastAPI(
    title="NIFTYFlow Terminal",
    version="0.15.2-phase10-2-analyst-ui",
    lifespan=lifespan,
)

replay_manager = register_replay_routes(app, BASE_DIR,
    paper_evidence_path=os.getenv('NIFTYFLOW_PAPER_EVIDENCE_PATH') or None)


@app.get("/")
async def root() -> FileResponse:
    return FileResponse(BASE_DIR / "frontend" / "index.html")


@app.get("/health")
async def health() -> dict[str, Any]:
    with state.lock:
        state.health["market_open"] = market_is_open()
        state.health["session"] = (
            "open" if state.health["market_open"] else "closed"
        )
    return combined_health_snapshot()


def _manual_demo_clock():
    day = datetime.now(IST).date()
    return int(datetime.combine(day, dt_time(10, 0), IST).timestamp()*1000)


@app.get('/api/manual-options/context')
async def manual_options_context():
    with manual_market_lock:
        live = dict(manual_live_market)
    now_ms = int(time.time()*1000)
    option_rows = live.get('options') or []
    fresh_full = sum(r.get('quote_source')=='DHAN_FULL_PACKET_RECEIVE' and
                     isinstance(r.get('quote_ts_ms'),int) and
                     0 <= now_ms-r['quote_ts_ms'] <= 2_500 for r in option_rows)
    fresh_chain = sum(isinstance(r.get('chain_ts_ms'), int) and
                      0 <= now_ms-r['chain_ts_ms'] <= 30_000 for r in option_rows)
    valid_iv = sum(isinstance(r.get('iv'), (int, float)) and
                   math.isfinite(r['iv']) and r['iv'] > 0 and
                   isinstance(r.get('chain_ts_ms'), int) and
                   0 <= now_ms-r['chain_ts_ms'] <= 30_000 for r in option_rows)
    verified_contracts = sum(bool(r.get('metadata_ref')) and
                             str(r.get('security_id') or '').isdigit() and
                             r.get('type') in ('CE', 'PE') and
                             isinstance(r.get('lot_size'), int) and r['lot_size'] > 0 and
                             isinstance(r.get('tick_size'), (int, float)) and r['tick_size'] > 0
                             for r in option_rows)
    fut, spot = live.get('futures') or {}, live.get('spot') or {}
    return {'origin':'External manual setup — FYERS', 'demo_available':manual_options_demo,
            'history_recovery_error':manual_options.recovery_error,
            'demo_now_ms':_manual_demo_clock() if manual_options_demo else None,
            'demo_contract':synthetic_demo_market(_manual_demo_clock())['futures_contract'] if manual_options_demo else None,
            'live_contract':live.get('futures_contract'),
            'live_source':live.get('source'),
            'live_chain_rows':len(option_rows),
            'fresh_chain_model_rows':fresh_chain,
            'valid_iv_rows':valid_iv,
            'verified_contract_rows':verified_contracts,
            'fresh_full_quote_rows':fresh_full,
            'futures_age_ms':now_ms-fut['ts_ms'] if isinstance(fut.get('ts_ms'),int) else None,
            'spot_age_ms':now_ms-spot['ts_ms'] if isinstance(spot.get('ts_ms'),int) else None,
            'live_quote_limitation':'Chain HTTP time is not an option quote time. Optional selected-option Full packets use collector receive time, not exchange quote time; live estimates require fresh validated packets, current chain model inputs and unchanged generation.'}


@app.post('/api/manual-options/preview')
async def manual_options_preview(body: dict[str, Any]):
    demo = body.get('demo') is True
    if demo and not manual_options_demo: raise HTTPException(403, 'Synthetic demo mode is disabled')
    if manual_options.recovery_error: raise HTTPException(503, 'Manual-plan recovery unresolved: '+manual_options.recovery_error)
    if manual_cost_policy_error: raise HTTPException(503, 'Options cost policy invalid: '+manual_cost_policy_error)
    now_ms = _manual_demo_clock() if demo else int(time.time()*1000)
    with manual_market_lock: market = synthetic_demo_market(now_ms) if demo else dict(manual_live_market)
    try:
        row = await asyncio.to_thread(manual_plan_preview, body.get('setup') or {}, market, now_ms, manual_cost_policy)
    except ValueError as exc: raise HTTPException(422, str(exc)) from None
    token = _remember_manual_preview(row, demo)
    return {'preview_token': token, **row}


def _remember_manual_preview(row, demo):
    token = uuid.uuid4().hex
    with manual_market_lock:
        if len(manual_previews) > 128: manual_previews.clear()
        manual_previews[token] = (row, time.monotonic(), demo)
    return token


@app.post('/api/manual-options/save')
async def manual_options_save(body: dict[str, Any]):
    token = body.get('preview_token')
    with manual_market_lock: cached = manual_previews.pop(token, None)
    if cached is None: raise HTTPException(409, 'Preview missing or already used; refresh it')
    row, created, demo = cached
    if time.monotonic()-created > (30 if demo else 3): raise HTTPException(409, 'Preview expired; refresh it')
    if row['status'] != 'PREVIEW_READY': raise HTTPException(409, row['status'])
    now_ms = _manual_demo_clock() if demo else int(time.time()*1000)
    with manual_market_lock:
        market = synthetic_demo_market(now_ms) if demo else dict(manual_live_market)
    try:
        save_evidence = await asyncio.to_thread(validate_save_time, row, market, now_ms, manual_cost_policy)
    except SaveRefreshRequired as exc:
        refreshed = exc.refreshed_preview
        new_token = _remember_manual_preview(refreshed, demo)
        raise HTTPException(409, {'message':str(exc),
                                  'refreshed_preview':{'preview_token':new_token, **refreshed}}) from None
    except ValueError as exc:
        raise HTTPException(409, str(exc)) from None
    frozen = {**row, 'save_time_evidence':save_evidence,
              'armed_ts_ms':now_ms, 'saved_at_ms':int(time.time()*1000), 'demo':demo}
    try: return await asyncio.to_thread(manual_options.save, frozen)
    except (OSError, ValueError) as exc: raise HTTPException(409, f'Save failed: {type(exc).__name__}') from None


@app.get('/api/manual-options/plans')
async def manual_options_plans():
    return {'plans':await asyncio.to_thread(manual_options.store.list)}


@app.post('/api/manual-options/{plan_id}/cancel')
async def manual_options_cancel(plan_id: str):
    try: return await asyncio.to_thread(manual_options.cancel, plan_id, int(time.time()*1000))
    except (KeyError, ValueError, FileNotFoundError): raise HTTPException(404, 'Plan not found') from None


@app.post('/api/manual-options/demo/observe')
async def manual_options_demo_observe(body: dict[str, Any]):
    if not manual_options_demo: raise HTTPException(403, 'Synthetic demo mode is disabled')
    try:
        ts_ms = int(body['ts_ms']); price = float(body['futures_price'])
        if not math.isfinite(price) or price <= 0: raise ValueError()
        await asyncio.to_thread(manual_options.observe_future, '61471', price, ts_ms, True, None, True)
    except (KeyError, TypeError, ValueError): raise HTTPException(422, 'Invalid synthetic observation') from None
    return {'source':'SYNTHETIC_DEMO_NEVER_LIVE','plans':await asyncio.to_thread(manual_options.store.list)}


@app.get("/api/events")
async def api_events(limit: int = 50, research: bool = False) -> dict[str, Any]:
    limit = max(1, min(int(limit), 200))
    with event_history_lock:
        rows = list(event_history)[-limit:]

    if research:
        return dict(type='event_research_history',
                    capture=event_research_capture.health(),
                    retention=dict(kind='IN_MEMORY_EVENT_HISTORY', capacity=event_history.maxlen,
                                   retained_events=len(rows), restart_durable=False),
                    events=[row['research_evidence'] for row in rows if 'research_evidence' in row])

    compact = [
        row.get("ui_payload", row)
        for row in rows
        if isinstance(row, dict)
    ]
    return {
        "type": "event_history",
        "engine": "NIFTYFlow-Event-Engine-V1",
        "count": len(compact),
        "events": compact,
    }


@app.get("/api/liquidity-zones")
async def api_liquidity_zones(limit: int = 50) -> dict[str, Any]:
    limit = max(1, min(int(limit), 100))
    with liquidity_zone_lock:
        return liquidity_zone_engine.zones_snapshot(limit=limit)


@app.get("/api/event-engine")
async def api_event_engine() -> dict[str, Any]:
    with event_engine_lock:
        return {
            "type": "event_engine",
            **event_engine.health(),
        }


@app.get('/api/paper-observations')
async def api_paper_observations() -> dict[str, Any]:
    return dict(type='paper_observation_snapshot',
                observations=paper_plans.signal_observations(int(time.time() * 1000)))


@app.get("/api/market-state")
async def api_market_state() -> dict[str, Any]:
    """Return the current Phase 3 standardized feature contract."""
    return feature_engine.snapshot(record=False)


@app.get("/api/market-state/history")
async def api_market_state_history(limit: int = 100) -> dict[str, Any]:
    return feature_engine.history(limit)


@app.get("/api/feature-engine")
async def api_feature_engine() -> dict[str, Any]:
    return {"type": "feature_engine_health", **feature_engine.health()}


@app.get("/api/amt-context")
async def api_amt_context() -> dict[str, Any]:
    """Return the current causal 5-minute auction/context state."""
    return {"type": "amt_context", **amt_context_engine.context(int(time.time() * 1000))}


@app.get('/analyst-ui.js')
async def analyst_script() -> FileResponse:
    return FileResponse(BASE_DIR / 'frontend' / 'analyst-ui.js', media_type='application/javascript')


@app.get('/manual-options.js')
async def manual_options_script() -> FileResponse:
    return FileResponse(BASE_DIR / 'frontend' / 'manual-options.js', media_type='application/javascript')


@app.get('/analyst-ui.css')
async def analyst_style() -> FileResponse:
    return FileResponse(BASE_DIR / 'frontend' / 'analyst-ui.css', media_type='text/css')


@app.get('/api/analyst/candles')
async def api_analyst_candles(limit: int = 480) -> dict[str, Any]:
    """Read-only chart bootstrap; never constructs synthetic historical candles."""
    one_minute = execution_context_engine.chart_bars(limit)
    five_minute = amt_context_engine.chart_bars()
    return {**one_minute, 'bars_5m': five_minute['bars'],
            'current_bar_5m': five_minute['current_bar'],
            'last_input_ts_5m': five_minute['last_input_ts_ms']}


@app.get("/api/analyst/amt-levels")
async def api_analyst_amt_levels(limit: int = 2400) -> dict[str, Any]:
    """Timestamped, observed AMT levels for live chart refresh/zoom."""
    return analyst_amt_trail.snapshot(limit)


@app.get("/api/execution-context")
async def api_execution_context() -> dict[str, Any]:
    return execution_context_engine.context(int(time.time()*1000))


@app.get("/api/major-liquidity-zones")
async def api_major_liquidity_zones() -> dict[str, Any]:
    return major_liquidity_engine.snapshot(int(time.time() * 1000))

@app.get("/api/setup-context")
async def api_setup_context() -> dict[str, Any]:
    return setup_engine.context(int(time.time() * 1000))


@app.get("/api/signal-context")
async def api_signal_context() -> dict[str, Any]:
    return signal_engine.context(int(time.time() * 1000))


@app.get("/api/paper-signal-history")
async def api_paper_signal_history(limit: int = 25) -> dict[str, Any]:
    return {"type": "paper_signal_history", "paper_only": True,
            "execution_enabled": False,
            "observations": signal_engine.recent_paper_observations(limit)}


@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket) -> None:
    await websocket.accept()
    async with clients_lock:
        admitted = len(clients) < 32
        if admitted: clients.add(websocket)
    if not admitted:
        await asyncio.wait_for(websocket.close(code=1013, reason='UI capacity reached'), .5)
        return

    await websocket.send_text(
        json.dumps(
            state.orderbook.snapshot(),
            separators=(",", ":"),
        )
    )

    await websocket.send_text(
        json.dumps(
            {
                "type": "trade_snapshot",
                "ts": 0,
                "ltp": state.trade.prev_ltp,
                "ltq": 0,
                "volume": state.trade.prev_volume or 0,
                "volume_delta": 0,
                "classification": "initial",
                "estimated_buy": state.trade.estimated_buy,
                "estimated_sell": state.trade.estimated_sell,
                "estimated_delta": (
                    state.trade.estimated_buy
                    - state.trade.estimated_sell
                ),
                "cvd": state.trade.cvd,
                "unknown_volume": state.trade.unknown_volume,
                "quantity_evidence_class": state.trade.last_quantity_evidence_class,
                "quantity_confidence": state.trade.last_quantity_confidence,
                "quote_integrity": state.trade.last_quote_integrity,
            },
            separators=(",", ":"),
        )
    )

    with event_history_lock:
        snapshot_events = [
            row.get("ui_payload", row)
            for row in event_history
        ]

    await websocket.send_text(
        json.dumps(
            {
                "type": "spot_snapshot",
                "ts": state.health.get("last_spot_ms", 0),
                "ltp": state.health.get("spot_ltp"),
            },
            separators=(",", ":"),
        )
    )

    with liquidity_zone_lock:
        zone_snapshot = liquidity_zone_engine.zones_snapshot(limit=100)
    await websocket.send_text(
        json.dumps(
            {
                "type": "liquidity_zones_snapshot",
                **zone_snapshot,
            },
            separators=(",", ":"),
        )
    )

    await websocket.send_text(
        json.dumps(
            {
                "type": "event_snapshot",
                "engine": "NIFTYFlow-Event-Engine-V1",
                "events": snapshot_events,
            },
            separators=(",", ":"),
        )
    )

    await websocket.send_text(
        json.dumps(major_liquidity_engine.snapshot(int(time.time() * 1000)), separators=(",", ":"), default=str)
    )
    await websocket.send_text(
        json.dumps(feature_engine.snapshot(record=False), separators=(",", ":"), default=str)
    )
    await websocket.send_json(await api_paper_observations())

    await websocket.send_text(
        json.dumps(
            combined_health_snapshot(),
            separators=(",", ":"),
        )
    )

    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        pass
    finally:
        async with clients_lock:
            clients.discard(websocket)
