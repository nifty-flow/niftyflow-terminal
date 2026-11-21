"""NIFTYFlow Unified Feature Engine V1.

A deterministic, source-timestamped bridge between the existing microstructure
engines and downstream context/setup/signal engines. It emits evidence/features,
not trade recommendations. Missing Phase 4/5 inputs remain explicit nulls.
"""
from __future__ import annotations

import math
import threading
import time
from collections import deque
from dataclasses import asdict, dataclass, field
from typing import Any, Mapping, Optional

ENGINE_VERSION = "NIFTYFlow-Unified-Feature-Engine-V1.0.1"
MARKET_STATE_SCHEMA_VERSION = "NIFTYFlow-MarketState-V1.5"
ACTIVE_ZONE_STATES = {"NEW", "DEVELOPING", "STRONG", "WEAKENING"}


def _number(value: Any) -> Optional[float]:
    try:
        if value is None:
            return None
        number = float(value)
        return number if math.isfinite(number) else None
    except (TypeError, ValueError, OverflowError):
        return None


def _integer(value: Any) -> Optional[int]:
    number = _number(value)
    return int(number) if number is not None else None


def _timestamp(payload: Mapping[str, Any], *keys: str) -> Optional[int]:
    for key in keys:
        value = _integer(payload.get(key))
        if value is not None and value > 0:
            return value
    return None


def _plain_number(value: Optional[float], digits: int = 6) -> Optional[float]:
    if value is None or not math.isfinite(value):
        return None
    return round(float(value), digits)


@dataclass(frozen=True)
class FeatureEngineConfig:
    tick_size: float = 0.05
    top_depth_levels: int = 10
    flow_window_ms: int = 10_000
    price_horizons_seconds: tuple[int, ...] = (1, 5, 30)
    max_price_reference_lag_ms: int = 2_000
    max_book_age_ms: int = 1_500
    max_flow_age_ms: int = 2_500
    max_spot_age_ms: int = 5_000
    max_liquidity_age_ms: int = 2_000
    max_event_age_ms: int = 10_000
    max_amt_context_age_ms: int = 15_000
    min_directional_observations: int = 5
    spread_warning_ticks: float = 10.0
    spread_critical_ticks: float = 20.0
    price_history_size: int = 20_000
    flow_history_size: int = 20_000
    event_history_size: int = 500
    market_state_history_size: int = 1_000

    def __post_init__(self) -> None:
        if self.tick_size <= 0:
            raise ValueError("tick_size must be positive")
        if self.top_depth_levels < 1:
            raise ValueError("top_depth_levels must be >= 1")
        if self.flow_window_ms < 1:
            raise ValueError("flow_window_ms must be >= 1")
        if self.min_directional_observations < 1:
            raise ValueError("min_directional_observations must be >= 1")
        if self.spread_warning_ticks <= 0 or self.spread_critical_ticks <= 0:
            raise ValueError("spread thresholds must be positive")
        if self.spread_critical_ticks < self.spread_warning_ticks:
            raise ValueError("spread_critical_ticks must be >= spread_warning_ticks")
        if any(h < 1 for h in self.price_horizons_seconds):
            raise ValueError("price horizons must be positive seconds")
        for key in (
            "max_price_reference_lag_ms",
            "max_book_age_ms",
            "max_flow_age_ms",
            "max_spot_age_ms",
            "max_liquidity_age_ms",
            "max_event_age_ms",
            "max_amt_context_age_ms",
        ):
            if getattr(self, key) < 0:
                raise ValueError(f"{key} must be >= 0")


@dataclass
class MarketState:
    """Versioned feature contract consumed by UI, replay and future setup logic."""

    type: str = "market_state"
    schema_version: str = MARKET_STATE_SCHEMA_VERSION
    engine_version: str = ENGINE_VERSION
    timestamp_ms: int = 0

    # Current market prices / best bid-offer.
    spot: Optional[float] = None
    futures: Optional[float] = None
    mid: Optional[float] = None
    best_bid: Optional[float] = None
    best_ask: Optional[float] = None
    spread: Optional[float] = None
    spread_ticks: Optional[float] = None
    spread_status: Optional[str] = None

    # Phase 4: developing 5-minute AMT context. The nested object contains
    # provenance, previous-session references, bar completeness and auction evidence.
    vpoc: Optional[float] = None
    vah: Optional[float] = None
    val: Optional[float] = None
    vwap: Optional[float] = None
    ib_high: Optional[float] = None
    ib_low: Optional[float] = None
    auction_state: Optional[str] = None
    value_location: Optional[str] = None
    amt_5m: dict[str, Any] = field(default_factory=dict)
    execution_1m: dict[str, Any] = field(default_factory=dict)
    major_liquidity: dict[str, Any] = field(default_factory=dict)
    setup_v1: dict[str, Any] = field(default_factory=dict)
    signal_v1: dict[str, Any] = field(default_factory=dict)

    # Flow features.
    delta: Optional[float] = None
    cvd: Optional[float] = None
    delta_rate: Optional[float] = None
    delta_rate_raw: Optional[float] = None
    delta_rate_status: Optional[str] = None
    volume: Optional[float] = None
    volume_delta: Optional[float] = None
    flow_imbalance: Optional[float] = None
    flow_imbalance_raw: Optional[float] = None
    flow_imbalance_status: Optional[str] = None
    flow_window_direction: Optional[str] = None
    estimated_delta: Optional[float] = None
    unknown_volume: Optional[float] = None
    flow_direction: Optional[str] = None
    latest_packet_status: Optional[str] = None
    quantity_confidence: Optional[str] = None
    quantity_evidence_class: Optional[str] = None
    quote_integrity: Optional[str] = None

    # Liquidity structure / level-based features.
    nearest_bid_zone: Optional[dict[str, Any]] = None
    nearest_ask_zone: Optional[dict[str, Any]] = None
    strong_bid_zones: list[dict[str, Any]] = field(default_factory=list)
    strong_ask_zones: list[dict[str, Any]] = field(default_factory=list)
    strong_bid_zone_count: int = 0
    strong_ask_zone_count: int = 0
    liquidity_persistence: dict[str, Any] = field(default_factory=dict)
    replenishment: dict[str, Any] = field(default_factory=dict)
    reduction: dict[str, Any] = field(default_factory=dict)

    # Event fields are evidence scores from Event Engine V1, not event truth labels.
    absorption: Optional[dict[str, Any]] = None
    exhaustion: Optional[dict[str, Any]] = None
    continuation: Optional[dict[str, Any]] = None
    latest_event: Optional[dict[str, Any]] = None
    amt_absorption_v1: dict[str, Any] = field(default_factory=dict)

    # Price-response and risk/context placeholders.
    displacement: dict[str, Any] = field(default_factory=dict)
    rejection: Optional[dict[str, Any]] = None
    acceptance: Optional[dict[str, Any]] = None
    distance_to_zone: Optional[float] = None
    distance_to_structure: Optional[float] = None

    # Explicitly indicate which later-phase contexts are not implemented yet.
    context_status: dict[str, Any] = field(default_factory=dict)
    availability: dict[str, bool] = field(default_factory=dict)
    source_timestamps_ms: dict[str, Optional[int]] = field(default_factory=dict)
    data_quality: dict[str, Any] = field(default_factory=dict)
    book_features: dict[str, Any] = field(default_factory=dict)
    flow_features: dict[str, Any] = field(default_factory=dict)
    flow_semantics: dict[str, str] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


class UnifiedFeatureEngineV1:
    """Normalize existing engine outputs into a causal MarketState contract.

    Each input method is idempotent for an unchanged snapshot, independently
    rejects source-time regressions, and does not introduce future data. Replay
    callers should pass the frame's event timestamp to ``snapshot``.
    """

    def __init__(self, config: Optional[FeatureEngineConfig] = None) -> None:
        self.config = config or FeatureEngineConfig()
        self._lock = threading.RLock()
        self._book: Optional[dict[str, Any]] = None
        self._book_ts: Optional[int] = None
        self._book_features: dict[str, Any] = {}
        self._trade: Optional[dict[str, Any]] = None
        self._flow_ts: Optional[int] = None
        self._spot: Optional[float] = None
        self._spot_ts: Optional[int] = None
        self._liquidity: Optional[dict[str, Any]] = None
        self._liquidity_ts: Optional[int] = None
        self._context_5m: dict[str, Any] = {}
        self._execution_1m: dict[str, Any] = {}
        self._major_liquidity: dict[str, Any] = {}
        self._setup_v1: dict[str, Any] = {}
        self._signal_v1: dict[str, Any] = {}
        self._amt_absorption_v1: dict[str, Any] = {}
        self._prices: deque[tuple[int, float]] = deque(maxlen=self.config.price_history_size)
        self._flows: deque[tuple[int, Optional[float], Optional[float]]] = deque(maxlen=self.config.flow_history_size)
        self._events: deque[dict[str, Any]] = deque(maxlen=self.config.event_history_size)
        self._event_ids: set[str] = set()
        self._event_id_queue: deque[str] = deque(maxlen=max(1000, self.config.event_history_size * 4))
        self._history: deque[dict[str, Any]] = deque(maxlen=self.config.market_state_history_size)
        self._stats: dict[str, int] = {
            "book_updates": 0,
            "trade_updates": 0,
            "spot_updates": 0,
            "liquidity_updates": 0,
            "events_received": 0,
            "duplicate_events_ignored": 0,
            "out_of_order_updates_ignored": 0,
            "snapshots_emitted": 0,
        }

    @staticmethod
    def _level_map(value: Any) -> dict[float, float]:
        if not isinstance(value, Mapping):
            return {}
        levels: dict[float, float] = {}
        for raw_price, raw_qty in value.items():
            price = _number(raw_price)
            qty = _number(raw_qty)
            if price is None or qty is None or qty <= 0:
                continue
            levels[round(price, 4)] = qty
        return levels

    def on_book(self, book: Mapping[str, Any]) -> None:
        ts = _timestamp(book, "timestamp_ms", "ts", "timestamp")
        if ts is None:
            return
        bids = self._level_map(book.get("bids"))
        asks = self._level_map(book.get("asks"))
        best_bid = _number(book.get("best_bid"))
        best_ask = _number(book.get("best_ask"))
        if bids:
            best_bid = max(bids)
        if asks:
            best_ask = min(asks)
        mid = (
            (best_bid + best_ask) / 2.0
            if best_bid is not None and best_ask is not None
            else best_bid if best_bid is not None
            else best_ask
        )
        spread = best_ask - best_bid if best_bid is not None and best_ask is not None else None
        top_bids = sorted(bids.items(), key=lambda row: row[0], reverse=True)[: self.config.top_depth_levels]
        top_asks = sorted(asks.items(), key=lambda row: row[0])[: self.config.top_depth_levels]
        bid_qty = sum(qty for _, qty in top_bids)
        ask_qty = sum(qty for _, qty in top_asks)
        denominator = bid_qty + ask_qty
        imbalance = (bid_qty - ask_qty) / denominator if denominator > 0 else None
        with self._lock:
            if self._book_ts is not None and ts < self._book_ts:
                self._stats["out_of_order_updates_ignored"] += 1
                return
            self._book = {
                "timestamp_ms": ts,
                "bids": bids,
                "asks": asks,
                "best_bid": best_bid,
                "best_ask": best_ask,
                "mid": mid,
                "spread": spread,
                "crossed": bool(best_bid is not None and best_ask is not None and best_bid > best_ask),
            }
            self._book_ts = ts
            self._book_features = {
                "top_depth_levels": self.config.top_depth_levels,
                "bid_qty_top_n": _plain_number(bid_qty),
                "ask_qty_top_n": _plain_number(ask_qty),
                "imbalance_top_n": _plain_number(imbalance),
                "bid_level_count": len(bids),
                "ask_level_count": len(asks),
                "crossed_book": bool(best_bid is not None and best_ask is not None and best_bid > best_ask),
            }
            self._stats["book_updates"] += 1

    def on_trade(self, trade: Mapping[str, Any]) -> None:
        ts = _timestamp(trade, "ts", "timestamp_ms", "timestamp")
        if ts is None:
            return
        classification = str(trade.get("classification") or "unknown").strip().upper()
        volume_delta = _number(trade.get("volume_delta"))
        signed_delta: Optional[float] = None
        classified_qty: Optional[float] = None
        volume_known = trade.get('flow_segment_status',
                                 'ELIGIBLE' if trade.get('volume_status') != 'UNKNOWN' else 'INELIGIBLE') == 'ELIGIBLE'
        quantity_delta = _number(trade.get('eligible_volume_delta', volume_delta))
        if volume_known and quantity_delta is not None and quantity_delta > 0 and classification == "BUY":
            signed_delta = quantity_delta
            classified_qty = quantity_delta
        elif volume_known and quantity_delta is not None and quantity_delta > 0 and classification == "SELL":
            signed_delta = -quantity_delta
            classified_qty = quantity_delta
        with self._lock:
            if self._flow_ts is not None and ts < self._flow_ts:
                if not volume_known and self._trade is not None:
                    self._trade = {**self._trade, 'volume_status': 'UNKNOWN',
                                   'volume_reasons': list(trade.get('volume_reasons', []))}
                self._stats["out_of_order_updates_ignored"] += 1
                return
            self._trade = dict(trade)
            self._flow_ts = ts
            if trade.get('flow_segment_boundary'):
                self._flows.clear()
            self._flows.append((ts, signed_delta, classified_qty))
            self._stats["trade_updates"] += 1
        ltp = _number(trade.get("ltp"))
        if ltp is not None:
            self.on_price(ts, ltp)

    def on_price(self, timestamp_ms: int, price: float) -> None:
        ts = _integer(timestamp_ms)
        px = _number(price)
        if ts is None or ts <= 0 or px is None:
            return
        with self._lock:
            if self._prices and ts < self._prices[-1][0]:
                self._stats["out_of_order_updates_ignored"] += 1
                return
            if self._prices and ts == self._prices[-1][0]:
                self._prices[-1] = (ts, px)
            else:
                self._prices.append((ts, px))

    def on_spot(self, spot: Mapping[str, Any]) -> None:
        ts = _timestamp(spot, "timestamp_ms", "ts", "timestamp")
        price = _number(spot.get("ltp", spot.get("price", spot.get("spot"))))
        if ts is None or price is None:
            return
        with self._lock:
            if self._spot_ts is not None and ts < self._spot_ts:
                self._stats["out_of_order_updates_ignored"] += 1
                return
            self._spot = price
            self._spot_ts = ts
            self._stats["spot_updates"] += 1

    def on_liquidity(self, snapshot: Mapping[str, Any]) -> None:
        ts = _timestamp(snapshot, "ts", "timestamp_ms", "timestamp")
        if ts is None:
            return
        with self._lock:
            if self._liquidity_ts is not None and ts < self._liquidity_ts:
                self._stats["out_of_order_updates_ignored"] += 1
                return
            self._liquidity = dict(snapshot)
            self._liquidity_ts = ts
            self._stats["liquidity_updates"] += 1

    def on_event(self, event_payload: Mapping[str, Any]) -> None:
        """Accept a full result or UI payload; finalization is causal availability.

        Logical completion describes the evidence window, never visibility.
        Legacy payloads retain their supplied finalization/anchor fallback.
        """
        full: Mapping[str, Any] = event_payload
        ui = event_payload.get("ui_payload")
        if isinstance(ui, Mapping):
            ui_payload = ui
        else:
            ui_payload = event_payload
        event_id_raw = full.get("engine_event_id", ui_payload.get("event_id"))
        event_id = str(event_id_raw) if event_id_raw is not None else ""
        anchor_ts = _timestamp(full, "anchor_timestamp_ms", "ts") or _timestamp(ui_payload, "ts")
        observed_ts = _timestamp(full, "finalized_timestamp_ms") or anchor_ts
        if anchor_ts is None or observed_ts is None:
            return
        evidence = ui_payload.get("evidence") if isinstance(ui_payload.get("evidence"), Mapping) else {}
        normalized = {
            "event_id": event_id or None,
            "timestamp_ms": anchor_ts,
            "available_at_ms": observed_ts,
            "classification": full.get("classification", ui_payload.get("classification")),
            "direction": full.get("direction", ui_payload.get("direction")),
            "event_side": full.get("event_side", ui_payload.get("event_side")),
            "price": _number(full.get("event_price", ui_payload.get("price"))),
            "absorption_score": _number(full.get("absorption_score", evidence.get("absorption"))),
            "exhaustion_score": _number(full.get("exhaustion_score", evidence.get("exhaustion"))),
            "continuation_score": _number(full.get("continuation_score", evidence.get("continuation"))),
            "absorption_strength": full.get("absorption_strength", evidence.get("absorption_strength")),
            "exhaustion_strength": full.get("exhaustion_strength", evidence.get("exhaustion_strength")),
            "continuation_strength": full.get("continuation_strength", evidence.get("continuation_strength")),
            "causal_window_complete": full.get("causal_window_complete", ui_payload.get("causal_window_complete")),
            "evidence_basis": full.get("evidence_basis"),
            "volume_status": full.get("volume_status", "CONSISTENT"),
            "flow_segment_id": full.get("flow_segment_id"),
            "flow_segment_status": full.get("flow_segment_status"),
            "volume_reasons": list(full.get("volume_reasons", [])),
        }
        with self._lock:
            if event_id and event_id in self._event_ids:
                self._stats["duplicate_events_ignored"] += 1
                return
            if event_id:
                if len(self._event_id_queue) == self._event_id_queue.maxlen:
                    old = self._event_id_queue[0]
                    self._event_ids.discard(old)
                self._event_id_queue.append(event_id)
                self._event_ids.add(event_id)
            self._events.append(normalized)
            self._stats["events_received"] += 1

    def update_context(
        self,
        *,
        amt_5m: Optional[Mapping[str, Any]] = None,
        execution_1m: Optional[Mapping[str, Any]] = None,
        major_liquidity: Optional[Mapping[str, Any]] = None,
        setup_v1: Optional[Mapping[str, Any]] = None,
        signal_v1: Optional[Mapping[str, Any]] = None,
        amt_absorption_v1: Optional[Mapping[str, Any]] = None,
    ) -> None:
        """Context extension seam for Phases 4–6."""
        with self._lock:
            if amt_5m is not None:
                self._context_5m = dict(amt_5m)
            if execution_1m is not None:
                self._execution_1m = dict(execution_1m)
            if setup_v1 is not None:
                incoming_ts = _integer(setup_v1.get("timestamp_ms"))
                old_ts = _integer(self._setup_v1.get("timestamp_ms"))
                if incoming_ts is not None and (old_ts is None or incoming_ts >= old_ts):
                    self._setup_v1 = dict(setup_v1)
            if signal_v1 is not None:
                incoming_ts = _integer(signal_v1.get("timestamp_ms"))
                old_ts = _integer(self._signal_v1.get("timestamp_ms"))
                if incoming_ts is not None and (old_ts is None or incoming_ts >= old_ts):
                    self._signal_v1 = dict(signal_v1)
            if amt_absorption_v1 is not None:
                incoming_ts = _integer(amt_absorption_v1.get('timestamp_ms'))
                old_ts = _integer(self._amt_absorption_v1.get('timestamp_ms'))
                if incoming_ts is not None and (old_ts is None or incoming_ts >= old_ts):
                    self._amt_absorption_v1 = dict(amt_absorption_v1)
            if major_liquidity is not None:
                incoming_ts = _integer(major_liquidity.get("timestamp_ms"))
                last_ts = _integer(self._major_liquidity.get("timestamp_ms"))
                if incoming_ts is not None and (last_ts is None or incoming_ts >= last_ts):
                    self._major_liquidity = dict(major_liquidity)

    def _price_at_or_before_locked(self, target_ts: int) -> Optional[tuple[int, float]]:
        for ts, price in reversed(self._prices):
            if ts <= target_ts:
                if target_ts - ts <= self.config.max_price_reference_lag_ms:
                    return ts, price
                return None
        return None

    def _nearest_zone(self, zones: list[dict[str, Any]], reference: Optional[float]) -> Optional[dict[str, Any]]:
        if reference is None:
            return None
        candidates: list[dict[str, Any]] = []
        for zone in zones:
            if not isinstance(zone, Mapping):
                continue
            state = str(zone.get("state", "")).upper()
            price = _number(zone.get("price"))
            if state not in ACTIVE_ZONE_STATES or price is None:
                continue
            item = dict(zone)
            distance_points = abs(reference - price)
            item["distance_points"] = _plain_number(distance_points)
            item["distance_ticks"] = _plain_number(distance_points / self.config.tick_size, 2)
            candidates.append(item)
        if not candidates:
            return None
        return min(candidates, key=lambda item: float(item["distance_points"]))

    def _event_family(self, family: str, latest_event: Optional[dict[str, Any]], as_of_ts: int) -> Optional[dict[str, Any]]:
        if not latest_event:
            return None
        age = as_of_ts - int(latest_event["available_at_ms"])
        if age < 0 or age > self.config.max_event_age_ms:
            return None
        key = f"{family}_score"
        strength_key = f"{family}_strength"
        classification = str(latest_event.get("classification") or "NO_CLEAR_EVIDENCE").upper()
        expected_classification = {
            "absorption": "ABSORPTION_CANDIDATE",
            "exhaustion": "EXHAUSTION_CANDIDATE",
            "continuation": "CONTINUATION_CANDIDATE",
        }[family]
        component_strength = latest_event.get(strength_key)
        selected_candidate = classification == expected_classification
        # A partial/unknown observation window may show a high component band,
        # but it is not yet a completed family candidate for downstream use.
        family_is_candidate = selected_candidate and latest_event.get("causal_window_complete") is True
        return {
            "score": latest_event.get(key),
            # Do not present a strong component score band as a strong event
            # when the event-level classifier selected a different class.
            "strength": component_strength if family_is_candidate else "UNCONFIRMED",
            "component_strength": component_strength,
            "evidence_status": (
                "CANDIDATE" if family_is_candidate
                else "PARTIAL_OR_UNKNOWN_WINDOW" if selected_candidate
                else classification
            ),
            "timestamp_ms": latest_event.get("timestamp_ms"),
            "available_at_ms": latest_event.get("available_at_ms"),
            "age_ms": age,
            "event_id": latest_event.get("event_id"),
            "classification": latest_event.get("classification"),
            "direction": latest_event.get("direction"),
            "event_side": latest_event.get("event_side"),
            "causal_window_complete": latest_event.get("causal_window_complete"),
            "evidence_basis": latest_event.get("evidence_basis"),
            "interpretation": "event-engine evidence score; even a selected candidate is not a confirmed market event or trade signal, and is not proof of execution, intent, or absorption truth",
        }

    def snapshot(self, timestamp_ms: Optional[int] = None, *, record: bool = True,
                 segment_evidence: bool = False) -> dict[str, Any]:
        as_of = _integer(timestamp_ms) if timestamp_ms is not None else int(time.time() * 1000)
        if as_of is None or as_of <= 0:
            as_of = int(time.time() * 1000)
        with self._lock:
            book = dict(self._book) if self._book else None
            book_ts = self._book_ts
            book_features = dict(self._book_features)
            trade = dict(self._trade) if self._trade else None
            flow_ts = self._flow_ts
            spot = self._spot
            spot_ts = self._spot_ts
            liquidity = dict(self._liquidity) if self._liquidity else None
            liquidity_ts = self._liquidity_ts
            # Replay consumers may ask for a state at a historical timestamp.
            # Never expose a source update whose timestamp is later than that frame.
            if book_ts is not None and book_ts > as_of:
                book = None
                book_features = {}
            if flow_ts is not None and flow_ts > as_of:
                trade = None
            if spot_ts is not None and spot_ts > as_of:
                spot = None
            if liquidity_ts is not None and liquidity_ts > as_of:
                liquidity = None
            # Work only on the recent rolling windows rather than copying the
            # full price/flow buffers on every replay frame. A session can have
            # >100k frames, so full-buffer scans here would be quadratic-like.
            flow_cutoff = as_of - self.config.flow_window_ms
            recent_flows: list[tuple[int, Optional[float], Optional[float]]] = []
            for row in reversed(self._flows):
                if row[0] > as_of:
                    continue
                if row[0] < flow_cutoff:
                    break
                recent_flows.append(row)

            current_price_sample: Optional[tuple[int, float]] = None
            recent_prices: list[tuple[int, float]] = []
            min_price_ts: Optional[int] = None
            max_horizon_ms = max(self.config.price_horizons_seconds, default=0) * 1000
            for sample in reversed(self._prices):
                if sample[0] > as_of:
                    continue
                if current_price_sample is None:
                    current_price_sample = sample
                    min_price_ts = sample[0] - max_horizon_ms - self.config.max_price_reference_lag_ms
                if min_price_ts is not None and sample[0] < min_price_ts:
                    break
                recent_prices.append(sample)

            latest_event: Optional[dict[str, Any]] = None
            for event in reversed(self._events):
                if int(event.get("available_at_ms", 0)) <= as_of:
                    latest_event = dict(event)
                    break
            context_5m = dict(self._context_5m)
            context_ts = _integer(context_5m.get("timestamp_ms"))
            if context_ts is not None and context_ts > as_of:
                context_5m = {}
                context_ts = None
            amt_age_ms = max(0, as_of - context_ts) if context_ts is not None and context_ts <= as_of else None
            amt_fresh = bool(context_5m.get("available")) and amt_age_ms is not None and amt_age_ms <= self.config.max_amt_context_age_ms
            execution_1m = dict(self._execution_1m)
            major_liquidity = dict(self._major_liquidity)
            signal_v1 = dict(self._signal_v1)
            amt_absorption_v1 = dict(self._amt_absorption_v1) if int(self._amt_absorption_v1.get('timestamp_ms') or 0) <= as_of else {}
            signal_ts = _integer(signal_v1.get("timestamp_ms"))
            if signal_ts is None or signal_ts > as_of:
                signal_v1 = {}
            elif as_of - signal_ts > 2500:
                signal_v1 = {"type": "signal_context", "schema_version": "NIFTYFlow-Signal-V1",
                             "timestamp_ms": as_of, "status": "NO_TRADE", "paper_signal": None,
                             "execution_enabled": False, "paper_only": True,
                             "blocking_reasons": ["SIGNAL_CONTEXT_STALE"]}
            setup_v1 = dict(self._setup_v1)
            setup_ts = _integer(setup_v1.get("timestamp_ms"))
            if setup_ts is None or setup_ts > as_of:
                setup_v1 = {}
            elif as_of - setup_ts > 5000:
                setup_v1 = {"type": "setup_context", "schema_version": "NIFTYFlow-Setup-V1",
                            "timestamp_ms": as_of, "status": "STALE", "setup": None,
                            "evidence_only": True, "trade_signal": None, "order": None,
                            "blocking_reasons": ["SETUP_CONTEXT_STALE"]}
            major_ts = _integer(major_liquidity.get("timestamp_ms"))
            if major_ts is None or major_ts > as_of:
                major_liquidity = {}
            elif as_of - major_ts > 2500:
                major_liquidity = {**major_liquidity, "available": False, "status": "STALE",
                                   "data_quality": {**(major_liquidity.get("data_quality") or {}),
                                       "flags": list((major_liquidity.get("data_quality") or {}).get("flags", [])) + ["MAJOR_LIQUIDITY_STALE"]}}


            def age(ts: Optional[int]) -> Optional[int]:
                return max(0, as_of - ts) if ts is not None and ts <= as_of else None

            book_age = age(book_ts)
            flow_age = age(flow_ts)
            spot_age = age(spot_ts)
            liquidity_age = age(liquidity_ts)
            book_fresh = book_age is not None and book_age <= self.config.max_book_age_ms
            flow_fresh = flow_age is not None and flow_age <= self.config.max_flow_age_ms
            session_volume_unknown = bool(trade and trade.get('volume_status') == 'UNKNOWN') or context_5m.get('volume_status') == 'UNKNOWN'
            volume_unknown = (trade.get('flow_segment_status') != 'ELIGIBLE'
                              if segment_evidence and trade else session_volume_unknown)
            if latest_event and (latest_event.get('flow_segment_id') != (trade or {}).get('flow_segment_id')
                                 if segment_evidence else latest_event.get('volume_status') == 'UNKNOWN'):
                latest_event = None
            if volume_unknown:
                flow_fresh = False
                recent_flows = []
                latest_event = None
                liquidity = {**(liquidity or {}), 'volume_status': 'UNKNOWN'}
            spot_fresh = spot_age is not None and spot_age <= self.config.max_spot_age_ms
            liquidity_fresh = not volume_unknown and liquidity_age is not None and liquidity_age <= self.config.max_liquidity_age_ms

            current_futures = _number(trade.get("ltp")) if trade else None
            if trade and flow_ts is not None and flow_ts > as_of:
                current_futures = None
            current_mid = _number(book.get("mid")) if book else None
            best_bid = _number(book.get("best_bid")) if book else None
            best_ask = _number(book.get("best_ask")) if book else None
            spread = _number(book.get("spread")) if book else None
            spread_ticks = spread / self.config.tick_size if spread is not None else None

            buy_qty = sum(qty or 0.0 for ts, delta, qty in recent_flows if delta is not None and delta > 0)
            sell_qty = sum(qty or 0.0 for ts, delta, qty in recent_flows if delta is not None and delta < 0)
            known_qty = buy_qty + sell_qty
            flow_imbalance_raw = (buy_qty - sell_qty) / known_qty if known_qty > 0 else None
            # Multiple packets can share a millisecond timestamp. Count each
            # timestamp only once for evidence sufficiency so timestamp
            # collisions cannot satisfy the minimum by themselves.
            directional_observations = len({ts for ts, signed_delta, _qty in recent_flows if signed_delta is not None})
            if known_qty <= 0:
                flow_imbalance_status = "NO_CLASSIFIED_FLOW"
                flow_imbalance = None
            elif directional_observations < self.config.min_directional_observations:
                flow_imbalance_status = "INSUFFICIENT_OBSERVATIONS"
                flow_imbalance = None
            else:
                flow_imbalance_status = "READY"
                flow_imbalance = flow_imbalance_raw
            delta_rate_raw = sum(delta for ts, delta, qty in recent_flows if delta is not None) / (self.config.flow_window_ms / 1000.0) if known_qty > 0 else None
            delta_rate_status = flow_imbalance_status
            delta_rate = delta_rate_raw if flow_imbalance_status == "READY" else None
            current_delta: Optional[float] = None
            if trade and not volume_unknown:
                c = str(trade.get("classification") or "").upper()
                vd = _number(trade.get("eligible_volume_delta", trade.get("volume_delta")))
                if vd is not None and vd > 0 and c == "BUY":
                    current_delta = vd
                elif vd is not None and vd > 0 and c == "SELL":
                    current_delta = -vd

            if volume_unknown:
                latest_packet_status = "VOLUME_LINEAGE_UNKNOWN"
            elif trade is None:
                latest_packet_status = "MISSING"
            else:
                packet_volume_delta = _number(trade.get("volume_delta"))
                packet_classification = str(trade.get("classification") or "unknown").strip().upper()
                if packet_volume_delta is None or packet_volume_delta <= 0:
                    latest_packet_status = "NO_ACTIVITY"
                elif packet_classification in {"BUY", "SELL"} and current_delta is not None:
                    latest_packet_status = f"CLASSIFIED_{packet_classification}"
                else:
                    latest_packet_status = "UNCLASSIFIED_ACTIVITY"

            book_crossed = bool((book or {}).get("crossed", False))
            if spread_ticks is None:
                spread_status = "MISSING"
            elif book_crossed or spread_ticks < 0:
                spread_status = "CROSSED"
            elif spread_ticks == 0:
                spread_status = "LOCKED"
            elif spread_ticks >= self.config.spread_critical_ticks:
                spread_status = "VERY_WIDE"
            elif spread_ticks >= self.config.spread_warning_ticks:
                spread_status = "WIDE"
            else:
                spread_status = "NORMAL"

            estimated_delta = _number(trade.get("estimated_delta")) if trade else None
            cvd_value = _number(trade.get("cvd")) if trade else None
            estimated_delta_cvd_alias = (
                math.isclose(estimated_delta, cvd_value, rel_tol=1e-9, abs_tol=1e-9)
                if estimated_delta is not None and cvd_value is not None else None
            )
            flow_window_direction = (
                "BUY" if flow_imbalance is not None and flow_imbalance > 0
                else "SELL" if flow_imbalance is not None and flow_imbalance < 0
                else "BALANCED" if flow_imbalance is not None
                else None
            )

            all_zones = [dict(z) for z in (liquidity or {}).get("zones", []) if isinstance(z, Mapping)]
            ref_price = current_futures if current_futures is not None else current_mid
            bid_zones = [z for z in all_zones if str(z.get("side", "")).upper() == "BID"]
            ask_zones = [z for z in all_zones if str(z.get("side", "")).upper() == "ASK"]
            nearest_bid = self._nearest_zone(bid_zones, ref_price)
            nearest_ask = self._nearest_zone(ask_zones, ref_price)
            strong_bid_zones = [dict(z) for z in bid_zones if str(z.get("state", "")).upper() == "STRONG"]
            strong_ask_zones = [dict(z) for z in ask_zones if str(z.get("state", "")).upper() == "STRONG"]
            for rows in (strong_bid_zones, strong_ask_zones):
                for zone in rows:
                    if ref_price is not None and _number(zone.get("price")) is not None:
                        zone["distance_points"] = _plain_number(abs(ref_price - float(zone["price"])))
                        zone["distance_ticks"] = _plain_number(abs(ref_price - float(zone["price"])) / self.config.tick_size, 2)

            event_age = age(int(latest_event["available_at_ms"])) if latest_event else None
            if event_age is not None and event_age > self.config.max_event_age_ms:
                recent_event = None
            else:
                recent_event = latest_event
            displacement: dict[str, Any] = {}
            current_px = current_price_sample[1] if current_price_sample else current_futures
            current_px_ts = current_price_sample[0] if current_price_sample else flow_ts
            if current_px_ts is not None and as_of - current_px_ts > self.config.max_flow_age_ms:
                current_px = None
            for horizon in self.config.price_horizons_seconds:
                ticks: Optional[float] = None
                points: Optional[float] = None
                reference = None
                if current_px is not None and current_px_ts is not None and current_px_ts <= as_of:
                    reference = self._price_at_or_before_from_copy(
                        recent_prices,
                        current_px_ts - horizon * 1000,
                        self.config.max_price_reference_lag_ms,
                    )
                    if reference is not None:
                        points = current_px - reference[1]
                        ticks = points / self.config.tick_size
                displacement[f"{horizon}s"] = {
                    "ticks": _plain_number(ticks, 2),
                    "points": _plain_number(points, 4),
                    "reference_timestamp_ms": reference[0] if ticks is not None and reference is not None else None,
                    "current_timestamp_ms": current_px_ts if current_px is not None else None,
                }

            distances = [
                float(z["distance_ticks"])
                for z in (nearest_bid, nearest_ask)
                if z is not None and _number(z.get("distance_ticks")) is not None
            ]
            persistence = {
                "nearest_bid_persistence_ms": _number(nearest_bid.get("persistence_ms")) if nearest_bid else None,
                "nearest_ask_persistence_ms": _number(nearest_ask.get("persistence_ms")) if nearest_ask else None,
                "max_strong_bid_persistence_ms": max((_number(z.get("persistence_ms")) or 0.0 for z in strong_bid_zones), default=0.0),
                "max_strong_ask_persistence_ms": max((_number(z.get("persistence_ms")) or 0.0 for z in strong_ask_zones), default=0.0),
            }
            replenishment = {
                "nearest_bid_cycles": int(_number(nearest_bid.get("replenishment_cycles")) or 0) if nearest_bid else None,
                "nearest_ask_cycles": int(_number(nearest_ask.get("replenishment_cycles")) or 0) if nearest_ask else None,
                "visible_zone_cycles_sum": int(sum(_number(z.get("replenishment_cycles")) or 0 for z in all_zones)),
            }
            reduction = {
                "nearest_bid_events": int(_number(nearest_bid.get("reduction_events")) or 0) if nearest_bid else None,
                "nearest_ask_events": int(_number(nearest_ask.get("reduction_events")) or 0) if nearest_ask else None,
                "visible_zone_events_sum": int(sum(_number(z.get("reduction_events")) or 0 for z in all_zones)),
            }

            state = MarketState(
                timestamp_ms=as_of,
                spot=spot,
                futures=current_futures,
                mid=_plain_number(current_mid),
                best_bid=_plain_number(best_bid),
                best_ask=_plain_number(best_ask),
                spread=_plain_number(spread),
                spread_ticks=_plain_number(spread_ticks, 2),
                spread_status=spread_status,
                vpoc=_number(context_5m.get("vpoc")),
                vah=_number(context_5m.get("vah")),
                val=_number(context_5m.get("val")),
                vwap=_number(context_5m.get("vwap")),
                ib_high=_number(context_5m.get("ib_high")),
                ib_low=_number(context_5m.get("ib_low")),
                auction_state=context_5m.get("auction_state"),
                value_location=context_5m.get("value_location"),
                amt_5m=context_5m,
                execution_1m=execution_1m if int(execution_1m.get("timestamp_ms",0)) <= as_of else {},
                major_liquidity=major_liquidity,
                setup_v1=setup_v1,
                signal_v1=signal_v1,
                amt_absorption_v1=amt_absorption_v1,
                delta=_plain_number(current_delta),
                cvd=cvd_value,
                delta_rate=_plain_number(delta_rate),
                delta_rate_raw=_plain_number(delta_rate_raw),
                delta_rate_status=delta_rate_status,
                volume=_number(trade.get("volume")) if trade else None,
                volume_delta=_number(trade.get("volume_delta")) if trade else None,
                flow_imbalance=_plain_number(flow_imbalance),
                flow_imbalance_raw=_plain_number(flow_imbalance_raw),
                flow_imbalance_status=flow_imbalance_status,
                flow_window_direction=flow_window_direction,
                estimated_delta=estimated_delta,
                unknown_volume=_number(trade.get("unknown_volume")) if trade else None,
                flow_direction=("BUY" if current_delta is not None and current_delta > 0 else "SELL" if current_delta is not None and current_delta < 0 else None),
                latest_packet_status=latest_packet_status,
                quantity_confidence=trade.get("quantity_confidence") if trade else None,
                quantity_evidence_class=trade.get("quantity_evidence_class") if trade else None,
                quote_integrity=trade.get("quote_integrity") if trade else None,
                nearest_bid_zone=nearest_bid,
                nearest_ask_zone=nearest_ask,
                strong_bid_zones=strong_bid_zones,
                strong_ask_zones=strong_ask_zones,
                strong_bid_zone_count=len(strong_bid_zones),
                strong_ask_zone_count=len(strong_ask_zones),
                liquidity_persistence=persistence,
                replenishment=replenishment,
                reduction=reduction,
                absorption=self._event_family("absorption", recent_event, as_of),
                exhaustion=self._event_family("exhaustion", recent_event, as_of),
                continuation=self._event_family("continuation", recent_event, as_of),
                latest_event=(dict(recent_event) if recent_event else None),
                displacement=displacement,
                rejection=_normalised_optional_context(execution_1m.get("rejection")),
                acceptance=_normalised_optional_context(execution_1m.get("acceptance")),
                distance_to_zone=_plain_number(min(distances), 2) if distances else None,
                distance_to_structure=_number(execution_1m.get("distance_to_structure")),
                context_status={
                    "amt_5m": "AVAILABLE" if amt_fresh else "STALE" if context_5m.get("available") else context_5m.get("status", "NO_SESSION_DATA"),
                    "execution_1m": "AVAILABLE" if execution_1m and int(execution_1m.get("timestamp_ms",0)) <= as_of and execution_1m.get("available") else "WARMING_UP_OR_STALE",
                    "major_liquidity": major_liquidity.get("status", "NO_SESSION_DATA"),
                    "setup_v1": setup_v1.get("status", "NO_SESSION_DATA"),
                    "signal_v1": signal_v1.get("status", "NO_TRADE"),
                },
                availability={
                    "book": bool(book_fresh),
                    "flow": bool(flow_fresh),
                    "spot": bool(spot_fresh),
                    "liquidity": bool(liquidity_fresh),
                    "event_evidence": bool(recent_event),
                    "amt_5m": bool(amt_fresh),
                    "execution_1m": bool(execution_1m and int(execution_1m.get("timestamp_ms",0)) <= as_of and execution_1m.get("available")),
                    "major_liquidity": bool(major_liquidity.get("available")),
                    "setup_v1": bool(setup_v1 and setup_v1.get("status") in ("WATCH", "SETUP_CANDIDATE", "NO_SETUP")),
                    "signal_v1": bool(signal_v1 and signal_v1.get("status") in ("NO_TRADE", "PAPER_SIGNAL")),
                },
                source_timestamps_ms={
                    "book": book_ts,
                    "flow": flow_ts,
                    "spot": spot_ts,
                    "liquidity": liquidity_ts,
                    "amt_5m": context_ts,
                    "major_liquidity": major_liquidity.get("timestamp_ms"),
                    "setup_v1": setup_v1.get("timestamp_ms"),
                    "signal_v1": signal_v1.get("timestamp_ms"),
                    "latest_event_anchor": int(recent_event["timestamp_ms"]) if recent_event else None,
                    "latest_event_available_at": int(recent_event["available_at_ms"]) if recent_event else None,
                },
                data_quality={
                    "volume_status": "UNKNOWN" if session_volume_unknown else "CONSISTENT",
                    "flow_segment_status": (trade or {}).get('flow_segment_status', 'UNKNOWN'),
                    "flow_segment_id": (trade or {}).get('flow_segment_id'),
                    "unallocated_volume": (trade or {}).get('unallocated_volume', 0),
                    "volume_reasons": list((trade or {}).get('volume_reasons') or context_5m.get('volume_reasons') or []),
                    "source_age_ms": {"book": book_age, "flow": flow_age, "spot": spot_age, "liquidity": liquidity_age, "event": event_age},
                    "source_status": {
                        "book": "FRESH" if book_fresh else "STALE" if book_age is not None else "MISSING",
                        "flow": "UNKNOWN" if volume_unknown else "FRESH" if flow_fresh else "STALE" if flow_age is not None else "MISSING",
                        "spot": "FRESH" if spot_fresh else "STALE" if spot_age is not None else "MISSING",
                        "liquidity": "UNKNOWN" if volume_unknown else "FRESH" if liquidity_fresh else "STALE" if liquidity_age is not None else "MISSING",
                        "event": "FRESH" if recent_event else "STALE_OR_MISSING",
                        "amt_5m": "FRESH" if amt_fresh else "STALE" if context_5m.get("available") else context_5m.get("status", "NO_SESSION_DATA"),
                        "major_liquidity": "FRESH" if major_liquidity.get("available") else major_liquidity.get("status", "NO_SESSION_DATA"),
                        "setup_v1": setup_v1.get("status", "NO_SESSION_DATA"),
                    "signal_v1": signal_v1.get("status", "NO_TRADE"),
                    },
                    "book_crossed": book_crossed,
                    "spread_status": spread_status,
                    "flow_imbalance_status": flow_imbalance_status,
                    "quality_flags": [
                        *( ["LOCKED_BOOK"] if spread_status == 'LOCKED' else []),
                        *( ["VOLUME_LINEAGE_UNKNOWN"] if volume_unknown else []),
                        *(["CROSSED_BOOK"] if book_crossed else []),
                        *(["WIDE_SPREAD"] if spread_status == "WIDE" else []),
                        *(["VERY_WIDE_SPREAD"] if spread_status == "VERY_WIDE" else []),
                        *(["FLOW_INSUFFICIENT_OBSERVATIONS"] if flow_imbalance_status == "INSUFFICIENT_OBSERVATIONS" else []),
                        *(["NO_CLASSIFIED_FLOW"] if flow_imbalance_status == "NO_CLASSIFIED_FLOW" else []),
                        *( ["AMT_5M_CONTEXT_STALE"] if context_5m.get("available") and not amt_fresh else []),
                    ],
                    "event_interpretation": "candidate evidence only; not execution, intent, absorption truth, or a trade signal",
                    "amt_profile_method": context_5m.get("profile_method", "NOT_AVAILABLE"),
                    "amt_quality_flags": list((context_5m.get("data_quality") or {}).get("flags", [])),
                    "amt_5m_age_ms": amt_age_ms,
                    "amt_5m_stale": bool(context_5m.get("available")) and not amt_fresh,
                    "major_liquidity_quality_flags": list((major_liquidity.get("data_quality") or {}).get("flags", [])),
                },
                book_features=book_features,
                flow_features={
                    "window_ms": self.config.flow_window_ms,
                    "classified_buy_volume": _plain_number(buy_qty),
                    "classified_sell_volume": _plain_number(sell_qty),
                    "classified_volume": _plain_number(known_qty),
                    "directional_observations": directional_observations,
                    "distinct_directional_timestamps": directional_observations,
                    "minimum_directional_observations": self.config.min_directional_observations,
                    "flow_imbalance_raw": _plain_number(flow_imbalance_raw),
                    "flow_imbalance_status": flow_imbalance_status,
                    "delta_rate_raw": _plain_number(delta_rate_raw),
                    "delta_rate_status": delta_rate_status,
                    "latest_packet": {
                        "status": latest_packet_status,
                        "classification": str(trade.get("classification") or "unknown").upper() if trade else None,
                        "classification_reason": trade.get("classification_reason") if trade else None,
                        "volume_delta": _number(trade.get("volume_delta")) if trade else None,
                        "quantity_confidence": trade.get("quantity_confidence") if trade else None,
                        "quantity_evidence_class": trade.get("quantity_evidence_class") if trade else None,
                        "volume_to_ltq_ratio": _number(trade.get("volume_to_ltq_ratio")) if trade else None,
                        "quote_integrity": trade.get("quote_integrity") if trade else None,
                    },
                    "cvd_and_estimated_delta_equal": estimated_delta_cvd_alias,
                },
                flow_semantics={
                    "delta": "Signed volume_delta from the latest quote-classified packet; null when that packet has no directional classification.",
                    "cvd": "Cumulative signed quote-classified volume since the current TradeEngine instance started; it is not automatically a trading-day reset.",
                    "estimated_delta": "Legacy cumulative estimated-buy minus estimated-sell field; it currently duplicates CVD and is not independent confirmation.",
                    "quantity_confidence": "Confidence for the latest packet only; UNKNOWN/NO_ACTIVITY does not summarize the rolling flow window.",
                    "flow_imbalance": "Rolling signed classified-volume imbalance, exposed only after the minimum directional-observation threshold is met.",
                    "flow_imbalance_raw": "Descriptive rolling imbalance before the observation threshold; diagnostic only when status is not READY.",
                    "delta_rate": "Rolling signed classified-volume rate, exposed only after the same minimum directional-observation threshold is met.",
                    "delta_rate_raw": "Descriptive rolling signed-volume rate before the observation threshold; diagnostic only when status is not READY.",
                    "event_strength": "Component score band is diagnostic; only the event-level selected candidate family receives candidate status.",
                    "spread_status": "Quote-quality category based on spread ticks; wide spread is a warning, not proof of bad data.",
                },
            )
            payload = state.to_dict()
            self._stats["snapshots_emitted"] += 1
            if record:
                self._history.append(payload)
            return payload

    @staticmethod
    def _price_at_or_before_from_copy(
        prices: list[tuple[int, float]],
        target_ts: int,
        max_lag_ms: int,
    ) -> Optional[tuple[int, float]]:
        for ts, price in reversed(prices):
            if ts <= target_ts:
                if target_ts - ts <= max_lag_ms:
                    return ts, price
                return None
        return None

    def history(self, limit: int = 100) -> dict[str, Any]:
        limit = max(1, min(int(limit), self.config.market_state_history_size))
        with self._lock:
            rows = list(self._history)[-limit:]
        return {"type": "market_state_history", "count": len(rows), "states": rows}

    def health(self) -> dict[str, Any]:
        with self._lock:
            return {
                "engine_version": ENGINE_VERSION,
                "schema_version": MARKET_STATE_SCHEMA_VERSION,
                "stats": dict(self._stats),
                "last_source_timestamps_ms": {
                    "book": self._book_ts,
                    "flow": self._flow_ts,
                    "spot": self._spot_ts,
                    "liquidity": self._liquidity_ts,
                },
                "event_buffer_size": len(self._events),
                "price_buffer_size": len(self._prices),
                "flow_buffer_size": len(self._flows),
                "state_history_size": len(self._history),
                "context_contracts": {
                    "amt_5m": "implemented_phase4",
                    "execution_1m": "implemented_phase5",
                    "signal_v1": "paper_only_phase8",
                },
                "correctness_thresholds": {
                    "min_directional_observations": self.config.min_directional_observations,
                    "spread_warning_ticks": self.config.spread_warning_ticks,
                    "spread_critical_ticks": self.config.spread_critical_ticks,
                    "max_amt_context_age_ms": self.config.max_amt_context_age_ms,
                },
            }


def _normalised_optional_context(value: Any) -> Optional[dict[str, Any]]:
    return dict(value) if isinstance(value, Mapping) else None
