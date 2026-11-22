#!/usr/bin/env python3
"""
NIFTYFlow Event Engine V1
=========================

Purpose
-------
A live-compatible, stateful event engine for NIFTYFlow. It sits between the
Dhan market-data layer and the terminal UI and converts synchronized flow +
DOM + price observations into transparent, causal event objects.

Design
------
The engine is deliberately stateful because a real event cannot be classified
from one packet. A candidate starts when a flow event arrives against a fresh
opposing DOM level. The engine then observes that level and the price for up
to the configured direct window (default 2 seconds). At finalization it emits
an observable candidate class and component evidence.

Observable families
--------------------
ABSORPTION_CANDIDATE
EXHAUSTION_CANDIDATE
CONTINUATION_CANDIDATE
MIXED_OR_CONFLICTING
NO_CLEAR_EVIDENCE

The engine never uses future response to create the live class. A separate
optional retrospective section can attach later outcomes for research, but
those fields are not part of the live decision path.

Data contract
-------------
The engine is feed-agnostic. The integrated NIFTYFlow app calls:

    engine.on_flow(flow_event, current_book)
    engine.on_book(book)
    engine.on_price(price_event)

where a normalized book is:

    {
        "timestamp_ms":  ...,       # epoch milliseconds
        "best_bid": ...,            # price
        "best_ask": ...,            # price
        "bids": {price: quantity, ...},
        "asks": {price: quantity, ...},
    }

and a flow event is:

    {
        "timestamp_ms": ...,        # epoch milliseconds
        "direction": "BUY" | "SELL",
        "price": ...,               # flow/event level
        "volume": ...,              # positive interval flow quantity
        "quantity_confidence": "HIGH" | "MEDIUM" | "LOW" | "UNKNOWN",
        "quantity_class": "SINGLE_TRADE_CONSISTENT" | ...,
        "ltp": ...,
    }

The price event is:

    {
        "timestamp_ms": ...,
        "ltp": ...,
    }

For every flow event the engine maps:
    BUY  -> opposing ASK at event price
    SELL -> opposing BID at event price

The live engine requires the flow anchor to have a valid opposing displayed
level and a fresh book. That mirrors the frozen V4.1.2/V5 research population.

Compatibility / safety
----------------------
- No Dhan credentials are read by this script.
- No network/WebSocket is opened by this script.
- It is intended to be imported by the existing NIFTYFlow app and adapter.
- A replay mode is included for smoke-testing the event-object pipeline using
  an existing V2 evidence CSV. Replay does NOT recalculate raw DOM behavior;
  it simply adapts already-computed research rows into the live event schema.

CLI
---
Replay existing V2 events:

    py niftyflow_event_engine_v1.py --mode replay-v2 \
      --input-events D:\\...\\nifty_absorption_exhaustion_continuation_evidence_v2_events_20260928.csv

Optional output directory:
    --output-dir D:\\...\\event_engine

The class can also be imported:

    from niftyflow_event_engine_v1 import NIFTYFlowEventEngineV1

    engine = NIFTYFlowEventEngineV1()
    engine.on_flow(flow_event, current_book)
    engine.on_book(new_book)
    engine.on_price(price_event)

    # Call periodically to close events whose 2s window has expired.
    emitted = engine.flush(now_ms)

Important
---------
This engine outputs EVIDENCE, not truth. It does not claim execution,
cancellation, hidden liquidity, intent, true absorption, true exhaustion,
true continuation, probability, or a trading edge.
"""

from __future__ import annotations

import json
import math
import time
from collections import Counter, deque
from dataclasses import asdict, dataclass, field
from typing import Any, Deque, Dict, Iterable, List, Mapping, Optional, Tuple



# ============================================================================
# CONSTANTS / CONFIG
# ============================================================================

ENGINE_VERSION = "NIFTYFlow-Event-Engine-V1"
DEFAULT_TICK_SIZE = 0.05
DEFAULT_DIRECT_WINDOW_MS = 2000.0
DEFAULT_MAX_BOOK_AGE_MS = 500.0
DEFAULT_MIN_FLOW_ANCHOR_RATIO = 0.50
DEFAULT_STRONG_FLOW_ANCHOR_RATIO = 1.00
DEFAULT_ABSORPTION_MAX_2S_PROGRESS_TICKS = 3.0
DEFAULT_CONTINUATION_MIN_2S_PROGRESS_TICKS = 4.0
DEFAULT_EXHAUSTION_MIN_1S_EXTENSION_TICKS = 4.0
DEFAULT_EXHAUSTION_MIN_2S_EXTENSION_TICKS = 4.0
DEFAULT_EXHAUSTION_MAX_2S_INCREMENT_TICKS = 2.0
DEFAULT_MIN_REDUCTION_ANCHOR_RATIO = 0.25
DEFAULT_MIN_REPLENISHMENT_ANCHOR_RATIO = 0.25
DEFAULT_MIN_PERSISTENT_BOOKS = 2
DEFAULT_MIN_EVIDENCE_SCORE = 6
DEFAULT_MIXED_SCORE_MARGIN = 1
DEFAULT_MAX_PENDING_EVENTS = 2000
DEFAULT_DUPLICATE_FLOW_SUPPRESSION_MS = 0.0


@dataclass(frozen=True)
class EventEngineConfig:
    """All live evidence thresholds in one transparent configuration object."""

    tick_size: float = DEFAULT_TICK_SIZE
    direct_window_ms: float = DEFAULT_DIRECT_WINDOW_MS
    max_book_age_ms: float = DEFAULT_MAX_BOOK_AGE_MS

    min_flow_anchor_ratio: float = DEFAULT_MIN_FLOW_ANCHOR_RATIO
    strong_flow_anchor_ratio: float = DEFAULT_STRONG_FLOW_ANCHOR_RATIO

    absorption_max_2s_progress_ticks: float = (
        DEFAULT_ABSORPTION_MAX_2S_PROGRESS_TICKS
    )
    continuation_min_2s_progress_ticks: float = (
        DEFAULT_CONTINUATION_MIN_2S_PROGRESS_TICKS
    )

    exhaustion_min_1s_extension_ticks: float = (
        DEFAULT_EXHAUSTION_MIN_1S_EXTENSION_TICKS
    )
    exhaustion_min_2s_extension_ticks: float = (
        DEFAULT_EXHAUSTION_MIN_2S_EXTENSION_TICKS
    )
    exhaustion_max_2s_increment_ticks: float = (
        DEFAULT_EXHAUSTION_MAX_2S_INCREMENT_TICKS
    )

    min_reduction_anchor_ratio: float = (
        DEFAULT_MIN_REDUCTION_ANCHOR_RATIO
    )
    min_replenishment_anchor_ratio: float = (
        DEFAULT_MIN_REPLENISHMENT_ANCHOR_RATIO
    )
    min_persistent_books: int = DEFAULT_MIN_PERSISTENT_BOOKS
    min_evidence_score: int = DEFAULT_MIN_EVIDENCE_SCORE
    mixed_score_margin: int = DEFAULT_MIXED_SCORE_MARGIN
    max_pending_events: int = DEFAULT_MAX_PENDING_EVENTS
    duplicate_flow_suppression_ms: float = DEFAULT_DUPLICATE_FLOW_SUPPRESSION_MS

    def __post_init__(self) -> None:
        if self.tick_size <= 0:
            raise ValueError("tick_size must be > 0")
        if self.direct_window_ms < 2000.0:
            raise ValueError(
                "direct_window_ms must be >= 2000ms because V1 evidence uses a 2s milestone"
            )
        if self.max_book_age_ms < 0:
            raise ValueError("max_book_age_ms must be >= 0")
        if self.min_persistent_books < 1:
            raise ValueError("min_persistent_books must be >= 1")
        if self.min_evidence_score < 0:
            raise ValueError("min_evidence_score must be >= 0")
        if self.mixed_score_margin < 0:
            raise ValueError("mixed_score_margin must be >= 0")
        if self.max_pending_events < 1:
            raise ValueError("max_pending_events must be >= 1")
        if self.duplicate_flow_suppression_ms < 0:
            raise ValueError("duplicate_flow_suppression_ms must be >= 0")


# ============================================================================
# HELPERS
# ============================================================================


def _finite_float(value: Any, default: Optional[float] = None) -> Optional[float]:
    try:
        x = float(value)
        if not math.isfinite(x):
            return default
        return x
    except (TypeError, ValueError):
        return default


def _required_float(value: Any, field_name: str) -> float:
    x = _finite_float(value)
    if x is None:
        raise ValueError(f"{field_name} must be a finite number")
    return x


def _normalize_direction(value: Any) -> str:
    direction = str(value).strip().upper()
    if direction not in {"BUY", "SELL"}:
        raise ValueError(f"direction must be BUY or SELL, got {value!r}")
    return direction


def _normalize_bool(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    return str(value).strip().lower() in {
        "1", "true", "t", "yes", "y"
    }


def _safe_ratio(num: float, den: float) -> Optional[float]:
    if den == 0 or not math.isfinite(den):
        return None
    value = num / den
    return value if math.isfinite(value) else None


def _price_key(price: float, tick_size: float) -> int:
    return int(round(price / tick_size))


def _price_from_key(key: int, tick_size: float) -> float:
    return key * tick_size


def _score_band(score: int, max_score: int) -> str:
    if score <= 0:
        return "NONE"
    pct = score / max_score if max_score else 0.0
    if pct >= 0.80:
        return "VERY_STRONG"
    if pct >= 0.60:
        return "STRONG"
    if pct >= 0.40:
        return "DEVELOPING"
    return "WEAK"


def _first_non_null(*values: Any) -> Any:
    for value in values:
        if value is not None:
            return value
    return None


# ============================================================================
# NORMALIZED BOOK
# ============================================================================


@dataclass
class NormalizedBook:
    timestamp_ms: float
    best_bid: Optional[float]
    best_ask: Optional[float]
    bids: Dict[int, float]
    asks: Dict[int, float]

    @classmethod
    def from_mapping(
        cls,
        value: Mapping[str, Any],
        tick_size: float,
    ) -> "NormalizedBook":
        timestamp_ms = _required_float(
            value.get("timestamp_ms", value.get("ts")),
            "book.timestamp_ms",
        )

        best_bid = _finite_float(value.get("best_bid"))
        best_ask = _finite_float(value.get("best_ask"))

        def normalize_side(raw: Any) -> Dict[int, float]:
            result: Dict[int, float] = {}
            if raw is None:
                return result
            if isinstance(raw, Mapping):
                items = raw.items()
            elif isinstance(raw, Iterable) and not isinstance(raw, (str, bytes)):
                items = []
                for row in raw:
                    if isinstance(row, Mapping):
                        p = _finite_float(
                            row.get("price", row.get("p"))
                        )
                        q = _finite_float(
                            row.get("quantity", row.get("qty", row.get("q"))),
                            0.0,
                        )
                        if p is not None:
                            items.append((p, q or 0.0))
                    elif isinstance(row, (list, tuple)) and len(row) >= 2:
                        p = _finite_float(row[0])
                        q = _finite_float(row[1], 0.0)
                        if p is not None:
                            items.append((p, q or 0.0))
            else:
                items = []

            for price, quantity in items:
                p = _finite_float(price)
                q = _finite_float(quantity, 0.0)
                if p is None or q is None or p <= 0 or q < 0:
                    continue
                result[_price_key(p, tick_size)] = q
            return result

        return cls(
            timestamp_ms=timestamp_ms,
            best_bid=best_bid,
            best_ask=best_ask,
            bids=normalize_side(value.get("bids")),
            asks=normalize_side(value.get("asks")),
        )

    def quantity(self, side: str, price: float, tick_size: float) -> float:
        key = _price_key(price, tick_size)
        book_side = self.bids if side == "BID" else self.asks
        return float(book_side.get(key, 0.0))

    def present(self, side: str, price: float, tick_size: float) -> bool:
        key = _price_key(price, tick_size)
        book_side = self.bids if side == "BID" else self.asks
        return key in book_side and book_side[key] > 0


# ============================================================================
# PENDING EVENT STATE
# ============================================================================


@dataclass
class PendingEvent:
    engine_event_id: int
    anchor_ts_ms: float
    direction: str
    flow_price: float
    flow_volume: float
    quantity_confidence: str
    quantity_class: str
    ltp_anchor: Optional[float]

    event_side: str
    anchor_qty: float
    anchor_orders: Optional[float]
    anchor_best_bid: Optional[float]
    anchor_best_ask: Optional[float]
    anchor_mid: Optional[float]

    first_book_ts_ms: float
    last_book_ts_ms: float

    reduction_count: int = 0
    reduction_quantity: float = 0.0
    addition_count: int = 0
    addition_quantity: float = 0.0
    order_change_count: int = 0

    first_reduction_ms: Optional[float] = None
    first_addition_ms: Optional[float] = None
    first_reach_ms: Optional[float] = None
    first_lock_ms: Optional[float] = None
    first_cross_ms: Optional[float] = None
    first_disappearance_ms: Optional[float] = None
    first_reentry_ms: Optional[float] = None

    level_reached: bool = False
    level_locked: bool = False
    level_crossed: bool = False
    level_disappeared: bool = False
    level_reentered: bool = False
    held_books: int = 0

    last_qty: float = 0.0
    last_present: bool = False
    max_qty: float = 0.0
    min_qty: float = 0.0
    previous_qty: float = 0.0
    replenishment_cycles: int = 0

    price_samples: List[Tuple[float, float]] = field(default_factory=list)
    earliest_price_ltp: Optional[float] = None
    ltp_at_1s: Optional[float] = None
    ltp_at_2s: Optional[float] = None

    # Runtime diagnostics
    books_observed: int = 0
    last_event_update_ms: Optional[float] = None
    finalized: bool = False
    _replay_anchor_order: Optional[Tuple[int, int, int]] = field(default=None, kw_only=True, repr=False)

    def as_dict(self) -> Dict[str, Any]:
        result = asdict(self)
        result.pop("_replay_anchor_order", None)
        return result


# ============================================================================
# EVENT ENGINE
# ============================================================================


class NIFTYFlowEventEngineV1:
    """Stateful causal event engine suitable for live or replay integration."""

    ABSORPTION_MAX_SCORE = 15
    EXHAUSTION_MAX_SCORE = 10
    CONTINUATION_MAX_SCORE = 10

    def __init__(
        self,
        config: Optional[EventEngineConfig] = None,
    ) -> None:
        self.config = config or EventEngineConfig()
        self.latest_book: Optional[NormalizedBook] = None
        self._replay_last_book_order = None
        self._replay_last_flow_order = None
        self.latest_price: Optional[float] = None
        self.latest_price_ts_ms: Optional[float] = None
        self.pending: Deque[PendingEvent] = deque()
        self.emitted: List[Dict[str, Any]] = []
        self.next_event_id: int = 1
        self.last_flow_key: Optional[Tuple[str, int]] = None
        self.last_flow_ts_ms: Optional[float] = None
        self.last_book_input_ts_ms: Optional[float] = None
        self.last_price_input_ts_ms: Optional[float] = None

        self.stats = Counter()

    def discard_pending_at_discontinuity(self) -> None:
        """End an observation segment without altering finalized event history."""
        self.stats['pending_discarded_at_discontinuity'] += len(self.pending)
        self.pending.clear()
        self.latest_book = None
        self.latest_price = None
        self.latest_price_ts_ms = None
        self.last_flow_key = None

    # ---------------------------------------------------------------------
    # Public feed interface
    # ---------------------------------------------------------------------

    def on_flow(
        self,
        flow_event: Mapping[str, Any],
        current_book: Optional[Mapping[str, Any] | NormalizedBook] = None,
        *, replay_order: Optional[Tuple[int, int, int]] = None,
    ) -> List[Dict[str, Any]]:
        """Start a causal event candidate from a flow observation.

        A flow event may only anchor to a DOM book whose timestamp is at or
        before the flow timestamp. Future books are never accepted as causal
        context. Pending events that have reached their logical expiry are
        finalized before the new candidate is added.
        """
        flow_ts = _required_float(
            flow_event.get("timestamp_ms", flow_event.get("ts")),
            "flow.timestamp_ms",
        )
        direction = _normalize_direction(flow_event.get("direction"))
        flow_price = _required_float(
            flow_event.get("price", flow_event.get("event_price")),
            "flow.price",
        )
        flow_volume = _required_float(
            flow_event.get("volume", flow_event.get("flow_volume")),
            "flow.volume",
        )
        quantity_confidence = str(
            _first_non_null(
                flow_event.get("quantity_confidence"),
                flow_event.get("quantity_confidence_class"),
                "UNKNOWN",
            )
        ).upper()
        quantity_class = str(
            _first_non_null(
                flow_event.get("quantity_class"),
                flow_event.get("quantity_evidence_class"),
                "UNKNOWN",
            )
        )
        ltp = _finite_float(
            _first_non_null(
                flow_event.get("ltp"),
                flow_event.get("event_ltp"),
            )
        )

        if self.last_flow_ts_ms is not None and flow_ts < self.last_flow_ts_ms:
            self.stats["flow_out_of_order"] += 1
            return []

        if replay_order is not None:
            if self._replay_last_flow_order is not None and replay_order <= self._replay_last_flow_order:
                self.stats["replay_duplicate_or_stale_flows"] += 1
                return []
            if self._replay_last_book_order is not None and self._replay_last_book_order > replay_order:
                self.stats["future_book_rejected"] += 1
                return []
        self._replay_last_flow_order = replay_order
        output = self.flush(flow_ts)

        candidate_book: Optional[NormalizedBook] = self.latest_book
        if current_book is not None:
            supplied_book = (
                current_book
                if isinstance(current_book, NormalizedBook)
                else NormalizedBook.from_mapping(
                    current_book,
                    self.config.tick_size,
                )
            )
            if supplied_book.timestamp_ms <= flow_ts:
                # Prefer the newest book that is still causal.
                if (
                    candidate_book is None
                    or supplied_book.timestamp_ms >= candidate_book.timestamp_ms
                ):
                    candidate_book = supplied_book
            else:
                self.stats["future_book_rejected"] += 1

        if candidate_book is None:
            self.stats["flow_missing_book"] += 1
            return output

        if candidate_book.timestamp_ms > flow_ts:
            # Defensive guard in case an older build or caller put a future
            # book into latest_book. Never use it as causal evidence.
            self.stats["flow_future_book_rejected"] += 1
            return output

        if flow_ts - candidate_book.timestamp_ms > self.config.max_book_age_ms:
            self.stats["flow_stale_book"] += 1
            return output

        if flow_volume <= 0:
            self.stats["flow_non_positive"] += 1
            return output

        # Optional duplicate suppression. Default is disabled because repeated
        # same-price packets are valuable for research and may be meaningful in
        # the live engine. The setting can be enabled explicitly.
        if self.config.duplicate_flow_suppression_ms > 0:
            key = (
                direction,
                _price_key(flow_price, self.config.tick_size),
            )
            if (
                self.last_flow_key == key
                and self.last_flow_ts_ms is not None
                and flow_ts - self.last_flow_ts_ms
                <= self.config.duplicate_flow_suppression_ms
            ):
                self.stats["flow_duplicate_suppressed"] += 1
                return output

        if (
            candidate_book.best_bid is not None
            and candidate_book.best_ask is not None
            and candidate_book.best_bid > candidate_book.best_ask
        ):
            self.stats["crossed_book_rejected"] += 1
            return output

        event_side = "ASK" if direction == "BUY" else "BID"
        anchor_qty = candidate_book.quantity(
            event_side,
            flow_price,
            self.config.tick_size,
        )

        if anchor_qty <= 0:
            self.stats["flow_without_opposing_liquidity"] += 1
            return output

        anchor_mid = None
        if candidate_book.best_bid is not None and candidate_book.best_ask is not None:
            anchor_mid = (candidate_book.best_bid + candidate_book.best_ask) / 2.0

        pending = PendingEvent(
            engine_event_id=self.next_event_id,
            anchor_ts_ms=flow_ts,
            _replay_anchor_order=replay_order,
            direction=direction,
            flow_price=flow_price,
            flow_volume=flow_volume,
            quantity_confidence=quantity_confidence,
            quantity_class=quantity_class,
            ltp_anchor=ltp,
            event_side=event_side,
            anchor_qty=anchor_qty,
            anchor_orders=_finite_float(flow_event.get("anchor_orders")),
            anchor_best_bid=candidate_book.best_bid,
            anchor_best_ask=candidate_book.best_ask,
            anchor_mid=anchor_mid,
            first_book_ts_ms=candidate_book.timestamp_ms,
            last_book_ts_ms=candidate_book.timestamp_ms,
            last_qty=anchor_qty,
            previous_qty=anchor_qty,
            max_qty=anchor_qty,
            min_qty=anchor_qty,
            last_present=True,
        )

        if ltp is not None:
            pending.earliest_price_ltp = ltp
            pending.price_samples.append((flow_ts, ltp))

        self.next_event_id += 1
        self.pending.append(pending)
        self.last_flow_ts_ms = flow_ts
        self.last_flow_key = (
            direction,
            _price_key(flow_price, self.config.tick_size),
        )
        self.stats["candidate_started"] += 1

        while len(self.pending) > self.config.max_pending_events:
            stale = self.pending.popleft()
            capacity_finalize_ts = min(
                flow_ts,
                stale.anchor_ts_ms + self.config.direct_window_ms,
            )
            emitted = self._finalize(
                stale,
                capacity_finalize_ts,
                reason="capacity",
                available_ts_ms=flow_ts,
            )
            output.append(emitted)

        return output

    def set_book(
        self,
        book: Mapping[str, Any] | NormalizedBook,
    ) -> None:
        """Set the latest complete book without rewinding engine state."""
        normalized = (
            book
            if isinstance(book, NormalizedBook)
            else NormalizedBook.from_mapping(
                book,
                self.config.tick_size,
            )
        )
        if self.latest_book is not None and normalized.timestamp_ms < self.latest_book.timestamp_ms:
            self.stats["book_out_of_order"] += 1
            return
        self._replay_last_book_order = None
        self.latest_book = normalized
        self.last_book_input_ts_ms = normalized.timestamp_ms

    def on_book(
        self,
        book: Mapping[str, Any] | NormalizedBook,
        *, replay_order: Optional[Tuple[int, int, int]] = None,
    ) -> List[Dict[str, Any]]:
        """Apply a new complete normalized book to all pending candidates.

        Observation processing happens BEFORE expiry finalization. This is
        critical at the exact direct-window boundary: a book stamped at
        anchor + 2000ms belongs to the causal window and must be incorporated
        before the event is finalized.
        """
        normalized = (
            book
            if isinstance(book, NormalizedBook)
            else NormalizedBook.from_mapping(
                book,
                self.config.tick_size,
            )
        )

        if self.latest_book is not None and normalized.timestamp_ms < self.latest_book.timestamp_ms:
            self.stats["book_out_of_order"] += 1
            return []

        if (replay_order is not None and self._replay_last_book_order is not None
                and replay_order <= self._replay_last_book_order):
            self.stats["replay_duplicate_or_stale_books"] += 1
            return []
        self._replay_last_book_order = replay_order
        self.latest_book = normalized
        self.last_book_input_ts_ms = normalized.timestamp_ms

        for event in list(self.pending):
            later_replay_observation = (replay_order is not None and event._replay_anchor_order is not None
                                        and replay_order > event._replay_anchor_order)
            if (normalized.timestamp_ms < event.anchor_ts_ms or
                    (normalized.timestamp_ms == event.anchor_ts_ms and not later_replay_observation)):
                continue
            elapsed = normalized.timestamp_ms - event.anchor_ts_ms
            if elapsed > self.config.direct_window_ms:
                continue

            event.books_observed += 1
            event.last_book_ts_ms = normalized.timestamp_ms
            event.last_event_update_ms = normalized.timestamp_ms

            qty = normalized.quantity(
                event.event_side,
                event.flow_price,
                self.config.tick_size,
            )
            present = normalized.present(
                event.event_side,
                event.flow_price,
                self.config.tick_size,
            )

            previous_qty = event.last_qty
            previous_present = event.last_present

            if event.direction == "BUY":
                best_opposite = normalized.best_bid
                if best_opposite is not None:
                    if best_opposite >= event.flow_price:
                        if event.first_reach_ms is None:
                            event.first_reach_ms = elapsed
                        event.level_reached = True
                    if best_opposite == event.flow_price:
                        if event.first_lock_ms is None:
                            event.first_lock_ms = elapsed
                        event.level_locked = True
                    if best_opposite > event.flow_price:
                        if event.first_cross_ms is None:
                            event.first_cross_ms = elapsed
                        event.level_crossed = True
            else:
                best_opposite = normalized.best_ask
                if best_opposite is not None:
                    if best_opposite <= event.flow_price:
                        if event.first_reach_ms is None:
                            event.first_reach_ms = elapsed
                        event.level_reached = True
                    if best_opposite == event.flow_price:
                        if event.first_lock_ms is None:
                            event.first_lock_ms = elapsed
                        event.level_locked = True
                    if best_opposite < event.flow_price:
                        if event.first_cross_ms is None:
                            event.first_cross_ms = elapsed
                        event.level_crossed = True

            if previous_present and present and qty < previous_qty:
                reduction = previous_qty - qty
                event.reduction_count += 1
                event.reduction_quantity += reduction
                if event.first_reduction_ms is None:
                    event.first_reduction_ms = elapsed

            if present and previous_present and qty > previous_qty:
                addition = qty - previous_qty
                event.addition_count += 1
                event.addition_quantity += addition
                if event.first_addition_ms is None:
                    event.first_addition_ms = elapsed
                if previous_qty < event.anchor_qty:
                    event.replenishment_cycles += 1

            if previous_present != present:
                event.order_change_count += 1

            if previous_present and not present:
                if event.first_disappearance_ms is None:
                    event.first_disappearance_ms = elapsed
                event.level_disappeared = True

            if (not previous_present) and present:
                if event.first_reentry_ms is None:
                    event.first_reentry_ms = elapsed
                event.level_reentered = True

            if present:
                event.held_books += 1

            event.previous_qty = previous_qty
            event.last_qty = qty
            event.last_present = present
            event.max_qty = max(event.max_qty, qty)
            event.min_qty = min(event.min_qty, qty)

        return self.flush(normalized.timestamp_ms)

    def on_price(
        self,
        price_event: Mapping[str, Any],
    ) -> List[Dict[str, Any]]:
        """Apply an LTP update to all pending events.

        The price observation is recorded BEFORE expiry finalization so an
        exact anchor + 2000ms price sample is included in the causal window.
        """
        ts_ms = _required_float(
            price_event.get("timestamp_ms", price_event.get("ts")),
            "price.timestamp_ms",
        )
        ltp = _required_float(
            _first_non_null(
                price_event.get("ltp"),
                price_event.get("price"),
            ),
            "price.ltp",
        )

        if self.last_price_input_ts_ms is not None and ts_ms < self.last_price_input_ts_ms:
            self.stats["price_out_of_order"] += 1
            return []

        self.latest_price = ltp
        self.latest_price_ts_ms = ts_ms
        self.last_price_input_ts_ms = ts_ms

        for event in self.pending:
            if ts_ms < event.anchor_ts_ms:
                continue
            elapsed = ts_ms - event.anchor_ts_ms
            if elapsed > self.config.direct_window_ms:
                continue

            if event.earliest_price_ltp is None:
                event.earliest_price_ltp = ltp

            event.price_samples.append((ts_ms, ltp))
            event.last_event_update_ms = ts_ms
            if elapsed >= 1000.0 and event.ltp_at_1s is None:
                event.ltp_at_1s = ltp
            if elapsed >= 2000.0 and event.ltp_at_2s is None:
                event.ltp_at_2s = ltp

        return self.flush(ts_ms)

    def flush(self, now_ms: Optional[float] = None) -> List[Dict[str, Any]]:
        """Finalize expired windows, available at this processing clock.

        Replay supplies its observation clock; an explicit live flush may use
        wall time. Logical expiry never backdates the emitted observation.
        """
        if now_ms is None:
            now_ms = time.time() * 1000.0

        now_ms = float(now_ms)
        emitted: List[Dict[str, Any]] = []

        while self.pending:
            event = self.pending[0]
            if now_ms - event.anchor_ts_ms < self.config.direct_window_ms:
                break
            self.pending.popleft()
            emitted.append(
                self._finalize(
                    event,
                    event.anchor_ts_ms + self.config.direct_window_ms,
                    reason="window_expired",
                    available_ts_ms=now_ms,
                )
            )

        return emitted

    def finalize_all(self, *, available_ts_ms: Optional[float] = None) -> List[Dict[str, Any]]:
        """Force-finalize without extending evidence to the caller's clock.

        A replay caller can supply its final clock (including spot observations).
        The legacy no-argument path uses the latest Event Engine input time.
        """
        emitted: List[Dict[str, Any]] = []
        effective_now = max(
            [
                value
                for value in (
                    self.last_flow_ts_ms,
                    self.last_book_input_ts_ms,
                    self.last_price_input_ts_ms,
                )
                if value is not None
            ]
            or [time.time() * 1000.0]
        )
        while self.pending:
            event = self.pending.popleft()
            finalize_ts = min(
                event.anchor_ts_ms + self.config.direct_window_ms,
                max(event.anchor_ts_ms, effective_now),
            )
            emitted.append(
                self._finalize(
                    event,
                    finalize_ts,
                    reason="manual_finalize",
                    available_ts_ms=max(effective_now, available_ts_ms) if available_ts_ms is not None else effective_now,
                )
            )
        return emitted

    # ---------------------------------------------------------------------
    # Internal evidence calculation
    # ---------------------------------------------------------------------

    def _price_progress_ticks(
        self,
        event: PendingEvent,
        ltp: Optional[float],
    ) -> Optional[float]:
        if ltp is None or event.ltp_anchor is None:
            return None
        raw = (ltp - event.ltp_anchor) / self.config.tick_size
        return raw if event.direction == "BUY" else -raw

    def _snapshot_price_at_or_after(
        self,
        event: PendingEvent,
        target_elapsed_ms: float,
    ) -> Optional[float]:
        if target_elapsed_ms <= 1000.0 and event.ltp_at_1s is not None:
            return event.ltp_at_1s
        if target_elapsed_ms >= 2000.0 and event.ltp_at_2s is not None:
            return event.ltp_at_2s

        target_ts = event.anchor_ts_ms + target_elapsed_ms
        for ts, price in event.price_samples:
            if ts >= target_ts:
                return price
        # Use the latest sample if we did not have an exact/after point.
        if event.price_samples:
            return event.price_samples[-1][1]
        return None

    def _calculate_components(
        self,
        event: PendingEvent,
    ) -> Dict[str, Any]:
        cfg = self.config

        flow_ratio = _safe_ratio(
            event.flow_volume,
            event.anchor_qty,
        ) or 0.0

        reduction_ratio = _safe_ratio(
            event.reduction_quantity,
            event.anchor_qty,
        ) or 0.0

        addition_ratio = _safe_ratio(
            event.addition_quantity,
            event.anchor_qty,
        ) or 0.0

        addition_reduction_ratio = _safe_ratio(
            event.addition_quantity,
            event.reduction_quantity,
        ) or 0.0

        quantity_confidence = event.quantity_confidence
        quantity_usable = quantity_confidence in {"HIGH", "MEDIUM"}
        quantity_high = quantity_confidence == "HIGH"

        meaningful_flow = flow_ratio >= cfg.min_flow_anchor_ratio
        strong_flow = flow_ratio >= cfg.strong_flow_anchor_ratio

        touch = False
        near_touch = False
        if event.direction == "BUY":
            if event.anchor_best_ask is not None:
                distance = (
                    event.anchor_best_ask - event.flow_price
                ) / cfg.tick_size
                touch = abs(distance) < 1e-9
                near_touch = distance <= 2.0
        else:
            if event.anchor_best_bid is not None:
                distance = (
                    event.flow_price - event.anchor_best_bid
                ) / cfg.tick_size
                touch = abs(distance) < 1e-9
                near_touch = distance <= 2.0

        persistent = event.held_books >= cfg.min_persistent_books
        replenished = event.addition_quantity > 0
        displayed_reduction = event.reduction_quantity > 0
        strong_reduction = (
            reduction_ratio >= cfg.min_reduction_anchor_ratio
        )
        strong_replenishment = (
            addition_ratio >= cfg.min_replenishment_anchor_ratio
            or addition_reduction_ratio >= 0.50
        )
        liquidity_deterioration = (
            event.level_crossed
            or event.level_disappeared
            or strong_reduction
        )

        price_1s = self._snapshot_price_at_or_after(event, 1000.0)
        price_2s = self._snapshot_price_at_or_after(event, 2000.0)

        progress_1s = self._price_progress_ticks(event, price_1s)
        progress_2s = self._price_progress_ticks(event, price_2s)

        if progress_2s is None:
            # If no price callback arrived, use ltp at anchor / latest engine
            # price only if it is causally within the 2s window.
            if (
                self.latest_price is not None
                and self.latest_price_ts_ms is not None
                and event.anchor_ts_ms
                <= self.latest_price_ts_ms
                <= event.anchor_ts_ms + cfg.direct_window_ms
            ):
                progress_2s = self._price_progress_ticks(
                    event,
                    self.latest_price,
                )

        if progress_1s is None and progress_2s is not None:
            progress_1s = progress_2s

        price_stalled = (
            progress_2s is not None
            and abs(progress_2s) <= cfg.absorption_max_2s_progress_ticks
        )
        price_favorable = (
            progress_2s is not None
            and progress_2s >= cfg.continuation_min_2s_progress_ticks
        )
        early_extension = (
            progress_1s is not None
            and progress_1s >= cfg.exhaustion_min_1s_extension_ticks
        )
        extension_persists = (
            progress_2s is not None
            and progress_2s >= cfg.exhaustion_min_2s_extension_ticks
        )
        two_sec_increment = None
        if progress_1s is not None and progress_2s is not None:
            two_sec_increment = progress_2s - progress_1s
        deceleration = (
            early_extension
            and extension_persists
            and two_sec_increment is not None
            and two_sec_increment <= cfg.exhaustion_max_2s_increment_ticks
        )

        common_gate = (
            meaningful_flow
            and quantity_usable
            and event.anchor_qty > 0
        )

        # Transparent family scores. Max score intentionally matches the V2
        # research family normalization, but live classification is gate-based.
        absorption_flow = int(meaningful_flow) + int(strong_flow)
        absorption_quantity = (
            2 if quantity_high else 1 if quantity_usable else 0
        )
        absorption_liquidity = min(2, int(touch) + int(near_touch))
        absorption_persistence = min(
            2,
            int(persistent) * 2 + int(replenished) * 2,
        )
        absorption_reduction = 2 if strong_reduction else int(displayed_reduction)
        absorption_replenishment = (
            2 if strong_replenishment else int(replenished)
        )
        absorption_price = (
            2
            if progress_2s is not None
            and abs(progress_2s) <= min(2.0, cfg.absorption_max_2s_progress_ticks)
            else 1 if price_stalled else 0
        )
        absorption_no_cross = int(not event.level_crossed)

        absorption_score = sum([
            absorption_flow,
            absorption_quantity,
            absorption_liquidity,
            absorption_persistence,
            absorption_reduction,
            absorption_replenishment,
            absorption_price,
            absorption_no_cross,
        ])

        exhaustion_flow = absorption_flow
        exhaustion_quantity = absorption_quantity
        exhaustion_early = int(early_extension)
        exhaustion_persist = int(extension_persists)
        exhaustion_decel = int(deceleration)
        exhaustion_liq = int(liquidity_deterioration)
        exhaustion_cross_disappear = int(
            event.level_crossed or event.level_disappeared
        )
        exhaustion_no_replenished_hold = int(
            not (replenished and persistent)
        )

        exhaustion_score = sum([
            exhaustion_flow,
            exhaustion_quantity,
            exhaustion_early,
            exhaustion_persist,
            exhaustion_decel,
            exhaustion_liq,
            exhaustion_cross_disappear,
            exhaustion_no_replenished_hold,
        ])

        continuation_flow = absorption_flow
        continuation_quantity = absorption_quantity
        continuation_price = (
            int(price_favorable)
            + int(
                progress_2s is not None
                and progress_2s
                >= cfg.continuation_min_2s_progress_ticks * 2.0
            )
        )
        continuation_liq = int(liquidity_deterioration)
        continuation_reduction = int(displayed_reduction)
        continuation_cross = int(event.level_crossed)
        continuation_follow = int(
            progress_2s is not None
            and progress_2s >= cfg.continuation_min_2s_progress_ticks
            and two_sec_increment is not None
            and two_sec_increment > cfg.exhaustion_max_2s_increment_ticks
        )

        continuation_score = sum([
            continuation_flow,
            continuation_quantity,
            continuation_price,
            continuation_liq,
            continuation_reduction,
            continuation_cross,
            continuation_follow,
        ])

        absorption_gate = (
            common_gate
            and (persistent or replenished)
            and (displayed_reduction or replenished)
            and price_stalled
            and not event.level_crossed
            and absorption_score >= cfg.min_evidence_score
        )

        exhaustion_gate = (
            common_gate
            and early_extension
            and extension_persists
            and deceleration
            and liquidity_deterioration
            and exhaustion_score >= cfg.min_evidence_score
        )

        continuation_gate = (
            common_gate
            and price_favorable
            and liquidity_deterioration
            and not deceleration
            and continuation_score >= cfg.min_evidence_score
        )

        active = []
        if absorption_gate:
            active.append("ABSORPTION_CANDIDATE")
        if exhaustion_gate:
            active.append("EXHAUSTION_CANDIDATE")
        if continuation_gate:
            active.append("CONTINUATION_CANDIDATE")

        scores = {
            "ABSORPTION_CANDIDATE": absorption_score,
            "EXHAUSTION_CANDIDATE": exhaustion_score,
            "CONTINUATION_CANDIDATE": continuation_score,
        }

        if not active:
            observable_class = "NO_CLEAR_EVIDENCE"
        elif len(active) == 1:
            observable_class = active[0]
        else:
            ordered = sorted(
                ((name, scores[name]) for name in active),
                key=lambda item: item[1],
                reverse=True,
            )
            if ordered[0][1] - ordered[1][1] <= cfg.mixed_score_margin:
                observable_class = "MIXED_OR_CONFLICTING"
            else:
                observable_class = ordered[0][0]

        return {
            "flow_ratio": flow_ratio,
            "reduction_ratio": reduction_ratio,
            "addition_ratio": addition_ratio,
            "addition_reduction_ratio": addition_reduction_ratio,
            "meaningful_flow": meaningful_flow,
            "strong_flow": strong_flow,
            "quantity_usable": quantity_usable,
            "quantity_high": quantity_high,
            "touch_interaction": touch,
            "near_touch_interaction": near_touch,
            "persistent_liquidity": persistent,
            "replenished": replenished,
            "displayed_reduction": displayed_reduction,
            "strong_reduction": strong_reduction,
            "strong_replenishment": strong_replenishment,
            "liquidity_deterioration": liquidity_deterioration,
            "price_1s_ticks": progress_1s,
            "price_2s_ticks": progress_2s,
            "price_stalled_2s": price_stalled,
            "price_favorable_2s": price_favorable,
            "early_extension_1s": early_extension,
            "extension_persists_2s": extension_persists,
            "two_sec_increment_ticks": two_sec_increment,
            "price_deceleration": deceleration,
            "absorption_flow_points": absorption_flow,
            "absorption_quantity_points": absorption_quantity,
            "absorption_liquidity_points": absorption_liquidity,
            "absorption_persistence_points": absorption_persistence,
            "absorption_reduction_points": absorption_reduction,
            "absorption_replenishment_points": absorption_replenishment,
            "absorption_price_failure_points": absorption_price,
            "absorption_no_cross_points": absorption_no_cross,
            "absorption_score": absorption_score,
            "exhaustion_flow_points": exhaustion_flow,
            "exhaustion_quantity_points": exhaustion_quantity,
            "exhaustion_early_extension_points": exhaustion_early,
            "exhaustion_extension_persists_points": exhaustion_persist,
            "exhaustion_deceleration_points": exhaustion_decel,
            "exhaustion_liquidity_deterioration_points": exhaustion_liq,
            "exhaustion_cross_or_disappear_points": exhaustion_cross_disappear,
            "exhaustion_no_replenished_hold_points": exhaustion_no_replenished_hold,
            "exhaustion_score": exhaustion_score,
            "continuation_flow_points": continuation_flow,
            "continuation_quantity_points": continuation_quantity,
            "continuation_price_progress_points": continuation_price,
            "continuation_liquidity_failure_points": continuation_liq,
            "continuation_reduction_points": continuation_reduction,
            "continuation_cross_points": continuation_cross,
            "continuation_follow_through_points": continuation_follow,
            "continuation_score": continuation_score,
            "absorption_candidate": absorption_gate,
            "exhaustion_candidate": exhaustion_gate,
            "continuation_candidate": continuation_gate,
            "active_candidate_families": "|".join(
                [
                    name.replace("_CANDIDATE", "")
                    for name in active
                ]
            ) or "NONE",
            "observable_class": observable_class,
            "absorption_strength": _score_band(
                absorption_score,
                self.ABSORPTION_MAX_SCORE,
            ),
            "exhaustion_strength": _score_band(
                exhaustion_score,
                self.EXHAUSTION_MAX_SCORE,
            ),
            "continuation_strength": _score_band(
                continuation_score,
                self.CONTINUATION_MAX_SCORE,
            ),
        }

    def _finalize(
        self,
        event: PendingEvent,
        finalize_ts_ms: float,
        reason: str,
        *,
        available_ts_ms: float,
    ) -> Dict[str, Any]:
        if event.finalized:
            return event.as_dict()

        components = self._calculate_components(event)
        event.finalized = True

        elapsed = finalize_ts_ms - event.anchor_ts_ms

        result: Dict[str, Any] = {
            "engine_version": ENGINE_VERSION,
            "engine_event_id": event.engine_event_id,
            "anchor_timestamp_ms": event.anchor_ts_ms,
            "finalized_timestamp_ms": available_ts_ms,
            "logical_completion_timestamp_ms": finalize_ts_ms,
            "finalization_reason": reason,
            "direct_window_ms": self.config.direct_window_ms,
            "direct_window_elapsed_ms": elapsed,
            "direction": event.direction,
            "flow_side": event.direction,
            "event_side": event.event_side,
            "event_price": event.flow_price,
            "flow_volume": event.flow_volume,
            "quantity_confidence": event.quantity_confidence,
            "quantity_evidence_class": event.quantity_class,
            "ltp_anchor": event.ltp_anchor,
            "anchor_qty": event.anchor_qty,
            "anchor_orders": event.anchor_orders,
            "anchor_best_bid": event.anchor_best_bid,
            "anchor_best_ask": event.anchor_best_ask,
            "anchor_mid": event.anchor_mid,
            "books_observed": event.books_observed,
            "first_reduction_ms": event.first_reduction_ms,
            "first_replenishment_ms": event.first_addition_ms,
            "first_reach_ms": event.first_reach_ms,
            "first_lock_ms": event.first_lock_ms,
            "first_cross_ms": event.first_cross_ms,
            "first_disappearance_ms": event.first_disappearance_ms,
            "first_reentry_ms": event.first_reentry_ms,
            "displayed_reduction_count": event.reduction_count,
            "displayed_reduction_quantity": event.reduction_quantity,
            "displayed_addition_count": event.addition_count,
            "displayed_addition_quantity": event.addition_quantity,
            "replenishment_cycles": event.replenishment_cycles,
            "held_books": event.held_books,
            "level_reached": event.level_reached,
            "level_locked": event.level_locked,
            "level_crossed": event.level_crossed,
            "level_disappeared": event.level_disappeared,
            "level_reentered": event.level_reentered,
            "min_displayed_qty": event.min_qty,
            "max_displayed_qty": event.max_qty,
            "final_displayed_qty": event.last_qty,
            "price_sample_count": len(event.price_samples),
            "price_1s_ltp": self._snapshot_price_at_or_after(
                event,
                1000.0,
            ),
            "price_2s_ltp": self._snapshot_price_at_or_after(
                event,
                2000.0,
            ),
            "classification": components["observable_class"],
            "causal_live_class": components["observable_class"],
            "causal_window_complete": elapsed >= self.config.direct_window_ms,
            "active_candidate_families": components[
                "active_candidate_families"
            ],
            "evidence_basis": (
                "CAUSAL_2S_ONLY; no future price response used in live class"
                if elapsed >= self.config.direct_window_ms
                else "CAUSAL_PARTIAL_WINDOW; finalization occurred before the full causal window"
            ),
        }

        result.update(
            {
                key: value
                for key, value in components.items()
                if key != "observable_class"
            }
        )

        # A convenient UI payload. This can be sent directly over the existing
        # WebSocket as an event-type message.
        result["ui_payload"] = {
            "type": "event",
            "engine": ENGINE_VERSION,
            "event_id": event.engine_event_id,
            # Expiry determines evidence; emission determines availability.
            "ts": available_ts_ms,
            "anchor_timestamp_ms": event.anchor_ts_ms,
            "finalized_timestamp_ms": available_ts_ms,
            "logical_completion_timestamp_ms": finalize_ts_ms,
            "event_price": event.flow_price,
            "direction": event.direction,
            "price": event.flow_price,
            "flow_volume": event.flow_volume,
            "event_side": event.event_side,
            "classification": components["observable_class"],
            "causal_window_complete": elapsed >= self.config.direct_window_ms,
            "books_observed": event.books_observed,
            "held_books": event.held_books,
            "replenishment_cycles": event.replenishment_cycles,
            "absorption_score": components["absorption_score"],
            "exhaustion_score": components["exhaustion_score"],
            "continuation_score": components["continuation_score"],
            "finalization_reason": reason,
            "direct_window_elapsed_ms": elapsed,
            "evidence": {
                "absorption": components["absorption_score"],
                "exhaustion": components["exhaustion_score"],
                "continuation": components["continuation_score"],
                "absorption_strength": components["absorption_strength"],
                "exhaustion_strength": components["exhaustion_strength"],
                "continuation_strength": components["continuation_strength"],
            },
            "liquidity": {
                "anchor_qty": event.anchor_qty,
                "reduction": event.reduction_quantity,
                "addition": event.addition_quantity,
                "held_books": event.held_books,
                "replenishment": event.replenishment_cycles > 0,
                "reached": event.level_reached,
                "locked": event.level_locked,
                "crossed": event.level_crossed,
                "disappeared": event.level_disappeared,
                "reentered": event.level_reentered,
            },
            "price_evidence": {
                "one_second_ticks": components["price_1s_ticks"],
                "two_second_ticks": components["price_2s_ticks"],
            },
        }

        self.emitted.append(result)
        self.stats["events_emitted"] += 1
        self.stats[f"class_{components['observable_class']}"] += 1
        self.stats[f"finalized_{reason}"] += 1
        if elapsed < self.config.direct_window_ms:
            self.stats["partial_window_events"] += 1
        if elapsed >= self.config.direct_window_ms:
            self.stats["complete_window_events"] += 1

        return result

    def health(self) -> Dict[str, Any]:
        class_counts = {
            key.removeprefix("class_"): value
            for key, value in self.stats.items()
            if key.startswith("class_")
        }
        classified_total = sum(class_counts.values())
        return {
            "engine_version": ENGINE_VERSION,
            "pending_events": len(self.pending),
            "emitted_events": len(self.emitted),
            "latest_book_ts_ms": (
                self.latest_book.timestamp_ms
                if self.latest_book is not None
                else None
            ),
            "latest_price_ts_ms": self.latest_price_ts_ms,
            "last_flow_ts_ms": self.last_flow_ts_ms,
            "stats": dict(self.stats),
            "classification_counts": class_counts,
            "classification_count_consistent": classified_total == self.stats["events_emitted"],
        }

