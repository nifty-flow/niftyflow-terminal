"""
NIFTYFlow Liquidity Zone Engine V1
==================================

Turns rolling 200-level displayed DOM snapshots into persistent, scored
liquidity zones. The engine is deliberately conservative:

* Size alone never makes a strong zone.
* A zone is built from size + persistence + replenishment + interaction +
  survival + proximity.
* Zones have a lifecycle: DEVELOPING -> STRONG -> WEAKENING -> REMOVED/CROSSED.
* Flow interactions are attributed only to the opposing displayed side:
    BUY flow -> ASK zone
    SELL flow -> BID zone
* No hidden liquidity or execution certainty is inferred.

The engine is feed-agnostic and can be used in live mode or deterministic
replay/tests.
"""

from __future__ import annotations

from bisect import bisect_right

import math
from collections import Counter, deque
from dataclasses import dataclass, field
from typing import Any, Deque, Dict, List, Mapping, Optional, Tuple

from .event_engine import NormalizedBook, _price_from_key


ENGINE_VERSION = "NIFTYFlow-Liquidity-Zone-Engine-V1"
DEFAULT_TICK_SIZE = 0.05
DEFAULT_MIN_SIZE_PERCENTILE = 85.0
DEFAULT_STRONG_SCORE = 70.0
DEFAULT_DEVELOPING_SCORE = 45.0
DEFAULT_MAX_ZONES = 12
DEFAULT_INTERACTION_TICKS = 1.5
DEFAULT_CROSS_CONFIRM_TICKS = 1.0
DEFAULT_REMOVAL_MISSING_BOOKS = 2
DEFAULT_MAX_ZONE_AGE_MS = 120_000.0
DEFAULT_PERSISTENCE_FULL_MS = 30_000.0
DEFAULT_PERSISTENCE_FULL_BOOKS = 20
DEFAULT_REPLENISHMENT_FULL_CYCLES = 4
DEFAULT_INTERACTION_FULL_COUNT = 8
DEFAULT_SURVIVAL_FULL_REDUCTION_EVENTS = 5
DEFAULT_PROXIMITY_FULL_TICKS = 20.0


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


@dataclass(frozen=True)
class LiquidityZoneEngineConfig:
    tick_size: float = DEFAULT_TICK_SIZE
    min_size_percentile: float = DEFAULT_MIN_SIZE_PERCENTILE
    strong_score: float = DEFAULT_STRONG_SCORE
    developing_score: float = DEFAULT_DEVELOPING_SCORE
    max_zones: int = DEFAULT_MAX_ZONES
    interaction_ticks: float = DEFAULT_INTERACTION_TICKS
    cross_confirm_ticks: float = DEFAULT_CROSS_CONFIRM_TICKS
    removal_missing_books: int = DEFAULT_REMOVAL_MISSING_BOOKS
    max_zone_age_ms: float = DEFAULT_MAX_ZONE_AGE_MS
    persistence_full_ms: float = DEFAULT_PERSISTENCE_FULL_MS
    persistence_full_books: int = DEFAULT_PERSISTENCE_FULL_BOOKS
    replenishment_full_cycles: int = DEFAULT_REPLENISHMENT_FULL_CYCLES
    interaction_full_count: int = DEFAULT_INTERACTION_FULL_COUNT
    survival_full_reduction_events: int = DEFAULT_SURVIVAL_FULL_REDUCTION_EVENTS
    proximity_full_ticks: float = DEFAULT_PROXIMITY_FULL_TICKS
    max_tracked_zones: int = 1000

    def __post_init__(self) -> None:
        if self.tick_size <= 0:
            raise ValueError("tick_size must be > 0")
        if not 0 <= self.min_size_percentile <= 100:
            raise ValueError("min_size_percentile must be between 0 and 100")
        if self.developing_score < 0 or self.strong_score <= self.developing_score:
            raise ValueError("score thresholds are invalid")
        if self.max_zones < 1:
            raise ValueError("max_zones must be >= 1")
        if self.interaction_ticks < 0:
            raise ValueError("interaction_ticks must be >= 0")
        if self.cross_confirm_ticks < 0:
            raise ValueError("cross_confirm_ticks must be >= 0")
        if self.removal_missing_books < 1:
            raise ValueError("removal_missing_books must be >= 1")
        if self.max_zone_age_ms <= 0:
            raise ValueError("max_zone_age_ms must be > 0")
        if self.max_tracked_zones < self.max_zones:
            raise ValueError("max_tracked_zones must be >= max_zones")


@dataclass
class LiquidityZone:
    zone_id: int
    side: str
    price: float

    first_seen_ts_ms: float
    last_seen_ts_ms: float
    last_update_ts_ms: float
    last_interaction_ts_ms: Optional[float] = None
    _replay_seen_order: Optional[Tuple[int, int, int]] = field(default=None, kw_only=True, repr=False)

    observed_books: int = 0
    consecutive_books: int = 0
    missing_books: int = 0

    current_qty: float = 0.0
    peak_qty: float = 0.0
    min_qty: float = 0.0
    previous_qty: float = 0.0

    reduction_events: int = 0
    reduced_quantity: float = 0.0
    addition_events: int = 0
    added_quantity: float = 0.0
    replenishment_cycles: int = 0
    _reduced_since_last_add: bool = False

    interactions: int = 0
    aggressive_volume: float = 0.0

    crossed: bool = False
    crossed_ts_ms: Optional[float] = None
    reached_count: int = 0

    state: str = "NEW"
    score: float = 0.0
    size_percentile: float = 0.0

    @property
    def persistence_ms(self) -> float:
        return max(0.0, self.last_seen_ts_ms - self.first_seen_ts_ms)

    @property
    def age_ms(self) -> float:
        return max(0.0, self.last_update_ts_ms - self.first_seen_ts_ms)

    def as_public_dict(self, reference_price: Optional[float], tick_size: float) -> Dict[str, Any]:
        distance_ticks = None
        if reference_price is not None:
            distance_ticks = abs(self.price - reference_price) / tick_size
        return {
            "zone_id": self.zone_id,
            "side": self.side,
            "price": self.price,
            "state": self.state,
            "score": round(self.score, 1),
            "size_percentile": round(self.size_percentile, 1),
            "current_qty": self.current_qty,
            "peak_qty": self.peak_qty,
            "min_qty": self.min_qty,
            "persistence_ms": self.persistence_ms,
            "observed_books": self.observed_books,
            "consecutive_books": self.consecutive_books,
            "missing_books": self.missing_books,
            "reduction_events": self.reduction_events,
            "reduced_quantity": self.reduced_quantity,
            "addition_events": self.addition_events,
            "added_quantity": self.added_quantity,
            "replenishment_cycles": self.replenishment_cycles,
            "interactions": self.interactions,
            "aggressive_volume": self.aggressive_volume,
            "reached_count": self.reached_count,
            "crossed": self.crossed,
            "crossed_ts_ms": self.crossed_ts_ms,
            "last_interaction_ts_ms": self.last_interaction_ts_ms,
            "distance_ticks": round(distance_ticks, 1) if distance_ticks is not None else None,
        }


class LiquidityZoneEngineV1:
    """Stateful persistent displayed-liquidity zone detector."""

    def __init__(
        self,
        config: Optional[LiquidityZoneEngineConfig] = None,
        *,
        legacy_v0_8_lifecycle: bool = False,
        lifecycle_history_max: int = 5000,
    ) -> None:
        self.config = config or LiquidityZoneEngineConfig()
        # Compatibility mode is used only by the Phase 2.1 replay comparator
        # to reproduce the pre-fix v0.8 lifecycle/accounting semantics.
        self.legacy_v0_8_lifecycle = bool(legacy_v0_8_lifecycle)
        self.latest_book: Optional[NormalizedBook] = None
        self._replay_last_book_order = None
        self.latest_mid: Optional[float] = None
        self.reference_price: Optional[float] = None
        self.zones: Dict[Tuple[str, int], LiquidityZone] = {}
        # Ordered side-key index: removes repeated whole-dict BID/ASK scans.
        # A length guard below rebuilds it if a legacy test/importer inserts
        # directly into self.zones. Lifecycle ordering is preserved.
        self._keys_by_side: Dict[str, Dict[Tuple[str, int], None]] = {"BID": {}, "ASK": {}}
        self.next_zone_id = 1
        self.book_count = 0
        self.last_book_ts_ms: Optional[float] = None
        self.last_price: Optional[float] = None
        self.last_price_ts_ms: Optional[float] = None
        self.recent_snapshots: Deque[Dict[str, Any]] = deque(maxlen=20)
        self.lifecycle_history: Deque[Dict[str, Any]] = deque(maxlen=max(100, int(lifecycle_history_max)))
        self.stats: Counter = Counter()

    def _normalize_book(self, book: Mapping[str, Any] | NormalizedBook) -> NormalizedBook:
        if isinstance(book, NormalizedBook):
            return book
        return NormalizedBook.from_mapping(book, self.config.tick_size)

    @staticmethod
    def _book_mid(book: NormalizedBook) -> Optional[float]:
        if book.best_bid is not None and book.best_ask is not None:
            return (book.best_bid + book.best_ask) / 2.0
        if book.best_bid is not None:
            return book.best_bid
        if book.best_ask is not None:
            return book.best_ask
        return None

    @staticmethod
    def _percentile(value: float, values: List[float]) -> float:
        if not values:
            return 0.0
        ordered = sorted(values)
        if len(ordered) == 1:
            return 100.0 if value >= ordered[0] else 0.0
        if value <= ordered[0]:
            return 0.0
        if value >= ordered[-1]:
            return 100.0
        rank = sum(1 for x in ordered if x <= value)
        return 100.0 * (rank - 1) / (len(ordered) - 1)

    @staticmethod
    def _percentile_from_ordered(value: float, ordered: List[float]) -> float:
        """Exact legacy percentile, but reuse one sorted book-side quantity list.

        The legacy implementation sorted all quantities once *per level*.
        bisect_right preserves its <= tie-ranking semantics and min/max rules.
        This affects execution time only; states and scores are unchanged.
        """
        if not ordered:
            return 0.0
        if len(ordered) == 1:
            return 100.0 if value >= ordered[0] else 0.0
        if value <= ordered[0]:
            return 0.0
        if value >= ordered[-1]:
            return 100.0
        return 100.0 * (bisect_right(ordered, value) - 1) / (len(ordered) - 1)

    def _score(self, zone: LiquidityZone, mid: Optional[float]) -> float:
        cfg = self.config
        size_points = 25.0 * min(zone.size_percentile / 100.0, 1.0)

        persistence_time = min(zone.persistence_ms / cfg.persistence_full_ms, 1.0) if cfg.persistence_full_ms else 0.0
        persistence_books = min(zone.observed_books / cfg.persistence_full_books, 1.0) if cfg.persistence_full_books else 0.0
        persistence_points = 15.0 * persistence_time + 10.0 * persistence_books

        replenishment_points = 20.0 * min(
            zone.replenishment_cycles / max(cfg.replenishment_full_cycles, 1), 1.0
        )
        interaction_points = 15.0 * min(
            zone.interactions / max(cfg.interaction_full_count, 1), 1.0
        )

        survival_points = 0.0
        if zone.reduction_events > 0:
            survival_points += 5.0 * min(
                zone.reduction_events / max(cfg.survival_full_reduction_events, 1), 1.0
            )
            peak = zone.peak_qty or 0.0
            if peak > 0 and zone.current_qty / peak >= 0.70:
                survival_points += 5.0
        elif zone.observed_books >= 2 and zone.current_qty > 0:
            survival_points = 3.0

        proximity_points = 0.0
        if mid is not None and cfg.proximity_full_ticks > 0:
            distance_ticks = abs(zone.price - mid) / cfg.tick_size
            proximity_points = 5.0 * max(
                0.0,
                1.0 - min(distance_ticks / cfg.proximity_full_ticks, 1.0),
            )

        return max(0.0, min(100.0, size_points + persistence_points + replenishment_points + interaction_points + survival_points + proximity_points))

    def _classify_state(self, zone: LiquidityZone) -> str:
        if zone.crossed:
            return "CROSSED"
        if zone.missing_books >= self.config.removal_missing_books:
            return "REMOVED"
        peak = zone.peak_qty or 0.0
        severe_size_decay = peak > 0 and zone.current_qty > 0 and zone.current_qty / peak < 0.25
        below_size_gate = zone.size_percentile < self.config.min_size_percentile
        if severe_size_decay or below_size_gate or zone.score < self.config.developing_score:
            return "WEAKENING" if zone.observed_books > 1 else "NEW"
        if zone.score >= self.config.strong_score:
            return "STRONG"
        return "DEVELOPING"

    def _record_state_transition(
        self,
        zone: LiquidityZone,
        previous_state: str,
        new_state: str,
        ts_ms: float,
        *,
        reason: str = "classification",
    ) -> None:
        if previous_state == new_state:
            return
        key = f"state_transition_{previous_state}_to_{new_state}"
        self.stats[key] += 1
        self.stats["zone_state_transitions"] += 1
        if new_state == "STRONG" and previous_state != "STRONG":
            self.stats["zones_became_strong"] += 1
        if new_state == "WEAKENING" and previous_state != "WEAKENING":
            self.stats["zones_became_weakening"] += 1
        if (
            new_state == "REMOVED"
            and previous_state != "REMOVED"
            and not self.legacy_v0_8_lifecycle
        ):
            self.stats["zones_removed"] += 1
        self.lifecycle_history.append({
            "timestamp_ms": ts_ms,
            "zone_id": zone.zone_id,
            "side": zone.side,
            "price": zone.price,
            "state_from": previous_state,
            "state_to": new_state,
            "reason": reason,
            "score": round(zone.score, 3),
            "current_qty": zone.current_qty,
            "missing_books": zone.missing_books,
            "interactions": zone.interactions,
            "replenishment_cycles": zone.replenishment_cycles,
        })
        self.stats["lifecycle_events_recorded"] += 1

    def _set_state(
        self,
        zone: LiquidityZone,
        new_state: str,
        ts_ms: float,
        *,
        reason: str = "classification",
    ) -> None:
        previous = zone.state
        zone.state = new_state
        self._record_state_transition(zone, previous, new_state, ts_ms, reason=reason)

    def _update_zone(self, zone: LiquidityZone, qty: float, ts_ms: float) -> None:
        zone.last_update_ts_ms = ts_ms
        zone.previous_qty = zone.current_qty
        zone.current_qty = max(0.0, qty)
        zone.min_qty = min(zone.min_qty, zone.current_qty)
        zone.peak_qty = max(zone.peak_qty, zone.current_qty)
        zone.last_seen_ts_ms = ts_ms
        zone.observed_books += 1
        zone.consecutive_books += 1
        zone.missing_books = 0

        if zone.observed_books > 1:
            if zone.current_qty < zone.previous_qty:
                zone.reduction_events += 1
                zone.reduced_quantity += zone.previous_qty - zone.current_qty
                zone._reduced_since_last_add = True
            elif zone.current_qty > zone.previous_qty:
                zone.addition_events += 1
                zone.added_quantity += zone.current_qty - zone.previous_qty
                if zone._reduced_since_last_add and zone.current_qty >= zone.previous_qty * 1.10:
                    zone.replenishment_cycles += 1
                    zone._reduced_since_last_add = False

    def _mark_missing(self, zone: LiquidityZone, ts_ms: float) -> None:
        # Terminal zones are frozen in hardened mode. Their lifecycle has
        # already ended, so subsequent absence from the rolling 200-level book
        # must not repeatedly count as a new removal or mutate last_update_ts.
        if not self.legacy_v0_8_lifecycle and zone.state in {"REMOVED", "CROSSED"}:
            return

        zone.last_update_ts_ms = ts_ms
        zone.previous_qty = zone.current_qty
        zone.current_qty = 0.0
        zone.missing_books += 1
        zone.consecutive_books = 0

    def _update_crossing(self, previous_mid: Optional[float], current_mid: Optional[float], zone: LiquidityZone, ts_ms: float) -> None:
        if previous_mid is None or current_mid is None or zone.crossed:
            return
        threshold = self.config.cross_confirm_ticks * self.config.tick_size
        if zone.side == "BID":
            crossed_now = previous_mid < zone.price - threshold and current_mid >= zone.price + threshold
            crossed_back = previous_mid > zone.price + threshold and current_mid <= zone.price - threshold
        else:
            crossed_now = previous_mid < zone.price - threshold and current_mid >= zone.price + threshold
            crossed_back = previous_mid > zone.price + threshold and current_mid <= zone.price - threshold
        if crossed_now or crossed_back:
            zone.crossed = True
            zone.crossed_ts_ms = ts_ms
            self.stats["zones_crossed"] += 1
            # Keep the lifecycle transition explicit and counted exactly once.
            self._set_state(zone, "CROSSED", ts_ms, reason="price_cross")

    def _enforce_zone_cap(self) -> None:
        if len(self.zones) <= self.config.max_tracked_zones:
            return
        excess = len(self.zones) - self.config.max_tracked_zones
        candidates = sorted(
            self.zones.items(),
            key=lambda item: (
                item[1].state not in {"REMOVED", "CROSSED"},
                item[1].score,
                item[1].last_seen_ts_ms,
            ),
        )
        removed = 0
        for key, zone in candidates:
            if removed >= excess:
                break
            if zone.state == "STRONG":
                continue
            self.zones.pop(key, None)
            self._keys_by_side[key[0]].pop(key, None)
            removed += 1
        if removed:
            self.stats["zones_cap_pruned"] += removed

    def _active_zones(self, include_weakening: bool = True) -> List[LiquidityZone]:
        allowed = {"NEW", "DEVELOPING", "STRONG"}
        if include_weakening:
            allowed.add("WEAKENING")
        return [z for z in self.zones.values() if z.state in allowed and z.current_qty > 0]

    def _snapshot(self) -> Dict[str, Any]:
        active = self._active_zones(include_weakening=True)
        active.sort(key=lambda z: (z.score, z.current_qty), reverse=True)
        bid = [z for z in active if z.side == "BID"][: self.config.max_zones]
        ask = [z for z in active if z.side == "ASK"][: self.config.max_zones]
        zones = sorted(bid + ask, key=lambda z: (-z.score, z.price))
        strongest_bid = next((z for z in bid if z.state == "STRONG"), bid[0] if bid else None)
        strongest_ask = next((z for z in ask if z.state == "STRONG"), ask[0] if ask else None)
        public_zones = [z.as_public_dict(self.reference_price, self.config.tick_size) for z in zones]
        return {
            "type": "liquidity_zones",
            "engine": ENGINE_VERSION,
            "ts": self.last_book_ts_ms or 0,
            "mid": self.latest_mid,
            "active_zone_count": len(active),
            "strong_bid_count": sum(1 for z in active if z.side == "BID" and z.state == "STRONG"),
            "strong_ask_count": sum(1 for z in active if z.side == "ASK" and z.state == "STRONG"),
            "zones": public_zones,
            "strongest_bid": strongest_bid.as_public_dict(self.reference_price, self.config.tick_size) if strongest_bid else None,
            "strongest_ask": strongest_ask.as_public_dict(self.reference_price, self.config.tick_size) if strongest_ask else None,
        }

    def on_book(self, book: Mapping[str, Any] | NormalizedBook, *,
                replay_order: Optional[Tuple[int, int, int]] = None) -> Dict[str, Any]:
        # Explicit replay metadata distinguishes arrivals, never elapsed time.
        normalized = self._normalize_book(book)
        if self.last_book_ts_ms is not None and normalized.timestamp_ms < self.last_book_ts_ms:
            self.stats["book_out_of_order"] += 1
            return self._snapshot()

        if (replay_order is not None and self._replay_last_book_order is not None
                and replay_order <= self._replay_last_book_order):
            self.stats["replay_duplicate_or_stale_books"] += 1
            return self._snapshot()
        self._replay_last_book_order = replay_order
        previous_mid = self.latest_mid
        current_mid = self._book_mid(normalized)
        self.latest_book = normalized
        self.latest_mid = current_mid
        self.last_book_ts_ms = normalized.timestamp_ms
        self.book_count += 1
        self.stats["book_updates"] += 1
        if current_mid is not None:
            self.reference_price = current_mid

        # Recover from any external direct mutation without sacrificing normal
        # O(1) side-index maintenance. Dict ordering mirrors self.zones.
        if sum(map(len, self._keys_by_side.values())) != len(self.zones):
            self._keys_by_side = {"BID": {}, "ASK": {}}
            for key in self.zones:
                self._keys_by_side[key[0]][key] = None

        sides = {"BID": normalized.bids, "ASK": normalized.asks}

        for side, raw_levels in sides.items():
            values = [float(qty) for qty in raw_levels.values() if float(qty) > 0]
            if not values:
                continue
            # A book side has ~200 price levels. Sort its positive quantities
            # once, not once per individual level (O(n log n) vs O(n² log n)).
            ordered_values = sorted(values)
            seen_keys: set[Tuple[str, int]] = set()
            for level_key, qty in raw_levels.items():
                qty = float(qty)
                if qty <= 0:
                    continue
                pkey = (side, int(level_key))
                percentile = self._percentile_from_ordered(qty, ordered_values)
                existing = self.zones.get(pkey)

                # A terminal zone does not get resurrected. If the same price
                # later reappears in the rolling book, it starts a new lifecycle
                # with a new zone_id. This prevents persistence/replenishment
                # history from leaking across a genuine disappearance.
                if (
                    existing is not None
                    and not self.legacy_v0_8_lifecycle
                    and existing.state in {"REMOVED", "CROSSED"}
                ):
                    self.stats["terminal_zone_reappearances"] += 1
                    self.zones.pop(pkey, None)
                    self._keys_by_side[side].pop(pkey, None)
                    existing = None

                if existing is None and percentile < self.config.min_size_percentile:
                    continue

                if existing is None:
                    price = _price_from_key(int(level_key), self.config.tick_size)
                    existing = LiquidityZone(
                        zone_id=self.next_zone_id,
                        side=side,
                        price=price,
                        first_seen_ts_ms=normalized.timestamp_ms,
                        last_seen_ts_ms=normalized.timestamp_ms,
                        last_update_ts_ms=normalized.timestamp_ms,
                        current_qty=qty,
                        peak_qty=qty,
                        min_qty=qty,
                        previous_qty=qty,
                    )
                    self.next_zone_id += 1
                    self.zones[pkey] = existing
                    self._keys_by_side[side][pkey] = None
                    self.stats["zones_created"] += 1

                existing._replay_seen_order = replay_order
                existing.size_percentile = percentile
                self._update_zone(existing, qty, normalized.timestamp_ms)
                self._update_crossing(previous_mid, current_mid, existing, normalized.timestamp_ms)
                existing.score = self._score(existing, current_mid)
                classified_state = self._classify_state(existing)
                # Crossing wins over score classification. _update_crossing may
                # already have transitioned this zone to CROSSED.
                if existing.crossed:
                    classified_state = "CROSSED"
                self._set_state(existing, classified_state, normalized.timestamp_ms, reason="book_update")
                seen_keys.add(pkey)

                if existing.state in {"STRONG", "DEVELOPING", "NEW"}:
                    self.stats["active_zone_observations"] += 1

            # Levels that were previously tracked but are no longer visible.
            # Iterate the same insertion-ordered side keys, without filtering
            # all tracked BID+ASK zones on every depth snapshot.
            for key in self._keys_by_side[side]:
                if key in seen_keys:
                    continue
                zone = self.zones[key]
                later_replay_observation = (replay_order is not None and zone._replay_seen_order is not None
                                            and replay_order > zone._replay_seen_order)
                if (normalized.timestamp_ms < zone.last_seen_ts_ms or
                        (normalized.timestamp_ms == zone.last_seen_ts_ms and not later_replay_observation)):
                    continue
                previous_state = zone.state
                self.stats["level_missing_observations"] += 1
                self._mark_missing(zone, normalized.timestamp_ms)
                # Hardened mode freezes terminal zones after their first formal
                # transition. Legacy compatibility mode intentionally preserves
                # the old repeated-removal accounting for comparison.
                if not self.legacy_v0_8_lifecycle and previous_state in {"REMOVED", "CROSSED"}:
                    continue
                zone.score = self._score(zone, current_mid)
                classified_state = self._classify_state(zone)
                self._set_state(zone, classified_state, normalized.timestamp_ms, reason="level_missing")
                if self.legacy_v0_8_lifecycle and zone.state == "REMOVED":
                    # Reproduce v0.8's buggy repeated increment so the audit can
                    # quantify the exact before/after improvement.
                    self.stats["zones_removed"] += 1

        # Retire stale inactive zones to keep memory bounded.
        stale_before = normalized.timestamp_ms - self.config.max_zone_age_ms
        for key, zone in list(self.zones.items()):
            if zone.state in {"REMOVED", "CROSSED"} and zone.last_update_ts_ms < stale_before:
                del self.zones[key]
                self._keys_by_side[key[0]].pop(key, None)
                self.stats["zones_stale_pruned"] += 1
                self.stats["zones_pruned"] += 1  # backward-compatible alias

        self._enforce_zone_cap()

        snap = self._snapshot()
        self.recent_snapshots.append(snap)
        return snap

    def on_flow(self, flow_event: Mapping[str, Any]) -> Dict[str, Any]:
        ts_ms = _required_float(
            flow_event.get("timestamp_ms", flow_event.get("ts")),
            "flow.timestamp_ms",
        )
        direction = str(flow_event.get("direction", "")).strip().upper()
        if direction not in {"BUY", "SELL"}:
            self.stats["invalid_flow"] += 1
            return self._snapshot()
        price = _finite_float(flow_event.get("price", flow_event.get("event_price")))
        volume = _finite_float(flow_event.get("volume", flow_event.get("flow_volume")), 0.0) or 0.0
        if price is None:
            self.stats["invalid_flow"] += 1
            return self._snapshot()

        event_side = "ASK" if direction == "BUY" else "BID"
        touched = 0
        for zone in self.zones.values():
            if zone.side != event_side or zone.state in {"REMOVED", "CROSSED"}:
                continue
            distance_ticks = abs(zone.price - price) / self.config.tick_size
            if distance_ticks <= self.config.interaction_ticks:
                zone.interactions += 1
                zone.aggressive_volume += max(0.0, volume)
                zone.last_interaction_ts_ms = ts_ms
                zone.reached_count += 1
                zone.score = self._score(zone, self.reference_price)
                zone.state = self._classify_state(zone)
                touched += 1

        if touched:
            self.stats["flow_interactions"] += touched
        self.stats["flow_updates"] += 1
        return self._snapshot()

    def on_price(self, price_event: Mapping[str, Any]) -> Dict[str, Any]:
        ts_ms = _required_float(
            price_event.get("timestamp_ms", price_event.get("ts")),
            "price.timestamp_ms",
        )
        price = _required_float(
            price_event.get("ltp", price_event.get("price")),
            "price.ltp",
        )
        if self.last_price_ts_ms is not None and ts_ms < self.last_price_ts_ms:
            self.stats["price_out_of_order"] += 1
            return self._snapshot()
        self.last_price_ts_ms = ts_ms
        self.last_price = price
        previous_reference = self.reference_price
        self.reference_price = price
        for zone in self.zones.values():
            self._update_crossing(previous_reference, price, zone, ts_ms)
            zone.score = self._score(zone, self.reference_price)
            zone.state = self._classify_state(zone)
        self.last_price = price
        self.stats["price_updates"] += 1
        return self._snapshot()

    def active_zone_rows(self) -> List[Dict[str, Any]]:
        """All nonterminal displayed active-zone lifecycles for Phase 6.

        Unlike the UI's ranked top-N snapshots, this method does not truncate
        the 200-level source and therefore does not bias spatial aggregation.
        Caller must use the same liquidity_zone_lock as on_book/on_price/on_flow.
        """
        rows = [z.as_public_dict(self.reference_price, self.config.tick_size)
                for z in self._active_zones(include_weakening=False)
                if z.state in ("DEVELOPING", "STRONG") and z.current_qty > 0]
        return sorted(rows, key=lambda z: (z["side"], z["price"], z["zone_id"]))

    def zones_snapshot(self, limit: int = 50) -> Dict[str, Any]:
        snap = self._snapshot()
        # Sort inexpensive zone references first; serialize only the selected
        # rows. The sort order matches the old public-dictionary key exactly.
        ranked = sorted(self.zones.values(), key=lambda z: (-round(z.score, 1), z.price))
        selected = ranked[: max(1, min(int(limit), 100))]
        snap["zones"] = [z.as_public_dict(self.reference_price, self.config.tick_size)
                         for z in selected]
        snap["all_zone_count"] = len(self.zones)
        snap["lifecycle_audit"] = self.lifecycle_audit()
        return snap

    def lifecycle_audit(self) -> Dict[str, Any]:
        return {
            "mode": "legacy_v0_8" if self.legacy_v0_8_lifecycle else "hardened_v2_1",
            "zones_created": int(self.stats.get("zones_created", 0)),
            "zones_removed": int(self.stats.get("zones_removed", 0)),
            "zones_crossed": int(self.stats.get("zones_crossed", 0)),
            "zones_stale_pruned": int(self.stats.get("zones_stale_pruned", self.stats.get("zones_pruned", 0))),
            "zones_cap_pruned": int(self.stats.get("zones_cap_pruned", 0)),
            "level_missing_observations": int(self.stats.get("level_missing_observations", 0)),
            "terminal_zone_reappearances": int(self.stats.get("terminal_zone_reappearances", 0)),
            "zones_became_strong": int(self.stats.get("zones_became_strong", 0)),
            "zones_became_weakening": int(self.stats.get("zones_became_weakening", 0)),
            "zone_state_transitions": int(self.stats.get("zone_state_transitions", 0)),
            "lifecycle_events_recorded": int(self.stats.get("lifecycle_events_recorded", 0)),
        }

    def lifecycle_history_snapshot(self, limit: int = 5000) -> List[Dict[str, Any]]:
        rows = list(self.lifecycle_history)
        return rows[-max(1, min(int(limit), len(rows))):] if rows else []

    def health(self) -> Dict[str, Any]:
        active = self._active_zones(include_weakening=True)
        strong_bid = sorted(
            [z for z in active if z.side == "BID" and z.state == "STRONG"],
            key=lambda z: z.score,
            reverse=True,
        )
        strong_ask = sorted(
            [z for z in active if z.side == "ASK" and z.state == "STRONG"],
            key=lambda z: z.score,
            reverse=True,
        )
        return {
            "engine_version": ENGINE_VERSION,
            "book_updates": self.book_count,
            "last_book_ts_ms": self.last_book_ts_ms,
            "last_price_ts_ms": self.last_price_ts_ms,
            "active_zone_count": len(active),
            "strong_bid_count": len(strong_bid),
            "strong_ask_count": len(strong_ask),
            "strongest_bid": strong_bid[0].as_public_dict(self.reference_price, self.config.tick_size) if strong_bid else None,
            "strongest_ask": strong_ask[0].as_public_dict(self.reference_price, self.config.tick_size) if strong_ask else None,
            "stats": dict(self.stats),
            "lifecycle_audit": self.lifecycle_audit(),
            "score_model": {
                "size": 25,
                "persistence": 25,
                "replenishment": 20,
                "interactions": 15,
                "survival": 10,
                "proximity": 5,
            },
            "thresholds": {
                "min_size_percentile": self.config.min_size_percentile,
                "developing_score": self.config.developing_score,
                "strong_score": self.config.strong_score,
                "interaction_ticks": self.config.interaction_ticks,
                "removal_missing_books": self.config.removal_missing_books,
            },
        }
