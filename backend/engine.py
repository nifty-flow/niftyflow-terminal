from __future__ import annotations

import math
import threading
import time
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timezone, timedelta
from typing import Any

IST = timezone(timedelta(hours=5, minutes=30))


def now_ms() -> int:
    return int(time.time() * 1000)


def safe_float(value: Any, default: float | None = None) -> float | None:
    try:
        if value is None:
            return default
        out = float(value)
        if not math.isfinite(out):
            return default
        return out
    except (TypeError, ValueError):
        return default


def safe_int(value: Any, default: int = 0) -> int:
    try:
        if value is None:
            return default
        return int(value)
    except (TypeError, ValueError):
        return default


@dataclass
class Level:
    price: float
    qty: int
    orders: int


@dataclass
class OrderBookEngine:
    security_id: int
    history_size: int = 160
    heatmap_levels: int = 80
    dom_levels: int = 12

    bids: dict[float, Level] = field(default_factory=dict)
    asks: dict[float, Level] = field(default_factory=dict)
    last_bid_ts: int = 0
    last_ask_ts: int = 0
    last_complete_ts: int = 0
    mid: float | None = None
    best_bid: float | None = None
    best_ask: float | None = None
    history: deque[list[dict[str, Any]]] = field(default_factory=deque)
    history_ts: deque[int] = field(default_factory=deque)
    lock: threading.RLock = field(default_factory=threading.RLock, repr=False)
    _pending_bid: tuple | None = field(default=None, init=False, repr=False)

    def __post_init__(self) -> None:
        self.history = deque(maxlen=self.history_size)
        self.history_ts = deque(maxlen=self.history_size)

    def _invalidate_pair(self) -> None:
        self._pending_bid = None
        self.bids = {}
        self.asks = {}
        self.last_bid_ts = self.last_ask_ts = self.last_complete_ts = 0
        self.mid = self.best_bid = self.best_ask = None

    def apply_side(self, side: str, rows: list[dict[str, Any]], received_ms: int) -> dict[str, Any] | None:
        # Public state always represents the last completed native B->A pair.
        # Pending sides must not leak through snapshot/normalized_book/futures.
        with self.lock:
            try:
                side = side.lower()
                if side not in ("bid", "ask") or not isinstance(rows, list) or not 1 <= len(rows) <= 200:
                    raise ValueError("Invalid depth side")
                if not isinstance(received_ms, (int, float)) or not math.isfinite(received_ms) or received_ms <= 0:
                    raise ValueError("Invalid depth observation time")
                if received_ms < self.last_complete_ts:
                    raise ValueError("Depth observation time reversed")
                parsed: dict[float, Level] = {}
                for row in rows:
                    if not isinstance(row, dict):
                        raise ValueError("Malformed depth row")
                    price = safe_float(row.get("price"))
                    qty = safe_float(row.get("quantity"))
                    orders = safe_float(row.get("orders", 0))
                    if price is None or qty is None or orders is None or min(price, qty, orders) < 0:
                        raise ValueError("Invalid depth row values")
                    px = round(price, 2)
                    if px == 0 and (qty != 0 or orders != 0):
                        raise ValueError("Invalid zero-price depth row")
                    if px > 0 and qty == 0:
                        raise ValueError("Invalid positive-price zero-quantity depth row")
                    if px > 0 and px in parsed:
                        raise ValueError("Duplicate positive depth price")
                    parsed[px] = Level(px, int(qty), int(orders))
                if not any(p > 0 and v.qty > 0 for p, v in parsed.items()):
                    raise ValueError("Empty depth side")
                pending = self._pending_bid
                if side == "bid":
                    if pending is not None:
                        raise ValueError("Duplicate BID before corresponding ASK")
                    self._pending_bid = (parsed, received_ms, self.security_id,
                                         datetime.fromtimestamp(received_ms/1000, IST).date())
                    return None
                if pending is None:
                    raise ValueError("Orphan ASK without BID")
                bid, bid_ts, identity, day = pending
                if (identity != self.security_id or
                        datetime.fromtimestamp(received_ms/1000, IST).date() != day):
                    raise ValueError("Depth pair identity/session changed")
                if not 0 <= received_ms - bid_ts <= 1500:
                    raise ValueError("Depth counterpart outside pairing window")
                self.bids, self.asks = bid, parsed
                self.last_bid_ts, self.last_ask_ts = bid_ts, received_ms
                self.last_complete_ts = received_ms
                self._pending_bid = None
                self._recompute_top()
                self.history.append(self._make_heatmap_frame())
                self.history_ts.append(received_ms)
                return self.snapshot()
            except (ValueError, TypeError, AttributeError, OverflowError, OSError) as exc:
                self._invalidate_pair()
                raise ValueError(str(exc)) from None

    def _recompute_top(self) -> None:
        nonzero_bids = [p for p, x in self.bids.items() if x.qty > 0]
        nonzero_asks = [p for p, x in self.asks.items() if x.qty > 0]
        self.best_bid = max(nonzero_bids) if nonzero_bids else None
        self.best_ask = min(nonzero_asks) if nonzero_asks else None
        if self.best_bid is not None and self.best_ask is not None:
            self.mid = round((self.best_bid + self.best_ask) / 2, 2)
        elif self.best_bid is not None:
            self.mid = self.best_bid
        elif self.best_ask is not None:
            self.mid = self.best_ask
        else:
            self.mid = None

    def _nearest_prices(self) -> list[float]:
        if self.mid is None:
            return []
        all_prices = set(self.bids) | set(self.asks)
        prices = sorted(all_prices, key=lambda p: abs(p - self.mid))
        return sorted(prices[: self.heatmap_levels])

    def _make_heatmap_frame(self) -> list[dict[str, Any]]:
        return [
            {
                "price": p,
                "bid": self.bids.get(p).qty if p in self.bids else 0,
                "ask": self.asks.get(p).qty if p in self.asks else 0,
            }
            for p in self._nearest_prices()
        ]

    def current_dom(self) -> list[dict[str, Any]]:
        with self.lock:
            bids = sorted(
                [x for x in self.bids.values() if x.qty > 0],
                key=lambda x: x.price,
                reverse=True,
            )
            asks = sorted(
                [x for x in self.asks.values() if x.qty > 0],
                key=lambda x: x.price,
            )
            if self.mid is not None:
                bids = sorted(bids, key=lambda x: abs(x.price - self.mid))[: self.dom_levels]
                asks = sorted(asks, key=lambda x: abs(x.price - self.mid))[: self.dom_levels]
            return [
                {"side": "ask", "price": x.price, "qty": x.qty, "orders": x.orders}
                for x in asks
            ] + [
                {"side": "bid", "price": x.price, "qty": x.qty, "orders": x.orders}
                for x in bids
            ]

    def snapshot(self) -> dict[str, Any]:
        with self.lock:
            return {
                "type": "orderbook",
                "ts": self.last_complete_ts,
                "security_id": self.security_id,
                "best_bid": self.best_bid,
                "best_ask": self.best_ask,
                "mid": self.mid,
                "dom": self.current_dom(),
                "history": list(self.history),
                "history_ts": list(self.history_ts),
            }

    def normalized_book(self) -> dict[str, Any] | None:
        """Return the latest complete paired book in the Event Engine schema."""
        with self.lock:
            if not self.last_complete_ts:
                return None
            return {
                "timestamp_ms": self.last_complete_ts,
                "best_bid": self.best_bid,
                "best_ask": self.best_ask,
                "bids": {price: level.qty for price, level in self.bids.items() if level.qty > 0},
                "asks": {price: level.qty for price, level in self.asks.items() if level.qty > 0},
            }

    def causal_book(self, timestamp_ms: int) -> dict[str, Any] | None:
        """Return the latest complete book only when it is not from the future."""
        with self.lock:
            pending = self._pending_bid
            if pending is not None and timestamp_ms - pending[1] > 1500:
                self._invalidate_pair()
            book = self.normalized_book()
        if book is None:
            return None
        try:
            if float(book["timestamp_ms"]) > float(timestamp_ms):
                return None
        except (TypeError, ValueError):
            return None
        return book

    def has_valid_bbo(self) -> bool:
        with self.lock:
            return (
                self.best_bid is not None
                and self.best_ask is not None
                and self.best_bid <= self.best_ask
            )


def counter_volume(value: Any) -> int | None:
    """An unavailable counter is not an observed zero. No source-row mutation."""
    try:
        if value is None or isinstance(value, bool):
            return None
        number = float(value)
        integer = int(value)
        return integer if math.isfinite(number) and number >= 0 and number == integer else None
    except (TypeError, ValueError, OverflowError):
        return None


@dataclass
class TradeEngine:
    prev_volume: int | None = None
    prev_ltt: int | None = None
    prev_ltp: float | None = None
    cvd: int = 0
    estimated_buy: int = 0
    estimated_sell: int = 0
    unknown_volume: int = 0
    last_trade_ts: int = 0
    last_flow_event: dict[str, Any] | None = None
    last_quantity_evidence_class: str = "LTQ_UNAVAILABLE"
    last_quantity_confidence: str = "UNKNOWN"
    last_quote_integrity: str = "UNKNOWN"
    volume_reasons: set[str] = field(default_factory=set)
    last_input_ts: int | None = None
    volume_day: str | None = None
    volume_identity: tuple | None = None
    lock: threading.RLock = field(default_factory=threading.RLock, repr=False)

    @staticmethod
    def _quantity_evidence(
        volume_delta: int,
        ltq: int,
    ) -> tuple[str, str, float | None]:
        """Mirror the research quantity-confidence taxonomy conservatively."""
        if volume_delta <= 0:
            return "NO_ACTIVITY", "UNKNOWN", None
        if ltq <= 0:
            return "LTQ_UNAVAILABLE", "UNKNOWN", None

        ratio = volume_delta / ltq
        rounded = round(ratio)
        integer_like = abs(ratio - rounded) <= 0.05

        if 0.75 <= ratio <= 1.25:
            return "SINGLE_TRADE_CONSISTENT", "HIGH", ratio

        if ratio < 1.0 and ltq > volume_delta:
            return "LTQ_GT_INTERVAL_ACTIVITY", "LOW", ratio

        if integer_like and ratio <= 4.0:
            return "SMALL_INTERVAL", "MEDIUM", ratio

        if integer_like and ratio <= 10.0:
            return "MEDIUM_INTERVAL", "LOW", ratio

        return "LARGE_AGGREGATED", "LOW", ratio

    def apply(self, response: dict[str, Any]) -> dict[str, Any]:
        with self.lock:
            ltp = safe_float(response.get("ltp"))
            ltq = safe_int(response.get("ltq"), 0)
            volume = counter_volume(response.get("volume"))
            ltt = safe_int(response.get("ltt"), 0)
            best_bid = safe_float(response.get("best_bid_price"))
            best_ask = safe_float(response.get("best_ask_price"))

            # Live packets preserve their existing wall-clock behavior. The
            # replay engine uses a private, collision-safe field so an arbitrary
            # broker packet field can never accidentally alter live timestamps.
            event_ts = safe_int(response.get("__replay_timestamp_ms"), 0)
            if event_ts <= 0:
                event_ts = now_ms()
            day = datetime.fromtimestamp(event_ts / 1000, IST).date().isoformat()
            identity = (str(response.get("security_id")), response.get("exchange_segment"))
            if self.last_input_ts is not None and not 0 <= event_ts-self.last_input_ts <= 2500:
                self.volume_reasons.add("VOLUME_OBSERVATION_GAP_OR_REVERSAL")
            if self.volume_day is not None and day != self.volume_day:
                self.volume_reasons.add("VOLUME_SESSION_CHANGED_WITHOUT_RESET")
            if self.volume_identity is not None and identity != self.volume_identity:
                self.volume_reasons.add("VOLUME_IDENTITY_CHANGED_WITHOUT_RESET")
            self.last_input_ts, self.volume_day, self.volume_identity = event_ts, day, identity
            volume_delta = 0 if volume is not None else None
            if volume is None:
                self.volume_reasons.add("VOLUME_COUNTER_UNAVAILABLE")
            elif self.prev_volume is not None and volume >= self.prev_volume:
                volume_delta = volume - self.prev_volume
            elif self.prev_volume is not None:
                # Permitted source fluctuation is not proof of a reset or a
                # correction algorithm. Keep diagnostic arithmetic, taint use.
                self.volume_reasons.add("CUMULATIVE_VOLUME_DECREASE")
            volume_consistent = not self.volume_reasons

            classification = "unknown"
            classified_qty = 0
            quote_integrity = "UNKNOWN"
            classification_reason = "NO_CLASSIFICATION"

            if best_bid is not None and best_ask is not None:
                if best_bid <= best_ask:
                    quote_integrity = "VALID"
                else:
                    quote_integrity = "CROSSED_BOOK"
            elif best_bid is not None or best_ask is not None:
                quote_integrity = "PARTIAL_BBO"

            # Conservative quote-aware inference: only an LTP exactly at a
            # valid BBO endpoint is assigned a side. LTP outside the quote is
            # treated as incoherent for live event generation.
            if volume_consistent and volume_delta is not None and volume_delta > 0 and ltp is not None:
                eps = 1e-6
                if quote_integrity == "VALID":
                    at_ask = abs(ltp - best_ask) <= eps if best_ask is not None else False
                    at_bid = abs(ltp - best_bid) <= eps if best_bid is not None else False
                    if at_ask and not at_bid:
                        classification = "buy"
                        classified_qty = volume_delta
                        classification_reason = "MATCHED_FUTURES_ASK"
                    elif at_bid and not at_ask:
                        classification = "sell"
                        classified_qty = volume_delta
                        classification_reason = "MATCHED_FUTURES_BID"
                    elif at_ask and at_bid:
                        classification_reason = "LOCKED_BBO_AMBIGUOUS"
                    elif ltp < best_bid - eps or ltp > best_ask + eps:
                        quote_integrity = "LTP_OUTSIDE_BBO"
                        classification_reason = "LTP_OUTSIDE_BBO"
                    else:
                        classification_reason = "INSIDE_SPREAD"
                else:
                    classification_reason = quote_integrity

            quantity_class, quantity_confidence, volume_to_ltq_ratio = (
                self._quantity_evidence(volume_delta or 0, ltq)
            )
            if not volume_consistent:
                quantity_class, quantity_confidence = "VOLUME_LINEAGE_UNKNOWN", "UNKNOWN"

            if classification == "buy":
                self.estimated_buy += classified_qty
                self.cvd += classified_qty
            elif classification == "sell":
                self.estimated_sell += classified_qty
                self.cvd -= classified_qty
            elif volume_consistent and volume_delta:
                self.unknown_volume += volume_delta

            if ltt:
                self.last_trade_ts = ltt

            if volume is not None:
                self.prev_volume = volume
            self.prev_ltt = ltt
            self.prev_ltp = ltp
            self.last_quantity_evidence_class = quantity_class
            self.last_quantity_confidence = quantity_confidence
            self.last_quote_integrity = quote_integrity

            self.last_flow_event = None
            if classification in {"buy", "sell"} and classified_qty > 0 and ltp is not None:
                self.last_flow_event = {
                    "timestamp_ms": event_ts,
                    "direction": "BUY" if classification == "buy" else "SELL",
                    "price": ltp,
                    "volume": classified_qty,
                    "quantity_confidence": quantity_confidence,
                    "quantity_class": quantity_class,
                    "ltp": ltp,
                    "best_bid": best_bid,
                    "best_ask": best_ask,
                    "volume_to_ltq_ratio": volume_to_ltq_ratio,
                    "classification_reason": classification_reason,
                    "quote_integrity": quote_integrity,
                }

            return {
                "type": "trade",
                "ts": event_ts,
                "ltp": ltp,
                "ltq": ltq,
                "ltt": ltt,
                "volume": volume,
                "volume_delta": volume_delta,
                "volume_status": "CONSISTENT" if volume_consistent else "UNKNOWN",
                "volume_reasons": sorted(self.volume_reasons),
                "classification": classification,
                "classification_reason": classification_reason,
                "estimated_buy": self.estimated_buy,
                "estimated_sell": self.estimated_sell,
                "estimated_delta": self.estimated_buy - self.estimated_sell,
                "cvd": self.cvd,
                "unknown_volume": self.unknown_volume,
                "best_bid": best_bid,
                "best_ask": best_ask,
                "open_interest": safe_int(response.get("open_interest"), 0),
                "quantity_evidence_class": quantity_class,
                "quantity_confidence": quantity_confidence,
                "volume_to_ltq_ratio": volume_to_ltq_ratio,
                "quote_integrity": quote_integrity,
            }


@dataclass
class LiveState:
    orderbook: OrderBookEngine
    trade: TradeEngine
    health: dict[str, Any] = field(default_factory=lambda: {
        "depth_connected": False,
        "futures_connected": False,
        "depth_updates": 0,
        "futures_updates": 0,
        "last_depth_ms": 0,
        "last_futures_ms": 0,
        "last_error": None,
        "market_open": False,
        "session": "closed",
        "market_open_time": "09:15",
        "market_close_time": "15:40",
        "depth_state": "closed",
        "futures_state": "closed",
    })
    lock: threading.RLock = field(default_factory=threading.RLock, repr=False)

    def health_snapshot(self) -> dict[str, Any]:
        with self.lock:
            return {"type": "health", **self.health}

