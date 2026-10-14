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

    def __post_init__(self) -> None:
        self.history = deque(maxlen=self.history_size)
        self.history_ts = deque(maxlen=self.history_size)

    def apply_side(self, side: str, rows: list[dict[str, Any]], received_ms: int) -> dict[str, Any] | None:
        side = side.lower()
        parsed: dict[float, Level] = {}
        for row in rows:
            price = safe_float(row.get("price"))
            qty = safe_int(row.get("quantity"), 0)
            orders = safe_int(row.get("orders"), 0)
            if price is None:
                continue
            parsed[round(price, 2)] = Level(round(price, 2), max(0, qty), max(0, orders))

        with self.lock:
            if side == "bid":
                self.bids = parsed
                self.last_bid_ts = received_ms
            elif side == "ask":
                self.asks = parsed
                self.last_ask_ts = received_ms
            else:
                return None

            self._recompute_top()

            # Dhan sends bid/ask packets separately. Only create a heatmap frame
            # once both sides have arrived close together.
            if not self.last_bid_ts or not self.last_ask_ts:
                return None
            if abs(self.last_bid_ts - self.last_ask_ts) > 1500:
                return None
            if self.last_complete_ts >= max(self.last_bid_ts, self.last_ask_ts):
                return None

            self.last_complete_ts = max(self.last_bid_ts, self.last_ask_ts)
            frame = self._make_heatmap_frame()
            self.history.append(frame)
            self.history_ts.append(self.last_complete_ts)
            return self.snapshot()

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
            volume = safe_int(response.get("volume"), 0)
            ltt = safe_int(response.get("ltt"), 0)
            best_bid = safe_float(response.get("best_bid_price"))
            best_ask = safe_float(response.get("best_ask_price"))

            # Live packets preserve their existing wall-clock behavior. The
            # replay engine uses a private, collision-safe field so an arbitrary
            # broker packet field can never accidentally alter live timestamps.
            event_ts = safe_int(response.get("__replay_timestamp_ms"), 0)
            if event_ts <= 0:
                event_ts = now_ms()
            volume_delta = 0
            if self.prev_volume is not None and volume >= self.prev_volume:
                volume_delta = volume - self.prev_volume
            elif self.prev_volume is None:
                volume_delta = 0
            else:
                # Session rollover/reset. Do not manufacture negative activity.
                volume_delta = 0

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
            if volume_delta > 0 and ltp is not None:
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
                self._quantity_evidence(volume_delta, ltq)
            )

            if classification == "buy":
                self.estimated_buy += classified_qty
                self.cvd += classified_qty
            elif classification == "sell":
                self.estimated_sell += classified_qty
                self.cvd -= classified_qty
            elif volume_delta:
                self.unknown_volume += volume_delta

            if ltt:
                self.last_trade_ts = ltt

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

