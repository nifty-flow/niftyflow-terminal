from __future__ import annotations

import asyncio
import contextlib
import io
import logging
import os
import threading
import time
from datetime import datetime, time as dt_time
from typing import Any, Callable
from zoneinfo import ZoneInfo

from dhanhq import DhanContext, FullDepth, MarketFeed

logger = logging.getLogger("niftyflow.dhan")

IST = ZoneInfo("Asia/Kolkata")
MARKET_OPEN = dt_time(9, 15)
MARKET_CLOSE = dt_time(15, 40)

# ---------------------------------------------------------------------------
# Feed reliability policy. These defaults intentionally mirror the hardened
# collector V5.6.0: bounded receives, paced connection attempts, long 429
# backoff, exponential ordinary reconnects, and non-blocking transport close.
# ---------------------------------------------------------------------------
FEED_RECEIVE_TIMEOUT_SECONDS = float(
    os.getenv("FEED_RECEIVE_TIMEOUT_SECONDS", "25")
)
FEED_RECONNECT_BACKOFF_SECONDS = float(
    os.getenv("FEED_RECONNECT_BACKOFF_SECONDS", "5")
)
FEED_RECONNECT_MAX_BACKOFF_SECONDS = float(
    os.getenv("FEED_RECONNECT_MAX_BACKOFF_SECONDS", "60")
)
FEED_RATE_LIMIT_BACKOFF_BASE_SECONDS = float(
    os.getenv("FEED_RATE_LIMIT_BACKOFF_BASE_SECONDS", "30")
)
FEED_RATE_LIMIT_BACKOFF_MAX_SECONDS = float(
    os.getenv("FEED_RATE_LIMIT_BACKOFF_MAX_SECONDS", "300")
)
FEED_CONNECT_MIN_INTERVAL_SECONDS = float(
    os.getenv("FEED_CONNECT_MIN_INTERVAL_SECONDS", "5")
)


class FeedIdleTimeout(TimeoutError):
    """Raised when a live feed is silent for longer than our receive budget."""


class SilentFullDepth(FullDepth):
    """200-level depth parser that preserves stacked packets in one WS frame."""

    def combine_and_format_depth(self, bid_data, ask_data):
        return {"bid": bid_data, "ask": ask_data}

    def get_data(self):
        if not hasattr(self, "_remaining_data"):
            self._remaining_data = None

        data = self._remaining_data
        if data is None:
            try:
                data = self.loop.run_until_complete(
                    asyncio.wait_for(
                        self.ws.recv(),
                        timeout=FEED_RECEIVE_TIMEOUT_SECONDS,
                    )
                )
            except asyncio.TimeoutError as exc:
                raise FeedIdleTimeout from exc

        update = self.process_data(data)
        if not update:
            self._remaining_data = None
            return None

        self._remaining_data = update.pop("remaining_data", None)
        return update


class ResilientMarketFeed(MarketFeed):
    """MarketFeed wrapper with a bounded receive wait."""

    def get_data(self):
        try:
            response = self.loop.run_until_complete(
                asyncio.wait_for(
                    self.ws.recv(),
                    timeout=FEED_RECEIVE_TIMEOUT_SECONDS,
                )
            )
        except asyncio.TimeoutError as exc:
            raise FeedIdleTimeout from exc

        self.data = self.process_data(response)
        return self.data


class DhanAdapter:
    """
    Owns exactly two Dhan sockets for NIFTY:

      1) 200-level depth -> NIFTY Futures
      2) Live Market Feed -> NIFTY Futures Full + NIFTY Spot Ticker

    The second socket intentionally combines the futures and spot streams to
    match the hardened collector architecture and reduce connection pressure.
    """

    def __init__(
        self,
        on_depth: Callable[[str, list[dict[str, Any]], int], None],
        on_futures: Callable[[dict[str, Any]], None],
        on_spot: Callable[[dict[str, Any]], None] | None = None,
        on_status: Callable[[str, str, str | None], None] | None = None,
    ) -> None:
        client_id = os.getenv("DHAN_CLIENT_ID")
        token = os.getenv("DHAN_ACCESS_TOKEN")
        security_id = os.getenv("NIFTY_FUTURES_SECURITY_ID")

        if not client_id:
            raise RuntimeError("DHAN_CLIENT_ID is missing")
        if not token:
            raise RuntimeError("DHAN_ACCESS_TOKEN is missing")
        if not security_id:
            raise RuntimeError("NIFTY_FUTURES_SECURITY_ID is missing")

        self.client_id = client_id
        self.token = token
        self.security_id = int(security_id)
        self.context = DhanContext(client_id, token)
        self.on_depth = on_depth
        self.on_futures = on_futures
        self.on_spot = on_spot
        self.on_status = on_status

        self.stop_event = threading.Event()
        self.threads: list[threading.Thread] = []
        self._feed_lock = threading.Lock()
        self._active_feeds: dict[str, Any] = {}
        self._connect_lock = threading.Lock()
        self._last_connect_monotonic = 0.0
        self._closed_market_logged = False

    # ------------------------------------------------------------------
    # Session helpers
    # ------------------------------------------------------------------

    @staticmethod
    def market_is_open(now: datetime | None = None) -> bool:
        current = now or datetime.now(IST)
        if current.weekday() >= 5:
            return False
        return MARKET_OPEN <= current.time() < MARKET_CLOSE

    def _wait_for_market_open(self) -> bool:
        """Stay quiet outside the NSE futures session."""
        while not self.stop_event.is_set() and not self.market_is_open():
            if not self._closed_market_logged:
                logger.info(
                    "NIFTY market is closed (%s-%s IST, weekdays); "
                    "live Dhan feeds will remain disconnected until the next session.",
                    MARKET_OPEN.strftime("%H:%M"),
                    MARKET_CLOSE.strftime("%H:%M"),
                )
                self._closed_market_logged = True
                self._set_status("depth", "closed")
                self._set_status("market", "closed")

            self.stop_event.wait(1.0)

        if self.market_is_open():
            self._closed_market_logged = False
            return True
        return False

    def _set_status(
        self,
        feed_name: str,
        status: str,
        error: str | None = None,
    ) -> None:
        if not self.on_status:
            return
        try:
            self.on_status(feed_name, status, error)
        except Exception:
            logger.exception("Feed status callback failed")

    # ------------------------------------------------------------------
    # Feed lifecycle / reliability helpers
    # ------------------------------------------------------------------

    def _register_feed(self, name: str, feed: Any) -> None:
        with self._feed_lock:
            self._active_feeds[name] = feed

    def _unregister_feed(self, name: str, feed: Any) -> None:
        with self._feed_lock:
            if self._active_feeds.get(name) is feed:
                self._active_feeds.pop(name, None)

    @staticmethod
    def _is_rate_limited_error(exc: BaseException) -> bool:
        message = str(exc).strip().lower()
        return any(
            marker in message
            for marker in (
                "http 429",
                "status 429",
                "server rejected websocket connection: http 429",
                "too many requests",
                "too many requests or connections",
                "connection limit exceeded",
            )
        )

    def _wait_for_connection_slot(self, feed_name: str) -> bool:
        """Serialize connection attempts and enforce a minimum spacing."""
        with self._connect_lock:
            now = time.monotonic()
            wait_seconds = FEED_CONNECT_MIN_INTERVAL_SECONDS - (
                now - self._last_connect_monotonic
            )
            if wait_seconds > 0:
                logger.info(
                    "WebSocket connect pacing | feed=%s wait=%.1fs",
                    feed_name,
                    wait_seconds,
                )
                self.stop_event.wait(wait_seconds)
                if self.stop_event.is_set():
                    return False

            self._last_connect_monotonic = time.monotonic()
            return True

    @staticmethod
    def _reconnect_delay(
        feed_name: str,
        exc: BaseException,
        failure_streak: int,
    ) -> float:
        """Long backoff for rate limiting; exponential backoff otherwise."""
        if DhanAdapter._is_rate_limited_error(exc):
            delay = min(
                FEED_RATE_LIMIT_BACKOFF_MAX_SECONDS,
                FEED_RATE_LIMIT_BACKOFF_BASE_SECONDS
                * (2 ** max(0, failure_streak - 1)),
            )
            logger.warning(
                "WebSocket rate limit detected | feed=%s failure_streak=%d backoff=%.1fs",
                feed_name,
                failure_streak,
                delay,
            )
            return delay

        delay = min(
            FEED_RECONNECT_MAX_BACKOFF_SECONDS,
            FEED_RECONNECT_BACKOFF_SECONDS * (2 ** max(0, failure_streak - 1)),
        )
        logger.info(
            "WebSocket reconnect backoff | feed=%s failure_streak=%d backoff=%.1fs",
            feed_name,
            failure_streak,
            delay,
        )
        return delay

    @staticmethod
    def _force_close_feed(feed_name: str, feed: Any) -> None:
        """Close the underlying transport without waiting on a stale handshake."""
        if feed is None:
            return

        ws = getattr(feed, "ws", None)
        try:
            transport = getattr(ws, "transport", None)
            if transport is not None:
                try:
                    transport.close()
                    logger.debug("Closed %s WebSocket transport.", feed_name)
                except Exception as exc:
                    logger.debug(
                        "Transport close failed for %s feed: %s",
                        feed_name,
                        exc,
                    )
            else:
                # Compatibility fallback if the SDK exposes close_connection
                # but the current websocket object does not expose transport.
                close = getattr(feed, "close_connection", None)
                if callable(close):
                    try:
                        close()
                    except Exception as exc:
                        logger.debug(
                            "close_connection fallback failed for %s: %s",
                            feed_name,
                            exc,
                        )

            try:
                feed.ws = None
            except Exception:
                pass
        except Exception as exc:
            logger.warning(
                "Force-close failed for %s feed: %s",
                feed_name,
                exc,
            )

    def _close_active_feeds(self) -> None:
        with self._feed_lock:
            active = list(self._active_feeds.items())

        for feed_name, feed in active:
            self._force_close_feed(feed_name, feed)

    def start(self) -> None:
        if any(thread.is_alive() for thread in self.threads):
            return

        self.stop_event.clear()
        self.threads = [
            threading.Thread(
                target=self._depth_loop,
                name="dhan-depth",
                daemon=True,
            ),
            threading.Thread(
                target=self._market_feed_loop,
                name="dhan-market-feed",
                daemon=True,
            ),
        ]
        for thread in self.threads:
            thread.start()

    def stop(self) -> None:
        self.stop_event.set()
        self._close_active_feeds()

        deadline = time.monotonic() + 5.0
        for thread in self.threads:
            if not thread.is_alive():
                continue
            remaining = max(0.0, deadline - time.monotonic())
            if remaining <= 0:
                break
            thread.join(timeout=remaining)

        # A final pass handles a race where a feed got registered after the
        # first active-feed snapshot.
        self._close_active_feeds()
        self.threads = []

    # ------------------------------------------------------------------
    # 200-level depth
    # ------------------------------------------------------------------

    def _depth_loop(self) -> None:
        instruments = [(MarketFeed.NSE_FNO, str(self.security_id))]
        failure_streak = 0
        feed_key = "depth"

        while not self.stop_event.is_set():
            if not self._wait_for_market_open():
                break

            feed = None
            connected_at = None
            try:
                self._set_status(feed_key, "connecting")
                logger.info(
                    "Connecting to Dhan 200-level depth for %s",
                    self.security_id,
                )

                if not self._wait_for_connection_slot(feed_key):
                    break

                feed = SilentFullDepth(
                    DhanContext(self.client_id, self.token),
                    instruments,
                    200,
                )
                self._register_feed(feed_key, feed)

                with contextlib.redirect_stdout(io.StringIO()):
                    feed.run_forever()

                connected_at = time.monotonic()
                failure_streak = 0
                logger.info(
                    "Dhan 200-level depth connected for NIFTY %s",
                    self.security_id,
                )
                self._set_status(feed_key, "connected")

                while not self.stop_event.is_set() and self.market_is_open():
                    try:
                        response = feed.get_data()
                    except FeedIdleTimeout:
                        logger.warning(
                            "NIFTY depth feed idle for %.1fs; reconnecting",
                            FEED_RECEIVE_TIMEOUT_SECONDS,
                        )
                        if not self.stop_event.is_set():
                            self._set_status(feed_key, "reconnecting")
                        break

                    if not isinstance(response, dict):
                        continue

                    received_ms = int(time.time() * 1000)

                    # FullDepth.process_data() returns one raw Bid/Ask packet
                    # at a time. This matches the collector's proven handling
                    # and is required for 200-level depth to reach OrderBookEngine.
                    packet_type = str(response.get("type", "")).strip().lower()
                    if packet_type in {"bid", "ask"}:
                        rows = response.get("depth")
                        if isinstance(rows, list) and rows:
                            self.on_depth(packet_type, rows, received_ms)
                        continue

                    # Compatibility with an SDK implementation that returns a
                    # combined {"bid": [...], "ask": [...]} payload.
                    for side in ("bid", "ask"):
                        side_rows = response.get(side)
                        if isinstance(side_rows, list) and side_rows:
                            self.on_depth(side, side_rows, received_ms)

                if connected_at is not None and time.monotonic() - connected_at >= 60.0:
                    failure_streak = 0

            except Exception as exc:
                if self.stop_event.is_set() or not self.market_is_open():
                    break
                failure_streak += 1
                if self._is_rate_limited_error(exc):
                    logger.warning(
                        "NIFTY depth WebSocket rate-limited: %s",
                        exc,
                    )
                else:
                    logger.warning(
                        "NIFTY depth feed failed: %s",
                        exc,
                    )
                self._set_status(feed_key, "error", str(exc))
                delay = self._reconnect_delay(
                    feed_key,
                    exc,
                    failure_streak,
                )
                if not self.stop_event.is_set():
                    self._set_status(feed_key, "reconnecting")
                    self.stop_event.wait(delay)
            finally:
                self._force_close_feed(feed_key, feed)
                self._unregister_feed(feed_key, feed)

    # ------------------------------------------------------------------
    # Combined Live Market Feed: NIFTY Futures Full + NIFTY Spot Ticker
    # ------------------------------------------------------------------

    @staticmethod
    def _normalize_futures_packet(response: dict[str, Any]) -> dict[str, Any]:
        """Map Dhan Futures Full fields into the internal TradeEngine schema.

        Dhan uses uppercase wire keys (LTP/LTQ/LTT/OI) and exposes the current
        5-level BBO inside ``depth``. TradeEngine intentionally consumes a
        normalized lower-case schema so that its live logic remains independent
        of the broker packet format.
        """
        normalized = dict(response)

        ltp = response.get("LTP", response.get("ltp"))
        ltq = response.get("LTQ", response.get("ltq"))
        ltt = response.get("LTT", response.get("ltt"))
        volume = response.get("volume", response.get("Volume"))
        open_interest = response.get("OI", response.get("open_interest"))

        best_bid = None
        best_ask = None
        depth = response.get("depth")
        if isinstance(depth, list):
            bid_prices: list[float] = []
            ask_prices: list[float] = []
            for row in depth:
                if not isinstance(row, dict):
                    continue
                try:
                    bid = float(row.get("bid_price"))
                    if bid > 0:
                        bid_prices.append(bid)
                except (TypeError, ValueError):
                    pass
                try:
                    ask = float(row.get("ask_price"))
                    if ask > 0:
                        ask_prices.append(ask)
                except (TypeError, ValueError):
                    pass
            if bid_prices:
                best_bid = max(bid_prices)
            if ask_prices:
                best_ask = min(ask_prices)

        normalized.update({
            "ltp": ltp,
            "ltq": ltq,
            "ltt": ltt,
            "volume": volume,
            "open_interest": open_interest,
            "best_bid_price": best_bid,
            "best_ask_price": best_ask,
        })
        return normalized

    def _market_feed_loop(self) -> None:
        spot_security_id = os.getenv("NIFTY_INDEX_SECURITY_ID", "13")
        instruments = [
            (MarketFeed.NSE_FNO, str(self.security_id), MarketFeed.Full),
            (MarketFeed.IDX, str(spot_security_id), MarketFeed.Ticker),
        ]
        futures_security_id = str(self.security_id)
        feed_key = "market"
        failure_streak = 0

        while not self.stop_event.is_set():
            if not self._wait_for_market_open():
                break

            feed = None
            connected_at = None
            try:
                self._set_status(feed_key, "connecting")
                logger.info(
                    "Starting combined NIFTY futures Full + spot Ticker Market Feed..."
                )

                if not self._wait_for_connection_slot(feed_key):
                    break

                feed = ResilientMarketFeed(
                    DhanContext(self.client_id, self.token),
                    instruments,
                    "v2",
                )
                self._register_feed(feed_key, feed)

                logger.info(
                    "Combined MarketFeed instruments: %s",
                    instruments,
                )

                with contextlib.redirect_stdout(io.StringIO()):
                    feed.run_forever()

                connected_at = time.monotonic()
                failure_streak = 0
                logger.info(
                    "Dhan combined Market Feed connected: NIFTY futures Full + spot Ticker"
                )
                self._set_status(feed_key, "connected")

                while not self.stop_event.is_set() and self.market_is_open():
                    try:
                        response = feed.get_data()
                    except FeedIdleTimeout:
                        logger.warning(
                            "Combined NIFTY market feed idle for %.1fs; reconnecting",
                            FEED_RECEIVE_TIMEOUT_SECONDS,
                        )
                        if not self.stop_event.is_set():
                            self._set_status(feed_key, "reconnecting")
                        break

                    if not isinstance(response, dict):
                        continue

                    packet_type = str(response.get("type", "")).strip().lower()
                    raw_security_id = response.get(
                        "security_id",
                        response.get("securityId", response.get("SecurityId")),
                    )
                    security_id = (
                        str(raw_security_id) if raw_security_id is not None else None
                    )

                    if security_id == futures_security_id and packet_type in {
                        "full data",
                        "full",
                    }:
                        self.on_futures(self._normalize_futures_packet(response))

                    elif security_id == spot_security_id and packet_type in {
                        "ticker data",
                        "ticker",
                        "",
                    }:
                        if self.on_spot:
                            self.on_spot(response)

                    else:
                        logger.debug(
                            "Ignoring combined market packet: security_id=%s type=%s",
                            security_id,
                            response.get("type"),
                        )

                if connected_at is not None and time.monotonic() - connected_at >= 60.0:
                    failure_streak = 0

            except Exception as exc:
                if self.stop_event.is_set() or not self.market_is_open():
                    break
                failure_streak += 1
                if self._is_rate_limited_error(exc):
                    logger.warning(
                        "Combined NIFTY market WebSocket rate-limited: %s",
                        exc,
                    )
                else:
                    logger.warning(
                        "Combined NIFTY market feed failed: %s",
                        exc,
                    )
                self._set_status(feed_key, "error", str(exc))
                delay = self._reconnect_delay(
                    feed_key,
                    exc,
                    failure_streak,
                )
                if not self.stop_event.is_set():
                    self._set_status(feed_key, "reconnecting")
                    self.stop_event.wait(delay)
            finally:
                self._force_close_feed(feed_key, feed)
                self._unregister_feed(feed_key, feed)


__all__ = [
    "DhanAdapter",
    "FeedIdleTimeout",
    "MARKET_OPEN",
    "MARKET_CLOSE",
    "FEED_RECEIVE_TIMEOUT_SECONDS",
    "FEED_RECONNECT_BACKOFF_SECONDS",
    "FEED_RECONNECT_MAX_BACKOFF_SECONDS",
    "FEED_RATE_LIMIT_BACKOFF_BASE_SECONDS",
    "FEED_RATE_LIMIT_BACKOFF_MAX_SECONDS",
    "FEED_CONNECT_MIN_INTERVAL_SECONDS",
]
