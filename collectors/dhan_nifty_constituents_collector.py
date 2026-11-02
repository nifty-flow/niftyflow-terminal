#!/usr/bin/env python3
"""Collect live Dhan quote packets for selected NIFTY constituent equities.

Features
--------
- Reads credentials and Telegram settings from .env.constituents by default.
- Override the env-file path with CONSTITUENTS_ENV_FILE if needed.
- Reads a manually supplied Dhan access token from .env.constituents and validates it via /v2/profile.
- Does not generate or refresh tokens; update DHAN_ACCESS_TOKEN in .env.constituents when it expires.
- Resolves NSE equity Security IDs dynamically from Dhan's instrument master.
- Subscribes to quote packets for all 50 currently configured NIFTY constituents.
- Writes immutable Parquet chunks under data/nifty/constituents/YYYY/MM/DD/.
- Does not place orders and does not collect full-depth DOM.

Install (Windows PowerShell):
    py -m pip install websocket-client pandas pyarrow requests python-dotenv

.env.constituents beside this script (kept separate from the main collector):
    CLIENT_ID=your_dhan_client_id
    DHAN_ACCESS_TOKEN=your_dhan_access_token

Run:
    py dhan_nifty_constituents_collector.py

Stop with Ctrl+C. Keep the host running during the session.

The access token is managed manually and is never logged. When Dhan expires the token,
update DHAN_ACCESS_TOKEN in .env.constituents and restart this service.
"""

from __future__ import annotations

import json
import logging
import os
import struct
import time
from datetime import datetime, time as dtime, timedelta, timezone
from io import StringIO
from pathlib import Path
from threading import Event, Lock, Thread
from zoneinfo import ZoneInfo

import pandas as pd
import requests
import websocket
from dotenv import load_dotenv
if __package__:
    from .constituent_storage import partition_dir, write_mapping
else:
    from constituent_storage import partition_dir, write_mapping

BASE_DIR = Path(__file__).resolve().parent
ENV_FILE = Path(
    os.getenv("CONSTITUENTS_ENV_FILE", str(BASE_DIR / ".env.constituents"))
).expanduser()
if not ENV_FILE.is_absolute():
    ENV_FILE = (BASE_DIR / ENV_FILE).resolve()
# override=True ensures the dedicated collector file is the source of truth even
# if the shell/systemd environment happens to contain variables from the main collector.
load_dotenv(ENV_FILE, override=True)

IST = ZoneInfo("Asia/Kolkata")
MARKET_OPEN = dtime(9, 15)
MARKET_CLOSE = dtime(15, 40)

# Current NIFTY 50 constituents, checked against the published constituent list
# available on 2026-10-09 (BSE replaced WIPRO effective 2026-09-30).
# Review this list after official index rebalances; today's universe is not a
# substitute for historical constituent membership in research backtests.
SYMBOLS = [
    "RELIANCE",
    "BHARTIARTL",
    "HDFCBANK",
    "ICICIBANK",
    "SBIN",
    "TCS",
    "BAJFINANCE",
    "LT",
    "KOTAKBANK",
    "HINDUNILVR",
    "SUNPHARMA",
    "INFY",
    "ADANIPORTS",
    "AXISBANK",
    "TITAN",
    "MARUTI",
    "ADANIENT",
    "M&M",
    "ITC",
    "HCLTECH",
    "ULTRACEMCO",
    "ETERNAL",
    "NTPC",
    "JSWSTEEL",
    "ONGC",
    "BAJAJFINSV",
    "BEL",
    "BAJAJ-AUTO",
    "NESTLEIND",
    "COALINDIA",
    "POWERGRID",
    "ASIANPAINT",
    "SHRIRAMFIN",
    "TATASTEEL",
    "HINDALCO",
    "GRASIM",
    "EICHERMOT",
    "INDIGO",
    "SBILIFE",
    "TRENT",
    "TECHM",
    "JIOFIN",
    "BSE",
    "HDFCLIFE",
    "APOLLOHOSP",
    "CIPLA",
    "TMPV",
    "DRREDDY",
    "TATACONSUM",
    "MAXHEALTH",
]
if len(SYMBOLS) != 50 or len(set(SYMBOLS)) != 50:
    raise RuntimeError("SYMBOLS must contain exactly 50 unique NIFTY constituents")

# Dhan's compact master generally has the trading-symbol field needed here;
# the detailed master is tried as a fallback because Dhan has changed CSV columns.
INSTRUMENT_MASTER_URL = os.getenv("INSTRUMENT_MASTER_URL", "").strip()
INSTRUMENT_MASTER_URLS = ([INSTRUMENT_MASTER_URL] if INSTRUMENT_MASTER_URL else []) + [
    "https://images.dhan.co/api-data/api-scrip-master.csv",
    "https://images.dhan.co/api-data/api-scrip-master-detailed.csv",
]
PROFILE_URL = "https://api.dhan.co/v2/profile"
WS_URL = (
    "wss://api-feed.dhan.co?version=2&token={token}&clientId={client_id}&authType=2"
)

DATA_DIR_VALUE = os.getenv("CONSTITUENTS_DATA_DIR", str(
    Path(os.getenv("COLLECTOR_DATA_ROOT", str(BASE_DIR / "data"))) / "nifty" / "constituents"))
DATA_DIR = Path(DATA_DIR_VALUE)
if not DATA_DIR.is_absolute():
    DATA_DIR = (BASE_DIR / DATA_DIR).resolve()

FLUSH_ROWS = max(1, int(os.getenv("CONSTITUENTS_FLUSH_ROWS", "500")))
FLUSH_SECONDS = max(1, int(os.getenv("CONSTITUENTS_FLUSH_SECONDS", "5")))
RECONNECT_SECONDS = max(1, int(os.getenv("CONSTITUENTS_RECONNECT_SECONDS", "5")))
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "").strip()
TELEGRAM_HEALTH_INTERVAL_SECONDS = max(
    300, int(os.getenv("CONSTITUENTS_TELEGRAM_HEALTH_INTERVAL_SECONDS", "1800"))
)
FEED_STALE_SECONDS = max(30, int(os.getenv("CONSTITUENTS_FEED_STALE_SECONDS", "120")))
TELEGRAM_ERROR_COOLDOWN_SECONDS = max(
    60, int(os.getenv("CONSTITUENTS_TELEGRAM_ERROR_COOLDOWN_SECONDS", "900"))
)

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s %(levelname)s %(message)s",
)
log = logging.getLogger("dhan-constituents")


def get_configured_access_token() -> tuple[str, str]:
    """Read the dedicated, manually managed access token; never generate one."""
    client_id = os.getenv("CLIENT_ID", "").strip()
    token = os.getenv("DHAN_ACCESS_TOKEN", "").strip()
    if not client_id:
        raise RuntimeError(f"CLIENT_ID is missing from dedicated env file {ENV_FILE}")
    if not token:
        raise RuntimeError(
            f"DHAN_ACCESS_TOKEN is missing from {ENV_FILE}. Add a valid Dhan access token; "
            "this collector does not use PIN/TOTP or generate tokens."
        )
    return client_id, token


def validate_access_token(token: str) -> None:
    """Validate token without generating another one; do not print the token."""
    last_error: Exception | None = None
    for attempt in range(1, 4):
        try:
            response = requests.get(
                PROFILE_URL, headers={"access-token": token}, timeout=15
            )
            if response.status_code == 401:
                raise RuntimeError(
                    "Dhan Profile API returned HTTP 401; token is not valid"
                )
            response.raise_for_status()
            log.info("Dhan access token validated with Profile API")
            return
        except requests.RequestException as exc:
            last_error = exc
            if attempt < 3:
                time.sleep(2 * attempt)
    raise RuntimeError(f"Could not validate token with Dhan Profile API: {last_error}")


def first_existing(columns, candidates):
    normalized = {str(c).strip().upper(): c for c in columns}
    for candidate in candidates:
        if candidate.upper() in normalized:
            return normalized[candidate.upper()]
    return None


def load_security_ids() -> dict[str, str]:
    """Resolve requested stocks across Dhan compact/detailed master variants."""
    last_error: Exception | None = None
    symbol_to_id: dict[str, str] = {}
    used_url = None

    security_candidates = ["SEM_SMST_SECURITY_ID", "SECURITY_ID", "SECURITYID"]
    exchange_candidates = ["SEM_EXM_EXCH_ID", "EXCH_ID"]
    segment_candidates = ["SEM_SEGMENT", "SEGMENT"]
    instrument_candidates = ["SEM_INSTRUMENT_NAME", "INSTRUMENT", "INSTRUMENT_NAME"]
    symbol_candidates = [
        "SEM_TRADING_SYMBOL",
        "TRADING_SYMBOL",
        "SM_SYMBOL_NAME",
        "SYMBOL_NAME",
        "SEM_CUSTOM_SYMBOL",
        "CUSTOM_SYMBOL",
        "DISPLAY_NAME",
        "SEM_SYMBOL_NAME",
    ]
    series_candidates = ["SEM_SERIES", "SERIES"]

    for url in dict.fromkeys(INSTRUMENT_MASTER_URLS):
        try:
            log.info("Downloading Dhan instrument master: %s", url)
            response = requests.get(url, timeout=45)
            response.raise_for_status()
            master = pd.read_csv(StringIO(response.text), low_memory=False)
            master.columns = [str(c).strip().lstrip("\ufeff") for c in master.columns]

            security_col = first_existing(master.columns, security_candidates)
            exchange_col = first_existing(master.columns, exchange_candidates)
            segment_col = first_existing(master.columns, segment_candidates)
            instrument_col = first_existing(master.columns, instrument_candidates)
            series_col = first_existing(master.columns, series_candidates)
            symbol_cols = [
                c
                for c in (
                    first_existing(master.columns, [name]) for name in symbol_candidates
                )
                if c
            ]

            missing = [
                label
                for label, col in (
                    ("security ID", security_col),
                    ("exchange", exchange_col),
                    ("segment", segment_col),
                )
                if col is None
            ]
            if missing or not symbol_cols:
                raise RuntimeError(
                    f"Unsupported Dhan master columns; missing={missing or ['symbol']}; "
                    f"headers={list(master.columns)}"
                )

            df = master.copy()
            df["_exchange"] = df[exchange_col].astype(str).str.upper().str.strip()
            df["_segment"] = df[segment_col].astype(str).str.upper().str.strip()
            df = df[
                (df["_exchange"] == "NSE")
                & (df["_segment"].isin(["E", "EQ", "EQUITY"]))
            ]

            # Some master variants include instrument type; restrict to cash equities.
            if instrument_col:
                instrument_values = (
                    df[instrument_col].astype(str).str.upper().str.strip()
                )
                equity_rows = df[instrument_values.isin(["EQUITY", "EQ", "STOCK"])]
                if not equity_rows.empty:
                    df = equity_rows

            if series_col:
                series = df[series_col].astype(str).str.upper().str.strip()
                eq_rows = df[(series == "EQ") | (series == "NAN") | (series == "")]
                if not eq_rows.empty:
                    df = eq_rows

            # Match exact symbol values across known symbol columns, prioritizing
            # trading symbol over display/custom-symbol fields.
            for symbol in SYMBOLS:
                matches = pd.DataFrame()
                for col in symbol_cols:
                    normalized = df[col].astype(str).str.upper().str.strip()
                    candidate_matches = df[normalized == symbol]
                    if not candidate_matches.empty:
                        matches = candidate_matches
                        break
                if matches.empty:
                    continue
                sid = str(matches.iloc[0][security_col]).strip()
                if sid.endswith(".0"):
                    sid = sid[:-2]
                if sid and sid.lower() != "nan":
                    symbol_to_id[symbol] = sid

            if len(symbol_to_id) == len(SYMBOLS):
                used_url = url
                break
            log.warning(
                "Resolved only %d/%d symbols from %s; headers=%s; NSE equity rows=%d; symbol columns=%s",
                len(symbol_to_id),
                len(SYMBOLS),
                url,
                list(master.columns),
                len(df),
                symbol_cols,
            )
            # Try the other published format before failing.
            symbol_to_id.clear()
        except Exception as exc:
            last_error = exc
            log.warning("Could not use instrument master %s: %s", url, exc)

    if len(symbol_to_id) != len(SYMBOLS):
        missing_symbols = [s for s in SYMBOLS if s not in symbol_to_id]
        raise RuntimeError(
            f"Could not resolve all NIFTY 50 NSE cash equities from Dhan instrument masters. "
            f"Resolved {len(symbol_to_id)}/{len(SYMBOLS)}; missing={missing_symbols}; last_error={last_error}"
        )

    DATA_DIR.mkdir(parents=True, exist_ok=True)
    write_mapping(pd.DataFrame(
        [
            {"symbol": s, "security_id": sid, "exchange_segment": "NSE_EQ"}
            for s, sid in symbol_to_id.items()
        ]
    ), DATA_DIR, datetime.now(IST).date().isoformat())
    log.info(
        "Resolved %d equities from %s: %s",
        len(symbol_to_id),
        used_url or "Dhan instrument master",
        ", ".join(symbol_to_id),
    )
    return {sid: symbol for symbol, sid in symbol_to_id.items()}


_TELEGRAM_LAST_SENT: dict[str, float] = {}
_TELEGRAM_LOCK = Lock()


def send_telegram(message: str) -> bool:
    """Send Telegram notification using this collector's dedicated env file."""
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        log.debug("Telegram is not configured; skipping notification")
        return False
    try:
        response = requests.post(
            f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage",
            json={"chat_id": TELEGRAM_CHAT_ID, "text": message},
            timeout=10,
        )
        response.raise_for_status()
        return True
    except Exception as exc:
        log.error("Telegram send failed: %s", exc)
        return False


def send_throttled_telegram(
    key: str, message: str, cooldown: int | None = None
) -> None:
    now = time.time()
    with _TELEGRAM_LOCK:
        last = _TELEGRAM_LAST_SENT.get(key, 0.0)
        if now - last < (cooldown or TELEGRAM_ERROR_COOLDOWN_SECONDS):
            return
        _TELEGRAM_LAST_SENT[key] = now
    send_telegram(message)


def send_telegram_error(message: str) -> None:
    send_throttled_telegram(
        "runtime-error", f"🚨 NIFTY CONSTITUENTS COLLECTOR ERROR\n\n{message}"
    )


class Collector:
    def __init__(self, client_id: str, token: str, security_to_symbol: dict[str, str]):
        self.client_id = client_id
        self.token = token
        self.security_to_symbol = security_to_symbol
        self.ws = None
        self.buffer: list[dict] = []
        self.lock = Lock()
        self.last_flush = time.monotonic()
        self.part_counter = 0
        self.prev_close: dict[str, float] = {}
        self.last_packet_at: datetime | None = None
        self.packet_count = 0
        self.connected = False
        self.stop_monitor = Event()
        self.monitor_thread: Thread | None = None
        self.started_at = datetime.now(IST)

    def _output_dir(self, session_date: str) -> Path:
        path = partition_dir(DATA_DIR, session_date)
        path.mkdir(parents=True, exist_ok=True)
        return path

    def flush(self) -> None:
        with self.lock:
            if not self.buffer:
                self.last_flush = time.monotonic()
                return
            rows, self.buffer = self.buffer, []
        for session_date in sorted({str(row['session_date']) for row in rows}):
            part = [row for row in rows if str(row['session_date']) == session_date]
            frame = pd.DataFrame(part)
            self.part_counter += 1
            filename = f"part-{int(time.time() * 1000)}-{self.part_counter:05d}.parquet"
            path = self._output_dir(session_date) / filename
            frame.to_parquet(path, index=False, engine="pyarrow", compression="snappy")
            log.info("Wrote %d rows -> %s", len(part), path)
        self.last_flush = time.monotonic()

    def _subscribe(self, ws) -> None:
        instruments = [
            {"ExchangeSegment": "NSE_EQ", "SecurityId": sid}
            for sid in self.security_to_symbol
        ]
        payload = {
            "RequestCode": 17,
            "InstrumentCount": len(instruments),
            "InstrumentList": instruments,
        }
        ws.send(json.dumps(payload))
        log.info(
            "Sent Quote-mode subscription for %d NSE_EQ instruments", len(instruments)
        )

    def on_open(self, ws):
        self.connected = True
        log.info("Dhan market-data WebSocket connected")
        send_throttled_telegram(
            "ws-connected",
            f"✅ NIFTY Constituents Collector connected\nSubscribed universe: {len(self.security_to_symbol)} NSE equities\nHost process is running.",
            cooldown=1800,
        )
        self._subscribe(ws)

    def on_message(self, ws, message):
        if not isinstance(message, (bytes, bytearray)):
            log.debug("Text/control message from feed: %s", str(message)[:300])
            return
        packet = bytes(message)
        if len(packet) < 8:
            return
        try:
            response_code = packet[0]
            security_id = str(struct.unpack_from("<i", packet, 4)[0])
            symbol = self.security_to_symbol.get(security_id)
            if symbol is None:
                return

            now = datetime.now(IST)
            self.last_packet_at = now
            self.packet_count += 1

            # Dhan previous-close packet (response code 6).
            if response_code == 6 and len(packet) >= 12:
                self.prev_close[symbol] = float(struct.unpack_from("<f", packet, 8)[0])
                return

            # Dhan Quote packet: 8-byte header + 42-byte quote payload = 50 bytes.
            if response_code != 4 or len(packet) < 50:
                return

            ltp = struct.unpack_from("<f", packet, 8)[0]
            ltq = struct.unpack_from("<h", packet, 12)[0]
            ltt_epoch = struct.unpack_from("<i", packet, 14)[0]
            atp = struct.unpack_from("<f", packet, 18)[0]
            volume = struct.unpack_from("<i", packet, 22)[0]
            total_sell_qty = struct.unpack_from("<i", packet, 26)[0]
            total_buy_qty = struct.unpack_from("<i", packet, 30)[0]
            day_open = struct.unpack_from("<f", packet, 34)[0]
            day_close = struct.unpack_from("<f", packet, 38)[0]
            day_high = struct.unpack_from("<f", packet, 42)[0]
            day_low = struct.unpack_from("<f", packet, 46)[0]
            ltt = (
                datetime.fromtimestamp(ltt_epoch, tz=IST).isoformat()
                if ltt_epoch > 0
                else None
            )

            row = {
                "received_at": now.isoformat(),
                "received_at_epoch_ms": int(now.timestamp() * 1000),
                "session_date": now.date().isoformat(),
                "symbol": symbol,
                "security_id": security_id,
                "exchange_segment": "NSE_EQ",
                "ltp": float(ltp),
                "ltq": int(ltq),
                "ltt": ltt,
                "atp": float(atp),
                "volume": int(volume),
                "total_sell_qty": int(total_sell_qty),
                "total_buy_qty": int(total_buy_qty),
                "day_open": float(day_open),
                "day_close": float(day_close),
                "day_high": float(day_high),
                "day_low": float(day_low),
                "previous_close": self.prev_close.get(symbol),
                "feed_response_code": int(response_code),
            }
            with self.lock:
                self.buffer.append(row)
                should_flush = len(self.buffer) >= FLUSH_ROWS
            if should_flush or time.monotonic() - self.last_flush >= FLUSH_SECONDS:
                self.flush()
        except (struct.error, ValueError, OverflowError, OSError) as exc:
            log.warning("Could not parse feed packet (%d bytes): %s", len(packet), exc)

    def on_error(self, ws, error):
        self.connected = False
        log.error("WebSocket error: %s", error)
        send_throttled_telegram(
            "websocket-error",
            f"⚠️ NIFTY Constituents WebSocket error\n{str(error)[:900]}",
        )

    def on_close(self, ws, status_code, message):
        self.connected = False
        log.warning("WebSocket closed: code=%s message=%s", status_code, message)
        send_throttled_telegram(
            "websocket-closed",
            f"⚠️ NIFTY Constituents WebSocket closed\nCode: {status_code}\nMessage: {str(message)[:500]}\nCollector will reconnect.",
        )
        try:
            self.flush()
        except Exception:
            log.exception("Flush failed after WebSocket close")

    def _health_monitor(self):
        last_health_notice = time.time()
        last_stale_notice = 0.0
        while not self.stop_monitor.wait(30):
            now = datetime.now(IST)
            market_open = (
                now.weekday() < 5 and MARKET_OPEN <= now.time() <= MARKET_CLOSE
            )
            last_packet = self.last_packet_at
            age = (now - last_packet).total_seconds() if last_packet else None
            log.info(
                "HEALTH | connected=%s | packets=%d | last_packet_age_seconds=%s | symbols=%d",
                self.connected,
                self.packet_count,
                int(age) if age is not None else "never",
                len(self.security_to_symbol),
            )
            if (
                market_open
                and self.connected
                and (age is None or age > FEED_STALE_SECONDS)
            ):
                if time.time() - last_stale_notice >= TELEGRAM_ERROR_COOLDOWN_SECONDS:
                    last_stale_notice = time.time()
                    send_telegram(
                        "🚨 NIFTY Constituents Feed Stale\n"
                        f"Connected: {self.connected}\nLast packet age: {int(age) if age is not None else 'never'} seconds\n"
                        f"Threshold: {FEED_STALE_SECONDS} seconds"
                    )
            if (
                self.connected
                and last_packet
                and time.time() - last_health_notice >= TELEGRAM_HEALTH_INTERVAL_SECONDS
            ):
                last_health_notice = time.time()
                send_telegram(
                    "💚 NIFTY Constituents Collector HEALTHY\n"
                    f"Connected: yes\nPackets seen: {self.packet_count}\n"
                    f"Last packet age: {int(age or 0)} seconds\n"
                    f"Subscribed symbols: {len(self.security_to_symbol)}\n"
                    f"Time: {now.strftime('%Y-%m-%d %H:%M:%S %Z')}"
                )

    def run(self):
        send_telegram(
            "🚀 NIFTY Constituents Collector starting\n"
            f"Symbols configured: {len(self.security_to_symbol)}\n"
            f"Output: {DATA_DIR}"
        )
        self.monitor_thread = Thread(
            target=self._health_monitor, name="constituents-health", daemon=True
        )
        self.monitor_thread.start()
        try:
            while True:
                self.ws = websocket.WebSocketApp(
                    WS_URL.format(token=self.token, client_id=self.client_id),
                    on_open=self.on_open,
                    on_message=self.on_message,
                    on_error=self.on_error,
                    on_close=self.on_close,
                )
                try:
                    self.ws.run_forever(ping_interval=20, ping_timeout=10)
                except KeyboardInterrupt:
                    raise
                except Exception as exc:
                    log.exception("WebSocket run failed")
                    send_throttled_telegram(
                        "websocket-run-failed",
                        f"🚨 NIFTY Constituents WebSocket run failed\n{str(exc)[:900]}",
                    )
                self.connected = False
                self.flush()
                log.info("Reconnecting in %d seconds", RECONNECT_SECONDS)
                time.sleep(RECONNECT_SECONDS)
        finally:
            self.stop_monitor.set()
            if self.monitor_thread:
                self.monitor_thread.join(timeout=2)


def main():
    try:
        client_id, token = get_configured_access_token()
        validate_access_token(token)
        log.info(
            "Dedicated DHAN_ACCESS_TOKEN validated with Profile API; token is manually managed"
        )

        security_to_symbol = load_security_ids()
        collector = Collector(client_id, token, security_to_symbol)
        log.info("Parquet output directory: %s", DATA_DIR)
        log.info("Collecting Quote packets only (not 200-level DOM). Ctrl+C to stop.")
        collector.run()
    except KeyboardInterrupt:
        log.info("Stopping collector")
        send_telegram("🛑 NIFTY Constituents Collector stopped by operator.")
    except Exception as exc:
        log.exception("Collector startup/runtime failure")
        send_telegram_error(f"{type(exc).__name__}: {exc}")
        raise


if __name__ == "__main__":
    main()
