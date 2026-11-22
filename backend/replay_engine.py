"""
NIFTYFlow Replay Engine V1
==========================

Deterministically replays recorded NIFTY Parquet data through the *same*
Event Engine V1 and Liquidity Zone Engine V1 used by the live terminal.

Design goals
------------
- No wall-clock timestamps are introduced into replay.
- Every engine receives timestamps from the recorded data.
- Depth snapshots are reconstructed from the long-form 200-level recorder.
- Futures packets are passed through TradeEngine with an explicit replay
  timestamp so cumulative-volume deltas and quote-aware flow inference match
  the live TradeEngine logic without using ``time.time()``.
- Events are processed in a deterministic timestamp order.
- Future DOM cannot become causal context for an earlier flow.
- Outputs are research artifacts, not trade signals.

Supported recorder schema variants are intentionally permissive because the
collector has evolved over time. The date/paths can be supplied explicitly
when a historical day uses a different schema.
"""

from __future__ import annotations

import argparse
import csv
import heapq
import json
import math
import re
import time
from collections import Counter, deque
from dataclasses import dataclass, asdict
from datetime import datetime, time as dt_time, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, Iterator, List, Mapping, Optional, Sequence, Tuple

from .engine import TradeEngine, safe_float, safe_int, counter_volume
from .amt_context_engine import AMTContextConfig, AMTContextEngineV1
from .execution_context_engine import ExecutionContextEngineV1
from .major_liquidity_engine import MajorLiquidityZoneEngineV1
from .setup_engine import SetupEngineV1
from .signal_engine import SignalEngineV1
from .event_research import EventResearchCapture
from .paper_plan_integration import PaperPlanIntegration, evaluate_signal
from .amt_absorption_strategy import StrategyEngineV1
from .event_engine import NormalizedBook, NIFTYFlowEventEngineV1
from .feature_engine import UnifiedFeatureEngineV1
from .liquidity_zone_engine import LiquidityZoneEngineV1

IST = timezone(timedelta(hours=5, minutes=30))
REPLAY_VERSION = "NIFTYFlow-Replay-Engine-V1-AtomicPairSupportV1"
LEGACY_DEPTH_RECONSTRUCTION = "LegacyLatestSides-ReceiveOrderV2"
ATOMIC_DEPTH_RECONSTRUCTION = "AtomicBidAskV1"


def depth_reconstruction_identity(config):
    if config.depth_pairing == "legacy":
        return LEGACY_DEPTH_RECONSTRUCTION
    if config.depth_pairing != "atomic" or not config.depth_continuity_generation:
        raise ValueError("SOURCE_CONTINUITY_UNKNOWN: atomic replay requires an explicit continuity assertion")
    # A caller assertion identifies an input interval; it is not source certification.
    import hashlib
    token = hashlib.sha256(config.depth_continuity_generation.encode()).hexdigest()[:16]
    return ATOMIC_DEPTH_RECONSTRUCTION + ":" + token

DEFAULT_MARKET_OPEN = "09:15"
DEFAULT_MARKET_CLOSE = "15:40"


# ---------------------------------------------------------------------------
# Generic normalization helpers
# ---------------------------------------------------------------------------


def first_present(mapping: Mapping[str, Any], names: Sequence[str]) -> Any:
    for name in names:
        if name in mapping and mapping[name] is not None:
            return mapping[name]
    return None


def first_column(columns: Iterable[str], names: Sequence[str]) -> Optional[str]:
    available = set(columns)
    for name in names:
        if name in available:
            return name
    return None


def finite_number(value: Any) -> Optional[float]:
    try:
        x = float(value)
        return x if math.isfinite(x) else None
    except (TypeError, ValueError):
        return None


def parse_timestamp_ns(value: Any, *, default_tz=IST) -> Optional[int]:
    """Retain recorded precision; unit conversion adds no observation-time offsets."""
    if value is None:
        return None
    try:
        from decimal import Decimal, InvalidOperation
        import pandas as pd
        if isinstance(value, datetime):
            stamp = pd.Timestamp(value)
        else:
            try:
                number = Decimal(str(value))
                if not number.is_finite():
                    return None
                magnitude = abs(number)
                scale = (1 if magnitude >= Decimal('1e17') else
                         1000 if magnitude >= Decimal('1e14') else
                         1_000_000 if magnitude >= Decimal('1e11') else
                         1_000_000_000 if magnitude >= Decimal('1e9') else None)
                if scale is not None:
                    return int(number * scale)
                return None
            except InvalidOperation:
                pass
            # Time-only LTT and relative strings have no recorded session date.
            # Do not let pandas fill one from the workstation clock.
            if not re.search(r"\b\d{4}\b", str(value)):
                return None
            stamp = pd.Timestamp(value)
        if pd.isna(stamp):
            return None
        if stamp.tzinfo is None:
            stamp = stamp.tz_localize(default_tz)
        return int(stamp.value)
    except (ValueError, TypeError, OverflowError):
        return None


def parse_timestamp_ms(value: Any, *, default_tz=IST) -> Optional[int]:
    """Consistently truncate recorded timestamps to public integer milliseconds."""
    ns = parse_timestamp_ns(value, default_tz=default_tz)
    return ns // 1_000_000 if ns is not None else None


def parse_cli_time(value: str) -> dt_time:
    try:
        hour, minute = value.strip().split(":", 1)
        return dt_time(int(hour), int(minute))
    except Exception as exc:
        raise argparse.ArgumentTypeError(f"invalid HH:MM time: {value}") from exc


def side_normalize(value: Any) -> Optional[str]:
    text = str(value).strip().upper()
    mapping = {
        "BID": "BID",
        "BUY": "BID",
        "B": "BID",
        "1": "BID",
        "ASK": "ASK",
        "SELL": "ASK",
        "A": "ASK",
        "2": "ASK",
    }
    return mapping.get(text)


def quantity_from_row(row: Mapping[str, Any]) -> float:
    raw = first_present(row, ("quantity", "qty", "q", "volume"))
    value = finite_number(raw)
    return max(0.0, value or 0.0)


def price_from_row(row: Mapping[str, Any]) -> Optional[float]:
    value = first_present(row, ("price", "p", "level_price"))
    return finite_number(value)


def _jsonish(value: Any) -> Any:
    if isinstance(value, str):
        text_value = value.strip()
        if text_value.startswith(("[", "{")):
            try:
                return json.loads(text_value)
            except Exception:
                return value
    return value


def extract_bbo_from_depth(value: Any) -> Tuple[Optional[float], Optional[float]]:
    value = _jsonish(value)
    if not isinstance(value, list):
        return None, None
    bids: List[float] = []
    asks: List[float] = []
    for row in value:
        if not isinstance(row, Mapping):
            continue
        bp = finite_number(first_present(row, ("bid_price", "bidPrice", "bp")))
        ap = finite_number(first_present(row, ("ask_price", "askPrice", "ap")))
        if bp is not None and bp > 0:
            bids.append(bp)
        if ap is not None and ap > 0:
            asks.append(ap)
    return (
        max(bids) if bids else None,
        min(asks) if asks else None,
    )


# ---------------------------------------------------------------------------
# Replay records
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ReplayRecord:
    timestamp_ms: int
    priority: int
    sequence: int
    kind: str
    payload: Any
    source_timestamp_ns: Optional[int] = None

    def sort_key(self) -> Tuple[int, int, int]:
        return (self.source_timestamp_ns if self.source_timestamp_ns is not None
                else self.timestamp_ms * 1_000_000), self.priority, self.sequence


@dataclass
class ReplayConfig:
    date: str
    depth_dir: Path
    futures_dir: Path
    spot_dir: Optional[Path] = None
    output_dir: Path = Path("replay_runs")
    start_time: dt_time = dt_time(9, 15)
    end_time: dt_time = dt_time(15, 40)
    include_spot: bool = True
    max_depth_files: Optional[int] = None
    max_futures_files: Optional[int] = None
    max_spot_files: Optional[int] = None
    warmup_minutes: int = 5
    write_zone_updates: bool = True
    prune_time_partition_files: bool = False
    # Legacy remains a labelled compatibility diagnostic. Strict reconstruction
    # is explicit and cannot infer continuity from historical file adjacency.
    depth_pairing: str = "legacy"
    depth_continuity_generation: Optional[str] = None


# ---------------------------------------------------------------------------
# Parquet readers
# ---------------------------------------------------------------------------


class ParquetUnavailable(RuntimeError):
    pass


def _require_parquet():
    try:
        import pandas as pd  # type: ignore
        return pd
    except Exception as exc:
        raise ParquetUnavailable(
            "Replay requires pandas + pyarrow. Install with: "
            "python -m pip install -r requirements-replay.txt"
        ) from exc


def list_parquet_files(directory: Path, prefix: str, limit: Optional[int] = None) -> List[Path]:
    files = sorted(directory.glob(f"{prefix}*.parquet"))
    if limit is not None:
        files = files[:limit]
    return files


def dataframe_records(path: Path) -> Iterator[Dict[str, Any]]:
    pd = _require_parquet()
    df = pd.read_parquet(path)
    # Preserve parquet-native scalar values. ``to_dict`` also handles nested
    # objects produced by pyarrow without forcing every field through strings.
    for record in df.to_dict(orient="records"):
        yield record


def _vectorized_depth_timestamp_ns(series: Any, pd: Any) -> Any:
    if pd.api.types.is_datetime64_any_dtype(series):
        parsed = series
        if parsed.dt.tz is None:
            parsed = parsed.dt.tz_localize(IST)
        nanos = parsed.astype("datetime64[ns, UTC]").astype("int64").astype("Int64")
        return nanos.mask(parsed.isna())
    # Parse once per distinct recorded timestamp, not once per depth level.
    values = {value: parse_timestamp_ns(value) for value in series.dropna().unique()}
    return series.map(pd.Series(values, dtype="Int64")).astype("Int64")


def _vectorized_depth_timestamp_ms(series: Any, pd: Any) -> Any:
    return _vectorized_depth_timestamp_ns(series, pd) // 1_000_000


def _normalize_depth_side_series(series: Any, pd: Any) -> Any:
    return (
        series.astype(str)
        .str.strip()
        .str.upper()
        .map({
            "BID": "BID", "BUY": "BID", "B": "BID", "1": "BID",
            "ASK": "ASK", "SELL": "ASK", "A": "ASK", "2": "ASK",
        })
    )


def _iter_depth_side_packets(files: Sequence[Path], stats: Counter, *, strict=False) -> Iterator[Dict[str, Any]]:
    """Yield Dhan-style bid/ask packets, preserving packet boundaries across files.

    The original reader assumed ``snapshot_id`` represented a whole 200-level
    paired book.  On the recorded 2026-10-05 data that assumption is false: the
    source contains side packets that can have distinct IDs, and the important
    pairing primitive is the packet timestamp.  We therefore reconstruct the
    live adapter's behavior from contiguous recorded receive-time/side/packet-ID
    runs and pair the latest sides within the same 1.5s causal tolerance.
    """
    pd = _require_parquet()
    pending_key: Optional[Tuple[Any, ...]] = None
    pending_packet: Optional[Dict[str, Any]] = None

    def emit_pending() -> Optional[Dict[str, Any]]:
        nonlocal pending_key, pending_packet
        pkt = pending_packet
        pending_key = None
        pending_packet = None
        return pkt

    for path in files:
        df = pd.read_parquet(path)
        if df.empty:
            stats["depth_empty_files"] += 1
            continue

        ts_name = first_column(
            df.columns,
            ("received_at", "timestamp_ms", "ts", "timestamp", "time", "created_at"),
        )
        side_name = first_column(df.columns, ("side", "book_side", "type"))
        price_name = first_column(df.columns, ("price", "p", "level_price"))
        qty_name = first_column(df.columns, ("quantity", "qty", "q", "volume"))
        orders_name = first_column(df.columns, ("orders", "order_count", "num_orders"))

        if not ts_name or not side_name or not price_name or not qty_name:
            if strict:
                raise ValueError("Malformed depth file: missing required columns")
            stats["depth_files_missing_required_columns"] += 1
            continue
        if strict and ("security_id" not in df or "snapshot_id" not in df or not orders_name):
            raise ValueError("SOURCE_IDENTITY_UNKNOWN: strict depth requires original side identity and orders")

        work = pd.DataFrame({
            "__ts": _vectorized_depth_timestamp_ns(df[ts_name], pd),
            "__snapshot": df["snapshot_id"].astype(str) if "snapshot_id" in df else "",
            "__side": _normalize_depth_side_series(df[side_name], pd),
            "__price": pd.to_numeric(df[price_name], errors="coerce"),
            "__qty": pd.to_numeric(df[qty_name], errors="coerce"),
            "__orders": pd.to_numeric(df[orders_name], errors="coerce") if orders_name else 0.0,
            "__identity": df["security_id"].astype(str) if "security_id" in df else "",
        })
        if strict:
            if work[["__ts", "__side", "__snapshot"]].isna().any().any():
                raise ValueError("Malformed depth packet identity/time/side")
            if not work["__identity"].str.fullmatch(r"\d+").all() or df["snapshot_id"].isna().any():
                raise ValueError("Malformed depth instrument/packet identity")
            values = work[["__price", "__qty", "__orders"]]
            if not values.map(lambda v: math.isfinite(v) and v >= 0).all().all():
                raise ValueError("Invalid original depth row values")
        else:
            work[["__qty", "__orders"]] = work[["__qty", "__orders"]].fillna(0.0)
        work = work.dropna(subset=["__ts", "__side", "__price"])
        if not strict:
            work = work[work["__price"] > 0]
        if work.empty:
            stats["depth_rows_invalid"] += int(len(df))
            continue

        work["__ts"] = work["__ts"].astype("int64")
        # Contiguous packet runs in recorded row order; never sort side labels.
        boundary_columns = ["__ts", "__side", "__snapshot"] + (["__identity"] if strict else [])
        boundaries = (work[boundary_columns] != work[boundary_columns].shift()).any(axis=1).cumsum()
        for _, group in work.groupby(boundaries, sort=False):
            ts, side, snapshot = group.iloc[0][["__ts", "__side", "__snapshot"]]
            identity = str(group.iloc[0]["__identity"])
            key = (int(ts), str(side), str(snapshot), identity) if strict else (int(ts), str(side), str(snapshot))
            packet = {
                "timestamp_ms": int(ts) // 1_000_000,
                "source_timestamp_ns": int(ts),
                "snapshot_id": str(snapshot),
                "side": str(side),
                "levels": {},
                "orders": {},
                "security_id": identity,
                "row_count": len(group),
            }
            for price_raw, qty_raw, orders_raw in zip(
                group["__price"].tolist(),
                group["__qty"].tolist(),
                group["__orders"].tolist() if hasattr(group["__orders"], "tolist") else [0.0] * len(group),
            ):
                try:
                    px = round(float(price_raw), 2)
                    qty = max(0.0, float(qty_raw))
                    orders = max(0, int(float(orders_raw)))
                except (TypeError, ValueError):
                    continue
                if strict and px == 0:
                    if qty != 0 or float(orders_raw) != 0:
                        raise ValueError("Invalid zero-price depth row")
                    continue  # Keep the packet boundary, including empty sides.
                if strict and px in packet["levels"]:
                    raise ValueError("Duplicate positive depth price in original rows")
                if strict and qty == 0:
                    raise ValueError("Invalid positive-price zero-quantity depth row")
                packet["levels"][px] = qty
                packet["orders"][px] = orders

            if pending_key == key and pending_packet is not None:
                if strict and set(pending_packet["levels"]) & set(packet["levels"]):
                    raise ValueError("Duplicate positive depth price across file split")
                pending_packet["levels"].update(packet["levels"])
                pending_packet["orders"].update(packet["orders"])
                pending_packet["row_count"] += packet["row_count"]
                continue

            if pending_packet is not None:
                out = emit_pending()
                if out is not None:
                    stats["depth_side_packets"] += 1
                    yield out

            pending_key = key
            pending_packet = packet

    if pending_packet is not None:
        out = emit_pending()
        if out is not None:
            stats["depth_side_packets"] += 1
            yield out


def pair_depth_side_packets(
    packets: Iterable[Mapping[str, Any]],
    *,
    tolerance_ms: int = 1500,
    mode: str = "legacy",
    continuity_generation: Optional[str] = None,
) -> Iterator[ReplayRecord]:
    """Reconstruct original side order; legacy output remains a diagnostic."""
    if mode == "atomic":
        yield from _pair_atomic_depth_packets(packets, tolerance_ms, continuity_generation)
        return
    if mode != "legacy":
        raise ValueError("Unknown depth reconstruction mode")
    sequence = 0
    latest_bid: Optional[Mapping[str, Any]] = None
    latest_ask: Optional[Mapping[str, Any]] = None
    last_source_ns = -1
    for packet in packets:
        side = str(packet.get("side", "")).upper()
        if side not in {"BID", "ASK"}:
            continue
        source_ns = int(packet.get("source_timestamp_ns", int(packet["timestamp_ms"]) * 1_000_000))
        previous = latest_bid if side == "BID" else latest_ask
        if previous is not None and dict(previous) == dict(packet):
            continue
        if source_ns < last_source_ns:
            raise ValueError("Depth receive time reversed in original packet order")
        last_source_ns = source_ns
        if side == "BID":
            latest_bid = packet
        elif side == "ASK":
            latest_ask = packet
        else:
            continue

        if latest_bid is None or latest_ask is None:
            continue
        bid_ts = int(latest_bid["timestamp_ms"])
        ask_ts = int(latest_ask["timestamp_ms"])
        bid_ns = int(latest_bid.get("source_timestamp_ns", bid_ts * 1_000_000))
        ask_ns = int(latest_ask.get("source_timestamp_ns", ask_ts * 1_000_000))
        if abs(bid_ns - ask_ns) > tolerance_ms * 1_000_000:
            continue
        ts = max(bid_ts, ask_ts)
        bids = dict(latest_bid.get("levels") or {})
        asks = dict(latest_ask.get("levels") or {})
        if not bids or not asks:
            continue
        sequence += 1
        book = {
            "timestamp_ms": ts,
            "snapshot_id": f"{bid_ns}:{ask_ns}:{sequence}",
            "best_bid": max(bids),
            "best_ask": min(asks),
            "bids": bids,
            "asks": asks,
            "bid_orders": dict(latest_bid.get("orders") or {}),
            "ask_orders": dict(latest_ask.get("orders") or {}),
            "bid_packet_ts": bid_ts,
            "ask_packet_ts": ask_ts,
        }
        yield ReplayRecord(ts, 0, sequence, "depth", book, max(bid_ns, ask_ns))

def _pair_atomic_depth_packets(packets, tolerance_ms, continuity_generation):
    pending = None
    interval_identity = None
    previous_ns = -1
    sequence = 0
    for packet in packets:
        generation = packet.get("generation", continuity_generation)
        if not generation:
            raise ValueError("SOURCE_CONTINUITY_UNKNOWN: original depth generation unavailable")
        side = packet.get("side")
        ns = int(packet.get("source_timestamp_ns", int(packet["timestamp_ms"])*1_000_000))
        if ns <= 0 or ns < previous_ns:
            raise ValueError("Depth receive time reversed in original packet order")
        if not str(packet.get("security_id", "")).isdigit():
            raise ValueError("SOURCE_IDENTITY_UNKNOWN: original depth instrument unavailable")
        identity = (generation, str(packet["security_id"]),
                    datetime.fromtimestamp(ns//1_000_000_000, IST).date())
        if interval_identity is not None and identity != interval_identity:
            raise ValueError("Depth continuity interval generation/instrument/session boundary")
        interval_identity = identity
        if not 1 <= packet.get("row_count", len(packet.get("levels") or {})) <= 200:
            raise ValueError("Malformed original depth row count")
        previous_ns = ns
        if side == "BID":
            if pending is not None:
                raise ValueError("Duplicate BID before corresponding ASK")
            pending = (packet, ns, generation)
            continue
        if side != "ASK" or pending is None:
            raise ValueError("Orphan or unexpected depth side")
        bid, bid_ns, bid_generation = pending
        pending = None
        if (generation != bid_generation or str(packet["security_id"]) != str(bid["security_id"])
                or datetime.fromtimestamp(ns//1_000_000_000, IST).date() != datetime.fromtimestamp(bid_ns//1_000_000_000, IST).date()):
            raise ValueError("Depth pair generation/instrument boundary")
        if not 0 <= ns-bid_ns <= tolerance_ms*1_000_000:
            raise ValueError("Depth counterpart outside pairing window")
        sides = [dict(p.get("levels") or {}) for p in (bid, packet)]
        if not all(1 <= len(levels) <= 200 for levels in sides) or not all(
                math.isfinite(float(p)) and math.isfinite(float(q)) and p > 0 and q >= 0
                for levels in sides for p, q in levels.items()):
            raise ValueError("Malformed depth pair levels")
        for p in (bid, packet):
            if not all(math.isfinite(float(v)) and v >= 0 for v in (p.get("orders") or {}).values()):
                raise ValueError("Malformed depth pair orders")
        bids, asks = ({p: q for p, q in levels.items() if q > 0} for levels in sides)
        if not bids or not asks:
            raise ValueError("Empty depth pair side")
        sequence += 1
        ts = ns//1_000_000
        yield ReplayRecord(ts, 0, sequence, "depth", {
            "timestamp_ms": ts, "snapshot_id": f"atomic:{generation}:{sequence}",
            "best_bid": max(bids), "best_ask": min(asks), "bids": bids, "asks": asks,
            "bid_orders": dict(bid.get("orders") or {}), "ask_orders": dict(packet.get("orders") or {}),
            "bid_packet_ts": bid_ns//1_000_000, "ask_packet_ts": ts,
            "depth_reconstruction": ATOMIC_DEPTH_RECONSTRUCTION,
            "source_continuity": "CALLER_ASSERTED_NOT_CERTIFIED",
        }, ns)
    if pending is not None:
        raise ValueError("Missing ASK at end of depth input")


def iter_depth_books(files: Sequence[Path], stats: Counter, *, mode="legacy", continuity_generation=None) -> Iterator[ReplayRecord]:
    """Reconstruct paired DOM books from Dhan bid/ask side packets."""
    packets = _iter_depth_side_packets(files, stats, strict=mode == "atomic")
    for record in pair_depth_side_packets(packets, tolerance_ms=1500, mode=mode, continuity_generation=continuity_generation):
        stats["depth_snapshots"] += 1
        payload = record.payload
        stats["depth_rows"] += len(payload.get("bids", {})) + len(payload.get("asks", {}))
        stats["depth_levels_last_snapshot"] = len(payload.get("bids", {})) + len(payload.get("asks", {}))
        yield record

def normalize_futures_packet(row: Mapping[str, Any], stats: Counter) -> Optional[Tuple[int, Dict[str, Any]]]:
    ts_raw = first_present(
        row,
        ("received_at", "timestamp_ms", "ts", "timestamp", "time", "created_at", "ltt", "LTT"),
    )
    source_ns = parse_timestamp_ns(ts_raw)
    ts = source_ns // 1_000_000 if source_ns is not None else None
    if ts is None:
        stats["futures_invalid_timestamp"] += 1
        return None

    ltp = finite_number(first_present(row, ("ltp", "LTP", "last_price", "last_traded_price")))
    ltq = safe_int(first_present(row, ("ltq", "LTQ", "last_traded_quantity")), 0)
    volume = counter_volume(first_present(row, ("volume", "Volume", "total_volume", "volume_traded")))
    ltt_raw = first_present(row, ("ltt", "LTT"))
    ltt = safe_int(ltt_raw, 0)

    best_bid = finite_number(first_present(
        row,
        ("best_bid_price", "best_bid", "bid_price", "top_bid", "bb"),
    ))
    best_ask = finite_number(first_present(
        row,
        ("best_ask_price", "best_ask", "ask_price", "top_ask", "ba"),
    ))
    if best_bid is None or best_ask is None:
        nested_bid, nested_ask = extract_bbo_from_depth(first_present(row, ("depth", "market_depth")))
        best_bid = best_bid if best_bid is not None else nested_bid
        best_ask = best_ask if best_ask is not None else nested_ask

    open_interest = safe_int(first_present(row, ("open_interest", "OI", "oi")), 0)

    normalized = dict(row)
    normalized.update({
        "timestamp_ms": ts,
        "_replay_source_ns": source_ns,
        "ltp": ltp,
        "ltq": ltq,
        "ltt": ltt,
        "volume": volume,
        "open_interest": open_interest,
        "best_bid_price": best_bid,
        "best_ask_price": best_ask,
    })
    stats["futures_packets"] += 1
    return ts, normalized


def _iter_quote_packets(files, stats, kind, priority, normalize):
    sequence = 0
    last_ns = -1
    for path in files:
        for row in dataframe_records(path):
            normalized = normalize(row, stats)
            if normalized is None:
                continue
            ts, payload = normalized
            ns = payload["_replay_source_ns"]
            if ns < last_ns:
                stats[f"{kind}_out_of_order_rows"] += 1
                raise ValueError(f"{kind} receive time reversed in original row order: {path.name}")
            last_ns = ns
            sequence += 1
            yield ReplayRecord(ts, priority, sequence, kind, payload, ns)


def iter_futures_packets(files: Sequence[Path], stats: Counter) -> Iterator[ReplayRecord]:
    yield from _iter_quote_packets(files, stats, "futures", 1, normalize_futures_packet)


def normalize_spot_packet(row: Mapping[str, Any], stats: Counter) -> Optional[Tuple[int, Dict[str, Any]]]:
    ts_raw = first_present(
        row,
        ("received_at", "timestamp_ms", "ts", "timestamp", "time", "created_at"),
    )
    source_ns = parse_timestamp_ns(ts_raw)
    ts = source_ns // 1_000_000 if source_ns is not None else None
    if ts is None:
        stats["spot_invalid_timestamp"] += 1
        return None
    ltp = finite_number(first_present(row, ("ltp", "LTP", "last_price", "last_traded_price")))
    if ltp is None:
        return None
    stats["spot_packets"] += 1
    return ts, {"timestamp_ms": ts, "ltp": ltp, "_replay_source_ns": source_ns}


def iter_spot_packets(files: Sequence[Path], stats: Counter) -> Iterator[ReplayRecord]:
    yield from _iter_quote_packets(files, stats, "spot", 2, normalize_spot_packet)


# ---------------------------------------------------------------------------
# Replay orchestration
# ---------------------------------------------------------------------------


class JsonlWriter:
    def __init__(self, path: Path):
        self.path = path
        self.fp = path.open("w", encoding="utf-8")

    def write(self, payload: Mapping[str, Any]) -> None:
        self.fp.write(json.dumps(payload, separators=(",", ":"), default=str) + "\n")

    def close(self) -> None:
        self.fp.close()


class ReplayEngineV1:
    """Deterministic orchestrator for live-engine replay."""

    def __init__(
        self,
        event_engine: Optional[NIFTYFlowEventEngineV1] = None,
        liquidity_zone_engine: Optional[LiquidityZoneEngineV1] = None,
        trade_engine: Optional[TradeEngine] = None,
        retain_zone_update_records: bool = True,
        profile_stages: bool = False,
        fast_zone_archive: bool = False,
        paper_evidence_path: Optional[Path] = None,
        paper_plans: Optional[PaperPlanIntegration] = None,
        capture_event_research: bool = False,
        replay_approximate_profile: bool = False,
    ) -> None:
        self.event_engine = event_engine or NIFTYFlowEventEngineV1()
        self.zone_engine = liquidity_zone_engine or LiquidityZoneEngineV1()
        self.trade_engine = trade_engine or TradeEngine()
        self.feature_engine = UnifiedFeatureEngineV1()
        self.amt_context_engine = AMTContextEngineV1(
            AMTContextConfig(tick_size=self.feature_engine.config.tick_size),
            state_path=None,
        )
        self.execution_context_engine = ExecutionContextEngineV1()
        self.major_liquidity_engine = MajorLiquidityZoneEngineV1()
        self.setup_engine = SetupEngineV1()
        self.signal_engine = SignalEngineV1()
        self.amt_absorption_strategy = StrategyEngineV1()
        self.replay_approximate_profile = bool(replay_approximate_profile)
        self.approximate_amt_engine = (AMTContextEngineV1(
            AMTContextConfig(tick_size=self.feature_engine.config.tick_size),
            state_path=None, approximate_profile=True) if self.replay_approximate_profile else None)
        self.research_strategy = StrategyEngineV1(research_only=True) if self.replay_approximate_profile else None
        self.latest_approximate_amt = None
        self.latest_research_strategy = None
        self.paper_plans = paper_plans if paper_plans is not None else PaperPlanIntegration(paper_evidence_path)
        self.latest_paper_observation = None
        self.event_research_capture = EventResearchCapture(enabled=capture_event_research)
        self.latest_trade_payload: Optional[Dict[str, Any]] = None
        self.stats: Counter = Counter()
        self.latest_book: Optional[Dict[str, Any]] = None
        # Read-only output of the most recent liquidity update. The replay
        # timeline can reuse it on the same depth record without rebuilding
        # another ranked top-100 snapshot.
        self.latest_zone_snapshot: Optional[Dict[str, Any]] = None
        self.latest_spot: Optional[float] = None
        self.latest_timestamp_ms: Optional[int] = None
        self._seen_event_ids: set[int] = set()
        self.zone_archive: Dict[int, Dict[str, Any]] = {}
        # Interactive-cache replay may defer archive dictionary materialization
        # until the final summary. References to old zone IDs survive pruning;
        # the reference price is sampled per observation to retain exact distance.
        # Research replay defaults to the original eager archive behavior.
        self.fast_zone_archive = bool(fast_zone_archive)
        self._zone_archive_refs: Dict[int, Tuple[Any, Optional[float]]] = {}
        self.zone_last_state: Dict[int, str] = {}
        self.zone_last_interactions: Dict[int, int] = {}
        self.zone_last_replenishment: Dict[int, int] = {}
        self.retain_zone_update_records = bool(retain_zone_update_records)
        self.zone_update_records: List[Dict[str, Any]] = []
        self.event_counts: Counter = Counter()
        self._event_records: List[Dict[str, Any]] = []
        # Profiling stays opt-in so existing research callers have identical
        # behavior and no sampling overhead. Stage totals are observational.
        self.profile_stages = bool(profile_stages)
        self._stage_timings: Dict[str, List[float]] = {}

    def _profile_add(self, stage: str, elapsed_s: float) -> None:
        if not self.profile_stages:
            return
        entry = self._stage_timings.setdefault(stage, [0.0, 0.0])
        entry[0] += max(0.0, elapsed_s)
        entry[1] += 1

    def _profile_call(self, stage: str, action: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        if not self.profile_stages:
            return action(*args, **kwargs)
        began = time.perf_counter()
        try:
            return action(*args, **kwargs)
        finally:
            self._profile_add(stage, time.perf_counter() - began)

    def profile_snapshot(self) -> Dict[str, Dict[str, float | int]]:
        return {
            name: {"seconds": round(total, 3), "calls": int(count),
                   "avg_ms": round(1000.0 * total / max(1.0, count), 3)}
            for name, (total, count) in sorted(self._stage_timings.items())
        }

    def _record_events(
        self,
        outputs: Iterable[Mapping[str, Any]],
        *,
        evaluation_start_ms: Optional[int] = None,
    ) -> None:
        batch_budget = [16]
        snapshots = {}
        def snapshot_at(ts):
            if ts not in snapshots:
                snapshots[ts] = self.feature_engine.snapshot(ts, record=False)
            return snapshots[ts]
        for event in outputs:
            if evaluation_start_ms is not None:
                try:
                    anchor_ts = int(float(event.get("anchor_timestamp_ms", 0)))
                except (TypeError, ValueError):
                    anchor_ts = 0
                if anchor_ts < evaluation_start_ms:
                    self.stats["warmup_events_discarded"] += 1
                    continue
            try:
                event_id = int(event.get("engine_event_id"))
            except (TypeError, ValueError):
                event_id = None
            if event_id is not None and event_id in self._seen_event_ids:
                continue
            if event_id is not None:
                self._seen_event_ids.add(event_id)
            record = dict(event)
            record['flow_segment_id'] = self.trade_engine.flow_segment_id
            record['flow_segment_status'] = (
                'ELIGIBLE' if not self.trade_engine.flow_segment_blocked else 'INELIGIBLE'
            )
            volume_reasons = set(self.trade_engine.volume_reasons) | set(self.amt_context_engine.volume_reasons)
            record.setdefault('volume_status', 'CONSISTENT')
            if volume_reasons:
                record.update(volume_status='UNKNOWN', volume_reasons=sorted(volume_reasons))
                if isinstance(record.get('ui_payload'), dict):
                    record['ui_payload'] = {**record['ui_payload'], 'volume_status': 'UNKNOWN'}
            self._event_records.append(record)
            self.feature_engine.on_event(record)
            evidence = self.event_research_capture.capture(
                record, snapshot_at, replay_order=getattr(self, '_active_replay_order', None),
                batch_budget=batch_budget)
            if evidence is not None:
                record['research_evidence'] = evidence
            classification = str(record.get("classification", "UNKNOWN"))
            self.event_counts[classification] += 1
            self.stats["events_emitted"] += 1

    def _observe_zones(
        self,
        timestamp_ms: int,
        trigger: str,
        *,
        record_updates: bool = True,
    ) -> None:
        reference_price = self.zone_engine.reference_price
        tick_size = self.zone_engine.config.tick_size
        volume_reasons = sorted(set(self.trade_engine.volume_reasons) | set(self.amt_context_engine.volume_reasons))
        for zone in self.zone_engine.zones.values():
            zone_id = zone.zone_id
            if self.fast_zone_archive:
                # No complete as_public_dict allocation per tracked price per
                # packet. Every observed object is retained until the summary,
                # including removed/pruned lifecycles. We still inspect every
                # zone's primitive state so update counts are exact.
                self._zone_archive_refs[zone_id] = (zone, reference_price)
                state = zone.state
                interactions = zone.interactions
                replenishment = zone.replenishment_cycles
            else:
                public = zone.as_public_dict(reference_price, tick_size)
                self.zone_archive[zone_id] = dict(public)
                if volume_reasons:
                    self.zone_archive[zone_id].update(volume_status='UNKNOWN', volume_reasons=volume_reasons)
                state = str(public["state"])
                interactions = int(public["interactions"])
                replenishment = int(public["replenishment_cycles"])

            previous_state = self.zone_last_state.get(zone_id)
            previous_interactions = self.zone_last_interactions.get(zone_id, 0)
            previous_repl = self.zone_last_replenishment.get(zone_id, 0)
            if (self.fast_zone_archive and previous_state == state
                    and previous_interactions == interactions
                    and previous_repl == replenishment):
                # Most tracked terminal/unchanged zones require only the lazy
                # archive reference update above. Avoid allocating three
                # dictionaries and rewriting three metric maps per book.
                continue

            changes: Dict[str, Any] = {}
            if previous_state != state:
                changes["state_from"] = previous_state
                changes["state_to"] = state
            if interactions > previous_interactions:
                changes["interaction_increment"] = interactions - previous_interactions
            if replenishment > previous_repl:
                changes["replenishment_increment"] = replenishment - previous_repl

            if changes and record_updates:
                record = {
                    "timestamp_ms": timestamp_ms,
                    "trigger": trigger,
                    "zone_id": zone_id,
                    "side": zone.side,
                    "price": zone.price,
                    "score": round(zone.score, 1),
                    "state": state,
                    **changes,
                }
                if volume_reasons:
                    record.update(volume_status='UNKNOWN', volume_reasons=volume_reasons)
                if self.retain_zone_update_records:
                    self.zone_update_records.append(record)
                self.stats["zone_update_records"] += 1

            self.zone_last_state[zone_id] = state
            self.zone_last_interactions[zone_id] = interactions
            self.zone_last_replenishment[zone_id] = replenishment

    def _finalize_zone_archive(self) -> None:
        if not self.fast_zone_archive:
            return
        tick_size = self.zone_engine.config.tick_size
        self.zone_archive = {
            zone_id: zone.as_public_dict(reference_price, tick_size)
            for zone_id, (zone, reference_price) in self._zone_archive_refs.items()
        }
        volume_reasons = sorted(set(self.trade_engine.volume_reasons) | set(self.amt_context_engine.volume_reasons))
        if volume_reasons:
            for row in self.zone_archive.values():
                row.update(volume_status='UNKNOWN', volume_reasons=volume_reasons)
        # No remaining need to retain both forms after report generation.
        self._zone_archive_refs.clear()

    def _process_depth(
        self,
        book: Mapping[str, Any],
        timestamp_ms: int,
        *,
        evaluation_start_ms: Optional[int],
        replay_order: Optional[Tuple[int, int, int]] = None,
    ) -> None:
        self.latest_book = dict(book)
        self.stats["depth_inputs"] += 1
        self.latest_timestamp_ms = timestamp_ms
        self._profile_call("depth.zone_on_book", self.zone_engine.on_book, book, replay_order=replay_order)
        recording = evaluation_start_ms is None or timestamp_ms >= evaluation_start_ms
        self._profile_call("depth.zone_observe", self._observe_zones,
                           timestamp_ms, "depth", record_updates=recording)

        # The Event Engine is read-only with respect to the Liquidity Zone
        # Engine. A second complete zone archive scan immediately after it
        # cannot observe any changed zone state and emitted zero transitions.
        # Removing that redundant scan preserves zone/update semantics.
        emitted = self._profile_call("depth.event_on_book", self.event_engine.on_book, book, replay_order=replay_order)
        self._profile_call("depth.record_events", self._record_events,
                           emitted, evaluation_start_ms=evaluation_start_ms)
        self._profile_call("depth.feature_book", self.feature_engine.on_book, book)
        zone_snapshot = self._profile_call("depth.zone_snapshot", self.zone_engine.zones_snapshot, limit=100)
        self.latest_zone_snapshot = zone_snapshot
        self._profile_call("depth.feature_liquidity", self.feature_engine.on_liquidity, zone_snapshot)
        self._profile_call("depth.major_liquidity", self._update_major_liquidity, timestamp_ms)

    def _update_major_liquidity(self, timestamp_ms: int, reference_price: Optional[float] = None) -> None:
        book_ts = self.zone_engine.last_book_ts_ms
        source_fresh = book_ts is not None and 0 <= timestamp_ms - int(book_ts) <= 2500
        payload = self.major_liquidity_engine.update(
            self.zone_engine.active_zone_rows(), timestamp_ms=timestamp_ms,
            reference_price=reference_price if reference_price is not None else self.zone_engine.reference_price,
            source_complete=source_fresh,
        )
        self.feature_engine.update_context(major_liquidity=payload)

    def _process_futures(
        self,
        packet: Mapping[str, Any],
        timestamp_ms: int,
        *,
        evaluation_start_ms: Optional[int],
        replay_order: Optional[Tuple[int, int, int]] = None,
    ) -> None:
        self.stats["futures_inputs"] += 1
        self.latest_timestamp_ms = timestamp_ms

        # TradeEngine uses wall-clock time in live mode. Replay supplies a
        # private timestamp field so its flow anchors are deterministic without
        # changing live behavior or colliding with broker payload fields.
        response = dict(packet)
        response["__replay_timestamp_ms"] = timestamp_ms
        trade_payload = self.trade_engine.apply(response)
        if trade_payload.get('flow_segment_boundary'):
            self.event_engine.discard_pending_at_discontinuity()
        self.latest_trade_payload = dict(trade_payload)
        self.feature_engine.on_trade(trade_payload)
        amt_context = self.amt_context_engine.on_trade(trade_payload)
        if self.approximate_amt_engine is not None:
            self.latest_approximate_amt = self.approximate_amt_engine.on_trade(trade_payload)
        self.feature_engine.update_context(amt_5m=amt_context)
        self.stats["trade_engine_updates"] += 1

        ltp = trade_payload.get("ltp")
        if ltp is not None:
            zone_price_payload = {
                "timestamp_ms": timestamp_ms,
                "ltp": ltp,
            }
            self.zone_engine.on_price(zone_price_payload)
            recording = evaluation_start_ms is None or timestamp_ms >= evaluation_start_ms
            self._observe_zones(timestamp_ms, "futures_price", record_updates=recording)
            emitted = self.event_engine.on_price(zone_price_payload)
            self._record_events(emitted, evaluation_start_ms=evaluation_start_ms)

        flow_event = self.trade_engine.last_flow_event
        if flow_event is not None:
            # TradeEngine's replay timestamp patch is authoritative.
            flow = dict(flow_event)
            flow["timestamp_ms"] = timestamp_ms
            self.stats["flow_events"] += 1

            self.zone_engine.on_flow(flow)
            recording = evaluation_start_ms is None or timestamp_ms >= evaluation_start_ms
            self._observe_zones(timestamp_ms, "flow", record_updates=recording)

            emitted = self.event_engine.on_flow(flow, self.latest_book, replay_order=replay_order)
            self._record_events(emitted, evaluation_start_ms=evaluation_start_ms)
        else:
            self.stats["non_directional_futures_updates"] += 1

        zone_snapshot = self.zone_engine.zones_snapshot(limit=100)
        self.latest_zone_snapshot = zone_snapshot
        self.feature_engine.on_liquidity(zone_snapshot)
        self._update_major_liquidity(timestamp_ms, reference_price=ltp)
        execution_context = self.execution_context_engine.on_market_state(self.feature_engine.snapshot(timestamp_ms, record=False), replay_order=replay_order)
        self.feature_engine.update_context(execution_1m=execution_context)
        setup_context = self.setup_engine.on_market_state(self.feature_engine.snapshot(timestamp_ms, record=False))
        self.feature_engine.update_context(setup_v1=setup_context)
        decision_state = self.feature_engine.snapshot(timestamp_ms, record=False)
        observed = {key: packet.get(key) for key in ('security_id', 'exchange_segment')}
        self.latest_paper_observation = None
        signal_context = evaluate_signal(self.signal_engine, decision_state, observed, self.paper_plans,
            on_observation=lambda observation: setattr(self, 'latest_paper_observation', observation))
        strategy_context = self.amt_absorption_strategy.on_market_state(
            self.feature_engine.snapshot(timestamp_ms, record=False))
        self.feature_engine.update_context(amt_absorption_v1=strategy_context)
        self.feature_engine.update_context(signal_v1=signal_context)
        if self.research_strategy is not None and self.latest_approximate_amt is not None:
            research_state = self.feature_engine.snapshot(timestamp_ms, record=False,
                                                          segment_evidence=True)
            research_state['amt_5m'] = self.latest_approximate_amt
            self.latest_research_strategy = self.research_strategy.on_market_state(research_state)

    def _process_spot(self, packet: Mapping[str, Any], timestamp_ms: int) -> None:
        self.latest_timestamp_ms = timestamp_ms
        self.latest_spot = finite_number(packet.get("ltp"))
        self.feature_engine.on_spot({"timestamp_ms": timestamp_ms, "ltp": self.latest_spot})
        self.stats["spot_inputs"] += 1

    def run(
        self,
        records: Iterable[ReplayRecord],
        *,
        output_dir: Optional[Path] = None,
        source_manifest: Optional[Mapping[str, Any]] = None,
        write_zone_updates: bool = True,
        evaluation_start_ms: Optional[int] = None,
        evaluation_end_ms: Optional[int] = None,
        on_record: Optional[Callable[[ReplayRecord, "ReplayEngineV1"], None]] = None,
    ) -> Dict[str, Any]:
        started = time.monotonic()
        writer_events: Optional[JsonlWriter] = None
        writer_zones: Optional[JsonlWriter] = None
        if output_dir is not None:
            output_dir.mkdir(parents=True, exist_ok=True)
            writer_events = JsonlWriter(output_dir / "events.jsonl")
            if write_zone_updates:
                writer_zones = JsonlWriter(output_dir / "zone_updates.jsonl")

        try:
            previous_ts = -1
            processed = 0
            warmup_processed = 0
            evaluation_processed = 0
            # Include iterator next() time, which accounts for Parquet decoding,
            # depth pairing and three-stream merge, separately from engines.
            iterator = iter(records)
            while True:
                source_started = time.perf_counter() if self.profile_stages else 0.0
                try:
                    record = next(iterator)
                except StopIteration:
                    if self.profile_stages:
                        self._profile_add("source.decode_and_merge", time.perf_counter() - source_started)
                    break
                if self.profile_stages:
                    self._profile_add("source.decode_and_merge", time.perf_counter() - source_started)
                if record.timestamp_ms < previous_ts:
                    self.stats["global_out_of_order_records"] += 1
                    continue
                previous_ts = record.timestamp_ms
                self._active_replay_order = record.sort_key()
                processed += 1

                in_evaluation = (
                    (evaluation_start_ms is None or record.timestamp_ms >= evaluation_start_ms)
                    and (evaluation_end_ms is None or record.timestamp_ms <= evaluation_end_ms)
                )
                if in_evaluation:
                    evaluation_processed += 1
                else:
                    warmup_processed += 1

                if record.kind == "depth":
                    self._profile_call("record.depth_total", self._process_depth,
                        record.payload, record.timestamp_ms,
                        evaluation_start_ms=evaluation_start_ms if evaluation_start_ms is not None else None,
                        **({"replay_order": record.sort_key()} if record.source_timestamp_ns is not None else {}),
                    )
                elif record.kind == "futures":
                    self._profile_call("record.futures_total", self._process_futures,
                        record.payload, record.timestamp_ms,
                        evaluation_start_ms=evaluation_start_ms if evaluation_start_ms is not None else None,
                        **({"replay_order": record.sort_key()} if record.source_timestamp_ns is not None else {}),
                    )
                elif record.kind == "spot":
                    self._profile_call("record.spot_total", self._process_spot, record.payload, record.timestamp_ms)
                else:
                    self.stats[f"unknown_kind_{record.kind}"] += 1
                    continue

                if writer_events is not None and self._event_records:
                    while getattr(self, "_last_written_events", 0) < len(self._event_records):
                        idx = getattr(self, "_last_written_events", 0)
                        writer_events.write(self._event_records[idx])
                        setattr(self, "_last_written_events", idx + 1)
                if writer_zones is not None and self.zone_update_records:
                    while getattr(self, "_last_written_zone_updates", 0) < len(self.zone_update_records):
                        idx = getattr(self, "_last_written_zone_updates", 0)
                        writer_zones.write(self.zone_update_records[idx])
                        setattr(self, "_last_written_zone_updates", idx + 1)
                if on_record is not None:
                    self._profile_call("timeline.on_record_total", on_record, record, self)

            # End-of-stream finalization never invents observations beyond the
            # latest replay timestamp. EventEngineV1 marks incomplete windows.
            self._record_events(
                self.event_engine.finalize_all(available_ts_ms=previous_ts if previous_ts >= 0 else None),
                evaluation_start_ms=evaluation_start_ms,
            )
            if writer_events is not None and self._event_records:
                while getattr(self, "_last_written_events", 0) < len(self._event_records):
                    idx = getattr(self, "_last_written_events", 0)
                    writer_events.write(self._event_records[idx])
                    setattr(self, "_last_written_events", idx + 1)

            self.stats["records_processed"] = processed
            self.stats["warmup_records_processed"] = warmup_processed
            self.stats["evaluation_records_processed"] = evaluation_processed
        finally:
            if writer_events is not None:
                writer_events.close()
            if writer_zones is not None:
                writer_zones.close()

        runtime_seconds = time.monotonic() - started
        self._profile_call("zones.finalize_archive", self._finalize_zone_archive)
        class_counts = dict(self.event_counts)
        zone_states = Counter(v.get("state", "UNKNOWN") for v in self.zone_archive.values())
        active_zones = [
            z for z in self.zone_archive.values()
            if z.get("state") in {"NEW", "DEVELOPING", "STRONG", "WEAKENING"}
            and float(z.get("current_qty", 0.0) or 0.0) > 0
        ]
        strong_zones = [z for z in active_zones if z.get("state") == "STRONG"]
        complete_events = sum(
            1 for event in self._event_records
            if bool(event.get("causal_window_complete"))
        )
        partial_events = len(self._event_records) - complete_events

        summary: Dict[str, Any] = {
            "replay_engine_version": REPLAY_VERSION,
            "stage_timings": self.profile_snapshot() if self.profile_stages else {},
            "runtime_seconds": round(runtime_seconds, 3),
            "latest_timestamp_ms": self.latest_timestamp_ms,
            "latest_spot": self.latest_spot,
            "stats": dict(self.stats),
            "event_engine": self.event_engine.health(),
            "event_research_capture": self.event_research_capture.health(),
            "liquidity_zone_engine": self.zone_engine.health(),
            "major_liquidity_engine": self.major_liquidity_engine.health(),
            "amt_absorption_strategy": dict(self.amt_absorption_strategy.stats),
            "research_strategy": dict(self.research_strategy.stats) if self.research_strategy else None,
            "replay_approximate_profile": self.replay_approximate_profile,
            "volume_quality": {
                'unallocated_volume': self.trade_engine.unallocated_volume,
                'gap_count': self.trade_engine.volume_gap_count,
                'counter_decrease_count': self.trade_engine.counter_decrease_count,
                'counter_decrease_magnitude': self.trade_engine.counter_decrease_magnitude,
                'gap_positive_counter_change': self.trade_engine.gap_positive_counter_change,
                'segment_recovery_count': self.trade_engine.segment_recovery_count,
                'eligible_volume_packets': self.trade_engine.eligible_volume_packets,
                'observed_volume_increment': self.trade_engine.observed_volume_increment,
            },
            "events": {
                "total": len(self._event_records),
                "classification_counts": class_counts,
                "complete_causal_windows": complete_events,
                "partial_causal_windows": partial_events,
            },
            "zones": {
                "tracked_ever": len(self.zone_archive),
                "active_at_end": len(active_zones),
                "strong_at_end": len(strong_zones),
                "lifecycle_state_counts": dict(zone_states),
                "strongest_at_end": sorted(
                    strong_zones,
                    key=lambda z: float(z.get("score", 0.0) or 0.0),
                    reverse=True,
                )[:10],
            },
            "source_manifest": dict(source_manifest or {}),
        }
        if output_dir is not None:
            self._write_summary_files(output_dir, summary)
        return summary

    def _write_summary_files(self, output_dir: Path, summary: Mapping[str, Any]) -> None:
        (output_dir / "replay_summary.json").write_text(
            json.dumps(summary, indent=2, default=str),
            encoding="utf-8",
        )

        event_fields = [
            "engine_event_id", "anchor_timestamp_ms", "finalized_timestamp_ms",
            "direction", "event_price", "flow_volume", "classification",
            "causal_window_complete", "books_observed", "replenishment_cycles",
            "volume_status", "volume_reasons",
            "displayed_reduction_quantity", "displayed_addition_quantity",
            "held_books", "level_reached", "level_crossed", "level_disappeared",
            "price_1s_ltp", "price_2s_ltp", "absorption_score",
            "exhaustion_score", "continuation_score", "active_candidate_families",
        ]
        with (output_dir / "events.csv").open("w", newline="", encoding="utf-8") as fp:
            writer = csv.DictWriter(fp, fieldnames=event_fields)
            writer.writeheader()
            for event in self._event_records:
                writer.writerow({key: event.get(key) for key in event_fields})

        zone_fields = [
            "zone_id", "side", "price", "state", "score", "size_percentile",
            "current_qty", "peak_qty", "min_qty", "persistence_ms",
            "observed_books", "consecutive_books", "missing_books",
            "reduction_events", "reduced_quantity", "addition_events",
            "added_quantity", "replenishment_cycles", "interactions",
            "aggressive_volume", "reached_count", "crossed",
            "volume_status", "volume_reasons",
            "crossed_ts_ms", "last_interaction_ts_ms", "distance_ticks",
        ]
        with (output_dir / "zones.csv").open("w", newline="", encoding="utf-8") as fp:
            writer = csv.DictWriter(fp, fieldnames=zone_fields)
            writer.writeheader()
            for zone in sorted(self.zone_archive.values(), key=lambda z: (z.get("side", ""), float(z.get("price", 0.0)))):
                writer.writerow({key: zone.get(key) for key in zone_fields})

        manifest = {
            "event_count": len(self._event_records),
            "zone_count": len(self.zone_archive),
            "zone_update_count": self.stats["zone_update_records"],
            "event_classification_counts": dict(self.event_counts),
        }
        (output_dir / "result_manifest.json").write_text(
            json.dumps(manifest, indent=2),
            encoding="utf-8",
        )


# ---------------------------------------------------------------------------
# File-backed entrypoint
# ---------------------------------------------------------------------------


def build_config_from_args(args: argparse.Namespace) -> ReplayConfig:
    data_root = Path(args.data_root).expanduser()
    date = args.date
    yyyy, mm, dd = date.split("-")
    base = data_root

    depth_dir = Path(args.depth_dir).expanduser() if args.depth_dir else base / "depth_200" / yyyy / mm / dd
    futures_dir = Path(args.futures_dir).expanduser() if args.futures_dir else base / "futures_full" / yyyy / mm / dd
    spot_dir = Path(args.spot_dir).expanduser() if args.spot_dir else base / "spot" / yyyy / mm / dd

    output_root = Path(args.output_dir).expanduser()
    if args.output_dir_was_default:
        output_dir = output_root / date.replace("-", "")
    else:
        output_dir = output_root

    return ReplayConfig(
        date=date,
        depth_dir=depth_dir,
        futures_dir=futures_dir,
        spot_dir=spot_dir if args.include_spot else None,
        output_dir=output_dir,
        start_time=args.start_time,
        end_time=args.end_time,
        include_spot=args.include_spot,
        max_depth_files=args.max_depth_files,
        max_futures_files=args.max_futures_files,
        max_spot_files=args.max_spot_files,
        warmup_minutes=max(0, int(args.warmup_minutes)),
        write_zone_updates=not args.no_zone_updates,
        depth_pairing=getattr(args, "depth_pairing", "legacy"),
        depth_continuity_generation=getattr(args, "depth_continuity_generation", None),
    )


def _filter_record_window(record: ReplayRecord, start_ms: int, end_ms: int) -> Optional[ReplayRecord]:
    if start_ms <= record.timestamp_ms <= end_ms:
        return record
    return None




def select_time_partition_files(files: Sequence[Path], date_text: str, start: dt_time, end: dt_time, warmup_minutes: int = 0) -> List[Path]:
    """Conservatively skip *entire* collector partitions outside replay window.

    Only enable when EVERY file matches the YYYYMMDD_HHMM_partN naming
    convention. Partition timestamp describes an interval, not a row's time;
    generous margins preserve warmup/side-pair state at boundaries. Unknown
    filenames disable pruning rather than risking missing causal inputs.
    """
    import re
    if not files:
        return []
    parsed=[]
    expected_day=date_text.replace('-', '')
    for f in files:
        match=re.search(r'_(\d{8})_(\d{4})_part\d+\.parquet$', f.name)
        if not match or match.group(1)!=expected_day:
            return list(files)
        try:
            hhmm=datetime.strptime(match.group(2), '%H%M').time()
        except ValueError:
            return list(files)
        parsed.append((f, hhmm.hour*60+hhmm.minute))
    lower=start.hour*60+start.minute-max(0,warmup_minutes)-15
    upper=end.hour*60+end.minute+15
    selected=[f for f,minute in parsed if lower<=minute<=upper]
    return selected if selected else list(files)

def merge_records(config: ReplayConfig, stats: Counter) -> Tuple[Iterator[ReplayRecord], Dict[str, Any]]:
    reconstruction = depth_reconstruction_identity(config)
    depth_files = list_parquet_files(config.depth_dir, "depth200_", config.max_depth_files)
    futures_files = list_parquet_files(config.futures_dir, "futures_", config.max_futures_files)
    spot_files = list_parquet_files(config.spot_dir, "spot_", config.max_spot_files) if config.include_spot and config.spot_dir else []

    if config.prune_time_partition_files:
        # The replay UI can safely skip whole out-of-window collector files.
        depth_files = select_time_partition_files(depth_files, config.date, config.start_time, config.end_time, config.warmup_minutes)
        futures_files = select_time_partition_files(futures_files, config.date, config.start_time, config.end_time, config.warmup_minutes)
        spot_files = select_time_partition_files(spot_files, config.date, config.start_time, config.end_time, config.warmup_minutes)
        stats["partition_pruning_enabled"] = 1

    if not depth_files:
        raise FileNotFoundError(f"No depth200_*.parquet files found in {config.depth_dir}")
    if not futures_files:
        raise FileNotFoundError(f"No futures_*.parquet files found in {config.futures_dir}")

    if not spot_files and config.include_spot:
        stats["spot_files_missing"] += 1

    day = datetime.strptime(config.date, "%Y-%m-%d").date()
    evaluation_start_ms = int(datetime.combine(day, config.start_time).replace(tzinfo=IST).timestamp() * 1000)
    evaluation_end_ms = int(datetime.combine(day, config.end_time).replace(tzinfo=IST).timestamp() * 1000)
    warmup_start_ms = max(0, evaluation_start_ms - max(0, config.warmup_minutes) * 60 * 1000)

    depth_iter = iter_depth_books(depth_files, stats, mode=config.depth_pairing, continuity_generation=config.depth_continuity_generation)
    futures_iter = iter_futures_packets(futures_files, stats)
    spot_iter = iter_spot_packets(spot_files, stats) if spot_files else iter(())

    merged = heapq.merge(
        depth_iter,
        futures_iter,
        spot_iter,
        key=lambda record: record.sort_key(),
    )

    def filtered() -> Iterator[ReplayRecord]:
        last_ts = -1
        for record in merged:
            if record.timestamp_ms < warmup_start_ms or record.timestamp_ms > evaluation_end_ms:
                continue
            if record.timestamp_ms < last_ts:
                stats["merged_out_of_order"] += 1
                continue
            last_ts = record.timestamp_ms
            yield record

    manifest = {
        "depth_reconstruction": reconstruction,
        "source_continuity": "CALLER_ASSERTED_NOT_CERTIFIED" if config.depth_pairing == "atomic" else "UNKNOWN_LEGACY_SIDE_ARCHIVE",
        "source_qualified": False,
        "date": config.date,
        "depth_dir": str(config.depth_dir),
        "futures_dir": str(config.futures_dir),
        "spot_dir": str(config.spot_dir) if config.spot_dir else None,
        "depth_files": [str(p) for p in depth_files],
        "futures_files": [str(p) for p in futures_files],
        "spot_files": [str(p) for p in spot_files],
        "start_time": config.start_time.strftime("%H:%M"),
        "end_time": config.end_time.strftime("%H:%M"),
        "evaluation_start_timestamp_ms": evaluation_start_ms,
        "evaluation_end_timestamp_ms": evaluation_end_ms,
        "warmup_start_timestamp_ms": warmup_start_ms,
        "warmup_minutes": config.warmup_minutes,
    }
    return filtered(), manifest


def run_from_config(config: ReplayConfig) -> Dict[str, Any]:
    source_stats: Counter = Counter()
    records, manifest = merge_records(config, source_stats)
    replay = ReplayEngineV1()
    summary = replay.run(
        records,
        output_dir=config.output_dir,
        source_manifest=manifest,
        write_zone_updates=config.write_zone_updates,
        evaluation_start_ms=int(manifest["evaluation_start_timestamp_ms"]),
        evaluation_end_ms=int(manifest["evaluation_end_timestamp_ms"]),
    )
    summary["source_reader_stats"] = dict(source_stats)
    (config.output_dir / "source_reader_stats.json").write_text(
        json.dumps(dict(source_stats), indent=2),
        encoding="utf-8",
    )
    # Update summary after adding reader stats.
    (config.output_dir / "replay_summary.json").write_text(
        json.dumps(summary, indent=2, default=str),
        encoding="utf-8",
    )
    return summary


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Replay NIFTYFlow Event Engine V1 + Liquidity Zone Engine V1 over recorded Parquet data."
    )
    parser.add_argument("--date", required=True, help="Trading date, e.g. 2026-10-05")
    parser.add_argument(
        "--data-root",
        default="~/trading-bot/dhan-pipeline/data/nifty",
        help="NIFTY data root containing depth_200/futures_full/spot",
    )
    parser.add_argument("--depth-dir")
    parser.add_argument("--futures-dir")
    parser.add_argument("--spot-dir")
    parser.add_argument("--output-dir", default="replay_runs")
    parser.add_argument("--start-time", type=parse_cli_time, default=dt_time(9, 15))
    parser.add_argument("--end-time", type=parse_cli_time, default=dt_time(15, 40))
    parser.add_argument("--no-spot", dest="include_spot", action="store_false")
    parser.add_argument("--max-depth-files", type=int)
    parser.add_argument("--max-futures-files", type=int)
    parser.add_argument("--max-spot-files", type=int)
    parser.add_argument(
        "--warmup-minutes", type=int, default=5,
        help="Prime engine state before the evaluation start (default: 5).",
    )
    parser.add_argument("--no-zone-updates", action="store_true")
    parser.add_argument("--depth-pairing", choices=("legacy", "atomic"), default="legacy",
                        help="Atomic requires an explicit reviewed continuity interval; legacy is diagnostic only.")
    parser.add_argument("--depth-continuity-generation",
                        help="Caller continuity assertion for the entire selected input, not source certification.")
    parser.set_defaults(include_spot=True)
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(argv)
    args.output_dir_was_default = args.output_dir == "replay_runs"
    config = build_config_from_args(args)

    print("=" * 88)
    print("NIFTYFlow Replay Engine V1")
    print("=" * 88)
    print(f"Date           : {config.date}")
    print(f"Depth          : {config.depth_dir}")
    print(f"Futures        : {config.futures_dir}")
    print(f"Spot           : {config.spot_dir if config.include_spot else 'disabled'}")
    print(f"Time window    : {config.start_time.strftime('%H:%M')} - {config.end_time.strftime('%H:%M')} IST")
    print(f"Warmup         : {config.warmup_minutes} min")
    print(f"Output         : {config.output_dir}")
    print("")

    try:
        summary = run_from_config(config)
    except (FileNotFoundError, ParquetUnavailable, RuntimeError, ValueError) as exc:
        print(f"ERROR: {exc}")
        return 2

    print("Replay complete.")
    print(f"Records        : {summary.get('stats', {}).get('records_processed', 0)}")
    print(f"Depth snapshots: {summary.get('stats', {}).get('depth_inputs', 0)}")
    print(f"Futures inputs : {summary.get('stats', {}).get('futures_inputs', 0)}")
    print(f"Flow events    : {summary.get('stats', {}).get('flow_events', 0)}")
    print(f"Events emitted : {summary['events']['total']}")
    print(f"Complete 2s    : {summary['events']['complete_causal_windows']}")
    print(f"Partial        : {summary['events']['partial_causal_windows']}")
    print(f"Zones tracked  : {summary['zones']['tracked_ever']}")
    print(f"Strong at end  : {summary['zones']['strong_at_end']}")
    print(f"Output         : {config.output_dir}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
