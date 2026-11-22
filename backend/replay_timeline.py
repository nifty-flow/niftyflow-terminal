from __future__ import annotations

import json
import os
import sqlite3
import threading
import zlib
from copy import deepcopy
from collections import OrderedDict, Counter
from collections import deque
from dataclasses import dataclass, replace
import time
from datetime import datetime, time as dt_time, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Sequence

from .engine import TradeEngine
from .amt_context_engine import AMTContextEngineV1
from .analyst_level_trail import sample_from_context
from .paper_plan_integration import PaperPlanIntegration
from .replay_engine import (
    ReplayConfig, ReplayEngineV1, build_config_from_args, merge_records,
    dataframe_records, list_parquet_files, normalize_futures_packet,
    depth_reconstruction_identity,
)

IST = timezone(timedelta(hours=5, minutes=30))
CACHE_VERSION = "NIFTYFlow-Replay-UI-V1.13-AMTAbsorptionStrategyV1-Analyst-Trail-V1-ReceiveOrderV2-EventAvailabilityV1-PaperObservationsV1-AtomicPairSupportV1-VolumeLineageV1-PreviousSessionLineageV1-SegmentFlowV1-ReplayApproxProfileV1"


def _json_pack(payload: Mapping[str, Any]) -> bytes:
    raw = json.dumps(payload, separators=(",", ":"), default=str).encode("utf-8")
    return zlib.compress(raw, level=3)


def _json_unpack(blob: bytes) -> Dict[str, Any]:
    return json.loads(zlib.decompress(blob).decode("utf-8"))


def compact_analyst_sample(frame: Mapping[str, Any]) -> Dict[str, Any]:
    """Presentation sample only; source frame remains the causal authority.

    Never invent zones or promote an absent ranked entry to a removal.
    """
    state = frame.get("market_state") or {}
    book = frame.get("book") or {}
    return {"ts": int(frame.get("ts") or 0),
            "zones": frame.get("zones") or [],
            "major_liquidity": state.get("major_liquidity"),
            "nearest_bid_zone": state.get("nearest_bid_zone"),
            "nearest_ask_zone": state.get("nearest_ask_zone"),
            "data_quality": state.get("data_quality"),
            "setup_v1": state.get("setup_v1"),
            "futures": state.get("futures"),
            "levels": book.get("levels") or []}


def _ui_book(book: Optional[Mapping[str, Any]], dom_levels: int = 12, heatmap_levels: int = 80) -> Dict[str, Any]:
    if not book:
        return {
            "ts": 0,
            "best_bid": None,
            "best_ask": None,
            "mid": None,
            "dom": [],
            "levels": [],
        }

    bids = {round(float(p), 2): float(q) for p, q in (book.get("bids") or {}).items() if float(q or 0) > 0}
    asks = {round(float(p), 2): float(q) for p, q in (book.get("asks") or {}).items() if float(q or 0) > 0}
    bid_orders = {round(float(p), 2): int(float(q or 0)) for p, q in (book.get("bid_orders") or {}).items()}
    ask_orders = {round(float(p), 2): int(float(q or 0)) for p, q in (book.get("ask_orders") or {}).items()}
    best_bid = max(bids) if bids else book.get("best_bid")
    best_ask = min(asks) if asks else book.get("best_ask")
    if best_bid is not None and best_ask is not None:
        mid = (float(best_bid) + float(best_ask)) / 2.0
    elif best_bid is not None:
        mid = float(best_bid)
    elif best_ask is not None:
        mid = float(best_ask)
    else:
        mid = None

    all_prices = set(bids) | set(asks)
    ordered = sorted(all_prices, key=lambda p: (abs(p - mid), p)) if mid is not None else sorted(all_prices)
    selected = sorted(ordered[:heatmap_levels])
    levels = [
        {
            "price": p,
            "bid": bids.get(p, 0.0),
            "ask": asks.get(p, 0.0),
            "bid_orders": bid_orders.get(p, 0),
            "ask_orders": ask_orders.get(p, 0),
        }
        for p in selected
    ]

    bid_rows = sorted(
        ({"side": "bid", "price": p, "qty": q, "orders": bid_orders.get(p, 0)} for p, q in bids.items()),
        key=lambda x: abs(float(x["price"]) - mid) if mid is not None else -float(x["price"]),
    )[:dom_levels]
    ask_rows = sorted(
        ({"side": "ask", "price": p, "qty": q, "orders": ask_orders.get(p, 0)} for p, q in asks.items()),
        key=lambda x: abs(float(x["price"]) - mid) if mid is not None else float(x["price"]),
    )[:dom_levels]

    return {
        "ts": int(book.get("timestamp_ms", 0) or 0),
        "best_bid": best_bid,
        "best_ask": best_ask,
        "mid": mid,
        "dom": ask_rows + bid_rows,
        "levels": levels,
    }


def _seed_previous_session_amt(
    config: ReplayConfig,
    replay: Optional[ReplayEngineV1] = None,
    *,
    amt_engine: Optional[AMTContextEngineV1] = None,
    progress_callback: Optional[Any] = None,
) -> Dict[str, Any]:
    """Build the nearest prior session's AMT reference from futures-only data.

    This prepass intentionally reads no DOM files and processes only dates
    strictly before the requested replay date. The nearest prior calendar date
    with futures files is authoritative; if its coverage is partial, the AMT
    engine keeps that summary marked PARTIAL and suppresses value-based state
    classification rather than silently substituting an older session.
    """
    target_engine = amt_engine or (replay.amt_context_engine if replay is not None else None)
    if target_engine is None:
        return {"status": "UNAVAILABLE", "reason": "AMT_ENGINE_NOT_PROVIDED", "session_date": None, "packets": 0}
    try:
        target_day = datetime.strptime(config.date, "%Y-%m-%d").date()
        parts = list(config.futures_dir.parts)
        futures_full_index = max((i for i, part in enumerate(parts) if part == "futures_full"), default=-1)
        if futures_full_index >= 0:
            futures_root = Path(*parts[: futures_full_index + 1])
        else:
            # Standard layout: .../futures_full/YYYY/MM/DD.
            futures_root = config.futures_dir.parents[2]
    except (ValueError, IndexError):
        return {"status": "UNAVAILABLE", "reason": "CANNOT_RESOLVE_FUTURES_ROOT", "session_date": None, "packets": 0}

    amt_cfg = target_engine.config
    session_open = datetime.strptime(amt_cfg.session_open, "%H:%M").time()
    session_close = datetime.strptime(amt_cfg.session_close, "%H:%M").time()
    normalizer_stats = Counter()

    # Look back over weekends/holidays without scanning the current or future day.
    for offset in range(1, 15):
        candidate = target_day - timedelta(days=offset)
        candidate_dir = futures_root / candidate.strftime("%Y") / candidate.strftime("%m") / candidate.strftime("%d")
        files = list_parquet_files(candidate_dir, "futures_")
        if not files:
            continue

        packets: list[tuple[int, Dict[str, Any]]] = []
        try:
            for file_number, file_path in enumerate(files, start=1):
                for row in dataframe_records(file_path):
                    normalized = normalize_futures_packet(row, normalizer_stats)
                    if normalized is None:
                        continue
                    ts, payload = normalized
                    local = datetime.fromtimestamp(ts / 1000.0, tz=IST)
                    if local.date() != candidate or not (session_open <= local.time().replace(tzinfo=None) < session_close):
                        continue
                    packets.append((ts, payload))
                if progress_callback and (file_number % 5 == 0 or file_number == len(files)):
                    progress_callback({"stage":"SEEDING_PREVIOUS_SESSION",
                        "progress_pct":3+int(file_number/max(1,len(files))),
                        "prior_files_processed":file_number,
                        "prior_files_total":len(files),
                        "prior_packets_loaded":len(packets)})
        except Exception as exc:
            # An unavailable parquet dependency, unreadable file, or schema
            # problem must disable prior-session classification, not break
            # live service startup or historical replay preparation.
            return {
                "status": "UNAVAILABLE",
                "reason": "PRIOR_SESSION_LOAD_FAILED",
                "error_type": type(exc).__name__,
                "session_date": candidate.isoformat(),
                "files": len(files),
                "packets": len(packets),
            }

        if not packets:
            # A directory exists but has no in-session packets. Treat it as an
            # unusable nearest-session source rather than reaching across it.
            return {
                "status": "UNAVAILABLE",
                "reason": "NO_IN_SESSION_FUTURES_PACKETS",
                "session_date": candidate.isoformat(),
                "files": len(files),
                "packets": 0,
            }

        if any(b[1]['_replay_source_ns'] < a[1]['_replay_source_ns'] for a,b in zip(packets,packets[1:])):
            return {"status": "UNAVAILABLE", "reason": "SOURCE_ORDER_REVERSAL", "session_date": candidate.isoformat()}
        prior_trade = TradeEngine()
        prior_amt = AMTContextEngineV1(amt_cfg, state_path=None)
        for ts, raw_payload in packets:
            payload = dict(raw_payload)
            payload["__replay_timestamp_ms"] = ts
            normalized_trade = prior_trade.apply(payload)
            prior_amt.on_trade(normalized_trade)

        close_ts = int(datetime.combine(candidate, session_close).replace(tzinfo=IST).timestamp() * 1000)
        summary = prior_amt.finalize_session(close_ts, reason="REPLAY_PRIOR_SESSION_REFERENCE")
        target_engine.seed_previous_session(summary)
        return {
            "status": "SEEDED" if summary and summary.get("coverage_status") == "COMPLETE" else "SEEDED_PARTIAL",
            "session_date": candidate.isoformat(),
            "files": len(files),
            "packets": len(packets),
            "coverage_status": summary.get("coverage_status") if summary else None,
            "profile_method": summary.get("profile_method") if summary else None,
            "normalizer_stats": dict(normalizer_stats),
        }

    return {"status": "UNAVAILABLE", "reason": "NO_PRIOR_SESSION_FILES_WITHIN_LOOKBACK", "session_date": None, "packets": 0}


def _trade_state(replay: ReplayEngineV1, last_flow: Optional[Dict[str, Any]], last_ltq: int = 0) -> Dict[str, Any]:
    t = replay.trade_engine
    latest = replay.latest_trade_payload or {}
    return {
        "ltp": t.prev_ltp,
        "ltq": int(last_ltq or 0),
        "volume": latest.get('volume', t.prev_volume),
        "volume_delta": latest.get('volume_delta'),
        "volume_status": latest.get('volume_status', 'CONSISTENT'),
        "volume_reasons": list(latest.get('volume_reasons', [])),
        "flow_segment_status": latest.get('flow_segment_status', 'UNKNOWN'),
        "flow_segment_id": latest.get('flow_segment_id'),
        "unallocated_volume": latest.get('unallocated_volume', 0),
        "estimated_buy": t.estimated_buy,
        "estimated_sell": t.estimated_sell,
        "estimated_delta": t.estimated_buy - t.estimated_sell,
        "cvd": t.cvd,
        "unknown_volume": t.unknown_volume,
        "classification": t.last_flow_event["direction"].lower() if t.last_flow_event else None,
        "classification_reason": t.last_flow_event.get("classification_reason") if t.last_flow_event else None,
        "quantity_confidence": t.last_quantity_confidence,
        "quantity_evidence_class": t.last_quantity_evidence_class,
        "quote_integrity": t.last_quote_integrity,
        "last_flow": last_flow,
    }


class ReplayTimelineBuilderV1:
    """Build a compact SQLite timeline for interactive replay.

    Every engine input is still processed.  Only the visual frame stream is
    decimated to ``frame_interval_ms`` so the UI stays responsive.
    """

    def __init__(self, cache_path: Path, frame_interval_ms: int = 100, *, paper_plans=None,
                 replay_mode: str = 'strict') -> None:
        if replay_mode not in ('strict', 'approximate'):
            raise ValueError('Unsupported replay profile mode')
        self.replay_mode = replay_mode
        self.cache_path = cache_path
        self.frame_interval_ms = max(25, int(frame_interval_ms))
        self._last_frame_ts = -1
        self._last_event_count = 0
        self._last_zone_update_count = 0
        self._last_flow: Optional[Dict[str, Any]] = None
        self._last_ltq: int = 0
        self.paper_plans = paper_plans if paper_plans is not None else PaperPlanIntegration()

    def _init_db(self) -> sqlite3.Connection:
        self.cache_path.parent.mkdir(parents=True, exist_ok=True)
        if self.cache_path.exists():
            self.cache_path.unlink()
        conn = sqlite3.connect(str(self.cache_path))
        # Disposable .tmp file, published atomically only after successful commit.
        # Avoid multi-hundred-MB WAL growth and fsync overhead while rebuilding.
        conn.execute("PRAGMA journal_mode=OFF")
        conn.execute("PRAGMA synchronous=OFF")
        conn.execute("PRAGMA temp_store=MEMORY")
        conn.execute("PRAGMA cache_size=-8192")
        conn.execute("CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
        conn.execute("CREATE TABLE frames (seq INTEGER PRIMARY KEY, ts INTEGER NOT NULL, payload BLOB NOT NULL)")
        conn.execute("CREATE INDEX idx_frames_ts ON frames(ts)")
        conn.execute("CREATE TABLE events (id INTEGER PRIMARY KEY, ts INTEGER NOT NULL, payload BLOB NOT NULL)")
        conn.execute("CREATE INDEX idx_events_ts ON events(ts)")
        conn.execute("CREATE TABLE paper_observations (signal_id TEXT PRIMARY KEY, ts INTEGER NOT NULL, record_seq INTEGER NOT NULL, payload BLOB NOT NULL)")
        conn.execute("CREATE INDEX idx_paper_observations_ts ON paper_observations(ts,record_seq)")
        conn.execute("CREATE TABLE chart_bars (interval_ms INTEGER NOT NULL, start_ts INTEGER NOT NULL, available_ts INTEGER NOT NULL, payload BLOB NOT NULL, PRIMARY KEY(interval_ms,start_ts))")
        conn.execute("CREATE INDEX idx_chart_bars_available ON chart_bars(available_ts)")
        conn.execute("CREATE TABLE amt_level_trail (ts INTEGER PRIMARY KEY, payload BLOB NOT NULL)")
        conn.execute("CREATE TABLE analyst_samples (ts INTEGER PRIMARY KEY, payload BLOB NOT NULL)")
        conn.execute("CREATE TABLE zone_updates (id INTEGER PRIMARY KEY, ts INTEGER NOT NULL, payload BLOB NOT NULL)")
        conn.execute("CREATE INDEX idx_zone_updates_ts ON zone_updates(ts)")
        return conn

    def build(
        self,
        config: ReplayConfig,
        *,
        progress_callback: Optional[Any] = None,
    ) -> Dict[str, Any]:
        clock_start = time.monotonic()
        reconstruction = depth_reconstruction_identity(config)
        if self.cache_path.exists():
            existing = ReplayCache.open(self.cache_path)
            try:
                meta = existing.meta()
                if (meta.get('cache_version') != CACHE_VERSION or
                    meta.get('replay_mode', 'strict') != self.replay_mode or
                    meta.get('depth_reconstruction') != reconstruction or
                    meta.get('paper_plan_compatibility') != self.paper_plans.compatibility()):
                    raise ValueError('Incompatible cache preserved; select a new cache path for explicit preparation')
            finally:
                existing.close()
        if progress_callback:
            progress_callback({"stage": "SELECTING_SOURCE_FILES", "progress_pct": 1})
        source_stats = Counter()
        config = replace(config, prune_time_partition_files=True)
        records, manifest = merge_records(config, source_stats)
        if progress_callback:
            progress_callback({"stage": "SEEDING_PREVIOUS_SESSION", "progress_pct": 3,
                "source_files": {"depth": len(manifest.get("depth_files", [])),
                    "futures": len(manifest.get("futures_files", [])),
                    "spot": len(manifest.get("spot_files", []))}})
        day = datetime.strptime(config.date, "%Y-%m-%d").date()
        evaluation_start_ms = int(datetime.combine(day, config.start_time).replace(tzinfo=IST).timestamp() * 1000)
        evaluation_end_ms = int(datetime.combine(day, config.end_time).replace(tzinfo=IST).timestamp() * 1000)

        # The analyst timeline already stores causal zone snapshots in frames.
        # Do not retain hundreds of thousands of separate lifecycle updates in
        # RAM or duplicate them in the UI cache (research replay still retains
        # updates by default). Engine state and update counters are unchanged.
        replay = ReplayEngineV1(retain_zone_update_records=False, profile_stages=True, fast_zone_archive=True,
                                paper_plans=self.paper_plans,
                                replay_approximate_profile=self.replay_mode == 'approximate')
        # Previous-session value/IB references are built from futures only,
        # using dates strictly before the replay date. The replay engine itself
        # remains isolated and processes today's streams causally as usual.
        amt_seed = _seed_previous_session_amt(config, replay, progress_callback=progress_callback)
        if replay.approximate_amt_engine is not None:
            replay.approximate_amt_engine.seed_previous_session(replay.amt_context_engine._previous_session)
        seed_seconds = round(time.monotonic()-clock_start, 3)
        if progress_callback:
            progress_callback({"stage": "REPLAYING_ENGINES", "progress_pct": 5, "prior_seed": amt_seed.get("status")})
        replay_started=time.monotonic()
        last_progress_at=replay_started
        temp_path = self.cache_path.with_suffix(self.cache_path.suffix + ".tmp")
        if temp_path.exists():
            temp_path.unlink()
        old_cache_path = self.cache_path
        self.cache_path = temp_path
        conn = self._init_db()
        frame_seq = 0
        processed = 0
        captured_bars: dict[int, set[int]] = {60_000: set(), 300_000: set()}
        last_amt_sample_ts = -1
        last_history_sample_ts = -1

        def on_record(record: Any, eng: ReplayEngineV1) -> None:
            nonlocal frame_seq, last_amt_sample_ts, last_history_sample_ts, processed, last_progress_at
            processed += 1
            ts = int(record.timestamp_ms)
            # Persist every decision before visual depth-frame decimation,
            # including signals with no later depth frame. Source ordinal keeps
            # later same-millisecond futures invisible to earlier depth frames.
            observation = eng.latest_paper_observation if record.kind == 'futures' else None
            if observation is not None and evaluation_start_ms <= ts <= evaluation_end_ms:
                conn.execute('INSERT OR IGNORE INTO paper_observations VALUES(?,?,?,?)',
                    (observation['signal_id'], observation['timestamp_ms'], processed, _json_pack(observation)))
            if progress_callback and (processed % 1000 == 0) and time.monotonic()-last_progress_at >= 2.0:
                pct=5+min(89,max(0,int(89*(ts-evaluation_start_ms)/max(1,evaluation_end_ms-evaluation_start_ms))))
                progress_callback({"stage":"REPLAYING_ENGINES", "progress_pct":pct,
                    "last_record_ts_ms":ts, "records_processed":processed, "frames_written":frame_seq,
                    "elapsed_seconds":round(time.monotonic()-replay_started,1)})
                last_progress_at=time.monotonic()
            # Capture a bar only after an observed subsequent packet closes it.
            # available_ts is the observation clock, not the idealized bar boundary.
            if record.kind == 'futures':
                ex = eng.execution_context_engine.context(ts)
                closed_1m = ex.get('last_completed_bar')
                if closed_1m and closed_1m.get('closed'):
                    start = int(closed_1m['start_ts_ms'])
                    if start not in captured_bars[60_000]:
                        conn.execute(
                            'INSERT OR IGNORE INTO chart_bars(interval_ms,start_ts,available_ts,payload) VALUES(?,?,?,?)',
                            (60000, start, ts, _json_pack(closed_1m)),
                        )
                        captured_bars[60_000].add(start)
                amt = (eng.latest_approximate_amt if self.replay_mode == 'approximate'
                       else eng.amt_context_engine.context(ts))
                if ts - last_amt_sample_ts >= 15000 and ts >= evaluation_start_ms and ts <= evaluation_end_ms:
                    point = sample_from_context(amt, ts)
                    if point:
                        conn.execute("INSERT OR IGNORE INTO amt_level_trail(ts,payload) VALUES(?,?)",
                                     (ts, _json_pack(point)))
                        last_amt_sample_ts = ts
                closed_5m = amt.get('last_completed_bar')
                if closed_5m and closed_5m.get('closed'):
                    start = int(closed_5m['start_ts_ms'])
                    if start not in captured_bars[300_000]:
                        conn.execute(
                            'INSERT OR IGNORE INTO chart_bars(interval_ms,start_ts,available_ts,payload) VALUES(?,?,?,?)',
                            (300000, start, ts, _json_pack(closed_5m)),
                        )
                        captured_bars[300_000].add(start)
            if record.kind == "futures":
                try:
                    self._last_ltq = max(0, int(float(record.payload.get("ltq", 0))))
                except (TypeError, ValueError):
                    self._last_ltq = 0
                if eng.trade_engine.last_flow_event is not None:
                    self._last_flow = dict(eng.trade_engine.last_flow_event)

            if record.kind != "depth" or ts < evaluation_start_ms or ts > evaluation_end_ms:
                return
            if self._last_frame_ts >= 0 and ts - self._last_frame_ts < self.frame_interval_ms:
                return

            frame_started = time.perf_counter()
            book_ui = _ui_book(eng.latest_book)
            # _process_depth captured this same post-book liquidity state;
            # major region aggregation after it is read-only to zone_engine.
            zone_snapshot = eng.latest_zone_snapshot or eng.zone_engine.zones_snapshot(limit=100)
            market_state = eng.feature_engine.snapshot(ts, record=False)
            if self.replay_mode == 'approximate':
                market_state['amt_5m_verified'] = market_state.get('amt_5m')
                market_state['amt_5m'] = eng.latest_approximate_amt or {}
                market_state['amt_absorption_research_v1'] = eng.latest_research_strategy or {}
                market_state['replay_profile_mode'] = 'REPLAY_APPROXIMATE'
            frame = {
                "ts": ts,
                "paper_observation_cursor": processed,
                "book": book_ui,
                "trade": _trade_state(eng, self._last_flow, self._last_ltq),
                "spot": eng.latest_spot,
                "zones": zone_snapshot.get("zones", []),
                "strongest_bid": zone_snapshot.get("strongest_bid"),
                "strongest_ask": zone_snapshot.get("strongest_ask"),
                "zone_lifecycle_audit": zone_snapshot.get("lifecycle_audit", eng.zone_engine.lifecycle_audit()),
                "market_state": market_state,
                "event_count": len(eng._event_records),
                "zone_update_count": eng.stats["zone_update_records"],
            }
            eng._profile_add("timeline.frame_assembly", time.perf_counter() - frame_started)
            encode_started = time.perf_counter()
            packed = _json_pack(frame)
            eng._profile_add("timeline.frame_json_compress", time.perf_counter() - encode_started)
            # Compact sampled *historical presentation* cache. Engine processing
            # and existing full frames are unchanged. Every observation is timestamped.
            if ts - last_history_sample_ts >= 2500:
                conn.execute("INSERT INTO analyst_samples(ts,payload) VALUES(?,?)",
                    (ts, _json_pack(compact_analyst_sample(frame))))
                last_history_sample_ts = ts
            db_started = time.perf_counter()
            frame_seq += 1
            conn.execute(
                "INSERT INTO frames(seq,ts,payload) VALUES(?,?,?)",
                (frame_seq, ts, packed),
            )
            eng._profile_add("timeline.frame_sqlite_insert", time.perf_counter() - db_started)
            self._last_frame_ts = ts

        summary = replay.run(
            records,
            output_dir=None,
            source_manifest=manifest,
            write_zone_updates=False,
            evaluation_start_ms=evaluation_start_ms,
            evaluation_end_ms=evaluation_end_ms,
            on_record=on_record,
        )

        replay_seconds=round(time.monotonic()-replay_started,3)
        if progress_callback:
            progress_callback({"stage":"WRITING_METADATA", "progress_pct":96,
                "records_processed":processed, "frames_written":frame_seq})
        for idx, event in enumerate(replay._event_records, start=1):
            ts = int(event.get("finalized_timestamp_ms") or event.get("anchor_timestamp_ms") or 0)
            conn.execute("INSERT INTO events(id,ts,payload) VALUES(?,?,?)", (idx, ts, _json_pack(event)))
        for idx, update in enumerate(replay.zone_update_records, start=1):
            ts = int(update.get("timestamp_ms") or 0)
            conn.execute("INSERT INTO zone_updates(id,ts,payload) VALUES(?,?,?)", (idx, ts, _json_pack(update)))

        if frame_seq <= 0:
            conn.close()
            try:
                temp_path.unlink(missing_ok=True)
            except Exception:
                pass
            self.cache_path = old_cache_path
            raise RuntimeError("Replay preparation produced zero visual depth frames. Check depth packet reconstruction/source data.")

        # Keep the UI metadata compact. The full file manifest can contain
        # hundreds of parquet paths and is not needed by the browser.
        summary_compact = dict(summary)
        summary_compact.pop("source_manifest", None)
        manifest_compact = {
            "date": manifest.get("date"),
            "start_time": manifest.get("start_time"),
            "end_time": manifest.get("end_time"),
            "warmup_minutes": manifest.get("warmup_minutes"),
            "depth_file_count": len(manifest.get("depth_files", [])),
            "futures_file_count": len(manifest.get("futures_files", [])),
            "spot_file_count": len(manifest.get("spot_files", [])),
            "amt_previous_session_seed": amt_seed,
        }
        meta = {
            "cache_version": CACHE_VERSION,
            "replay_mode": self.replay_mode,
            "depth_reconstruction": reconstruction,
            "source_continuity": manifest.get("source_continuity", "UNKNOWN"),
            "source_qualified": False,
            "paper_plan_compatibility": self.paper_plans.compatibility(),
            "build_profile": {"prior_seed_seconds": seed_seconds,
                "engine_and_frames_seconds": replay_seconds,
                "records_processed": processed,
                "frame_interval_ms": self.frame_interval_ms,
                "partition_pruning_enabled": True,
                "stage_timings": replay.profile_snapshot(),
                # The total stage counts include nested measurements. Compare
                # mutually exclusive top-level categories for a wall-time split.
                "profile_notes": "depth_total includes depth.* sub-stages; timeline.on_record_total includes frame sub-stages. Do not sum both totals and children."},
            "date": config.date,
            "start_time": config.start_time.strftime("%H:%M"),
            "end_time": config.end_time.strftime("%H:%M"),
            "warmup_minutes": config.warmup_minutes,
            "frame_interval_ms": self.frame_interval_ms,
            "frame_count": frame_seq,
            "event_count": len(replay._event_records),
            "zone_update_count": replay.stats["zone_update_records"],
            "source_stats": dict(source_stats),
            "summary": summary_compact,
            "manifest": manifest_compact,
        }
        for key, value in meta.items():
            conn.execute("INSERT INTO meta(key,value) VALUES(?,?)", (key, json.dumps(value, default=str)))
        conn.commit()
        conn.close()
        # Check cache integrity before publication. The .tmp remains disposable.
        check = ReplayCache.open(temp_path)
        try:
            if check.frame_count() != frame_seq or check.meta().get("cache_version") != CACHE_VERSION:
                raise RuntimeError("Replay cache integrity check failed")
        finally:
            check.close()
        os.replace(temp_path, old_cache_path)
        if progress_callback:
            progress_callback({"stage":"READY", "progress_pct":100,
                "frames_written":frame_seq, "records_processed":processed,
                "elapsed_seconds":round(time.monotonic()-clock_start,1)})
        self.cache_path = old_cache_path
        return meta


@dataclass
class ReplayCache:
    path: Path
    conn: sqlite3.Connection

    @classmethod
    def open(cls, path: Path) -> "ReplayCache":
        conn = sqlite3.connect(str(path), check_same_thread=False)
        return cls(path, conn)

    def close(self) -> None:
        try:
            self.conn.close()
        except Exception:
            pass

    def meta(self) -> Dict[str, Any]:
        rows = self.conn.execute("SELECT key,value FROM meta").fetchall()
        return {k: json.loads(v) for k, v in rows}

    def frame_count(self) -> int:
        row = self.conn.execute("SELECT COUNT(*) FROM frames").fetchone()
        return int(row[0] if row else 0)

    def get_frame(self, seq: int) -> Optional[Dict[str, Any]]:
        key = int(seq)
        # WebSocket playback asks for each next frame twice; cache decoded
        # representations only, never mutate the retained original.
        decoded = getattr(self, "_decoded_frames", None)
        if decoded is None:
            decoded = self._decoded_frames = OrderedDict()
        if key in decoded:
            decoded.move_to_end(key)
            return {**decoded[key], 'paper_observations': deepcopy(decoded[key]['paper_observations'])}
        row = self.conn.execute("SELECT seq,ts,payload FROM frames WHERE seq=?", (key,)).fetchone()
        if not row:
            return None
        frame = _json_unpack(row[2])
        frame["seq"] = key
        frame['paper_observations'] = self.paper_observations(frame['ts'],
            record_seq=frame.get('paper_observation_cursor', 0))
        decoded[key] = frame
        if len(decoded) > 96:
            decoded.popitem(last=False)
        return {**frame, 'paper_observations': deepcopy(frame['paper_observations'])}

    def paper_observations(self, as_of_ms: int, *, from_ts: int = 0, record_seq=None):
        # Old files remain readable without inventing historical plans.
        if not self.conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='paper_observations'").fetchone():
            return []
        sql = 'SELECT payload FROM paper_observations WHERE ts>=? AND ts<=?'
        args = [int(from_ts), int(as_of_ms)]
        if record_seq is not None:
            sql += ' AND record_seq<=?'
            args.append(int(record_seq))
        rows = self.conn.execute(sql+' ORDER BY ts,record_seq,signal_id', args).fetchall()
        return [_json_unpack(row[0]) for row in rows]

    def nearest_seq_at_or_after_ts(self, ts: int) -> Optional[int]:
        row = self.conn.execute("SELECT seq FROM frames WHERE ts>=? ORDER BY ts LIMIT 1", (int(ts),)).fetchone()
        return int(row[0]) if row else None

    def nearest_seq_at_or_before_ts(self, ts: int) -> Optional[int]:
        row = self.conn.execute("SELECT seq FROM frames WHERE ts<=? ORDER BY ts DESC LIMIT 1", (int(ts),)).fetchone()
        return int(row[0]) if row else None

    def frames_window(self, end_seq: int, count: int = 160) -> List[Dict[str, Any]]:
        start = max(1, int(end_seq) - max(1, int(count)) + 1)
        rows = self.conn.execute(
            "SELECT seq,ts,payload FROM frames WHERE seq BETWEEN ? AND ? ORDER BY seq",
            (start, int(end_seq)),
        ).fetchall()
        out = []
        for seq, ts, blob in rows:
            frame = _json_unpack(blob)
            frame["seq"] = int(seq)
            frame['paper_observations'] = self.paper_observations(int(ts),
                record_seq=frame.get('paper_observation_cursor', 0))
            out.append(frame)
        return out

    def analyst_samples(self, from_ts: int, to_ts: int, step_ms: int = 2500) -> tuple[list[dict], str]:
        """Read bounded visual samples with optional indexed table.

        Legacy Phase 10.4 caches have no analyst_samples table; derive from
        their *existing prepared* frames, without rebuilding engines.
        """
        begin, end = int(from_ts), int(to_ts)
        if end < begin or end - begin > 20 * 60_000:
            raise ValueError("Visual history request must be <=20 minutes")
        table = self.conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='analyst_samples'").fetchone()
        table_name = 'analyst_samples' if table else 'frames'
        rows = self.conn.execute(
            f"SELECT ts,payload FROM {table_name} WHERE ts>=? AND ts<=? ORDER BY ts",
            (begin, end),
        ).fetchall()
        # Test fixtures or partially populated auxiliary indexes must not
        # hide valid prepared frames. Never require engine re-preparation.
        if not rows and table_name == 'analyst_samples':
            table_name = 'frames'
            rows = self.conn.execute(
                "SELECT ts,payload FROM frames WHERE ts>=? AND ts<=? ORDER BY ts",
                (begin, end),
            ).fetchall()
        result = []
        last = -10**18
        for ts, blob in rows:
            if ts - last < step_ms:
                continue
            item = _json_unpack(blob)
            result.append(item if table else compact_analyst_sample(item))
            last = int(ts)
        return result, ('INDEXED' if table_name == 'analyst_samples' else 'EXISTING_FRAMES')

    def amt_level_trail(self) -> List[Dict[str, Any]]:
        rows = self.conn.execute("SELECT payload FROM amt_level_trail ORDER BY ts").fetchall()
        return [_json_unpack(x[0]) for x in rows]

    def chart_bars(self, interval_ms: int) -> List[Dict[str, Any]]:
        if int(interval_ms) not in (60000, 300000):
            return []
        rows = self.conn.execute(
            'SELECT available_ts,payload FROM chart_bars WHERE interval_ms=? ORDER BY start_ts',
            (int(interval_ms),),
        ).fetchall()
        return [{**_json_unpack(blob), 'available_ts_ms': int(ts)} for ts, blob in rows]

    def events(self, until_ts: Optional[int] = None) -> List[Dict[str, Any]]:
        if until_ts is None:
            rows = self.conn.execute("SELECT payload FROM events ORDER BY ts,id").fetchall()
        else:
            rows = self.conn.execute("SELECT payload FROM events WHERE ts<=? ORDER BY ts,id", (int(until_ts),)).fetchall()
        return [_json_unpack(row[0]) for row in rows]

    def all_events(self) -> List[Dict[str, Any]]:
        return self.events(None)

    def next_event_ts(self, ts: int, direction: int = 1) -> Optional[int]:
        if direction >= 1:
            row = self.conn.execute("SELECT ts FROM events WHERE ts>? ORDER BY ts,id LIMIT 1", (int(ts),)).fetchone()
        else:
            row = self.conn.execute("SELECT ts FROM events WHERE ts<? ORDER BY ts DESC,id DESC LIMIT 1", (int(ts),)).fetchone()
        return int(row[0]) if row else None
