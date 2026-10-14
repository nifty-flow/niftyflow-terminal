"""Phase 6: causal aggregation of *displayed* multi-level liquidity zones.

Not a trade signal, actual execution, true absorption, or guaranteed support/resistance.
Inputs must be current active liquidity-lifecycle rows (not ranked/top-N snapshots).
Regions are observational, have stable *in-process* IDs only while underlying
constituent zone IDs overlap, and expire as constituent lifecycles disappear.
"""
from __future__ import annotations

import math
import threading
from collections import Counter
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Mapping, Iterable
from zoneinfo import ZoneInfo

IST = ZoneInfo("Asia/Kolkata")
ENGINE_VERSION = "NIFTYFlow-Major-Liquidity-Aggregation-V1"
SCHEMA_VERSION = "NIFTYFlow-MajorLiquidity-V1"


def _num(x: Any) -> float | None:
    try:
        v = float(x)
        return v if math.isfinite(v) else None
    except (TypeError, ValueError, OverflowError):
        return None


@dataclass(frozen=True)
class MajorLiquidityConfig:
    tick_size: float = 0.05
    merge_gap_ticks: int = 10           # 0.50 NIFTY points
    max_span_ticks: int = 30            # 1.50 NIFTY points, prevents chaining
    min_major_members: int = 2
    min_major_score: float = 70.0
    min_member_qty_fraction: float = 0.10   # prevent token neighboring levels
    max_input_zones: int = 1500
    max_output_regions: int = 30
    max_age_ms: int = 2500

    def __post_init__(self) -> None:
        if self.tick_size <= 0 or not math.isfinite(self.tick_size):
            raise ValueError("tick_size must be finite and > 0")
        if self.merge_gap_ticks < 0 or self.max_span_ticks < self.merge_gap_ticks:
            raise ValueError("invalid merge gap/span")
        if self.min_major_members < 2 or not 0 <= self.min_major_score <= 100 or not 0 < self.min_member_qty_fraction <= .5:
            raise ValueError("invalid major-region evidence thresholds")
        if self.max_input_zones < 1 or self.max_output_regions < 1 or self.max_age_ms < 1:
            raise ValueError("invalid bounded-memory/staleness limits")


class MajorLiquidityZoneEngineV1:
    def __init__(self, config: MajorLiquidityConfig | None = None):
        self.config = config or MajorLiquidityConfig()
        self.lock = threading.RLock()
        self._last_ts: int | None = None
        self._day = None
        self._next_id = 1
        self._previous: list[dict[str, Any]] = []
        self._latest: dict[str, Any] | None = None
        self._stats: Counter = Counter()

    def _price_tick(self, price: float) -> int:
        return int(math.floor(price / self.config.tick_size + 0.5))

    def update(self, rows: Iterable[Mapping[str, Any]], *, timestamp_ms: int,
               reference_price: float | None = None, source_complete: bool = True) -> dict[str, Any]:
        """Consume one full, timestamped active-lifecycle view.

        Equal-timestamp updates are allowed (e.g. price and flow at one tick);
        backwards updates cannot rewind the state. `source_complete=False`
        prohibits declaring any region major from a truncated source.
        """
        ts = int(timestamp_ms)
        with self.lock:
            if self._last_ts is not None and ts < self._last_ts:
                self._stats["out_of_order_ignored"] += 1
                return self.snapshot(self._last_ts)
            day = datetime.fromtimestamp(ts / 1000, IST).date()
            if day != self._day:
                self._day = day
                self._previous = []
                self._latest = None
                self._stats["session_resets"] += 1
            price = _num(reference_price)
            # ID-bound deduplication; same displayed lifecycle must not be counted twice.
            indexed: dict[tuple[str, int], dict[str, Any]] = {}
            total_input = 0
            for raw in rows:
                total_input += 1
                if total_input > self.config.max_input_zones:
                    source_complete = False
                    break
                if not isinstance(raw, Mapping):
                    continue
                side = str(raw.get("side", "")).upper()
                state = str(raw.get("state", "")).upper()
                p = _num(raw.get("price"))
                qty = _num(raw.get("current_qty"))
                score = _num(raw.get("score"))
                try:
                    zone_id = int(raw.get("zone_id"))
                except (TypeError, ValueError, OverflowError):
                    continue
                if side not in ("BID", "ASK") or state not in ("DEVELOPING", "STRONG"):
                    continue
                if p is None or qty is None or qty <= 0 or score is None or not 0 <= score <= 100:
                    continue
                ticks = self._price_tick(p)
                indexed[(side, zone_id)] = {
                    "zone_id": zone_id, "side": side, "state": state,
                    "price": ticks * self.config.tick_size, "tick": ticks,
                    "current_qty": qty, "score": score,
                    "persistence_ms": max(0.0, _num(raw.get("persistence_ms")) or 0.0),
                    "replenishment_cycles": max(0, int(_num(raw.get("replenishment_cycles")) or 0)),
                    "interactions": max(0, int(_num(raw.get("interactions")) or 0)),
                }
            grouped = []
            for side in ("BID", "ASK"):
                ordered = sorted((z for z in indexed.values() if z["side"] == side),
                                 key=lambda z: (z["tick"], z["zone_id"]))
                batches: list[list[dict[str, Any]]] = []
                for zone in ordered:
                    if batches and zone["tick"] - batches[-1][-1]["tick"] <= self.config.merge_gap_ticks \
                            and zone["tick"] - batches[-1][0]["tick"] <= self.config.max_span_ticks:
                        batches[-1].append(zone)
                    else:
                        batches.append([zone])
                for batch in batches:
                    low, high = batch[0]["tick"], batch[-1]["tick"]
                    total_qty = sum(z["current_qty"] for z in batch)
                    mean_score = sum(z["score"] * z["current_qty"] for z in batch) / total_qty
                    strong_count = sum(z["state"] == "STRONG" for z in batch)
                    ids = sorted(z["zone_id"] for z in batch)
                    distinct_ticks = len({z["tick"] for z in batch})
                    credible_members = sum(z["current_qty"] / total_qty >= self.config.min_member_qty_fraction
                                           for z in batch)
                    major = (source_complete and distinct_ticks >= 2
                             and credible_members >= self.config.min_major_members
                             and strong_count >= 1 and mean_score >= self.config.min_major_score)
                    center_tick = sum(z["tick"] * z["current_qty"] for z in batch) / total_qty
                    grouped.append({
                        "side": side, "lower_price": round(low * self.config.tick_size, 5),
                        "upper_price": round(high * self.config.tick_size, 5),
                        "center_price": round(center_tick * self.config.tick_size, 5),
                        "width_ticks": high - low, "member_count": len(batch),
                        "strong_member_count": strong_count, "member_zone_ids": ids,
                        "distinct_price_levels": distinct_ticks, "meaningful_member_count": credible_members,
                        "displayed_qty": round(total_qty, 3),
                        "weighted_zone_score": round(mean_score, 2),
                        "max_zone_score": round(max(z["score"] for z in batch), 2),
                        "max_persistence_ms": round(max(z["persistence_ms"] for z in batch), 1),
                        "replenishment_cycles_sum": sum(z["replenishment_cycles"] for z in batch),
                        "interactions_sum": sum(z["interactions"] for z in batch),
                        "classification": "MAJOR_CANDIDATE" if major else "OBSERVED_CLUSTER",
                        "major_candidate": bool(major),
                        "evidence_only": True,
                        "distance_ticks": round(abs(center_tick - (price / self.config.tick_size)), 2) if price is not None else None,
                    })
            # Stable IDs require shared constituent *lifecycle* IDs, not matching prices.
            # Greedy one-to-one assignment ensures a split cannot reuse one previous ID twice.
            possibilities: list[tuple[int, float, int, int]] = []
            for i, region in enumerate(grouped):
                current = set(region["member_zone_ids"])
                for j, previous in enumerate(self._previous):
                    if previous["side"] != region["side"]:
                        continue
                    overlap = len(current.intersection(previous["member_zone_ids"]))
                    if overlap:
                        distance = abs(region["center_price"] - previous["center_price"])
                        possibilities.append((-overlap, distance, i, j))
            assignments: dict[int, int] = {}
            seen_old: set[int] = set()
            for _overlap, _distance, i, j in sorted(possibilities):
                if i not in assignments and j not in seen_old:
                    assignments[i] = self._previous[j]["region_id"]
                    seen_old.add(j)
            for i, region in enumerate(grouped):
                if i in assignments:
                    region["region_id"] = assignments[i]
                else:
                    region["region_id"] = self._next_id
                    self._next_id += 1
            # Only rank or cap the presentation; retain all regions for next ID matching.
            self._previous = grouped
            regions = sorted(grouped, key=lambda r: (
                not r["major_candidate"],
                -r["weighted_zone_score"],
                -r["strong_member_count"],
                r["distance_ticks"] if r["distance_ticks"] is not None else float("inf"),
                r["side"], r["lower_price"],
            ))
            major_count = sum(r["major_candidate"] for r in grouped)
            flags: list[str] = []
            if not source_complete:
                flags.append("INCOMPLETE_LIQUIDITY_SOURCE")
            if not indexed:
                flags.append("NO_ACTIVE_QUALIFYING_LEVELS")
            if len(regions) > self.config.max_output_regions:
                flags.append("DISPLAY_REGIONS_TRUNCATED")
            self._last_ts = ts
            # Do not let the presentation cap hide setup-relevant candidates.
            # Keep this separate, bounded and flag incompleteness explicitly.
            setup_candidates = [dict(r) for r in regions if r["major_candidate"]]
            setup_candidates_complete = len(setup_candidates) <= 64
            if not setup_candidates_complete:
                flags.append("SETUP_CANDIDATES_TRUNCATED")
            self._latest = {
                "type": "major_liquidity_zones", "engine_version": ENGINE_VERSION,
                "schema_version": SCHEMA_VERSION, "timestamp_ms": ts,
                "available": bool(indexed) and source_complete, "status": "AVAILABLE" if indexed and source_complete else "DEGRADED",
                "source_zone_count": total_input, "eligible_zone_count": len(indexed),
                "region_count": len(grouped), "major_candidate_count": major_count,
                "regions": regions[:self.config.max_output_regions],
                "setup_candidate_regions": setup_candidates[:64],
                "setup_candidates_complete": setup_candidates_complete,
                "data_quality": {"flags": flags, "source_complete": source_complete,
                                 "output_truncated": len(regions) > self.config.max_output_regions},
                "interpretation": "Displayed multi-level liquidity observations only; not guaranteed support/resistance, execution, or trade signals",
            }
            self._stats["updates"] += 1
            return self.snapshot(ts)

    def snapshot(self, as_of_ms: int | None = None) -> dict[str, Any]:
        with self.lock:
            if self._latest is None:
                return {"type": "major_liquidity_zones", "schema_version": SCHEMA_VERSION,
                        "engine_version": ENGINE_VERSION, "available": False, "status": "NO_SESSION_DATA",
                        "regions": [], "major_candidate_count": 0,
                        "data_quality": {"flags": ["NO_SESSION_DATA"], "source_complete": False}}
            result = {**self._latest, "regions": [dict(r) for r in self._latest["regions"]],
                      "setup_candidate_regions": [dict(r) for r in self._latest.get("setup_candidate_regions", [])],
                      "data_quality": dict(self._latest["data_quality"])}
            if as_of_ms is not None:
                age = int(as_of_ms) - result["timestamp_ms"]
                if age < 0:
                    return {"type": "major_liquidity_zones", "schema_version": SCHEMA_VERSION,
                            "engine_version": ENGINE_VERSION, "available": False, "status": "FUTURE_SOURCE_HIDDEN",
                            "regions": [], "major_candidate_count": 0,
                            "data_quality": {"flags": ["FUTURE_SOURCE_HIDDEN"], "source_complete": False}}
                if age > self.config.max_age_ms:
                    result["available"] = False
                    result["status"] = "STALE"
                    result["data_quality"]["flags"] = list(result["data_quality"]["flags"]) + ["MAJOR_LIQUIDITY_STALE"]
                result["age_ms"] = age
            return result

    def health(self) -> dict[str, Any]:
        with self.lock:
            return {"engine_version": ENGINE_VERSION, "schema_version": SCHEMA_VERSION,
                    "last_input_ts_ms": self._last_ts, "next_region_id": self._next_id,
                    "stats": dict(self._stats), "status": self._latest["status"] if self._latest else "NO_SESSION_DATA",
                    "region_count": self._latest["region_count"] if self._latest else 0,
                    "major_candidate_count": self._latest["major_candidate_count"] if self._latest else 0}
