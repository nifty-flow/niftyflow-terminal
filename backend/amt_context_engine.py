"""NIFTYFlow AMT / 5-minute Context Engine V1.

The engine builds deterministic 5-minute futures-LTP bars and a developing
volume-at-price proxy from increments in the broker's cumulative futures
volume. Since a packet's aggregate volume increment is assigned to that
packet's LTP, profile levels are an approximation, not exchange-native
trade-by-trade volume-at-price or footprint data.

No signal, order recommendation, or profitability claim is generated here.
"""
from __future__ import annotations

import json
import math
import os
import threading
from collections import deque
from dataclasses import asdict, dataclass
from datetime import date, datetime, time as dt_time, timedelta, timezone
from pathlib import Path
from typing import Any, Mapping, Optional
from zoneinfo import ZoneInfo

AMT_ENGINE_VERSION = "NIFTYFlow-AMT-5M-Context-Engine-V1.0.2-PreviousSessionLineageV1"
AMT_SCHEMA_VERSION = "NIFTYFlow-AMT5M-V1"
IST = ZoneInfo("Asia/Kolkata")


def _num(value: Any) -> Optional[float]:
    try:
        if value is None:
            return None
        out = float(value)
        return out if math.isfinite(out) else None
    except (TypeError, ValueError, OverflowError):
        return None


def _int(value: Any) -> Optional[int]:
    n = _num(value)
    return int(n) if n is not None else None


def _round(value: Optional[float], digits: int = 4) -> Optional[float]:
    return round(float(value), digits) if value is not None and math.isfinite(value) else None


def _ms(dt: datetime) -> int:
    return int(dt.timestamp() * 1000)


def _time_str(value: str, name: str) -> dt_time:
    try:
        h, m = (int(x) for x in value.split(":", 1))
        return dt_time(hour=h, minute=m)
    except Exception as exc:
        raise ValueError(f"{name} must be HH:MM") from exc


@dataclass(frozen=True)
class AMTContextConfig:
    tick_size: float = 0.05
    bar_interval_minutes: int = 5
    profile_bin_size_points: float = 0.25
    value_area_fraction: float = 0.70
    initial_balance_minutes: int = 60
    opening_drive_minutes: int = 30
    acceptance_bars: int = 2
    minimum_bars_for_state: int = 3
    migration_neutral_bins: int = 2
    session_open: str = "09:15"
    session_close: str = "15:30"
    profile_refresh_ms: int = 1000
    max_completed_bars: int = 100

    def __post_init__(self) -> None:
        if self.tick_size <= 0 or self.profile_bin_size_points <= 0:
            raise ValueError("tick_size and profile_bin_size_points must be positive")
        if self.bar_interval_minutes < 1:
            raise ValueError("bar_interval_minutes must be >= 1")
        if not 0.5 <= self.value_area_fraction <= 0.95:
            raise ValueError("value_area_fraction must be between 0.5 and 0.95")
        if self.initial_balance_minutes < self.bar_interval_minutes:
            raise ValueError("initial_balance_minutes must be >= bar_interval_minutes")
        if self.acceptance_bars < 2:
            raise ValueError("acceptance_bars must be >= 2")
        if self.minimum_bars_for_state < 1:
            raise ValueError("minimum_bars_for_state must be >= 1")
        if self.profile_refresh_ms < 0:
            raise ValueError("profile_refresh_ms must be >= 0")
        _time_str(self.session_open, "session_open")
        _time_str(self.session_close, "session_close")
        if _time_str(self.session_close, "session_close") <= _time_str(self.session_open, "session_open"):
            raise ValueError("session_close must be after session_open")


class AMTContextEngineV1:
    """Causal, session-aware 5-minute AMT context engine.

    ``on_trade`` consumes normalized TradeEngine packets (ts/ltp/volume_delta).
    A 5-minute candle is only put in ``completed_bars`` after a packet from a
    later interval or after a packet confirms the configured session close.
    The partial current bar is always explicitly marked incomplete.

    ``state_path`` is for the live engine only. Replay should instantiate the
    engine without persistence so historical context cannot inherit live state.
    """

    def __init__(
        self,
        config: Optional[AMTContextConfig] = None,
        *,
        state_path: Optional[Path] = None,
        approximate_profile: bool = False,
        evaluation_mode: Optional[str] = None,
    ) -> None:
        self.config = config or AMTContextConfig()
        self.state_path = Path(state_path) if state_path is not None else None
        self.approximate_profile = bool(approximate_profile)
        if evaluation_mode not in (None, 'LIVE_PAPER_RESEARCH') or (evaluation_mode and not approximate_profile):
            raise ValueError('unsupported approximate profile mode')
        self.evaluation_mode = evaluation_mode or ('REPLAY_ONLY' if approximate_profile else 'STRICT')
        self._lock = threading.RLock()
        self._stats: dict[str, int] = {
            "trade_packets": 0,
            "out_of_order_ignored": 0,
            "outside_session_ignored": 0,
            "profile_volume_updates": 0,
            "bars_closed": 0,
            "session_rollovers": 0,
            "state_persist_writes": 0,
            "state_persist_errors": 0,
        }
        self._previous_session: Optional[dict[str, Any]] = None
        self._reset_current_session()
        self._last_input_ts: Optional[int] = None
        self._profile_cache: dict[str, Any] = {}
        self._profile_dirty = True
        self._last_profile_calc_ts: Optional[int] = None
        if self.state_path is not None:
            self._load_state()

    def _reset_current_session(self) -> None:
        self._volume_reasons: set[str] = set()
        self._quality_diagnostics: dict[str, Any] = {}
        self._session_date: Optional[str] = None
        self._session_open_ts: Optional[int] = None
        self._session_close_ts: Optional[int] = None
        self._session_open_price: Optional[float] = None
        self._first_trade_ts: Optional[int] = None
        self._session_high: Optional[float] = None
        self._session_low: Optional[float] = None
        self._last_price: Optional[float] = None
        self._last_trade_ts: Optional[int] = None
        self._current_bar: Optional[dict[str, Any]] = None
        self._completed_bars: deque[dict[str, Any]] = deque(maxlen=self.config.max_completed_bars)
        self._profile: dict[int, float] = {}
        self._profile_total_volume = 0.0
        self._vwap_pv = 0.0
        self._vwap_volume = 0.0
        self._ib_high: Optional[float] = None
        self._ib_low: Optional[float] = None
        self._ib_complete = False
        self._largest_packet_gap_ms = 0
        self._session_closed = False
        self._profile_cache = {}
        self._profile_dirty = True
        self._last_profile_calc_ts = None

    def _load_state(self) -> None:
        path = self.state_path
        if path is None or not path.exists():
            return
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
            if payload.get("schema_version") != AMT_SCHEMA_VERSION:
                return
            with self._lock:
                self._previous_session = payload.get("previous_session")
                cur = payload.get("current_session") or {}
                if not cur:
                    self._last_input_ts = _int(payload.get("last_input_ts"))
                    return
                self._session_date = cur.get("session_date")
                self._volume_reasons = set(cur.get("volume_reasons", []))
                if "volume_reasons" not in cur:
                    self._volume_reasons.add('LEGACY_CHECKPOINT_VOLUME_LINEAGE_UNKNOWN')
                self._session_open_ts = _int(cur.get("session_open_ts"))
                self._session_close_ts = _int(cur.get("session_close_ts"))
                self._session_open_price = _num(cur.get("session_open_price"))
                self._first_trade_ts = _int(cur.get("first_trade_ts"))
                self._session_high = _num(cur.get("session_high"))
                self._session_low = _num(cur.get("session_low"))
                self._last_price = _num(cur.get("last_price"))
                self._last_trade_ts = _int(cur.get("last_trade_ts"))
                self._last_input_ts = _int(payload.get("last_input_ts"))
                self._current_bar = cur.get("current_bar")
                self._completed_bars = deque(cur.get("completed_bars", []), maxlen=self.config.max_completed_bars)
                self._profile = {int(k): float(v) for k, v in (cur.get("profile") or {}).items() if _num(v) is not None and float(v) > 0}
                self._profile_total_volume = float(cur.get("profile_total_volume") or 0.0)
                self._vwap_pv = float(cur.get("vwap_pv") or 0.0)
                self._vwap_volume = float(cur.get("vwap_volume") or 0.0)
                self._ib_high = _num(cur.get("ib_high"))
                self._ib_low = _num(cur.get("ib_low"))
                self._ib_complete = bool(cur.get("ib_complete", False))
                self._largest_packet_gap_ms = int(cur.get("largest_packet_gap_ms") or 0)
                self._session_closed = bool(cur.get("session_closed", False))
                self._profile_dirty = True
        except (OSError, ValueError, TypeError, json.JSONDecodeError):
            # Corrupt/stale cache must never prevent the live service starting.
            self._stats["state_persist_errors"] += 1

    def _serializable_state(self) -> dict[str, Any]:
        current = None
        if self._session_date:
            current = {
                "volume_reasons": sorted(self._volume_reasons),
                "session_date": self._session_date,
                "session_open_ts": self._session_open_ts,
                "session_close_ts": self._session_close_ts,
                "session_open_price": self._session_open_price,
                "first_trade_ts": self._first_trade_ts,
                "session_high": self._session_high,
                "session_low": self._session_low,
                "last_price": self._last_price,
                "last_trade_ts": self._last_trade_ts,
                "current_bar": self._current_bar,
                "completed_bars": list(self._completed_bars),
                "profile": {str(k): v for k, v in self._profile.items()},
                "profile_total_volume": self._profile_total_volume,
                "vwap_pv": self._vwap_pv,
                "vwap_volume": self._vwap_volume,
                "ib_high": self._ib_high,
                "ib_low": self._ib_low,
                "ib_complete": self._ib_complete,
                "largest_packet_gap_ms": self._largest_packet_gap_ms,
                "session_closed": self._session_closed,
            }
        return {
            "schema_version": AMT_SCHEMA_VERSION,
            "engine_version": AMT_ENGINE_VERSION,
            "last_input_ts": self._last_input_ts,
            "previous_session": self._previous_session,
            "current_session": current,
        }

    def _persist(self) -> None:
        if self.state_path is None:
            return
        try:
            self.state_path.parent.mkdir(parents=True, exist_ok=True)
            tmp = self.state_path.with_suffix(self.state_path.suffix + ".tmp")
            tmp.write_text(json.dumps(self._serializable_state(), separators=(",", ":")), encoding="utf-8")
            os.replace(tmp, self.state_path)
            self._stats["state_persist_writes"] += 1
        except OSError:
            self._stats["state_persist_errors"] += 1

    def _day_boundary(self, day: date) -> tuple[int, int]:
        opening = _ms(datetime.combine(day, _time_str(self.config.session_open, "session_open"), tzinfo=IST))
        closing = _ms(datetime.combine(day, _time_str(self.config.session_close, "session_close"), tzinfo=IST))
        return opening, closing

    def _start_session(self, day: date) -> None:
        self._reset_current_session()
        self._session_date = day.isoformat()
        self._session_open_ts, self._session_close_ts = self._day_boundary(day)

    def _close_current_bar(self, *, reason: str, close_ts: int) -> bool:
        if not self._current_bar:
            return False
        bar = dict(self._current_bar)
        if bar.get("closed"):
            self._current_bar = None
            return False
        bar["closed"] = True
        bar["close_reason"] = reason
        bar["closed_at_ms"] = int(close_ts)
        profile = self._calculate_profile(int(close_ts), force=True)
        bar["developing_vpoc"] = profile.get("vpoc")
        bar["developing_vah"] = profile.get("vah")
        bar["developing_val"] = profile.get("val")
        bar["developing_vwap"] = profile.get("vwap")
        bar["developing_profile_volume"] = profile.get("profile_volume")
        self._completed_bars.append(bar)
        self._stats["bars_closed"] += 1
        self._current_bar = None
        return True

    def _session_summary(self, *, close_ts: int, reason: str) -> Optional[dict[str, Any]]:
        if not self._session_date:
            return None
        profile = self._calculate_profile(close_ts, force=True)
        first_lag = (self._first_trade_ts - self._session_open_ts) if self._first_trade_ts is not None and self._session_open_ts is not None else None
        close_lag = (self._session_close_ts - self._last_trade_ts) if self._last_trade_ts is not None and self._session_close_ts is not None else None
        coverage_complete = not self._volume_reasons and (
            first_lag is not None and first_lag <= 120_000
            and close_lag is not None and 0 <= close_lag <= 120_000
            and self._largest_packet_gap_ms <= 120_000
            and self._ib_high is not None and self._ib_low is not None
        )
        return {
            "session_date": self._session_date,
            "coverage_status": "COMPLETE" if coverage_complete else "PARTIAL",
            "volume_status": "UNKNOWN" if self._volume_reasons else "CONSISTENT",
            "volume_reasons": sorted(self._volume_reasons),
            "first_trade_lag_ms": first_lag,
            "last_trade_lag_ms": close_lag,
            "largest_packet_gap_ms": self._largest_packet_gap_ms,
            "session_open": self._session_open_price,
            "session_high": self._session_high,
            "session_low": self._session_low,
            "session_close": self._last_price,
            "vpoc": profile.get("vpoc"),
            "vah": profile.get("vah"),
            "val": profile.get("val"),
            "vwap": profile.get("vwap"),
            "value_area_width": profile.get("value_area_width"),
            "profile_volume": profile.get("profile_volume"),
            "completed_bar_count": len(self._completed_bars),
            "initial_balance_high": self._ib_high,
            "initial_balance_low": self._ib_low,
            "close_reason": reason,
            "profile_method": "FUTURES_CUMULATIVE_VOLUME_INCREMENT_ALLOCATED_TO_PACKET_LTP",
        }

    def _roll_session(self, timestamp_ms: int, reason: str) -> None:
        if self._session_date:
            self._close_current_bar(reason=reason, close_ts=timestamp_ms)
            self._previous_session = self._session_summary(close_ts=timestamp_ms, reason=reason)
            self._stats["session_rollovers"] += 1
        self._reset_current_session()
        self._last_input_ts = timestamp_ms
        self._persist()

    def _profile_bin(self, price: float) -> int:
        return int(math.floor(price / self.config.profile_bin_size_points + 1e-9))

    def _profile_price(self, bin_index: int) -> float:
        return (bin_index + 0.5) * self.config.profile_bin_size_points

    def _calculate_profile(self, timestamp_ms: int, *, force: bool = False) -> dict[str, Any]:
        if self._volume_reasons and not self.approximate_profile:
            return {"vpoc": None, "vah": None, "val": None, "vwap": None,
                    "profile_volume": _round(self._profile_total_volume),
                    "value_area_width": None, "profile_price_levels": len(self._profile)}
        dirty_due = self._profile_dirty and (
            force
            or self._last_profile_calc_ts is None
            or timestamp_ms - self._last_profile_calc_ts >= self.config.profile_refresh_ms
        )
        if not dirty_due:
            return dict(self._profile_cache)
        if self._profile_total_volume <= 0 or not self._profile:
            stats = {
                "vpoc": None, "vah": None, "val": None, "vwap": None,
                "profile_volume": _round(self._profile_total_volume),
                "value_area_width": None, "profile_price_levels": len(self._profile),
                "value_area_fraction": self.config.value_area_fraction,
            }
        else:
            min_idx, max_idx = min(self._profile), max(self._profile)
            # Fill absent bins during value-area expansion so VA remains contiguous.
            lo = hi = max(self._profile, key=lambda k: (self._profile[k], -k))
            accumulated = self._profile.get(lo, 0.0)
            target = self._profile_total_volume * self.config.value_area_fraction
            while accumulated < target and (lo > min_idx or hi < max_idx):
                down = self._profile.get(lo - 1, 0.0) if lo > min_idx else -1.0
                up = self._profile.get(hi + 1, 0.0) if hi < max_idx else -1.0
                # Choose the larger adjacent volume. Exact ties expand upward,
                # making the value-area calculation deterministic.
                if up >= down and hi < max_idx:
                    hi += 1
                    accumulated += max(0.0, up)
                elif lo > min_idx:
                    lo -= 1
                    accumulated += max(0.0, down)
                else:
                    break
            vpoc = self._profile_price(max(self._profile, key=lambda k: (self._profile[k], -k)))
            val, vah = self._profile_price(lo), self._profile_price(hi)
            vwap = self._vwap_pv / self._vwap_volume if self._vwap_volume > 0 else None
            stats = {
                "vpoc": _round(vpoc), "vah": _round(vah), "val": _round(val),
                "vwap": _round(vwap), "profile_volume": _round(self._profile_total_volume),
                "value_area_width": _round(vah - val),
                "profile_price_levels": len(self._profile),
                "value_area_fraction": self.config.value_area_fraction,
            }
        self._profile_cache = stats
        self._profile_dirty = False
        self._last_profile_calc_ts = timestamp_ms
        return dict(stats)

    @staticmethod
    def _relative_location(price: Optional[float], vah: Optional[float], val: Optional[float]) -> str:
        if price is None or vah is None or val is None:
            return "UNKNOWN"
        if price > vah:
            return "ABOVE_VALUE"
        if price < val:
            return "BELOW_VALUE"
        return "IN_VALUE"

    def _previous_session_usable(self) -> bool:
        """Require the retained lineage contract, independently of current state.

        Internal consistency is necessary, not independent receipt/source
        certification. Legacy summaries remain diagnostic values only.
        """
        previous = self._previous_session
        return bool(isinstance(previous, Mapping)
                    and previous.get("coverage_status") == "COMPLETE"
                    and previous.get("volume_status") == "CONSISTENT"
                    and isinstance(previous.get("volume_reasons"), list)
                    and not previous["volume_reasons"])

    def _opening_location(self) -> str:
        if self._session_open_price is None or not self._previous_session:
            return "UNKNOWN"
        prev = self._previous_session
        if not self._previous_session_usable():
            return "UNKNOWN"
        return self._relative_location(self._session_open_price, _num(prev.get("vah")), _num(prev.get("val")))

    def _classify_auction(
        self,
        timestamp_ms: int,
        profile: Mapping[str, Any],
        current_value_location: str,
    ) -> tuple[str, str, list[str]]:
        bars = list(self._completed_bars)
        prev = self._previous_session or {}
        if not self._previous_session_usable():
            prev = {}
        reasons: list[str] = []
        if not bars:
            return "DEVELOPING", "WAITING_FOR_FIRST_COMPLETED_5M_BAR", ["NO_COMPLETED_5M_BAR"]
        last = bars[-1]
        prev_bar = bars[-2] if len(bars) >= 2 else None
        px = self._last_price
        vah, val = _num(prev.get("vah")), _num(prev.get("val"))
        prev_high, prev_low = _num(prev.get("session_high")), _num(prev.get("session_low"))
        close = _num(last.get("close"))
        high = _num(last.get("high"))
        low = _num(last.get("low"))
        prev_close = _num(prev_bar.get("close")) if prev_bar else None

        if self._previous_session:
            failed_up = prev_high is not None and high is not None and close is not None and high > prev_high and close <= prev_high
            failed_dn = prev_low is not None and low is not None and close is not None and low < prev_low and close >= prev_low
            if failed_up or failed_dn:
                return "FAILED_BREAKOUT", "A completed 5-minute bar extended beyond a prior-session extreme and closed back across it", ["PRIOR_EXTREME_PROBE", "CLOSE_BACK_INSIDE"]

            reject_up = vah is not None and val is not None and high is not None and close is not None and high >= vah and val <= close < vah
            reject_dn = vah is not None and val is not None and low is not None and close is not None and low <= val and val < close <= vah
            if reject_up or reject_dn:
                return "VALUE_REJECTION", "A completed 5-minute bar probed a prior value boundary and closed back inside prior value", ["PRIOR_VALUE_BOUNDARY_PROBE", "CLOSE_BACK_IN_VALUE"]

            needed = self.config.acceptance_bars
            if len(bars) >= needed and vah is not None and val is not None:
                last_n = bars[-needed:]
                closes = [_num(b.get("close")) for b in last_n]
                if all(x is not None and x > vah for x in closes):
                    return "VALUE_ACCEPTANCE", f"{needed} completed closes above prior VAH", ["CONSECUTIVE_CLOSES_ABOVE_PRIOR_VALUE"]
                if all(x is not None and x < val for x in closes):
                    return "VALUE_ACCEPTANCE", f"{needed} completed closes below prior VAL", ["CONSECUTIVE_CLOSES_BELOW_PRIOR_VALUE"]

            if close is not None and prev_high is not None and close > prev_high:
                return "BREAKOUT", "Last completed 5-minute close is above the prior-session high", ["CLOSE_ABOVE_PRIOR_HIGH"]
            if close is not None and prev_low is not None and close < prev_low:
                return "BREAKOUT", "Last completed 5-minute close is below the prior-session low", ["CLOSE_BELOW_PRIOR_LOW"]

            if prev_bar and close is not None and prev_close is not None and vah is not None and val is not None:
                prev_outside = prev_close > vah or prev_close < val
                now_inside = val <= close <= vah
                if prev_outside and now_inside:
                    return "RESPONSIVE_MOVE", "A completed close returned into prior value after the previous close was outside it", ["RETURN_TO_PRIOR_VALUE"]

        # Opening drive is a time-limited descriptive state, not a prediction.
        if self._session_open_ts is not None and self._session_open_price is not None:
            elapsed_min = max(0.0, (timestamp_ms - self._session_open_ts) / 60000.0)
            if elapsed_min <= self.config.opening_drive_minutes and len(bars) >= 2 and px is not None:
                net_move = px - self._session_open_price
                session_range = max(0.0, (self._session_high or px) - (self._session_low or px))
                last_two = bars[-2:]
                same_up = all((_num(b.get("close")) or -math.inf) >= (_num(b.get("open")) or math.inf) for b in last_two)
                same_dn = all((_num(b.get("close")) or math.inf) <= (_num(b.get("open")) or -math.inf) for b in last_two)
                if session_range > 0 and abs(net_move) >= max(session_range * 0.60, self.config.profile_bin_size_points * 8):
                    if net_move > 0 and same_up:
                        return "OPENING_DRIVE", "Early-session upward displacement with two upward-closing completed bars", ["EARLY_SESSION", "DIRECTIONAL_BAR_SEQUENCE"]
                    if net_move < 0 and same_dn:
                        return "OPENING_DRIVE", "Early-session downward displacement with two downward-closing completed bars", ["EARLY_SESSION", "DIRECTIONAL_BAR_SEQUENCE"]

        # VPOC migration is measured against the previous session's VPOC.
        vpoc = _num(profile.get("vpoc"))
        prev_vpoc = _num(prev.get("vpoc"))
        migration_points = vpoc - prev_vpoc if vpoc is not None and prev_vpoc is not None else None
        migration_threshold = self.config.profile_bin_size_points * self.config.migration_neutral_bins
        migration_dir = "UP" if migration_points is not None and migration_points > migration_threshold else "DOWN" if migration_points is not None and migration_points < -migration_threshold else "NEUTRAL" if migration_points is not None else "UNKNOWN"

        if len(bars) >= 3:
            last3 = bars[-3:]
            closes = [_num(b.get("close")) for b in last3]
            pocs = [_num(b.get("developing_vpoc")) for b in last3]
            if all(x is not None for x in closes) and all(closes[i] < closes[i + 1] for i in range(2)) and migration_dir == "UP" and current_value_location == "ABOVE_VALUE":
                return "TRENDING", "Three rising completed closes with VPOC above prior-session VPOC", ["RISING_CLOSES", "VPOC_MIGRATION_UP"]
            if all(x is not None for x in closes) and all(closes[i] > closes[i + 1] for i in range(2)) and migration_dir == "DOWN" and current_value_location == "BELOW_VALUE":
                return "TRENDING", "Three falling completed closes with VPOC below prior-session VPOC", ["FALLING_CLOSES", "VPOC_MIGRATION_DOWN"]

        if self._previous_session and current_value_location in {"ABOVE_VALUE", "BELOW_VALUE"} and migration_dir in {"UP", "DOWN"}:
            aligned = (current_value_location == "ABOVE_VALUE" and migration_dir == "UP") or (current_value_location == "BELOW_VALUE" and migration_dir == "DOWN")
            if aligned:
                return "INITIATIVE_MOVE", "Price is outside prior value and developing VPOC migration is directionally aligned", ["OUTSIDE_PRIOR_VALUE", f"VPOC_MIGRATION_{migration_dir}"]

        vwap = _num(profile.get("vwap"))
        last_bars = bars[-8:]
        crosses = 0
        signs: list[int] = []
        if vwap is not None:
            for bar in last_bars:
                c = _num(bar.get("close"))
                vw = _num(bar.get("developing_vwap"))
                if c is not None and vw is not None:
                    signs.append(1 if c > vw else -1 if c < vw else 0)
            crosses = sum(1 for a, b in zip(signs, signs[1:]) if a * b < 0)
        if len(bars) >= 4 and crosses >= 2 and current_value_location == "IN_VALUE":
            return "ROTATION", f"{crosses} close/VWAP side changes in the last {len(last_bars)} bars while price is in developing value", ["VWAP_ROTATION", "IN_DEVELOPING_VALUE"]

        if len(bars) >= 6 and current_value_location == "IN_VALUE":
            close_values = [float(x) for x in (_num(b.get("close")) for b in bars[-6:]) if x is not None]
            if close_values and max(close_values) - min(close_values) <= max((_num(profile.get("value_area_width")) or 0) * 1.5, self.config.profile_bin_size_points * 8):
                return "BALANCE", "Recent completed closes remain within a relatively compact developing value region", ["COMPACT_CLOSE_RANGE", "IN_DEVELOPING_VALUE"]

        if len(bars) < self.config.minimum_bars_for_state:
            return "DEVELOPING", f"Only {len(bars)} completed 5-minute bars available", ["INSUFFICIENT_COMPLETED_BARS"]
        return "ROTATION" if current_value_location == "IN_VALUE" else "DEVELOPING", "No higher-priority deterministic auction condition met", [f"VALUE_LOCATION_{current_value_location}"]

    def _make_context(self, timestamp_ms: int, *, force_profile: bool = False) -> dict[str, Any]:
        profile = self._calculate_profile(timestamp_ms, force=force_profile)
        current_value_location = self._relative_location(self._last_price, _num(profile.get("vah")), _num(profile.get("val")))
        opening_location = self._opening_location()
        auction_state, auction_reason, auction_evidence = self._classify_auction(timestamp_ms, profile, current_value_location)
        previous = dict(self._previous_session) if self._previous_session else None
        previous_usable = self._previous_session_usable()
        prev_vpoc = _num(previous.get("vpoc")) if previous_usable else None
        vpoc = _num(profile.get("vpoc"))
        migration_points = vpoc - prev_vpoc if vpoc is not None and prev_vpoc is not None else None
        neutral = self.config.profile_bin_size_points * self.config.migration_neutral_bins
        migration = "UP" if migration_points is not None and migration_points > neutral else "DOWN" if migration_points is not None and migration_points < -neutral else "NEUTRAL" if migration_points is not None else "UNKNOWN"
        local = datetime.fromtimestamp(timestamp_ms / 1000.0, tz=IST)
        elapsed_ms = max(0, timestamp_ms - self._session_open_ts) if self._session_open_ts is not None else None
        current_bar = dict(self._current_bar) if self._current_bar else None
        completed = list(self._completed_bars)
        current_session_range = (self._session_high - self._session_low) if self._session_high is not None and self._session_low is not None else None
        is_available = self._session_date is not None and self._last_price is not None
        status = "AVAILABLE" if is_available else "OUTSIDE_SESSION" if local.time().replace(tzinfo=None) < _time_str(self.config.session_open, "session_open") or local.time().replace(tzinfo=None) >= _time_str(self.config.session_close, "session_close") else "NO_SESSION_DATA"
        flags: list[str] = []
        if profile.get("profile_volume", 0) <= 0:
            flags.append("PROFILE_VOLUME_NOT_YET_AVAILABLE")
        if previous is None:
            flags.append("PREVIOUS_SESSION_UNAVAILABLE")
        elif not previous_usable:
            flags.append("PREVIOUS_SESSION_PARTIAL")
            if previous.get("coverage_status") == "COMPLETE":
                flags.append("PREVIOUS_SESSION_VOLUME_LINEAGE_UNKNOWN")
        if current_bar and not current_bar.get("closed"):
            flags.append("CURRENT_5M_BAR_INCOMPLETE")
        if self._largest_packet_gap_ms > 30_000:
            flags.append("FUTURES_PACKET_GAP_OVER_30S")
        first_lag = (self._first_trade_ts - self._session_open_ts) if self._first_trade_ts is not None and self._session_open_ts is not None else None
        coverage_open = first_lag is not None and 0 <= first_lag <= 120_000
        gap_ok = self._largest_packet_gap_ms <= 120_000
        ib_window_elapsed = bool(elapsed_ms is not None and elapsed_ms >= self.config.initial_balance_minutes * 60_000)
        ib_available = bool(ib_window_elapsed and coverage_open and gap_ok and self._ib_high is not None and self._ib_low is not None)
        session_coverage = "OPEN_ANCHORED" if coverage_open and gap_ok else "PARTIAL" if is_available else "NO_DATA"
        if self._volume_reasons:
            flags.append("VOLUME_LINEAGE_UNKNOWN")
            if not self.approximate_profile:
                profile = {**profile, **{k: None for k in ('vpoc','vah','val','vwap','value_area_width')}}
                current_value_location = "UNKNOWN"
            session_coverage = "PARTIAL" if is_available else "NO_DATA"
        if is_available and session_coverage == "PARTIAL":
            flags.append("CURRENT_SESSION_PARTIAL")
            auction_state, auction_reason, auction_evidence = (
                "DEVELOPING", "CURRENT_SESSION_COVERAGE_INCOMPLETE", ["CURRENT_SESSION_PARTIAL"]
            )
        if ib_window_elapsed and not ib_available:
            flags.append("IB_UNAVAILABLE")
        return {
            "engine_version": AMT_ENGINE_VERSION,
            "schema_version": AMT_SCHEMA_VERSION,
            "available": bool(is_available),
            "status": status,
            "timestamp_ms": int(timestamp_ms),
            "session_date": self._session_date,
            "session_open_time": self.config.session_open,
            "session_close_time": self.config.session_close,
            "elapsed_session_minutes": _round(elapsed_ms / 60000.0, 2) if elapsed_ms is not None else None,
            "completed_bar_count": len(completed),
            "bar_interval_minutes": self.config.bar_interval_minutes,
            "current_bar": current_bar,
            "last_completed_bar": dict(completed[-1]) if completed else None,
            "recent_completed_bars": [dict(x) for x in completed[-12:]],
            "vpoc": profile.get("vpoc"),
            "vah": profile.get("vah"),
            "val": profile.get("val"),
            "vwap": profile.get("vwap"),
            "value_area_width": profile.get("value_area_width"),
            "value_area_fraction": profile.get("value_area_fraction"),
            "profile_volume": profile.get("profile_volume"),
            "profile_price_levels": profile.get("profile_price_levels"),
            "profile_method": "FUTURES_CUMULATIVE_VOLUME_INCREMENT_ALLOCATED_TO_PACKET_LTP",
            "profile_method_note": "Volume increments from cumulative futures volume are assigned to the packet LTP; this is a developing approximation, not exact transaction-level volume-at-price.",
            "profile_quality": (("LIVE_PAPER_APPROXIMATE_PARTIAL" if self.evaluation_mode == 'LIVE_PAPER_RESEARCH'
                                 else "REPLAY_APPROXIMATE_PARTIAL") if self.approximate_profile and self._volume_reasons
                                else "LINEAGE_COMPLETE_PACKET_APPROXIMATION" if not self._volume_reasons
                                else "UNAVAILABLE"),
            "profile_evaluation_mode": self.evaluation_mode,
            "unallocated_volume": self._quality_diagnostics.get('unallocated_volume', 0),
            "volume_gap_count": self._quality_diagnostics.get('volume_gap_count', 0),
            "counter_decrease_count": self._quality_diagnostics.get('counter_decrease_count', 0),
            "counter_decrease_magnitude": self._quality_diagnostics.get('counter_decrease_magnitude', 0),
            "gap_positive_counter_change": self._quality_diagnostics.get('gap_positive_counter_change', 0),
            "segment_recovery_count": self._quality_diagnostics.get('segment_recovery_count', 0),
            "eligible_volume_packets": self._quality_diagnostics.get('eligible_volume_packets', 0),
            "observed_volume_increment": self._quality_diagnostics.get('observed_volume_increment', 0),
            "session_open": _round(self._session_open_price),
            "session_high": _round(self._session_high),
            "session_low": _round(self._session_low),
            "session_last_price": _round(self._last_price),
            "session_range": _round(current_session_range),
            "session_profile_volume": _round(self._profile_total_volume),
            "ib_high": _round(self._ib_high) if ib_available else None,
            "ib_low": _round(self._ib_low) if ib_available else None,
            "ib_complete": ib_available,
            "ib_window_elapsed": ib_window_elapsed,
            "ib_available": ib_available,
            "session_coverage": session_coverage,
            "price_coverage_ok": bool(coverage_open and gap_ok),
            "volume_status": "UNKNOWN" if self._volume_reasons else "CONSISTENT",
            "volume_reasons": sorted(self._volume_reasons),
            "first_trade_lag_ms": first_lag,
            "initial_balance_minutes": self.config.initial_balance_minutes,
            "opening_location": opening_location,
            "previous_session": previous,
            "previous_session_usable": previous_usable,
            "previous_vpoc": _round(prev_vpoc),
            "previous_vah": _num(previous.get("vah")) if previous_usable else None,
            "previous_val": _num(previous.get("val")) if previous_usable else None,
            "previous_high": _num(previous.get("session_high")) if previous_usable else None,
            "previous_low": _num(previous.get("session_low")) if previous_usable else None,
            "previous_close": _num(previous.get("session_close")) if previous_usable else None,
            "value_location": current_value_location,
            "value_migration": migration,
            "value_migration_points": _round(migration_points),
            "auction_state": auction_state,
            "auction_reason": auction_reason,
            "auction_evidence": auction_evidence,
            "data_quality": {
                "status": "OK" if not flags else "WARN",
                "flags": flags,
                "profile_volume_source": "CUMULATIVE_VOLUME_INCREMENT_AT_PACKET_LTP",
                "largest_observed_packet_gap_ms": self._largest_packet_gap_ms,
            },
        }

    def replace_current_from_backfill(self, packets: list[Mapping[str, Any]], *, expected_date: str) -> dict[str, Any]:
        """Atomically replay normalized AMT trade inputs; retain seeded prior session.

        Packets must be sorted and stamped as-of the requested session. A live
        caller must finish this operation before opening the live feed.
        """
        with self._lock:
            previous = self._previous_session
            self._reset_current_session()
            self._previous_session = previous
            self._last_input_ts = None
            accepted = 0
            for packet in packets:
                ts = _int(packet.get("ts"))
                if ts is None or datetime.fromtimestamp(ts / 1000, tz=IST).date().isoformat() != expected_date:
                    continue
                self.on_trade(packet)
                accepted += 1
            self._persist()
            return {"packets": accepted, "last_ts_ms": self._last_input_ts,
                    "session_coverage": self.context().get("session_coverage")}

    @property
    def volume_reasons(self) -> tuple[str, ...]:
        with self._lock:
            return tuple(sorted(self._volume_reasons))

    def mark_volume_unknown(self, reason: str) -> None:
        """Preserve observations without certifying an unreconciled lineage."""
        with self._lock:
            self._volume_reasons.add(reason)

    def on_trade(self, trade: Mapping[str, Any]) -> dict[str, Any]:
        ts = _int(trade.get("ts", trade.get("timestamp_ms", trade.get("timestamp"))))
        price = _num(trade.get("ltp", trade.get("price")))
        if ts is None or ts <= 0 or price is None or price <= 0:
            return self.context()
        volume_delta = _num(trade.get("eligible_volume_delta" if self.approximate_profile else "volume_delta")) or 0.0
        volume_delta = max(0.0, volume_delta)
        with self._lock:
            if self._last_input_ts is not None and ts < self._last_input_ts:
                if trade.get('volume_status') == 'UNKNOWN':
                    self._volume_reasons.update(trade.get('volume_reasons') or ['VOLUME_LINEAGE_UNKNOWN'])
                self._stats["out_of_order_ignored"] += 1
                return self._make_context(self._last_input_ts)
            self._stats["trade_packets"] += 1
            self._quality_diagnostics = {k: trade.get(k, 0) for k in
                ('unallocated_volume', 'volume_gap_count', 'counter_decrease_count',
                 'counter_decrease_magnitude', 'gap_positive_counter_change',
                 'segment_recovery_count', 'eligible_volume_packets', 'observed_volume_increment')}
            prior_ts = self._last_trade_ts
            self._last_input_ts = ts
            local = datetime.fromtimestamp(ts / 1000.0, tz=IST)
            local_time = local.time().replace(tzinfo=None)

            # Finalize the old session before measuring any gap to the new
            # session. Overnight/weekend gaps must not contaminate its coverage.
            if self._session_date and local.date().isoformat() != self._session_date:
                self._roll_session(ts, "DATE_ROLLOVER")
                prior_ts = None

            session_open = _time_str(self.config.session_open, "session_open")
            session_close = _time_str(self.config.session_close, "session_close")
            if local_time >= session_close:
                if self._session_date == local.date().isoformat() and not self._session_closed:
                    self._close_current_bar(reason="SESSION_CLOSE_BOUNDARY", close_ts=ts)
                    self._session_closed = True
                    self._persist()
                else:
                    self._stats["outside_session_ignored"] += 1
                return self._make_context(ts, force_profile=True)
            if local_time < session_open:
                self._stats["outside_session_ignored"] += 1
                return self._make_context(ts)

            started_session = self._session_date is None
            if started_session:
                pending_volume_reasons = set(self._volume_reasons)
                self._start_session(local.date())
                self._volume_reasons.update(pending_volume_reasons)
            if self._session_date != local.date().isoformat():
                # A state restore can leave a stale date in unusual clock/data
                # scenarios. Never mix the sessions.
                self._roll_session(ts, "DATE_ROLLOVER_RECOVERY")
                self._start_session(local.date())
                prior_ts = None

            if trade.get('volume_status') == 'UNKNOWN':
                self._volume_reasons.update(trade.get('volume_reasons') or ['VOLUME_LINEAGE_UNKNOWN'])
            if self._volume_reasons and not self.approximate_profile:
                volume_delta = 0.0  # Never allocate an uncertain increment to the current LTP.

            # Only in-session packets contribute to coverage diagnostics. A
            # packet arriving before the open or after the close cannot turn a
            # complete session into PARTIAL or bridge an overnight gap.
            if prior_ts is not None:
                self._largest_packet_gap_ms = max(self._largest_packet_gap_ms, ts - prior_ts)

            assert self._session_open_ts is not None
            elapsed_ms = ts - self._session_open_ts
            if elapsed_ms < 0:
                self._stats["outside_session_ignored"] += 1
                return self._make_context(ts)
            interval_ms = self.config.bar_interval_minutes * 60_000
            bucket = elapsed_ms // interval_ms
            start_ts = self._session_open_ts + bucket * interval_ms
            end_ts = start_ts + interval_ms
            bar_closed = False
            if self._current_bar is not None and int(self._current_bar["start_ts_ms"]) != start_ts:
                bar_closed = self._close_current_bar(reason="NEXT_INTERVAL_OBSERVED", close_ts=ts)
            if self._current_bar is None:
                self._current_bar = {
                    "start_ts_ms": int(start_ts),
                    "end_ts_ms": int(end_ts),
                    "start_time_ist": datetime.fromtimestamp(start_ts / 1000.0, tz=IST).strftime("%H:%M:%S"),
                    "end_time_ist": datetime.fromtimestamp(end_ts / 1000.0, tz=IST).strftime("%H:%M:%S"),
                    "open": price, "high": price, "low": price, "close": price,
                    "volume_increment": 0.0, "packet_count": 0,
                    "largest_packet_gap_ms": 0, "closed": False, "close_reason": None,
                }
            if prior_ts is not None and int(self._current_bar.get("packet_count", 0)) > 0:
                self._current_bar["largest_packet_gap_ms"] = max(
                    int(self._current_bar.get("largest_packet_gap_ms", 0)), ts - prior_ts
                )
            self._current_bar["high"] = max(float(self._current_bar["high"]), price)
            self._current_bar["low"] = min(float(self._current_bar["low"]), price)
            self._current_bar["close"] = price
            self._current_bar["volume_increment"] = float(self._current_bar.get("volume_increment", 0.0)) + volume_delta
            self._current_bar["packet_count"] = int(self._current_bar.get("packet_count", 0)) + 1

            if self._session_open_price is None:
                self._session_open_price = price
            if self._first_trade_ts is None:
                self._first_trade_ts = ts
            self._session_high = price if self._session_high is None else max(self._session_high, price)
            self._session_low = price if self._session_low is None else min(self._session_low, price)
            self._last_price = price
            self._last_trade_ts = ts
            if volume_delta > 0:
                bin_index = self._profile_bin(price)
                self._profile[bin_index] = self._profile.get(bin_index, 0.0) + volume_delta
                self._profile_total_volume += volume_delta
                self._vwap_pv += price * volume_delta
                self._vwap_volume += volume_delta
                self._profile_dirty = True
                self._stats["profile_volume_updates"] += 1

            if elapsed_ms < self.config.initial_balance_minutes * 60_000:
                self._ib_high = price if self._ib_high is None else max(self._ib_high, price)
                self._ib_low = price if self._ib_low is None else min(self._ib_low, price)
            else:
                self._ib_complete = True

            if bar_closed or started_session:
                self._persist()
            return self._make_context(ts, force_profile=bar_closed)

    def seed_previous_session(self, summary: Optional[Mapping[str, Any]]) -> None:
        """Seed an isolated replay engine with a summary from an earlier session."""
        if not isinstance(summary, Mapping):
            return
        with self._lock:
            self._previous_session = dict(summary)
            self._persist()

    def finalize_session(self, timestamp_ms: int, *, reason: str = "SESSION_FINALIZED") -> Optional[dict[str, Any]]:
        """Return a session summary at a known boundary without inventing prices."""
        ts = _int(timestamp_ms)
        if ts is None or ts <= 0:
            return None
        with self._lock:
            if not self._session_date:
                return None
            if self._session_close_ts is not None and ts >= self._session_close_ts:
                if self._current_bar is not None and int(self._current_bar.get("end_ts_ms", ts + 1)) <= ts:
                    self._close_current_bar(reason=reason, close_ts=ts)
                self._session_closed = True
            self._profile_dirty = True
            self._calculate_profile(ts, force=True)
            return self._session_summary(close_ts=ts, reason=reason)

    def context(self, timestamp_ms: Optional[int] = None) -> dict[str, Any]:
        with self._lock:
            ts = _int(timestamp_ms) or self._last_input_ts
            if ts is None:
                ts = 0
            return self._make_context(ts)

    def chart_bars(self, limit: int = 100) -> dict[str, Any]:
        """Return bounded current-session 5-minute bars, without changing AMT state."""
        with self._lock:
            count = max(1, min(int(limit), self.config.max_completed_bars))
            return {
                'interval_ms': 300_000,
                'session_date': self._session_date,
                'bars': [dict(b) for b in list(self._completed_bars)[-count:]],
                'current_bar': dict(self._current_bar) if self._current_bar else None,
                'last_input_ts_ms': self._last_input_ts,
            }

    def health(self) -> dict[str, Any]:
        with self._lock:
            latest = self._make_context(self._last_input_ts or 0)
            return {
                "engine_version": AMT_ENGINE_VERSION,
                "schema_version": AMT_SCHEMA_VERSION,
                "status": latest.get("status"),
                "session_date": self._session_date,
                "completed_bar_count": len(self._completed_bars),
                "current_bar_complete": bool((self._current_bar or {}).get("closed", False)),
                "profile_volume": _round(self._profile_total_volume),
                "previous_session_available": self._previous_session is not None,
                "previous_session_date": (self._previous_session or {}).get("session_date"),
                "previous_session_coverage_status": (self._previous_session or {}).get("coverage_status"),
                "last_input_ts_ms": self._last_input_ts,
                "stats": dict(self._stats),
            }

    def _dump_state_for_tests(self) -> dict[str, Any]:
        with self._lock:
            return self._serializable_state()
