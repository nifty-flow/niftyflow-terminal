"""Phase 5 — causal, evidence-only 1-minute execution context.

Consumes pre-existing UnifiedFeatureEngine MarketState observations. Never interprets
DOM disappearance as a fill or offers trading advice. All bars are close-known only
at the next timestamp boundary; current bar is explicitly incomplete.
"""
from __future__ import annotations
from collections import deque, Counter
from dataclasses import dataclass
from datetime import datetime, time
from threading import RLock
from zoneinfo import ZoneInfo
from typing import Mapping, Any
import math

IST = ZoneInfo("Asia/Kolkata")
SCHEMA = "NIFTYFlow-Execution1M-V1"

@dataclass(frozen=True)
class ExecutionConfig:
    tick_size: float = 0.05
    interval_ms: int = 60_000
    max_bars: int = 480
    max_gap_ms: int = 15_000
    max_source_age_ms: int = 5_000
    proximity_ticks: float = 40.0
    min_classified_observations: int = 5

    def __post_init__(self):
        if min(self.tick_size, self.interval_ms, self.max_bars, self.max_gap_ms, self.max_source_age_ms) <= 0:
            raise ValueError("Invalid non-positive execution configuration")

class ExecutionContextEngineV1:
    def __init__(self, config: ExecutionConfig | None = None):
        self.config = config or ExecutionConfig()
        self._lock = RLock()
        self._day = None
        self._last_ts = None
        self._replay_last_order = None
        self._current = None
        self._bars = deque(maxlen=self.config.max_bars)
        self._stats = Counter()
        self._latest = None

    def _reset(self, day):
        self._day = day
        self._last_ts = None
        self._replay_last_order = None
        self._current = None
        self._bars.clear()
        self._latest = None

    @staticmethod
    def _finite(x):
        try:
            n=float(x)
            return n if math.isfinite(n) else None
        except (ValueError, TypeError):
            return None

    def on_market_state(self, state: Mapping[str,Any], *, replay_order: tuple[int, int, int] | None = None) -> dict:
        # Only replay callers supply ordering; durations/public timestamps remain ms.
        ts = int(state['timestamp_ms'])
        local = datetime.fromtimestamp(ts/1000, IST)
        with self._lock:
            if self._day != local.date():
                self._reset(local.date())
            if not (time(9,15) <= local.time() < time(15,30)):
                self._stats['outside_session_ignored'] += 1
                return self.context(ts)
            replay_stale = (replay_order is not None and self._replay_last_order is not None
                            and replay_order <= self._replay_last_order)
            same_ms_distinct = (replay_order is not None and self._replay_last_order is not None
                                and replay_order > self._replay_last_order)
            if replay_stale or (self._last_ts is not None and
                                (ts < self._last_ts or (ts == self._last_ts and not same_ms_distinct))):
                self._stats['out_of_order_ignored'] += 1
                return self.context(self._last_ts)
            price = self._finite(state.get('futures'))
            if price is None:
                self._stats['no_futures_price'] += 1
                return self.context(ts)
            minute = (local.hour*60+local.minute - (9*60+15))
            bucket_start = ts - (minute % 1)*60000 - local.second*1000 - local.microsecond//1000
            # Minute aligned in IST; offset is an integral number of minutes.
            if self._current and bucket_start > self._current['start_ts_ms']:
                self._current['closed'] = True
                self._current['end_ts_ms'] = self._current['start_ts_ms'] + self.config.interval_ms
                self._bars.append(dict(self._current))
                self._stats['bars_closed'] += 1
                self._current = None
            if self._current is None:
                self._current = dict(start_ts_ms=bucket_start,end_ts_ms=bucket_start+self.config.interval_ms,open=price,high=price,low=price,close=price,observations=0,largest_gap_ms=0,closed=False)
            b=self._current
            if self._last_ts is not None:
                b['largest_gap_ms']=max(b['largest_gap_ms'],ts-self._last_ts)
            b['high']=max(b['high'],price);b['low']=min(b['low'],price);b['close']=price;b['observations']+=1
            self._replay_last_order = replay_order
            self._last_ts=ts
            self._stats['price_observations']+=1
            self._latest=self._context(state,ts)
            return dict(self._latest)

    def _context(self, state: Mapping[str,Any], ts: int):
        b=self._current
        last=self._bars[-1] if self._bars else None
        quality=state.get('data_quality') or {}
        flags=[]
        if quality.get('source_status',{}).get('flow') != 'FRESH':flags.append('FLOW_STALE_OR_MISSING')
        if quality.get('source_status',{}).get('book') != 'FRESH':flags.append('BOOK_STALE_OR_MISSING')
        if quality.get('spread_status') in ('WIDE','VERY_WIDE','CROSSED'):flags.append('QUOTE_QUALITY_WARNING')
        amt=state.get('amt_5m') or {}
        if amt.get('session_coverage') != 'OPEN_ANCHORED':flags.append('AMT_SESSION_COVERAGE_INCOMPLETE')
        if b and b['largest_gap_ms']>self.config.max_gap_ms:flags.append('EXECUTION_PACKET_GAP')
        if not last:flags.append('NO_COMPLETED_1M_BAR')
        flow=state.get('flow_features') or {}
        count=int(flow.get('distinct_directional_timestamps') or 0)
        flow_ready=(state.get('flow_imbalance_status')=='READY' and count>=self.config.min_classified_observations and 'FLOW_STALE_OR_MISSING' not in flags)
        imbalance=self._finite(state.get('flow_imbalance')) if flow_ready else None
        price=self._finite(state.get('futures'))
        near=[]
        for key in ('nearest_bid_zone','nearest_ask_zone'):
            z=state.get(key)
            if isinstance(z,dict) and z.get('state') in ('STRONG','DEVELOPING') and price is not None:
                zp=self._finite(z.get('price'))
                if zp is not None:
                    dist=round(abs(zp-price)/self.config.tick_size,2)
                    if dist<=self.config.proximity_ticks:
                        near.append({'side':z.get('side'),'zone_id':z.get('zone_id'),'price':zp,'distance_ticks':dist,'state':z.get('state'),'score':z.get('score')})
        rejection=None;acceptance=None
        # A two-completed-bar close test is strictly causal and requires an anchored AMT session.
        if len(self._bars)>=2 and amt.get('session_coverage')=='OPEN_ANCHORED' and 'EXECUTION_PACKET_GAP' not in flags:
            prior=self._bars[-2]; recent=self._bars[-1]
            for label,level in (('VAH',self._finite(amt.get('vah'))),('VAL',self._finite(amt.get('val')))):
                if level is None:continue
                if label=='VAH' and prior['close']>level and recent['close']>level:
                    acceptance={'type':'TWO_1M_CLOSES_ABOVE_DEVELOPING_VAH','level':level,'confirmed_at_ms':recent['end_ts_ms'],'evidence_only':True}
                if label=='VAL' and prior['close']<level and recent['close']<level:
                    acceptance={'type':'TWO_1M_CLOSES_BELOW_DEVELOPING_VAL','level':level,'confirmed_at_ms':recent['end_ts_ms'],'evidence_only':True}
                if label=='VAH' and prior['high']>level and recent['close']<level:
                    rejection={'type':'REENTRY_BELOW_DEVELOPING_VAH','level':level,'confirmed_at_ms':recent['end_ts_ms'],'evidence_only':True}
                if label=='VAL' and prior['low']<level and recent['close']>level:
                    rejection={'type':'REENTRY_ABOVE_DEVELOPING_VAL','level':level,'confirmed_at_ms':recent['end_ts_ms'],'evidence_only':True}
        return {'type':'execution_context','schema_version':SCHEMA,'timestamp_ms':ts,'available':bool(b),'status':'AVAILABLE' if last else 'WARMING_UP','session_date':str(self._day),'completed_bar_count':len(self._bars),'last_completed_bar':dict(last) if last else None,'current_bar':dict(b) if b else None,'flow_window':{'directional_observations':count,'ready':flow_ready,'imbalance':imbalance,'classified_volume':flow.get('classified_volume'),'direction':state.get('flow_window_direction') if flow_ready else None},'nearest_actionable_zones':near,'acceptance':acceptance,'rejection':rejection,'distance_to_structure':min((x['distance_ticks'] for x in near),default=None),'event_classification':(state.get('latest_event') or {}).get('classification'),'data_quality':{'flags':flags,'suitable_for_setup_research':bool(last) and not flags},'interpretation':'Context evidence only; no execution, absorption truth, order recommendation or signal'}

    def context(self, ts: int | None = None):
        with self._lock:
            if self._latest is None:return {'type':'execution_context','schema_version':SCHEMA,'available':False,'status':'NO_SESSION_DATA','completed_bar_count':len(self._bars),'data_quality':{'flags':['NO_SESSION_DATA']}}
            result=dict(self._latest)
            if ts is not None and self._last_ts is not None and ts-self._last_ts>self.config.max_source_age_ms:
                result['status']='STALE';result['available']=False
                result['data_quality']={'flags':list(result['data_quality']['flags'])+['EXECUTION_CONTEXT_STALE'],'suitable_for_setup_research':False}
            return result

    def chart_bars(self, limit: int = 480) -> dict:
        """Read-only bounded candle bootstrap; the currently forming bar stays marked incomplete.

        This is display data only, not an engine input or a signal source.
        """
        with self._lock:
            count = max(1, min(int(limit), self.config.max_bars))
            return {
                'type': 'analyst_candles', 'interval_ms': self.config.interval_ms,
                'session_date': str(self._day) if self._day else None,
                'bars': [dict(bar) for bar in list(self._bars)[-count:]],
                'current_bar': dict(self._current) if self._current else None,
                'last_input_ts_ms': self._last_ts,
            }

    def health(self):
        with self._lock:
            return {'engine_version':SCHEMA,'last_input_ts_ms':self._last_ts,'completed_bar_count':len(self._bars),'stats':dict(self._stats),'status':self._latest.get('status') if self._latest else 'NO_SESSION_DATA'}
