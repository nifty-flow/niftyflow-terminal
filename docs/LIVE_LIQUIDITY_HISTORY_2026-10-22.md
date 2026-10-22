# Live liquidity history loss — 22 October 2026

## Confirmed defect and production evidence

Production revision: `50638d642accf764390f00c38a7036aa8ff8279e`. Read-only inspection
at **09:57:37 IST** confirmed that revision. Its `frontend/index.html` and
`frontend/analyst-ui.js` match the committed pre-fix frontend after LF/CRLF normalization. The deployed CRLF representation reproduces both captured SHA-256 checksums exactly; no logic difference was found.
Protected configuration, services and market archives were not changed.

`frontend/index.html::handle(feed_reset)` called `analyst.setReplayLoaded({})`.
That method deletes `bookHistory`, `restingHistory`, `majorHistory`, timestamps
and other chart state, then enables Follow. This was appropriate for loading a
new replay, but destructive when a live IPC reset merely invalidated current
analytical state. `backend/app.py::reset_local_state` emits this message after
subscriber resynchronization. Its engine reset remains necessary for integrity.

A regression runs the actual page handler against the real AnalystChart methods.
Before the fix it deletes **all 17 synthetic retained book columns and all resting
samples**, including a correctly ended historical zone. After the fix, those
observations remain byte-for-byte unchanged while current context is cleared.
This demonstrates the deletion defect; it does not prove the exact browser-state
history behind the operator's screenshot.

The operator snapshot reported 184 active / 514 total backend zone records,
strong bid 22660 / ask 22700, zero stale/cap pruning, two terminal queue-full
losses, 5741 ms max callback and 103 processing discards. The later independent
read-only snapshot was different because processing continued:

- Health: ready=true / RECEIVING, last reset reason `upstream_timeout`, 5741 ms
  maximum depth callback, three slow callbacks, two invalid market events,
  120 processing discards (15 depth), three terminal drops, zero publisher drops.
- The subsequent bounded zone API response: 158 active / 502 total records;
  100 returned rows, including 6 STRONG, 31 DEVELOPING, 39 WEAKENING,
  6 CROSSED and 18 REMOVED. Two stale prunes, zero cap prunes. These values are
  later observations, not corrections to the supplied earlier snapshot.
- Retained terminal queue-full closures: **09:21:34.950**, **09:48:01.163**,
  **09:54:13.089**; each had pending/high-water 128. Peer closes also occurred at
  09:20:22, 09:43:05–06, 09:49:29, 09:50:16 and 09:55:11.
- Journal: 09:48:04.796 depth callback-budget rejection, age 5750 ms after an
  8.65 ms age at read and 0.58 ms processing residence. The journal does not
  retain the individual slow engine stage or browser receipt/reset timestamps.

The collector's 500000-row 09:40 flush is operator-provided evidence. No Parquet
scan or rewrite was performed. Collector persistence cannot prove complete
terminal/browser reception.

## Trace and attribution

1. The Liquidity Zone Engine tracks current lifecycles. Missing visible levels
   can become WEAKENING/REMOVED; reappearance creates a new ID. These are tracking
   observations, not proof of exchange cancellation/execution. IPC reset replaces
   the engine and restarts IDs. Its counters describe the current engine instance,
   not a permanent full-session archive.
2. `on_depth` broadcasts the ranked zone snapshot and updates Feature liquidity;
   futures callbacks also update liquidity. Feature snapshots expose nearest-zone
   and major-region context. Neither API is a full observation-history service.
3. `/api/liquidity-zones` defaults to 50, caps at 100, and can include terminal
   records. The live engine's ordinary snapshot has its existing per-side cap.
   The chart samples up to 34 nearby ranked resting zones / 24 major regions at
   its existing 2.5-second cadence; nearest-only Feature context is a fallback.
   Thus 184 active engine records never meant 184 complete historical UI bands.
4. `onZoneSnapshot` and `captureMajor` append browser observations. The coalescer
   preserves ended spans, stops at the last actual sighting, distinguishes ranked
   omissions from explicit lifecycle ends and applies timestamp cutoffs.
5. Rendering intersects those spans with the time/price viewport. Phase 10.4.3
   removed latest-LTP pruning; off-axis spans remain in memory and are counted.
6. Live `feed_reset` erased that memory. Normal zone termination does not do so.
   Zero cap/stale pruning at the screenshot therefore did not rule out this loss.

## What 17 columns and VIEW PAUSED mean

The footer counts retained book samples with timestamps <= chart clock, not
backend zones, raw packets, painted pixels or requested minutes. A 90-minute
selection changes the horizontal viewport; it does not fetch 90 minutes of live
history. The browser samples approximately one book column per second. A reset
can erase old columns and leave only subsequent observations. Page reload or a
new browser session also starts finite live history; WebSocket bootstrap only
provides the backend's latest bounded 160-frame book window.

`VIEW PAUSED` means Follow is disabled and the viewport end is frozen. It does
not stop `onTrade`, `onBook` or liquidity ingestion. A regression confirms that
clock and retained samples advance while the paused viewport stays fixed.

No browser buffer dump, page-load time or screenshot-time reset message was
captured. The exact count of 17 cannot be independently assigned to one specific
reset versus page/reconnect bootstrap. The deletion path is nevertheless proven.
Retention limits remain 5000 book samples (about 83 minutes at exactly 1 Hz) and
3600 major/resting captures. A 90-minute viewport is not a coverage guarantee.

## Comparison with Phase 10.4.3 and focused correction

Replay owns a timestamp-keyed `replaySamples` map, backfills from completed caches
and rebuilds presentation arrays without discarding earlier observations at each
160-frame transport update. Live shares the price-anchored renderer but has no
persistent live history backfill. Phase 10.4.3 did not address live feed resets.

The new live-only reset retains book, major and resting observations and the
user's viewport/follow choice. Current market context, candles, AMT trail, event
selection and setup state are cleared as before. Browser WebSocket close uses
the same invalidation path, so reconnection cannot imply continuous reception.

A browser-local generation number separates retained samples on opposite sides
of a reset. It is not an exchange sequence or a new store. Reused engine IDs at
the same price cannot join across even a short reset. `TRANSPORT_GAP` is distinct
from lifecycle termination and cannot be smoothed, including in LIGHT mode.
New event context cannot select liquidity from an earlier generation. Book cells
keep their normal widths inside a generation and stop at actual observations at
a reset boundary. Existing minimum pixel glyphs are not invented time intervals.

No analytical engines, thresholds, IPC queues/freshness, payload schemas, cache
versions or deployment paths changed. Existing replay samples without generation
metadata retain their prior behavior. No caches were rebuilt.

## Tests and remaining limitations

- `node tests/live_liquidity_history_test.js`: original handler fails by deleting
  history; corrected handler passes termination retention, ID reuse, short gaps,
  terminal-state isolation, no smoothing, book cell timing, event-context gating,
  paused ingestion, actual WebSocket-close handler, rollover and bounded retention.
- All eight `tests/*test.js` suites passed, including existing live-state clearing,
  Phase 10.4.3 seek/no-future-depth/price anchoring and Phase 10 event causality.
- `python -m pytest -q tests/phase10_4_3_test.py`: **5 passed**.
- Full local Python suite: **665 passed, 6 platform skips in 58.73 s**.
- Compileall (`backend collectors tools tests`) and offline smoke: **PASS**.

The observed IPC interruptions remain real research gaps. A later ready=true
means fresh processing resumed; it does not certify the missing interval. This
visualization fix does not explain or fix the 5741 ms callback, queue-full losses,
or invalid/discarded events. Historical samples erased by an old page cannot be
recovered by this in-memory patch; reloads and finite retention remain limitations.
No repaired production UI or live browser session was tested. Only read-only
production inspection and offline synthetic/regression tests were performed.
