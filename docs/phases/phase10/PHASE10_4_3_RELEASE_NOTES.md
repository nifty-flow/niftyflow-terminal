# NIFTYFlow Phase 10.4.3 — Historical Liquidity Anchoring & Replay Read Optimization

Version: **0.15.4.3**. Deploy **over Phase 10.4.2**. No strategy or broker actions.

## Why the video showed moving / disappearing liquidity

1. `ReplayConnection` sent the latest **160 full visual frames** to the UI. Phase 10.4.2 `setReplayFrame()` cleared and reconstructed `majorHistory`, `restingHistory`, and `bookHistory` using only that 160-frame sliding window **on every cursor update**. Once a zone was older than ~160 frames (~1 minute at ~400ms/frame), its historical band vanished despite existing in the completed SQLite cache.
2. `paintBands()` also rejected otherwise visible historical zones when their price was too far from the **latest** futures quote. This was shared by Live and Replay, so both chart modes could hide price-anchored observations while the market moved.
3. Live history had finite retention: 1,200 zone captures (~50 minutes at a 2.5s interval), plus 1,800 heatmap columns (~30 minutes at a 1s interval). A live page reload still starts new client-side visual history; past live sessions require a persisted source (the old samples are not restored on reload).
4. Chart price auto-scaling and horizontal follow normally move pixel positions as axes update. A resting level must remain anchored to its **source price and time**, not continuously re-center on market LTP.

## Changes

- Replay samples now belong to a persistent, timestamp-keyed browser session map rather than a constantly replaced 160-frame transport window. Seeking backwards hides future zones; seeking forwards restores the same observations.
- New read-only, bounded **`GET /api/replay/analyst-history`** fetches compact historical liquidity, major regions and 80-level heatmap samples from **already completed SQLite caches**. Requests are limited to 20 minutes and served via `asyncio.to_thread` so existing live websockets are not blocked.
- **Legacy completed Phase 10.4/10.4.1/10.4.2 caches work without any engine rerun**, extracting 2.5s visual samples from their existing prepared frames. New preparations add an indexed `analyst_samples` table for faster subsequent historical retrieval. Cache version deliberately unchanged.
- Browser fetches only the selected Visible History behind the cursor, in bounded 10-minute chunks, and incrementally extends coverage as replay advances. Backfill is retained across seeking and deduplicated by actual source timestamp. Playback does not request a full history for every 250ms frame.
- Historical liquidity visibility checks price-axis intersection **only**; no filter against the latest futures LTP. Ranked-zone selection uses each sample's own contemporaneous futures reference, never the current clock's price.
- Historical time cutoff now applies to **depth heatmap columns** as well as amber bands. No future lookahead after seek backwards, even if previously fetched samples remain in memory.
- Live chart retains up to 3,600 major/resting samples and 5,000 book samples per browser session. This is still bounded, not permanent across page reloads.
- Added status text for historical backfill, off-axis zone counts, suppression of overlapping strong-liquidity labels, and pan/zoom-responsive history fetching.
- Replay single-frame reader has a 96-frame decoded cache for repeated playback lookups, bounded in memory.

## Not changed

- Live order flow, Event Engine, Liquidity Zone Engine, Major Liquidity Engine, AMT, Setup Engine, Signal Engine, market data, thresholds and all paper-only safeguards.
- Event classification, zone lifecycle logic, the 250ms underlying visual-frame capture interval, and existing SQLite cache version.

## Known limitations

- **Existing prepared caches** use the `EXISTING_FRAMES` compatibility fallback; the first history request can require a few seconds of decoding depending on session length/VPS load. New preparations use `INDEXED` samples.
- Sampled historical heatmap/bands are **2.5-second snapshots**, not an exact full-depth tick-by-tick reconstruction for every rendered pixel. Historical gaps remain gaps. A long band represents observed persistence, not future support or confirmed execution.
- Price-axis autoscaling may still visibly shift y-pixel positions when price leaves the current axis; price coordinates are stable. Zones outside the current price axis cannot be drawn in that viewport, but an off-axis count now makes this explicit.
- Time follow naturally scrolls older observations to the left, and samples outside selected `Visible History` are not shown. Pan left or expand the window to inspect them.
- **Live page refresh** does not restore the full previous live browser heatmap/zone history. A future server-backed live-session history endpoint is needed for that; this patch extends in-page retention only.
- Service restart interrupts ongoing replay preparation. Existing completed caches are not affected. No resumable processing checkpoint is introduced.
- Phase 10.4.3 is primarily an **interactive replay reading and rendering optimization**. No VPS real-Parquet end-to-end preparation speedup is claimed; the optional compact-history writes may add small preparation overhead.

## Verification

- Focused Phase 10.4.3 Python and JS tests for legacy/indexed cache reading, time bounds, seek/backfill persistence, price anchoring and no future depth columns.
- Existing Phase 10.4.2, Phase 10.4.1 and Phase 10.4 replay tests and Phase 2/4/6/7/8/10 regression tests.
- Chromium mock Replay browser test confirms history API requests and permanent previously-observed zone visibility without JS script errors.
- NOT deployed to Oracle VPS and NOT benchmarked against live Dhan data here. Run the included cache probe and visual smoke after deployment.
