# NIFTYFlow Phase 10.1 — Bookmap-Inspired Analyst UI Refinement

> File paths and commands reflect the repository reorganization. Release-time scope and results are unchanged.

Version: **0.15.1-phase10-1-analyst-ui-refinement**. Install this overlay **on top of the successfully deployed Phase 10 (v0.15.0)**. It replaces **frontend files only**. Phase 9 is unchanged, and the backend/Event/AMT/Execution/Major/Setup/Paper Signal engines are unchanged.

## What you should see

- **LIVE `/` and REPLAY `/replay` share the same visual component.**
- **BUY classified aggressive flow: GREEN**, **SELL classified aggressive flow: RED**. Bubble letters still identify the candidate type: **A** absorption, **E** exhaustion, **C** continuation. Exhaustion additionally has an amber segmented outer ring; continuation has a blue secondary ring.
- **Bubble diameter = category-specific evidence score (0–100)**. A bigger bubble is **not** more executed volume or a probability. Nearby finalized events are visually grouped if same class, same aggressor direction, within **45 seconds and ±2 NIFTY points**, with one dominant bubble at the timestamp of the last event and a `×N` count. **The dominant evidence score is the maximum constituent score, not a sum**. All individual events remain in the causal journal.
- **Amber/orange horizontal rectangles** are observed major and nearest resting liquidity **regions** rather than full-width lines. Their history begins only when the frontend observed a fresh corresponding snapshot. No zone is painted before its first observation, nor assumed to survive a >8s observation gap. Other book heat is visually subdued to keep candles prominent. Snapshot-based depth intensity remains sampled, not transaction-accurate.
- **1-minute and 5-minute candles are wider and more legible** with a stable price domain, continuous time scroll and no repeated-bar `available_ts_ms` mutation. Repeated AMT snapshots can no longer push already closed 5M candles into the future and temporarily hide them.
- **Performance:** visual depth drawing is capped by available horizontal pixels, render frequency is bounded, canvas backing buffers are not resized on each tick, and the old diagnostic heatmap is **collapsed by default**. Click *Legacy diagnostic heatmap + DOM* (live) or *Legacy replay heatmap + DOM* to reopen them. Existing diagnostic panels and engines still run.

## VPS installation

Upload `NIFTYFlow_Phase10_1_AnalystUI_Refinement.zip` to `/home/ubuntu/`, then:

```bash
cd ~/trading-bot/dhan-pipeline/niftyflow-terminal

# Backup just the frontend files this release changes.
mkdir -p ~/niftyflow-phase10-1-backup
cp -a frontend ~/niftyflow-phase10-1-backup/
cp -a VERSION ~/niftyflow-phase10-1-backup/

sudo systemctl stop niftyflow
unzip -o ~/NIFTYFlow_Phase10_1_AnalystUI_Refinement.zip

# Optional if Node.js is installed on the VPS:
node --check frontend/analyst-ui.js
node tests/phase10_1_chart_test.js
node tests/phase10_analyst_ui_test.js

sudo systemctl start niftyflow
sudo journalctl -u niftyflow -n 65 --no-pager
```

Historical AMT session recovery can take two minutes or more before Uvicorn listens on 8090. After it starts:

```bash
curl -fsS http://127.0.0.1:8090/health | python -c 'import sys,json; d=json.load(sys.stdin); print("Depth",d.get("depth_connected"),"Futures",d.get("futures_connected"),"Spot",d.get("spot_connected"))'
curl -fsS http://127.0.0.1:8090/analyst-ui.js | grep -m 1 'clusterEvents' || true
```

Open your normal tunneled URL in Chrome. **Hard refresh (`Ctrl+Shift+R`)** because the shared CSS/JS changes use the new `?v=10.1.0` URL.

## Verify live mode during market hours

1. Select **1M**. Green/red candlesticks should remain clearly visible over the subdued heatmap.
2. Select **5M**. During the next 5 minutes, watch the developing bar: no disappear/reappear behavior should occur on routine AMT updates, and the time axis should move gradually rather than jump by 5 minutes. Newly completed 5M bars should persist.
3. A/E/C markers: size varies by **correct classification-specific score**; red = classified SELL aggressive flow, green = classified BUY aggressive flow. Clicking shows actual score and event details. Events with the same type, side and nearby price/time can group into one `×N` bubble.
4. Major/resting overlays are **amber horizontal bands**, rendered **only over times observed on this frontend**. Refreshing the browser clears its heatmap/region display history; it does NOT clear the backend engine state.
5. If you need legacy full DOM diagnostic heatmap, expand the **Legacy diagnostic heatmap + DOM** section beneath the primary analyst chart. Keeping it collapsed reduces redundant canvas redraws.
6. `NO_SETUP` and `NO_TRADE` remain valid/expected; this release changes **presentation only**.

## Verify replay while market is closed

Open `/replay`, select a previously prepared day, and load the existing Phase 10 replay cache. **No forced replay cache rebuild** is required by this frontend-only update. Seek backward/forward: do not see a later finalized event or closed candle before its known availability time. Use 1M/5M toggle and select an event bubble to inspect. Expand *Legacy replay heatmap + DOM* only when needed.

## Interpretation / side naming (important)

The Event Engine's `direction` is the **classified aggressive-flow direction**. So **red SELL absorption candidate** means selling aggression was associated with possible **passive BID-side resistance/absorption**, not that sellers were definitely the passive absorbers. **Green BUY absorption candidate** analogously corresponds to buying aggression and possible ASK-side resistance. The actual passive absorbing participant/intent cannot be proven with the present Dhan feed. This distinction is made explicit in the inspector, and no confirmed absorption, fill, order, institutional intent, prediction or edge is claimed.

## Known limitations

- This groups markers for **display only**, not inside the Event Engine and not for statistical evaluation. Cluster duration (45s) and ±2 NIFTY points are presentation defaults, not empirically optimized trade thresholds.
- Browser history only persists while the page is open; a refresh will not reload the complete day's depth or region history. Replay data is the longer-term archive.
- Major regions can change/vanish quickly. Amber bands show bounded, sampled observed intervals, not guaranteed execution or durable support/resistance.
- With a 200-level snapshot feed, Bookmap-like smoothness and true execution-volume bubbles cannot be fully reproduced. The visual display is a best-effort layer over the existing evidence contracts.
- This patch does not alter the backend's Dhan quote-quality thresholds, classified-flow limitations, upstream event logic, or Phase 7/8 safety gates.

## Rollback

```bash
cd ~/trading-bot/dhan-pipeline/niftyflow-terminal
sudo systemctl stop niftyflow
cp -a ~/niftyflow-phase10-1-backup/frontend/. frontend/
cp -a ~/niftyflow-phase10-1-backup/VERSION ./VERSION
sudo systemctl start niftyflow
```
