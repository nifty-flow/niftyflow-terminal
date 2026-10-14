# NIFTYFlow Phase 10 — Live + Replay Analyst UI

> File paths and commands reflect the repository reorganization. Release-time scope and results are unchanged.

**Version:** `0.15.0-phase10-live-replay-analyst-ui`  
**Install on:** existing, already-tested Phase 8 NIFTYFlow Terminal. **Phase 9 research is paused and is not modified.**

## What changed

- Both `/` and `/replay` now show the **same shared analyst canvas** at the top of the screen. Existing DOM, heatmap, diagnostic panels, Event Engine, AMT, Major Liquidity, Setup and Paper Signal panels remain intact underneath it.
- Select **1M** for execution candles or **5M** for auction candles. Book heat remains packet/snapshot based. Candles and A/E/C bubbles share a true price axis and timestamp axis.
- Overlay controls: observed BID/ASK heat, candles, finalized candidate bubbles, Phase 6 major regions, AMT VAH/VAL/VPOC/VWAP/IB, nearest resting zones.
- **Follow / view paused:** click LIVE FOLLOW to freeze the viewport without stopping collection; drag horizontally to pan; scroll mouse wheel or press +/- to zoom; use the time-window selector and event type filter. Click an A/E/C bubble or journal row to inspect its evidence.
- The live chart bootstraps already-retained 1-minute candles and current-session 5-minute bars from `/api/analyst/candles` when loading. It does **not** claim to restore historical live depth columns that were never retained in browser memory.
- Replay loads **causally completed** 1m/5m candle tables from its prepared SQLite cache and shows the same visual overlays; older frame seeks hide later bars and finalized events. Clicking a journal event seeks the replay to the event timestamp.
- The compact **live Event Engine WebSocket event** no longer overwrites numeric `price` with a nested price-evidence object. New event fields include `finalized_timestamp_ms`, `event_price`, scores and window context. The original price submetrics now use the `price_evidence` key. This is an intentional event UI payload correction; raw full event records and engine logic are unchanged.
- Replay cache filename is bumped to `*_phase10_analyst_ui_v1.sqlite`, so existing Phase 8 replay caches remain untouched. Replaying a day for the first time under Phase 10 requires preparation again.

**No new broker calls, order placements, historical strategy rewrites, automatic trading, fabricated fills or trade signals.**

## VPS deployment

Upload `NIFTYFlow_Phase10_AnalystUI_Overlay.zip` to `/home/ubuntu/`.

```bash
cd ~/trading-bot/dhan-pipeline/niftyflow-terminal
mkdir -p ~/niftyflow-phase10-backup
cp -a backend frontend VERSION ~/niftyflow-phase10-backup/

sudo systemctl stop niftyflow
unzip -o ~/NIFTYFlow_Phase10_AnalystUI_Overlay.zip
source .venv/bin/activate

python -m compileall -q backend
python -m tests.phase10_backend_test
python -m tests.phase1_event_engine_test
python -m tests.phase5_execution_context_test
python -m tests.phase6_major_liquidity_test
python -m tests.phase7_setup_engine_test
python -m tests.phase8_signal_engine_test
python -m tests.replay_ui_integration_test
python -m tests.smoke_test

# Optional: only if Node.js is installed
node tests/phase10_analyst_ui_test.js

sudo systemctl start niftyflow
```

Phase 4 AMT backfill may take **~2 minutes** or longer depending on the day's Parquet archive. Check journal startup rather than repeatedly restarting:

```bash
sudo systemctl status niftyflow --no-pager -l
sudo journalctl -u niftyflow -n 80 --no-pager
```

## Verify live UI and new resources

```bash
curl -fsS http://127.0.0.1:8090/health | python -m json.tool
curl -fsS 'http://127.0.0.1:8090/api/analyst/candles?limit=480' | python -m json.tool
curl -sI http://127.0.0.1:8090/analyst-ui.js | head -n 1
curl -sI http://127.0.0.1:8090/analyst-ui.css | head -n 1
curl -fsS http://127.0.0.1:8090/api/market-state | python -c 'import sys,json; s=json.load(sys.stdin); print(s.get("schema_version"),s.get("context_status"))'
```

Open your existing tunneled URL: `http://localhost:8090/`.

In the new **ORDER FLOW ANALYST** screen, verify the 1M/5M toggle, heatmap, candle drawing, AMT lines and major candidate bands. During live market hours, events emitted by the Event Engine should appear as **A**, **E** or **C** bubbles at their finalization time and event price; the event journal should also include them. Missing candidates are normal; events are **not** manufactured.

## Verify replay (works while exchange is closed)

1. Open `http://localhost:8090/replay`.
2. Choose a date from existing validated `NIFTY_DATA_ROOT` futures and depth files.
3. Set session start/end; initially consider a **short segment** to avoid expensive full-day DOM reconstruction.
4. Press **PREPARE / LOAD**. A new Phase 10 cache is created once per date+range+frame interval. This can take time and uses your existing data, not a broker call.
5. Use the replay's **Play/Pause, step, timestamp slider, prior/next event and 0.25×/0.5×/1×/2×** controls. The analyst chart above uses exactly the same 1M/5M, overlays, journal and inspection behavior as live.
6. Seek backward and verify that a later event/candle is not shown before its **available** timestamp.

For prolonged historical practice, it is preferable to run a separate replay service or your local workstation instead of heavily replaying DOM during a busy live session on a low-memory VPS.

## Important data limitations and interpretation

- The canvas is **Bookmap-inspired**, but not Bookmap's proprietary software. The heatmap shows displayed top-of-book/200-level Dhan snapshots retained during the open browser session. We cap and downsample visual columns; underlying engines continue to receive their own feed updates at full speed. On refresh, full historical depth heat does **not** come back automatically; use Replay for that.
- The 1-minute engine retains up to 480 completed bars **since its live process began**. It does not reconstruct 1m candles from a historical futures archive on restart. The AMT 5-minute engine does reconstruct existing current-session futures where possible.
- Bubbles are evidence of **candidate classifications** only, not proof of hidden orders, actual trades, institutions, or absorption/exhaustion truth.
- Quotes have occasionally shown 100+ ticks of spread. Quote/staleness warnings are kept visible rather than suppressed.
- AMT volume-at-price uses cumulative futures volume increments assigned to packet LTP, an approximation, not a footprint of exact traded volume by price.
- Regions represent currently observed resting liquidity and can be cancelled, crossed, or become stale. The canvas does not claim a guarantee of support/resistance.
- The existing `NO_SETUP`/`NO_TRADE` rules, Session coverage gating, signal journal, and `execution_enabled:false` remain unchanged.

## Rollback

```bash
cd ~/trading-bot/dhan-pipeline/niftyflow-terminal
sudo systemctl stop niftyflow
cp -a ~/niftyflow-phase10-backup/backend/. backend/
cp -a ~/niftyflow-phase10-backup/frontend/. frontend/
cp -a ~/niftyflow-phase10-backup/VERSION ./VERSION
sudo systemctl start niftyflow
```

New Phase 10 files may remain after rollback but old frontend/backend will not reference them. No data or existing Phase 8 replay caches are deleted by the overlay.
