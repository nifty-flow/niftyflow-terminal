# Phase 10.4.3 — Oracle VPS deployment

> File paths and commands reflect the repository reorganization. Release-time scope and results are unchanged.

**Prerequisite:** Phase 10.4.2 is already deployed. **No replay-cache deletion or rebuild is required.** Upload `NIFTYFlow_Phase10_4_3_HistoricalLiquidity_Overlay.zip` to `/home/ubuntu`.

## Deploy (when no replay PREPARE job is actively running)

```bash
cd ~/trading-bot/dhan-pipeline/niftyflow-terminal

# Backup currently deployed files
mkdir -p ~/niftyflow-phase10-4-3-backup/backend ~/niftyflow-phase10-4-3-backup/frontend
cp -a backend/replay_api.py backend/replay_view.py backend/replay_timeline.py ~/niftyflow-phase10-4-3-backup/backend/
cp -a frontend/analyst-ui.js frontend/index.html frontend/replay.html ~/niftyflow-phase10-4-3-backup/frontend/
cp -a VERSION ~/niftyflow-phase10-4-3-backup/

sudo systemctl stop niftyflow
unzip -o ~/NIFTYFlow_Phase10_4_3_HistoricalLiquidity_Overlay.zip
source .venv/bin/activate
python -m compileall -q backend
python -m tests.phase10_4_3_test
python -m tests.phase10_4_2_test
python -m tests.phase10_4_replay_test
python -m tests.phase10_backend_test
python -m tests.replay_ui_integration_test
# Optional, if Node.js is installed:
node tests/phase10_4_3_chart_test.js
node tests/phase10_3_1_chart_test.js

sudo systemctl start niftyflow
sudo systemctl status niftyflow --no-pager -l
```

Open `http://localhost:8090/replay` via your existing SSH tunnel, then **Ctrl+Shift+R**.

## Confirm the existing 2026-10-13 prepared replay remains READY

```bash
curl -fsS \
 'http://127.0.0.1:8090/api/replay/resolve?date=2026-10-13&start=09:15&end=09:30&warmup=5' \
 | python -c 'import json,sys;d=json.load(sys.stdin);print("status",d.get("status"),"frames",d.get("meta",{}).get("frame_count"))'

python -m tools.replay.phase10_4_3_cache_probe --date 2026-10-13 --start 09:15 --end 09:30
```

The probe should report `status=READY` and `visual_history_source=EXISTING_FRAMES` for your **old** prepared cache. This is correct: it does **not** mean the cache is broken or needs rebuilding. `INDEXED` is expected only on caches freshly prepared after Phase 10.4.3. Any parity tests that pass do not substitute for live UI verification.

## Visual smoke test

1. Open the **already-prepared** October 13 09:15–09:30 session. Do not click Prepare unless it is missing.
2. Choose `5 min` or `10 min` Visible History to avoid wide empty pre-open space at the start of the replay; select longer windows as the session advances.
3. Play until ~09:20 and watch an amber band at its **fixed price**; its left edge should remain at its original observation time. Labels should not overlap.
4. Pause at ~09:23. Pan left to earlier history or select `20 min`; the earlier bands must be recovered from SQLite, not from the last 160 websocket frames.
5. Seek backwards to ~09:17. Confirm later bands and red/green depth from ~09:23 are **not visible yet**. Seek forward to ~09:23 to see them reappear at their original prices.
6. Refresh the replay page. The completed cache should auto-load and seek back to your saved timestamp, with historical bands backfilled.
7. Check `Historical liquidity: cached samples retained…` below the AMT readout. If the status shows a fetch error, inspect browser devtools Network for `/api/replay/analyst-history` and `journalctl` for the service.
8. Live mode uses the same corrected price-anchored band visibility. Its history retention is longer but is still browser-memory based; refreshing Live does not reconstruct the entire prior session.

## Optional API probe

```bash
cd ~/trading-bot/dhan-pipeline/niftyflow-terminal
START_MS=$(python -c "from backend.replay_jobs import _clock_ms;print(_clock_ms('2026-10-13','09:15'))")
END_MS=$(python -c "from backend.replay_jobs import _clock_ms;print(_clock_ms('2026-10-13','09:20'))")
curl -fsSG 'http://127.0.0.1:8090/api/replay/analyst-history' \
  --data-urlencode 'date=2026-10-13' \
  --data-urlencode 'start=09:15' \
  --data-urlencode 'end=09:30' \
  --data-urlencode "from_ts=$START_MS" \
  --data-urlencode "to_ts=$END_MS" \
  | python -c 'import json,sys;d=json.load(sys.stdin);print("status",d.get("status"),"source",d.get("source"),"samples",len(d.get("samples",[])))'
```

This endpoint queries **completed** replay caches only. It does not create a new job or issue any broker orders.

## Rollback

```bash
cd ~/trading-bot/dhan-pipeline/niftyflow-terminal
sudo systemctl stop niftyflow
cp -a ~/niftyflow-phase10-4-3-backup/backend/. backend/
cp -a ~/niftyflow-phase10-4-3-backup/frontend/. frontend/
cp -a ~/niftyflow-phase10-4-3-backup/VERSION VERSION
sudo systemctl start niftyflow
```

Rollback leaves old prepared cache files intact. Hard-refresh the browser to discard Phase 10.4.3 frontend assets.
