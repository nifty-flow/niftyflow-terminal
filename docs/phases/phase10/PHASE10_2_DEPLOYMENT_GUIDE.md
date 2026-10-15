# NIFTYFlow v0.15.2 — Phase 10.2 Analyst UI (live + replay)

> File paths and commands reflect the repository reorganization. Release-time scope and results are unchanged.

**Install over Phase 10.1 (v0.15.1) only.** Phase 9 stays parked. The patch updates the frontend and read-only chart data endpoints; it does **not** modify Event, AMT, Liquidity, Setup, Paper Signal or broker-execution decision algorithms. Auto-execution stays disabled.

## Deploy to Oracle VPS

1. Upload `NIFTYFlow_Phase10_2_AnalystUI_Overlay.zip` to `/home/ubuntu/`.
2. SSH into the VPS and run:

```bash
cd ~/trading-bot/dhan-pipeline/niftyflow-terminal
mkdir -p ~/niftyflow-phase10-2-backup
cp -a frontend backend VERSION ~/niftyflow-phase10-2-backup/

sudo systemctl stop niftyflow
unzip -o ~/NIFTYFlow_Phase10_2_AnalystUI_Overlay.zip
source .venv/bin/activate

python -m compileall -q backend
python -m tests.phase10_2_trail_test
python -m tests.phase10_backend_test
python -m tests.phase8_signal_engine_test
python -m tests.phase7_setup_engine_test
python -m tests.phase6_major_liquidity_test
python -m tests.phase5_execution_context_test
python -m tests.replay_ui_integration_test
# Node.js optional:
node tests/phase10_2_chart_test.js
node tests/phase10_analyst_ui_test.js
node tests/phase10_1_chart_test.js

sudo systemctl start niftyflow
sudo systemctl status niftyflow --no-pager -l
```

### Allow AMT recovery to complete

The existing AMT current-session futures reconstruction happens **before Uvicorn starts listening**, and has previously taken around two minutes. Wait for `Uvicorn running on http://127.0.0.1:8090` in:

```bash
sudo journalctl -u niftyflow -n 100 --no-pager
```

Open `http://localhost:8090/` (your existing SSH tunnel), and hard-refresh using **Ctrl+Shift+R**. Replay remains at `http://localhost:8090/replay`.

## Verify

```bash
curl -fsS http://127.0.0.1:8090/health | python -m json.tool
curl -fsS 'http://127.0.0.1:8090/api/analyst/amt-levels?limit=2400' | python -m json.tool
curl -fsS 'http://127.0.0.1:8090/api/analyst/candles?limit=480' | python -m json.tool
curl -fsS http://127.0.0.1:8090/api/setup-context | python -m json.tool
```

The AMT trail response includes `points`, `observed_count`, `checkpoint_count`, and `persist_errors`. Each sample has its own observation time and `source` (`OBSERVED` or `RECOVERED_5M_CLOSE`). `observed_count` can be zero until futures flow starts; historical recovered 5M checkpoints are not invented 1-minute VWAP paths. The journal is written by default under `${NIFTY_DATA_ROOT}/analyst_amt_trails/amt_trail_YYYY-MM-DD.jsonl`. Every 15 seconds of valid futures-derived AMT samples, not every depth packet.

## UI behavior

- **1M:** 2-second A/E/C candidate events visually clustered by class/direction/proximity, with a default *Medium+* evidence filter. Click **All strengths** to see every candidate; no engine event is deleted.
- **5M:** Same underlying 2-second events, but grouped per 5-minute candle by class/direction, top two representative categories; overlapping markers show only the strongest. All underlying events remain in the journal. This does not create a 5-minute classification.
- **Size:** Family-normalized strength: A maximum 15; E/C maximum 10. It is **not a probability or observed execution quantity**.
- **Color:** Green = classified aggressive BUY; red = classified aggressive SELL. Red absorption may reflect potential passive BID defense and hypothesized *upward* response; green absorption may reflect passive ASK defense and hypothesized *downward* response. Never equate this with a confirmed reversal.
- **VWAP/VAH/VAL/VPOC:** Color-coded historical observed trails. Hover over an older time to read **the earlier observed values**, rather than today's latest level drawn backward. `RECOVERED_5M_CLOSE` samples are marked/dashed; intervals with no recorded observations remain gaps.
- **Price response:** Diamond annotations appear at later, *known* 1M candle closes, only when the observed price moves at least 1 point relative to the candidate's hypothesized direction. Orange diamond = adverse, green = favorable. This is a **price response**, not independent trade confirmation. Large (>30s) packet gaps suppress the response assessment.
- **Major/resting zones:** Time-bound amber bands, with major regions limited near the visible/current price region. Their observed presence is not guaranteed future liquidity.
- **Setup:** A `WATCH` or `SETUP_CANDIDATE` can show current trigger/invalidation references starting at its available timestamp. `NO_SETUP` and `NO_TRADE` are expected safe defaults.
- **Performance:** DOM heatmap layer cached between changes to the sampled book/time viewport; candle/marker/AMT overlays remain responsive without recomputing the full book heat on every market state packet.

## Replay cache note

The Phase 10.2 replay cache has a new filename suffix `_phase10_2_amt_trail_v1.sqlite` and AMT trail table. Preparing an old date will **replay historical input once again** to create this new cache. This is required to get causally timestamped historical VAH/VAL/VWAP/VPOC samples across timeline seeks. Do not rename old replay caches to bypass this migration.

## Rollback

If the UI or backend fails:

```bash
cd ~/trading-bot/dhan-pipeline/niftyflow-terminal
sudo systemctl stop niftyflow
cp -a ~/niftyflow-phase10-2-backup/frontend/. frontend/
cp -a ~/niftyflow-phase10-2-backup/backend/. backend/
cp ~/niftyflow-phase10-2-backup/VERSION ./VERSION
sudo systemctl start niftyflow
```

The new AMT trail journal files are read-only historical display artifacts and can remain on disk after a rollback.

## Known limitations / validation boundaries

- Browser smoke tests and synthetic replay verify the UI code paths but not real live chart fluidity with your Dhan network. Confirm both live 1M and 5M charts during a market session.
- Browser refresh retains the in-process samples using the bootstrap endpoint; service restarts restore past **observed** samples from the JSONL journal. If Phase 10.2 wasn't running during a past minute, it can't retroactively infer that minute's exact developing VWAP/VAH/VAL from the 5-minute checkpoints.
- The historical profile remains an approximation using futures cumulative-volume increments assigned to packet LTP; Dhan's classified aggressive-flow observations are not a complete exchange print tape.
- `VERY_WIDE_SPREAD`, missing flow, partial AMT coverage and stale snapshots remain quality warnings. No entry, trade fill, profit, stop execution or proven edge is inferred by the UI.
