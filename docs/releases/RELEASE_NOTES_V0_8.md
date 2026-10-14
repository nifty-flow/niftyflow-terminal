# NIFTYFlow Terminal v0.8.0 — Interactive Replay UI V1

> File paths and commands reflect the repository reorganization. Release-time scope and results are unchanged.

## Why v0.8 exists

The first Replay Engine V1 run against the 2026-10-05 recording exposed a real historical-depth reconstruction problem: 25855 futures packets and 230940 spot packets were read, but **0 complete depth snapshots** reached the engines. The result was therefore unusable for replay-based validation: `flow_missing_book=4991`, `events=0`, and `zones=0`.

v0.8 fixes the depth replay path and adds a visual interactive replay layer.

## Depth replay fix

The v0.7 reader incorrectly assumed `snapshot_id` represented a complete bid+ask book. v0.8 reconstructs Dhan-style side packets from `received_at + side`, carries a packet cleanly across Parquet part-file boundaries, and pairs the latest bid/ask states within the same 1500ms tolerance used by the live OrderBookEngine.

This means different bid/ask snapshot IDs no longer prevent pairing.

The replay now also retains per-level order counts for the visual DOM while continuing to pass quantity-only maps to the Event and Liquidity Zone engines.

## Interactive Replay UI V1

Live terminal remains at `/`.

Historical replay is available at:

```text
/replay
```

The UI provides:

- date/session selection from the recorded NIFTY data root
- cache preparation with a progress/status indicator
- play / pause
- 0.5x / 1x / 2x / 5x / 10x / 20x playback
- timeline seek
- step back/forward
- jump to previous/next event
- exact replay timestamp with millisecond display
- historical DOM
- historical liquidity heatmap
- persistent Liquidity Zone Engine V1 state
- absorption / exhaustion / continuation event bubbles
- event tape and evidence detail panel
- replay market-state metrics including LTP, volume, Delta, CVD, buy/sell estimates and flow bias

## Architecture

```text
                 NIFTYFlow Terminal
                        |
              +---------+---------+
              |                   |
           LIVE MODE          REPLAY MODE
              |                   |
            Dhan             Replay Cache
              |                   |
              +---------+---------+
                        |
                  SAME V1 ENGINES
                        |
          +-------------+-------------+
          |             |             |
       Heatmap         Zones        Events
          |             |             |
          +-------------+-------------+
                        |
                       UI
```

The replay cache is built from the same deterministic Replay Engine V1. The UI does not implement another Event Engine or Liquidity Zone Engine.

## Replay cache

v0.8 stores a compact SQLite timeline under:

```text
replay_cache/
```

Only the visual frame stream is decimated (100ms by default). **Every recorded input is still processed by the engines.** The cache contains complete visual DOM/heatmap states for playback plus the full emitted event stream and zone lifecycle updates.

The cache is written atomically. A failed or interrupted build does not become a ready cache.

## Deployment

Preserve the existing v0.7/v0.6 virtual environment. No additional external package is required beyond the existing FastAPI application and the replay Pandas/PyArrow dependencies.

After replacing the deployment:

```bash
cd ~/trading-bot/dhan-pipeline/niftyflow-terminal
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m pip install -r requirements-replay.txt
python -m tests.phase1_event_engine_test
python -m tests.phase2_liquidity_zone_test
python -m tests.replay_engine_v1_test
python -m tests.replay_depth_reader_test
python -m tests.replay_ui_cache_test
python -m tests.replay_ui_integration_test
python -m py_compile backend/*.py
sudo systemctl restart niftyflow
```

Then open:

```text
http://localhost:8090/replay
```

Use the existing SSH tunnel to port 8090.

## First replay

Do **not** trust the old v0.7 `replay_runs/20261005` because it contains the pre-fix zero-depth result.

Use the UI's `PREPARE / LOAD` button first. It builds the interactive cache from the corrected depth reader.

The CLI replay is also corrected:

```bash
./.venv/bin/python -m tools.replay.replay_engine_v1 --date 2026-10-05
```

A healthy run must show `Depth snapshots` greater than zero. If it still shows zero, stop and inspect `source_reader_stats.json` rather than continuing to tune the engines.

## Research boundary

Interactive replay is a visualization/debugging tool. It does not yet simulate orders, slippage, fees, target hits, MFE/MAE or P&L. Those belong to the future Signal/Backtest layer.
