# Phase 10.4.1 — Replay Profiling & Hot-Path Optimization

> File paths and commands reflect the repository reorganization. Release-time scope and results are unchanged.

Install **over NIFTYFlow Phase 10.4**. This is a narrow Python-only update; the Phase 10.3.1 live/replay UI remains unchanged, as do setup rules, trade inference, and paper-only execution safeguards.

## Why this patch

October 13, 2026, 09:15–09:30 replay returned `READY`, **2,152 frames**, **266 Event Engine observations**, **16,137 processed replay records** and **546.507 seconds of engine + timeline work**. Its completed 33.1-MiB UI cache is reusable. A separate full-day preparation was interrupted after 96,000 records. Those figures are baseline measurements supplied by the VPS, not synthetic timings.

Code review exposed two unnecessary costs:

1. `LiquidityZoneEngineV1.on_book()` was sorting the same ~200 quantity values *once per level*. Phase 10.4.1 sorts each side once and finds exact legacy tie-inclusive ranks with binary search. The legacy `_percentile()` helper remains available.
2. Interactive replay rescanned the full zone archive a second time after `EventEngine.on_book()`, which does not mutate liquidity state. That scan can produce no changes, and has been removed **only in the replay orchestrator**. The lifecycle engine still sees every recorded book, futures price and classified flow packet.

We added opt-in, nested timing for source decoding/merging, per-engine processing, zone history, frame assembly, JSON compression, and SQLite insertion. The interactive cache builder enables this automatically and records it under `meta.build_profile.stage_timings`.

## Deployment on VPS

**Wait for running replay preparations to finish or consciously accept their interruption.** Service restart stops unfinished Phase 10.4 jobs. Do not delete the `replay_cache` directory: your **READY** 09:15–09:30 session will still be usable after this update.

Upload `NIFTYFlow_Phase10_4_1_ReplayProfiling_Overlay.zip` to `/home/ubuntu/`, then:

```bash
cd ~/trading-bot/dhan-pipeline/niftyflow-terminal

mkdir -p ~/niftyflow-phase10-4-1-backup/backend
cp backend/liquidity_zone_engine.py backend/replay_engine.py \
   backend/replay_timeline.py ~/niftyflow-phase10-4-1-backup/backend/
cp VERSION ~/niftyflow-phase10-4-1-backup/

sudo systemctl stop niftyflow
unzip -o ~/NIFTYFlow_Phase10_4_1_ReplayProfiling_Overlay.zip
source .venv/bin/activate

python -m compileall -q backend
python -m tests.phase10_4_1_test
python -m tests.phase10_4_replay_test
python -m tests.phase2_liquidity_zone_test
python -m tests.phase6_major_liquidity_test
python -m tests.phase7_setup_engine_test
python -m tests.phase8_signal_engine_test
python -m tests.replay_ui_integration_test

sudo systemctl start niftyflow
sudo systemctl status niftyflow --no-pager -l
```

The existing AMT current-day historical startup recovery can take a few minutes. Wait for server initialization before querying its APIs.

## Verify the existing cache remains READY

```bash
curl -fsS 'http://127.0.0.1:8090/api/replay/resolve?date=2026-10-13&start=09:15&end=09:30&warmup=5' \
  | python -c 'import json,sys; r=json.load(sys.stdin); print(r.get("status"),r.get("meta",{}).get("frame_count"))'
```

Expected (if source files are unchanged): `ready 2152`. **Do not re-prepare the same cached window just to inspect the old recording.** Cache schema/version and the source fingerprint algorithm are intentionally unchanged, since causal outputs have been regression-tested for parity. Older READY caches do **not** contain the new stage-timing report.

## Run a fresh, independent 15-minute performance benchmark

When market is closed and no other replay jobs are active, run:

```bash
python -m tools.benchmarks.phase10_4_1_profile \
  --date 2026-10-13 \
  --start 09:15 --end 09:30 \
  --baseline-seconds 546.507
```

The benchmark reads recorded Parquet files and replays all recorded events, but builds an **isolated SQLite cache** in `replay_cache/benchmarks/`; it does not overwrite or invalidate any UI caches or paper journals. The separate benchmark SQLite is **deleted after success by default**; a JSON report persists, and `--keep-cache` retains it for manual inspection. It cannot be accidentally loaded as a normal UI cache.

For a lighter pilot, choose `--end 09:20` (there is no directly comparable 5-minute baseline). Optional `--data-root` and `--output-dir` override storage locations. Do not run multiple full-depth benchmarks at once on the Oracle VPS.

Share the final benchmark report from:

```text
replay_cache/benchmarks/benchmark_20261013_0915_0930_profile.json
```

The output includes `source.decode_and_merge`, `record.depth_total` with nested `depth.zone_on_book`, `depth.zone_observe`, `depth.event_on_book`, `depth.feature_book`, `depth.major_liquidity`, `timeline.on_record_total`, `timeline.frame_assembly`, `timeline.frame_json_compress`, and `timeline.frame_sqlite_insert`. **Nested stage totals overlap and should not all be summed.** This will identify the next bottleneck if the actual replay still takes too long.

## Validation and limitations

- Focused tests compare exact percentile behavior (including ties), lifecycle snapshots/counters, replay events, zone state, and major liquidity with the legacy logic on controlled streams.
- Full Event/AMT/Setup/Signal engine and replay regressions were run against the composed prior release in the packaging environment.
- A synthetic 200-level liquidity benchmark was faster, but **we have not measured production-speed improvement with your real Dhan Parquet files**. The VPS benchmark above is needed to validate that.
- No recorded futures/depth/spot packets are intentionally dropped. The 250-ms visual capture resolution remains that of Phase 10.4; no frontend files or replay schema changes are needed.
- Broker order placement remains disabled. Phase 9 remains parked.

## Rollback

```bash
cd ~/trading-bot/dhan-pipeline/niftyflow-terminal
sudo systemctl stop niftyflow
cp ~/niftyflow-phase10-4-1-backup/backend/*.py backend/
cp ~/niftyflow-phase10-4-1-backup/VERSION VERSION
sudo systemctl start niftyflow
```

The profiling script/tests can remain in the project; they do not affect runtime. Completed `.sqlite` replay caches are not modified by rollback.
