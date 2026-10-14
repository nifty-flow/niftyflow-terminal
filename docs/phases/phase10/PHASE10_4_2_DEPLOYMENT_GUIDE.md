# Phase 10.4.2 — Liquidity Hot-Path Optimization

> File paths and commands reflect the repository reorganization. Release-time scope and results are unchanged.

Base: NIFTYFlow v0.15.4.1 (Phase 10.4.1) already deployed.
Target: v0.15.4.2. This is a **backend overlay**, not a full project and not a database migration.

## What changed

- `backend/liquidity_zone_engine.py`: exact legacy-score sorting with top-N serialization; persistent ordered BID/ASK key index to avoid repeatedly filtering all zones; unchanged lifecycle scoring, gates, counting, and event order.
- `backend/replay_engine.py`: **interactive-replay-only** deferred public-zone archive, omits redundant per-zone dictionary creation when no state/interactions/replenishment changed; retains timestamped reference-price snapshots for terminal/pruned zones; keeps the old eager archive mode by default for research workflows. Shares current post-depth ranked zone snapshot with timeline.
- `backend/replay_timeline.py`: enables deferred archive in interactive preparation and reuses the zone snapshot already computed for feature processing, instead of regenerating it per visual frame.
- `tests/phase10_4_2_test.py`: golden Phase 10.4.1 lifecycle parity + eager/deferred zone, event, frame parity.
- `tools/benchmarks/phase10_4_2_microbench.py`: synthetic comparison with equality checks (no Dhan credentials, requests, or orders).

**No replay cache format bump**: Phase 10.4 completed caches remain reusable subject to existing source-signature checks. No UI modification. No trading logic, classification rules, setup gates, or signal orders changed.

## Install (when no preparation is running)

Upload `NIFTYFlow_Phase10_4_2_LiquidityHotpath_Overlay.zip` to `/home/ubuntu/`.

```bash
cd ~/trading-bot/dhan-pipeline/niftyflow-terminal
mkdir -p ~/niftyflow-phase10-4-2-backup/backend
cp -a backend/liquidity_zone_engine.py backend/replay_engine.py backend/replay_timeline.py ~/niftyflow-phase10-4-2-backup/backend/
cp -a VERSION ~/niftyflow-phase10-4-2-backup/
sudo systemctl stop niftyflow
unzip -o ~/NIFTYFlow_Phase10_4_2_LiquidityHotpath_Overlay.zip
source .venv/bin/activate
python -m compileall -q backend
python -m tests.phase10_4_2_test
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

**Important:** A service restart interrupts any unfinished preparation. A partially prepared `.tmp` cache cannot be resumed; finished `.sqlite` caches are retained. Do not remove your existing replay_cache directory.

## Confirm old completed cache still opens

```bash
curl -fsS 'http://127.0.0.1:8090/api/replay/resolve?date=2026-10-13&start=09:15&end=09:30&warmup=5' | python -c 'import json,sys;d=json.load(sys.stdin);print("Status:",d.get("status"));print("Frames:",d.get("meta",{}).get("frame_count"))'
```
Expected if source files are unchanged: `Status: ready`, `Frames: 2152`.

## Quick synthetic benchmark (runs offline, changes no caches)

```bash
python -m tools.benchmarks.phase10_4_2_microbench --records 320 --iterations 3
```

Prints independent timing of eager (previous interactive archive) and deferred archive paths **on the same optimized core**; asserts event/zone parity. It does not isolate every optimizer change or establish a real-market runtime prediction.

## Isolated full Dhan replay benchmark

A full benchmark takes several minutes. Run off-market and only when the VPS is otherwise idle; it does **not** replace or delete your ready UI cache.

```bash
python -m tools.benchmarks.phase10_4_1_profile --date 2026-10-13 --start 09:15 --end 09:30 --baseline-seconds 677.480
cat replay_cache/benchmarks/benchmark_20261013_0915_0930_profile.json
```

Compare `engine_and_frames_seconds` to previous instrumented **677.480 seconds**; compare total elapsed to previous **702.784 seconds**. CPU contention and profiler overhead can influence results; compare event, zone and frame counts as well as stage timings. The new profile also contains `zones.finalize_archive`.

Previous source counts: 16,137 replay records, 2,152 frames, 266 events, 128,364 zone updates. These are the parity reference for identical unchanged input files; do not silently ignore discrepancies.

## Roll back (if service or parity checks fail)

```bash
cd ~/trading-bot/dhan-pipeline/niftyflow-terminal
sudo systemctl stop niftyflow
cp -a ~/niftyflow-phase10-4-2-backup/backend/. backend/
cp -a ~/niftyflow-phase10-4-2-backup/VERSION ./VERSION
sudo systemctl start niftyflow
```

Send the Phase 10.4.2 real benchmark JSON and any errors. Keep Phase 9 research parked until live/replay functionality remains stable.
