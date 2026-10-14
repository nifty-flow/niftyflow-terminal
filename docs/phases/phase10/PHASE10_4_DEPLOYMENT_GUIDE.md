# Phase 10.4 — Replay Performance & Persistent Cache

> File paths and commands reflect the repository reorganization. Release-time scope and results are unchanged.

Applies **over NIFTYFlow Phase 10.3.1**, on the Oracle VPS. Phase 9 remains parked. Only the replay subsystem is changed; live engine computations, trade-signal rules and broker execution are unchanged.

## Findings from the supplied Oct 13 VPS diagnostics

- `niftyflow` was running (530 MB resident memory reported) and the web API was responding.
- Two different replay jobs were preparing overlapping windows, 09:15–09:30 and 09:15–10:15.
- An unfinished 09:15–10:15 SQLite write-ahead log had grown to **215 MB**; another write-ahead log was **54 MB**. The temporary database files themselves remained approximately 4 KB because WAL data had not been checkpointed.
- No traceback or OOM kill was visible in the submitted excerpt. This suggests ongoing work, **not proof of progress or successful completion**.
- Multiple status polls did not carry clear stages or reliable persisted progress.

## Deployment

**Wait for an old replay to finish if you need that old cache.** Installing Phase 10.4 restarts the service and interrupts any unfinished old-format preparation. Old `.sqlite.tmp*` files are **not** completed caches and cannot be resumed by the new engine.

Upload `NIFTYFlow_Phase10_4_ReplayPerformance_Overlay.zip` to `/home/ubuntu/`, then:

```bash
cd ~/trading-bot/dhan-pipeline/niftyflow-terminal

# Back up code; replay_cache is deliberately left untouched.
mkdir -p ~/niftyflow-phase10-4-backup/backend ~/niftyflow-phase10-4-backup/frontend
cp backend/replay_api.py backend/replay_engine.py backend/replay_timeline.py ~/niftyflow-phase10-4-backup/backend/
cp frontend/replay.html ~/niftyflow-phase10-4-backup/frontend/
cp VERSION ~/niftyflow-phase10-4-backup/

sudo systemctl stop niftyflow
unzip -o ~/NIFTYFlow_Phase10_4_ReplayPerformance_Overlay.zip
source .venv/bin/activate

python -m compileall -q backend
python -m tests.phase10_4_replay_test
python -m tests.phase10_backend_test
python -m tests.phase10_2_trail_test
python -m tests.phase4_replay_amt_seed_test
python -m tests.phase7_setup_engine_test
python -m tests.phase8_signal_engine_test
python -m tests.replay_ui_integration_test

sudo systemctl start niftyflow
sudo systemctl status niftyflow --no-pager -l
```

The existing Phase 4 AMT startup recovery may still take a couple of minutes. **Do not repeatedly restart while it initializes**. Force-refresh `/replay` with `Ctrl+Shift+R`.

## Try the first replay

1. Select Oct 13, 09:15–09:30. Click **PREPARE / LOAD** once.
2. The status panel now shows queued / previous-session seed / engine replay / metadata / ready, a bounded progress percentage, recorded packets and visual frames. Real source processing may remain expensive; do not expect instant full-depth replay.
3. Refresh the browser while it is preparing. The selected date and window return, and the UI reattaches to the **existing server job**. It does not start a second processing job.
4. When ready, the cache is saved in `replay_cache/replay_*_phase10_4_capture250.sqlite`. Reopen it again; it should load without replaying the engines.
5. To validate window reuse, prepare **09:15–10:15** only once, then select **09:25–09:30**. The smaller window should open from the prepared larger cache, provided its data-source fingerprint is unchanged.

**Capture resolution:** the replay writer now stores one visual snapshot about every **250 ms**, independent of playback speed. Every recorded source input is still processed by the engines. Fine-grained visual frames below 250 ms cannot be reconstructed from this new cache; the UI labels this limitation.

**Provenance:** when viewing a small window cut from a longer prepared session, AMT and other rolling engine state can include earlier causally available observations. It may differ from separately replaying a short window with only 5 minutes warmup. The interface returns the originating prepared window in metadata.

## Diagnose preparation

```bash
cd ~/trading-bot/dhan-pipeline/niftyflow-terminal
python -m tools.replay.phase10_4_cache_report --date 2026-10-13 --start 09:15 --end 09:30

curl -fsS 'http://127.0.0.1:8090/api/replay/resolve?date=2026-10-13&start=09:15&end=09:30&warmup=5' | python -m json.tool
curl -fsS 'http://127.0.0.1:8090/api/replay/jobs' | python -m json.tool

sudo journalctl -u niftyflow -n 100 --no-pager
```

`ready` means the source fingerprint and SQLite cache metadata were validated. `preparing` means the worker is active, `queued` waits behind another worker, `interrupted` means the service stopped before completion, and `error` includes a reason. **Only one preparation runs at a time per single-process NIFTYFlow service.**

A browser refresh / browser closure does *not* interrupt the worker. A **server restart still interrupts the worker**, which must then restart from its beginning. Phase 10.4 deliberately does not claim byte-level resumption of an incomplete engine state, which would be unsafe without serializing all causal engines.

### Old temporary cache cleanup (optional)

After **confirming the old service has stopped**, and only if you no longer need to inspect its unfinished jobs, list the obsolete temp/WAL files:

```bash
find replay_cache -maxdepth 1 -name '*.sqlite.tmp*' -ls
```

Review them before removing old-format `.tmp`, `.tmp-wal` and `.tmp-shm` files. **Do not delete completed `.sqlite` files**, and do not delete a `.tmp` belonging to a running Phase 10.4 job. Cleanup is intentionally not automatic.

## Rollback

```bash
cd ~/trading-bot/dhan-pipeline/niftyflow-terminal
sudo systemctl stop niftyflow
cp ~/niftyflow-phase10-4-backup/backend/*.py backend/
cp ~/niftyflow-phase10-4-backup/frontend/replay.html frontend/replay.html
cp ~/niftyflow-phase10-4-backup/VERSION VERSION
sudo systemctl start niftyflow
```

The added `backend/replay_jobs.py` and `backend/replay_view.py` are unused after restoring the original `replay_api.py`; leaving them in place does not affect operation. New-format caches remain separate from previous caches.

## Performance / integrity notes

- Exact and covering cache lookups validate the cache schema and file sizes/mtimes of selected source partitions, plus nearest prior-session futures. Changed inputs invalidate reuse.
- Source file pruning happens only when filenames consistently indicate `YYYYMMDD_HHMM_partN`; unknown formats force conservative full-file reading. A 15-minute safety margin protects near-window records. It does **not** deliberately skip engine inputs inside the replay window.
- Reduced visual frame writes, no disposable WAL, and omitted redundant zone-history copies lower I/O and memory demands. The full event/zone engine is still evaluated on every reconstructed book.
- Current `ReplayEngineV1` research runs retain zone-update history by default. Only the interactive timeline opts out of keeping that duplicate archive.
- The cache is published atomically only after frame count and metadata integrity checks; incomplete `.tmp` files are never returned as ready.
- Full speedup needs an Oct 13 real-data benchmark. Report duration, processed records, frames, and resident RAM. If still too slow, profile engine processing independently from SQLite and consider a **local workstation** for full-session generation.
