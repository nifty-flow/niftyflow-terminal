# Phase 5 — 1-minute Execution Context Engine V1

> File paths and commands reflect the repository reorganization. Release-time scope and results are unchanged.

**Prerequisite:** Phase 4.0.1 already installed; backfill of current-session AMT is working. This patch is **not** a complete application.

## Scope

- Deterministic IST session-aligned 1-minute futures OHLC bars from existing live/replay futures observations.
- Live `/api/execution-context` and `execution_context` in `/health`; `execution_1m` embedded in `/api/market-state` and replay `market_state` frames.
- Explicit completed versus developing bars, fresh/unknown flow, nearby active DOM zones, data-quality flags, 1-minute acceptance/rejection *evidence only*.
- Quality gates honor partial AMT and unknown/insufficient futures flow. No inferred fills or trading signals.
- Isolated instance on replay; cache version bumped to prevent stale Phase 4-only frames.

## Installation on VPS

Upload `NIFTYFlow_Phase5_Execution1M_Overlay.zip` to `/home/ubuntu/`.

```bash
cd ~/trading-bot/dhan-pipeline/niftyflow-terminal
mkdir -p ~/niftyflow-phase5-backup/backend
cp backend/{app,feature_engine,replay_engine,replay_timeline}.py ~/niftyflow-phase5-backup/backend/
sudo systemctl stop niftyflow
unzip -o ~/NIFTYFlow_Phase5_Execution1M_Overlay.zip
source .venv/bin/activate
python -m compileall -q backend
python -m tests.phase5_execution_context_test
python -m tests.feature_engine_v1_test
python -m tests.amt_context_engine_v1_test
python -m tests.phase4_0_1_recovery_test
python -m tests.phase4_replay_amt_seed_test
python -m tests.replay_ui_integration_test
python -m tests.smoke_test
sudo systemctl start niftyflow
```

**Note:** Phase 4.0.1's current-session futures backfill can delay startup by approximately two minutes on this VPS. Check journal until `Uvicorn running` before interpreting an early `connection refused` as a crash. Phase 5 itself does not add an historical startup replay.

```bash
sudo journalctl -u niftyflow -n 80 --no-pager
curl -fsS http://127.0.0.1:8090/api/execution-context | python -m json.tool
curl -fsS http://127.0.0.1:8090/api/market-state | python -c 'import json,sys; x=json.load(sys.stdin); print(x.get("execution_1m")); print(x.get("context_status"))'
curl -fsS http://127.0.0.1:8090/health | python -c 'import json,sys; print(json.load(sys.stdin).get("execution_context"))'
```

## Cautions

1. Phase 5 intentionally does **not** backfill 1-minute context from futures files after restart. It warms up from live futures packets. The 5-minute AMT uses its own independent, tested recovery.
2. The 1-minute bars are sparse-source estimates using *observed* futures LTP. No true exchange volume-at-price or independently verified aggressor-side trading volume is claimed.
3. Acceptance/rejection is lightweight two-completed-bar / level-reentry **candidate evidence**. It is not a confirmed pattern or a trading signal. Developing VAH/VAL can move; historical strategies must test finalized/as-of levels.
4. A 5m AMT previous-session reference with `PARTIAL` coverage remains ineligible for authoritative previous-session value setups.
5. The dashboard receives `execution_1m` through market state, but this overlay adds no separate graphical panel. REST and replay payload are the integration surfaces for Phase 5.
6. This build was regression-tested locally. Verify live Dhan ingestion and UI after deployment. Do not enable auto-trading.
