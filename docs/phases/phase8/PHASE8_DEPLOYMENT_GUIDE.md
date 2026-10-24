# NIFTYFlow Phase 8 — Paper-Only Signal Engine V1

> File paths and commands reflect the repository reorganization. Release-time scope and results are unchanged.

**Release:** `0.14.0-phase8-paper-signal-v1`  
**Base:** verified Phase 7 v0.13.0. Install this **overlay**, not as a standalone repository.  
**No broker execution code, no order APIs, no actual/paper fill simulator.**

## 1. Behavior and scope

Phase 8 consumes the *timestamped Phase 7 Setup Engine output* and the same causal MarketState used by the live application and replay. Its default status is `NO_TRADE`. It emits a one-time `PAPER_SIGNAL` **only** if the setup is a **new** `SETUP_CANDIDATE` and every secondary gate passes. The paper observation carries `hypothetical_side: BUY|SELL`, LTP reference, structural invalidation reference, setup/event/region identifiers, and explicit unmodeled costs/fills; it contains no quantity, target, broker order, actual fill, or P&L. It is **not** a trading instruction.

V1 independently checks: eligible complete Phase 7 checks; causal, fresh 1-minute trigger; session time 09:20–15:15 IST; current book/flow/liquidity source status; `NORMAL` spread and uncrossed quotes; current OPEN_ANCHORED 5-minute auction profile and complete major-liquidity source; current futures reference within 80 ticks of setup's reference; correct structural invalidation direction and 2–300 tick separation; duplicate candidate, 3-minute cooldown, and 6 paper observations per session. All thresholds below are **research defaults**, not calibrated statistical limits. The Phase 7 context itself validates flow/event/location/proximity. Phase 8 refuses to promote a `WATCH` or `NO_SETUP` even if other fields look promising.

There is **no standalone reward-to-risk gate** because Phase 7 does not output a validated target. Signal V1 is PAPER-ELIGIBILITY ONLY; it does not establish trading feasibility. Cost, slippage, strike selection, fills, stop fills, trade lifecycle and win/loss evaluation belong to later research and a separate explicit paper-fill model.

**V1 interpretation proposed for strategy-owner approval:** current analytical
units are 0.05 NIFTY points per tick, so 80-tick reference drift means 4.00 points
and 2–300-tick invalidation separation means 0.10–15.00 points. Verified exchange
ticks used by PaperPlan are separate. Signal does not bypass Setup's checks or
restore events hidden by Feature: the default integrated Feature/Setup event-age
upper bound is 10 seconds, despite Setup's independent 20-second bound. See the
[V1 analytical units and event contract](../../V1_ANALYTICAL_UNITS_EVENT_CONTRACT.md).
This records current behavior, not original design intent, calibrated limits or
a strategy/configuration change.

## 2. Install on Oracle VPS

Upload `NIFTYFlow_Phase8_PaperSignal_Overlay.zip` into `/home/ubuntu/` and back up the running Phase 7 application. Do NOT overwrite `.env` or your Parquet collection.

```bash
cd ~/trading-bot/dhan-pipeline/niftyflow-terminal
mkdir -p ~/niftyflow-phase8-backup
cp -a backend frontend VERSION ~/niftyflow-phase8-backup/
sudo systemctl stop niftyflow
unzip -o ~/NIFTYFlow_Phase8_PaperSignal_Overlay.zip
source .venv/bin/activate
python -m compileall -q backend
python -m tests.phase8_signal_engine_test
python -m tests.phase7_setup_engine_test
python -m tests.phase6_major_liquidity_test
python -m tests.phase5_execution_context_test
python -m tests.feature_engine_v1_test
python -m tests.amt_context_engine_v1_test
python -m tests.phase4_0_1_recovery_test
python -m tests.phase4_replay_amt_seed_test
python -m tests.replay_ui_integration_test
python -m tests.smoke_test
sudo systemctl start niftyflow
```

Startup still performs **Phase 4 current-session futures recovery before opening port 8090**. It may take two or more minutes; do not repeatedly restart. Once the journal logs recovery and Uvicorn announces startup, check HTTP.

```bash
sudo journalctl -u niftyflow -n 120 --no-pager | tail -n 80
curl -fsS http://127.0.0.1:8090/api/signal-context | python -m json.tool
curl -fsS http://127.0.0.1:8090/health | python -c 'import json,sys; print(json.load(sys.stdin).get("signal_engine"))'
curl -fsS http://127.0.0.1:8090/api/market-state | python -c 'import json,sys; x=json.load(sys.stdin); print(x.get("schema_version")); print(x.get("context_status")); print(x.get("signal_v1"))'
curl -fsS 'http://127.0.0.1:8090/api/paper-signal-history?limit=10' | python -m json.tool
```

Expected version: `NIFTYFlow-MarketState-V1.5`; `context_status.signal_v1` normally `NO_TRADE`, occasionally `PAPER_SIGNAL` only at a qualifying *new* candidate. `NO_TRADE` is **success**, not a connection fault. For earlier `SETUP_CANDIDATE` observations the signal engine may remain `NO_TRADE` due to quote, age, cooldown or risk gates. Inspect `blocking_reasons` and `checks` rather than lowering quality thresholds.

## 3. Journal / restart behavior

Live paper observations are appended to a per-session JSONL file under:

`$NIFTY_DATA_ROOT/paper_signals/YYYY-MM-DD.jsonl`

(or `PAPER_SIGNAL_JOURNAL_ROOT` when explicitly set). This is **separate from recorded market Parquet files**. The journal is read at startup to recover same-day paper candidate IDs and cooldown/day count. The journal writer never runs during replay; replays use isolated deterministic in-memory engines. The REST endpoint `/api/paper-signal-history` returns **in-process** recent history including same-day restored observations (up to 100), and the on-disk JSONL is the durable artifact. After midnight a new file is used. Journaling errors are logged; when disk writing fails, observations may not survive restart, so check disk and journal logs before trusting duplicate counts across restarts.

The journal does not include fills or transactions; `estimated_fill_price`, `quantity`, `target_price`, and projected P&L are `null`.

## 4. New REST / replay / UI

- `GET /api/signal-context`: latest Phase 8 decision (`NO_TRADE` or one-time `PAPER_SIGNAL`).
- `GET /api/paper-signal-history?limit=25`: recent emitted paper observations (not orders).
- `GET /health`: `signal_engine`, `paper_signals_today`, `paper_history_size`, `stats`, and `execution_enabled: false`.
- `GET /api/market-state`: `signal_v1`, `context_status.signal_v1`, MarketState V1.5.
- Live dashboard and Replay UI: **Phase 8 — Paper Signal** panel, includes blocking reasons and latest paper observation reference.
- Replay cache filename: `_phase8_paper_signal_v1.sqlite`; cache schema identifier: `NIFTYFlow-Replay-UI-V1.8-PaperSignal-V1`. Rebuild the intended small window only; do not rerun any previous full-depth audit just for deployment.

## 5. Conservative research limitations

1. The Dhan futures quote may be wide or incomplete; `VERY_WIDE`/`WIDE` prevents paper promotion.
2. Cumulative-volume derived flow and approximate profile do **not** prove transaction-level aggressor volume or order absorption.
3. A paper reference price is **not a fill**. No actual execution performance or risk/reward can be inferred from Phase 8 outputs.
4. After live integration, run *bounded* replay checks, examine candidate frequency/false positives, and use a separate cost-aware paper-fill simulation for Phase 9 and forward paper validation for Phase 10.
5. No broker credentials, order placement, API trade endpoints, or automatic execution are added in this overlay.

### Rollback

Stop service, restore the backed-up `backend`, `frontend`, and `VERSION` directories/files, and start service. The Phase 8 paper journal can be retained for audit and is not a required Phase 7 dependency.
