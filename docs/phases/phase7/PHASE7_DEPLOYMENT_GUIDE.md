# NIFTYFlow Phase 7 — Setup Engine V1

> File paths and commands reflect the repository reorganization. Release-time scope and results are unchanged.

**Release:** `0.13.0-phase7-setup-v1` · **Requires:** Phase 6 (`0.12.0-phase6-major-liquidity`), plus the existing Phase 4.0.1 / Phase 5 layers. Install as an **overlay**, not a full replacement.

## Scope

Phase 7 is a deterministic **evidence-assembly** layer between the Unified Feature Engine and the future Signal Engine. It reads a causal `MarketState`, builds a structured setup observation, and stops. **It does not produce order entries, targets, execution actions, or a LONG/SHORT signal.** Its directional bias is `BUY_BIAS` / `SELL_BIAS`, which does not authorize trading.

It intentionally uses *developing* same-session VAH/VAL, sourced from the Phase 4 approximate volume profile, and does **not** silently substitute partial previous-session boundaries. It does not infer actual fills/cancellations from DOM changes or accept an Event Engine candidate as confirmed absorption/continuation.

## Setup families

| Phase 5 completed 1-minute evidence | Setup family | Research bias | Matching Event Engine evidence | Required major displayed region |
|---|---|---|---|---|
| `REENTRY_ABOVE_DEVELOPING_VAL` | `VALUE_REJECTION` | `BUY_BIAS` | completed `ABSORPTION_CANDIDATE`, aggressive `SELL` | `BID` |
| `REENTRY_BELOW_DEVELOPING_VAH` | `VALUE_REJECTION` | `SELL_BIAS` | completed `ABSORPTION_CANDIDATE`, aggressive `BUY` | `ASK` |
| `TWO_1M_CLOSES_ABOVE_DEVELOPING_VAH` | `VALUE_ACCEPTANCE` | `BUY_BIAS` | completed `CONTINUATION_CANDIDATE`, aggressive `BUY` | `BID` |
| `TWO_1M_CLOSES_BELOW_DEVELOPING_VAL` | `VALUE_ACCEPTANCE` | `SELL_BIAS` | completed `CONTINUATION_CANDIDATE`, aggressive `SELL` | `ASK` |

These are **V1 research hypotheses**, not validated strategies. They are deliberately selective and subject to later replay outcomes.

## Status contract

- `NO_SETUP`: no recognized, completed 1-minute Phase 5 price pattern (normal default).
- `WATCH`: price pattern exists, but one or more evidence or quality checks fail. `blocking_reasons` identifies every failure.
- `SETUP_CANDIDATE`: all required tests pass on timestamped, contemporaneous information. Still *not* a signal.
- `STALE` / `NO_SESSION_DATA`: source not usable at the requested timestamp.

`SETUP_CANDIDATE` requires **all** of: anchored current AMT session, a close-confirmed 1-minute pattern no older than 15 seconds, fresh futures/book/liquidity inputs, `NORMAL` valid spread, continuous completed bar (max 15-second gap), Phase 5 `suitable_for_setup_research`, ready quote-classified directional flow with at least 5 distinct observations and +/-0.20 imbalance, fresh/complete Phase 6 major-candidate source, a matching BID/ASK region within 80 ticks of the completed bar's relevant high/low, a correctly classified/directed Event Engine candidate with a *completed causal window*, event available before setup evaluation and within 20 seconds, and event price within 100 ticks of the developing value-area trigger. A structured price invalidation level with 2-tick buffer must exist with 2–300 ticks of directional distance.

The invalidation is **a diagnostic structural reference**, not an order stop. `objective`, `reward_to_risk`, `trade_signal`, and `order` remain `null`. Phase 8 will have to define its own signal and risk criteria after replay validation.

**V1 interpretation proposed for strategy-owner approval:** at the current 0.05
analytical tick, region/event distances above are 4.00/5.00 NIFTY points; the
invalidation buffer is 0.10 points and risk-distance bounds are 0.10–15.00 points.
These analytical units are independent of verified exchange price increments.
Setup's 20-second event-age check is a standalone upper bound measured from
actual emission. Feature's default visibility ends after 10 seconds, so the
normal integrated upper bound is the minimum: 10 seconds, inclusive. All other
eligibility checks remain required. This clarifies existing behavior, not original
design intent or approval to widen freshness. See the
[V1 contract and boundary tests](../../V1_ANALYTICAL_UNITS_EVENT_CONTRACT.md).

**Phase 6 UI truncation safeguard:** the existing 30-region display cap is unchanged. The Phase 6 source now also emits a complete, bounded `setup_candidate_regions` array (max 64 candidates) and a `setup_candidates_complete` flag. If this separate list becomes incomplete, Phase 7 refuses promotion instead of quietly ignoring hidden regions.

**Causality:** Engine evaluates inputs in source-timestamp order. A price pattern is only eligible after its 1-minute candle closes. Candidate ID uses session date, pattern, and confirmation timestamp. Repeated packets for the same closed bar never increment the candidate counter twice. Next session resets IDs. Future or stale context cannot appear in earlier replay frames.

## Apply on Oracle VPS

First upload `NIFTYFlow_Phase7_SetupEngine_Overlay.zip` into `/home/ubuntu/`. Back up the existing project source, then:

```bash
cd ~/trading-bot/dhan-pipeline/niftyflow-terminal
mkdir -p ~/niftyflow-phase7-backup
cp -a backend frontend VERSION ~/niftyflow-phase7-backup/

sudo systemctl stop niftyflow
unzip -o ~/NIFTYFlow_Phase7_SetupEngine_Overlay.zip
source .venv/bin/activate

python -m compileall -q backend
python -m tests.phase7_setup_engine_test
python -m tests.phase6_major_liquidity_test
python -m tests.feature_engine_v1_test
python -m tests.replay_ui_integration_test
python -m tests.phase5_execution_context_test
python -m tests.amt_context_engine_v1_test
python -m tests.phase4_0_1_recovery_test
python -m tests.phase4_replay_amt_seed_test
python -m tests.phase1_event_engine_test
python -m tests.phase2_liquidity_zone_test
python -m tests.smoke_test

sudo systemctl start niftyflow
sudo systemctl status niftyflow --no-pager -l
```

Phase 4.0.1 replays the day's futures Parquet archive during startup and can delay Uvicorn binding by roughly 2–3 minutes or longer depending on archive size/VM load. Do not restart solely because port 8090 is not bound immediately.

## Health and live checks

```bash
curl -fsS http://127.0.0.1:8090/health | python -c 'import sys,json;d=json.load(sys.stdin);print("depth",d.get("depth_connected"),"futures",d.get("futures_connected"));print("phase7",d.get("setup_engine"))'

curl -fsS http://127.0.0.1:8090/api/setup-context | python -m json.tool

curl -fsS http://127.0.0.1:8090/api/market-state | python -c 'import json,sys;d=json.load(sys.stdin);print("schema",d.get("schema_version"));print("contexts",d.get("context_status"));s=d.get("setup_v1") or {};print("setup",s.get("status"));print("blockers",s.get("blocking_reasons"));print("signal",s.get("trade_signal"))'

curl -fsS http://127.0.0.1:8090/api/major-liquidity-zones | python -c 'import json,sys;d=json.load(sys.stdin);print("major",d.get("major_candidate_count"));print("setup region list complete",d.get("setup_candidates_complete"));print("setup candidate regions",len(d.get("setup_candidate_regions") or []))'
```

Expect MarketState **V1.4**, `/api/setup-context` with `NO_SETUP`, `WATCH` or `SETUP_CANDIDATE`, and a Phase 7 panel in both live/replay dashboards. A full trading session with only `NO_SETUP` or `WATCH` is possible and does **not** mean the engine is broken: the current Dhan classified-flow sample may be sparse and the futures DOM spread is often flagged wide. **Do not relax guards merely to force candidates.**

## Replay

Use the Replay UI on a short previously validated interval with healthy source windows. Phase 7 changes both `CACHE_VERSION` and replay cache **filename** to `_phase7_setup_v1.sqlite`, preventing Phase 6 cached frames from silently masquerading as new frames. The same `SetupEngineV1` is used for replay and live.

Replay test/engine correctness does **not** prove the historical trading edge. Before Phase 8: compare candidate frequency, source flags, behavior after confirmation, event clustering and forward price paths in valid replay windows; then paper observe. No large DOM audit needs rerunning for deployment.

## Rollback

```bash
cd ~/trading-bot/dhan-pipeline/niftyflow-terminal
sudo systemctl stop niftyflow
cp -a ~/niftyflow-phase7-backup/backend/. backend/
cp -a ~/niftyflow-phase7-backup/frontend/. frontend/
cp ~/niftyflow-phase7-backup/VERSION VERSION
sudo systemctl start niftyflow
```

Rollback leaves recorded Parquet, AMT checkpoints and `.env` alone. Added Phase 7 source files may remain inert when the original Phase 6 app is restored.

## Build validation scope

Local tests: 18 Phase 7 tests, 13 Phase 6, 10 Feature Engine, 7 Phase 5, 7 AMT, 4 recovery, 2 prior-session, Event/Zone/Lifecycle/Replay and UI cache/integration tests passed. REST route import/registration verified with **stub Dhan SDK**. Both frontend scripts pass `node --check`. The Dhan-dependent `tests/smoke_test.py` cannot run in the packaging environment because `dhanhq` is absent; run it in your deployed VPS virtualenv. Full Parquet replay and VPS feed integration must be verified by the user.
