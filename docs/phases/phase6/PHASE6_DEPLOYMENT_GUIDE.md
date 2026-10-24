# NIFTYFlow Phase 6 — Major Displayed Liquidity Region Aggregation V1

> File paths and commands reflect the repository reorganization. Release-time scope and results are unchanged.

**Release:** `0.12.0-phase6-major-liquidity` (overlay patch; requires the installed Phase 5 code and Phase 4.0.1 recovery).

**Scope:** Evidence-only spatial aggregation of ACTIVE `DEVELOPING` and `STRONG` *displayed DOM liquidity level lifecycles*. This does **not** detect true execution, prove market participants' intent, promise support/resistance or produce LONG / SHORT signals.

## What changes

- `backend/major_liquidity_engine.py`: new deterministic, bounded source-agnostic aggregation engine.
- `backend/liquidity_zone_engine.py`: `active_zone_rows()` full active, nonterminal source. Crucially **not** the `max_zones`-capped UI snapshot; no change to existing lifecycle/scoring.
- `backend/app.py`: live depth and futures integrations, new `/api/major-liquidity-zones`, startup `/health` metrics, existing MarketState and initial WebSocket snapshot.
- `backend/feature_engine.py`: optional causal `major_liquidity` in MarketState V1.3; future and stale aggregates are suppressed. All old fields remain.
- `backend/replay_engine.py`: uses same aggregator and same full underlying lifecycle source as live, at the replay timestamp.
- `backend/replay_timeline.py` and `backend/replay_api.py`: new replay cache/schema version and cache **filename** to avoid silently reusing pre-Phase 6 frames (the existing prepare path does not validate cached schema versions).
- `frontend/index.html`, `frontend/replay.html`: small dedicated candidate-region panels. Display candidate evidence only, no automatic trading controls.
- `tests/phase6_major_liquidity_test.py`: causal and edge-case unit/replay integration coverage.
- `tests/feature_engine_v1_test.py`, `tests/replay_ui_integration_test.py`: schema and replay assertions updated.
- `VERSION`: updated release marker.

## Evidence rules (V1 defaults)

**Units clarification (proposed V1 interpretation; strategy-owner approval pending):**
the default analytical tick is 0.05 NIFTY points, independently of a verified
exchange tick. Existing 10/30-tick aggregation bounds mean 0.50/1.50 points;
they are not automatically rescaled from contract metadata. See the
[analytical units and availability contract](../../V1_ANALYTICAL_UNITS_EVENT_CONTRACT.md)
for current behavior, approval status and regression coverage; this is not proof
of original design intent or a threshold change.

1. Candidates come only from `current_qty > 0` active level lifecycles in `DEVELOPING` or `STRONG`, grouped **separately** by BID and ASK.
2. Neighboring **distinct** price levels may merge when the next gap is <= 10 ticks (0.50 points at 0.05 tick size); a region's total width may not exceed 30 ticks (1.50 points). Prevents huge chain-merges.
3. A `MAJOR_CANDIDATE` must have at least two separate contributing price levels, two *material* members each representing at least 10% of the region's observed displayed quantity, at least one STRONG level, and quantity-weighted level score >= 70.
4. Others are `OBSERVED_CLUSTER`, not major. A single massive level alone never qualifies.
5. Total displayed quantity is a *snapshot sum*, **not** traded volume or inferred executable volume. Scores and replenishment counts are descriptive aggregations; their correlation does not constitute independent confirmation.
6. `region_id` remains stable only while constituent **lifecycle zone IDs overlap**. An entirely new set at the same prices receives a new ID. Region IDs are only stable within an engine process; they reset on restart.
7. Out-of-order timestamps cannot rewind state. Previous session grouping is cleared on session change; the newest input cannot be shown in an earlier replay frame. Missing / stale book source (>2.5 seconds) degrades the aggregate and cannot create `MAJOR_CANDIDATE`.
8. At most 1,500 source rows are processed and 30 output regions are displayed per update; inputs exceeding the bound are explicitly `INCOMPLETE_LIQUIDITY_SOURCE` and **do not** qualify as major. A >30 region UI truncation is flagged.

**Research note:** Phase 6 uses existing zone score/persistence/replenishment; it does not reproduce the Phase 2.1.3 MARKET_SIDE exit study or add execution inference. Quote-quality warnings and sparse reconstructed flow still need to gate later Phase 7 setup research. A grouped BID/ASK band is not independently validated support/resistance.

## Deployment (Oracle Ubuntu VPS)

Upload `NIFTYFlow_Phase6_MajorLiquidity_Overlay.zip` into your VPS user's home directory (`/home/ubuntu`). This is **not** a full replacement of your existing code and contains no `.env`, credentials, recorded market data or databases.

```bash
cd ~/trading-bot/dhan-pipeline/niftyflow-terminal

# Back up precisely the source dirs that the overlay changes, plus VERSION.
mkdir -p ~/niftyflow-phase6-backup
cp -a backend frontend VERSION ~/niftyflow-phase6-backup/

sudo systemctl stop niftyflow
unzip -o ~/NIFTYFlow_Phase6_MajorLiquidity_Overlay.zip
source .venv/bin/activate

python -m compileall -q backend
python -m tests.phase6_major_liquidity_test
python -m tests.feature_engine_v1_test
python -m tests.replay_ui_integration_test
python -m tests.phase5_execution_context_test
python -m tests.amt_context_engine_v1_test
python -m tests.phase4_0_1_recovery_test
python -m tests.phase4_replay_amt_seed_test
python -m tests.phase2_liquidity_zone_test
python -m tests.replay_engine_v1_test
python -m tests.replay_depth_reader_test
python -m tests.replay_ui_cache_test
python -m tests.phase2_1_lifecycle_test
python -m tests.smoke_test

sudo systemctl start niftyflow
sudo journalctl -u niftyflow -f --no-pager
```

Use `Ctrl+C` to exit the journal follow **without stopping the service**. Phase 4.0.1 still reconstructs today's futures data during startup: allow approximately 2–3 minutes before judging a refused port. The new Phase 6 aggregator does **not** add a historical DOM startup reconstruction.

### Verify after live feeds reconnect

```bash
curl -fsS http://127.0.0.1:8090/health | python -c 'import json,sys; d=json.load(sys.stdin);print("depth",d.get("depth_connected"),"futures",d.get("futures_connected"),"major",d.get("major_liquidity"))'

curl -fsS http://127.0.0.1:8090/api/major-liquidity-zones | python -m json.tool

curl -fsS http://127.0.0.1:8090/api/market-state | python -c 'import json,sys; d=json.load(sys.stdin);print("schema",d.get("schema_version"));print("status",d.get("context_status",{}).get("major_liquidity"));print("major",d.get("major_liquidity",{}).get("major_candidate_count"));print("quality",d.get("major_liquidity",{}).get("data_quality"))'
```

Expected: schema `NIFTYFlow-MarketState-V1.3`, engine and health visible, depth feed connected, and `major_liquidity` in both REST and live dashboard. **Zero major candidates is valid**—it means no grouping meets the conservative thresholds. Immediately after startup, `NO_SESSION_DATA`/`DEGRADED` can be expected until complete book updates arrive.

For replay, **prepare a new cache** (Phase 6 filename) for a short, already-valid day/time window before attempting heavy full-day replay. Existing Phase 4/5 replay caches are intentionally not reused. The replay page will render Phase 6 bands from each causal `market_state` frame. Do not rerun the multi-hour Phase 2.1.3 audits to deploy Phase 6.

## Rollback

```bash
cd ~/trading-bot/dhan-pipeline/niftyflow-terminal
sudo systemctl stop niftyflow
cp -a ~/niftyflow-phase6-backup/backend/. backend/
cp -a ~/niftyflow-phase6-backup/frontend/. frontend/
cp ~/niftyflow-phase6-backup/VERSION VERSION
sudo systemctl start niftyflow
```

The rollback keeps the original datasets and AMT checkpoint untouched. Files added by Phase 6 can remain inert; remove them only if desired after rollback.

## Validation scope

Local: 13 new Phase 6 tests, 10 Phase 3, 7 Phase 5, 7 AMT, 4 recovery, 2 prior-session, replay UI/cache and existing Event/Liquidity/replay/lifecycle tests passed. New REST route registration and JSON shape checked with a stub Dhan SDK because `dhanhq` is not installed in the packaging environment. **Live Dhan connectivity and a full historical Parquet replay have not been tested in this build environment.** VPS `tests/smoke_test.py` must be run with the real installed SDK.
