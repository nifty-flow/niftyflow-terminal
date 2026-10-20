# NIFTYFlow Phase 9 — Historical Research V1 (v0.15.0-research)

> **Scope:** Release-time research guide; use only for an assigned historical-research Issue. It is not a mandatory first-session task or a production deployment runbook. See [CURRENT_STATUS](../../CURRENT_STATUS.md), [AGENTS.md](../../../AGENTS.md) and the [current deployment guide](../../DEPLOYMENT.md). Run research in an isolated workstation environment using the appropriate pinned dependencies; package-install/path examples below are historical examples, not instructions to change the production environment. Research semantics and release results below are preserved.

> File paths and commands reflect the repository reorganization. Release-time scope and results are unchanged.

**Deployment model:** additive research-only tools; no changes to live backend, `systemd`, brokers, dashboards, or Phase 8 engine rules. No restart necessary. Designed against the Phase 8 `backend.replay_engine` and `backend.replay_timeline` APIs.

## Step A — metadata-only inventory (do this first)

From the NIFTYFlow terminal repository root after unzipping:

```bash
source .venv/bin/activate
python -m pip install pyarrow pandas  # only if not installed
python -m tools.research.phase9_inventory --data-root ~/trading-bot/dhan-pipeline/data/nifty \
  --output-dir ~/phase9-research/inventory
```

The script lists day-folder file count/size, Arrow metadata row count/schema, metadata read errors, and a **provisional** `CANDIDATE_FOR_PACKET_AUDIT` label when both depth and futures files exist. It never decodes full depth rows. Missing spot is recorded but not an eligibility failure. If pyarrow is not available, `--filesystem-only` is a weaker check and marks row counts unknown.

**Important:** a candidate is **not certified usable**. Metadata cannot establish continuous 09:15–15:30 coverage, reliable timestamp order, complete 200x2 book pairing, contract identity/expiry consistency, or packet-loss gaps. Those need a bounded packet integrity review before treating results as research-quality.

Review `~/phase9-research/inventory/inventory.csv`; select **one** promising recent full trading date for pilot replay, preferably with a usable nearest previous trading session. Avoid known feed-disconnect days for the first pilot.

## Step B — single-day pilot replay (heavy; run on workstation)

This command runs the **existing complete replay engine** against selected depth and futures files (it is **not** a lightweight pass). DO NOT do this automatically over all dates or on a memory-constrained VPS.

```bash
python -m tools.research.phase9_validate --date 2026-10-05 \
  --data-root /path/to/your/data/nifty \
  --output-dir /path/to/phase9-results
```

Substitute an actual date from your inventory and your real data-root. Standard folder structure:
`depth_200/YYYY/MM/DD/depth200_*.parquet`, `futures_full/YYYY/MM/DD/futures_*.parquet`, optionally `spot/YYYY/MM/DD/spot_*.parquet`.

This directly calls `backend.replay_engine.ReplayEngineV1` and seeds nearest prior session using `backend.replay_timeline._seed_previous_session_amt`. It processes **all** records inside the replay evaluation window, then writes `phase9_summary.json`, `phase9_observations.csv`, plus existing `replay_summary.json` and `events.csv`, `zones.csv` (the latter are the replay engine's normal outputs). It does not produce a UI SQLite cache and does not write per-book zone updates.

`--max-depth-files N` and `--max-futures-files N` are debugging caps **only**; capped results cannot establish full-session setup rates. `--no-spot` removes that source, so quality gates may reject additional patterns. Data after the evaluation window are not used; the study will report missing forward observations as null.

**Output semantics**:
- `setup_status_last_per_minute` / `signal_status_last_per_minute`: last futures-observed state in each minute, NOT time-weighted counts and NOT total evaluations.
- Blocking reasons: same per-minute last state only. Absence is not evidence a reason never occurred.
- Candidate and paper counts are deduplicated by ID during callback; paper signals remain hypothetical observations, NOT positions or fills.
- Responses at 1, 5, 15 and 30 minutes: first futures packet **at or after** the horizon, at most 10 seconds late. Missing observations are censored (`null`); no interpolation or later-session substitution.
- Mean/median raw price response is descriptive only; not a causal effect, significance test, return, or strategy edge. Overlapping observations are strongly correlated; do not count them as independent trades.
- Replay-derived futures `LTP` and directional classifications are vendor/normalization observations, not verified executions or actual order fills.

## Step C — evaluation policy after pilot

Check AMT prior seed status, source timestamp/gap audit, Setup WATCH reasons, signal frequency, and whether the 1m and quote-quality gates genuinely function. Compare against matched day/time and volatility controls **before** claims of predictive information. Hold out whole trading sessions (rather than random ticks), calculate day-clustered confidence intervals, and pre-register thresholds before tuning.

Actual net P&L requires a *separate* explicit executable instrument and contract calendar, spread/slippage model, fees/taxes, fill assumptions, targets/exits, and sizing. Those are **not** included in Phase 9 V1.

## Local checks

```bash
python -m tests.phase9_tests
python -m compileall -q tools/research/phase9_inventory.py tools/research/phase9_validate.py
```

No live service downtime needed for this package.
