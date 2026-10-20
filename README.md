# NIFTYFlow Terminal

A real-time and replayable NIFTY market-microstructure research terminal. It combines 5-minute AMT context, 1-minute execution context and high-resolution depth/flow evidence. Signals are deterministic paper observations, not broker orders or proof of profitability. Application version: [VERSION](VERSION).

## Start with the assigned Issue

- [GitHub Issues](https://github.com/hashimm10/niftyflow-terminal/issues): task scope and acceptance criteria; one Issue per focused implementation task.
- [CURRENT_STATUS](docs/CURRENT_STATUS.md): dated source/installation/live-verification evidence and unresolved issues.
- [Master architecture](docs/NIFTYFlow_Master_Roadmap_and_Architecture.md): design and research/data semantics; dated roadmap sections are historical checkpoints.
- [AGENTS.md](AGENTS.md): contributor/Codex instructions; read only material relevant to the assigned task.

Use the [repository layout](docs/REPOSITORY_LAYOUT.md) to locate components and focused checks. Consult the [Phase 9 guide](docs/phases/phase9/PHASE9_GUIDE.md) only for assigned historical-research work. Existing analytical engines are not a new build assignment.

## Deployment

The ordinary operator workflow, from a clean committed checkout in Windows Git Bash or a configured Bash environment, is:

```bash
bash deploy.sh
```

See [DEPLOYMENT.md](docs/DEPLOYMENT.md) for configuration, fresh approval, safeguards and result meanings. The unified collector and local terminal are separate services; do not use manual legacy service restarts or create another deployment mode. Installation success and live-feed verification are different outcomes. Current production state is documented only with its evidence date in [CURRENT_STATUS](docs/CURRENT_STATUS.md).

## Historical implementation notes

<details>
<summary>Earlier release notes (v0.9.1/Phase 3 and initial unified candidate)</summary>

These notes are retained for provenance, not current operating instructions or a task list. Within this section, “current”, “not yet implemented” and “not deployed” describe the release being discussed. Use VERSION, CURRENT_STATUS and the assigned Issue for present work. Technical research limitations remain applicable unless later verified evidence establishes otherwise.

NIFTYFlow is a live NIFTY microstructure terminal with a deterministic historical replay path. The live system uses Dhan 200-level DOM + NIFTY Futures Full + Spot. The research path uses recorded Parquet data and feeds the **same Event Engine V1 and Liquidity Zone Engine V1**.

## Architecture at the historical release

```text
Dhan / Parquet
      |
      +--> 200-level DOM ------> OrderBook / Depth reconstruction
      |                                |
      |                                +--> Heatmap
      |                                +--> DOM
      |                                +--> Liquidity Zone Engine V1
      |                                +--> Event Engine V1
      |
      +--> Futures Full ----------> TradeEngine
      |                                |
      |                                +--> LTP / volume / Delta / CVD
      |                                +--> Liquidity Zone Engine V1
      |                                +--> Event Engine V1
      |
      +--> Spot Ticker ----------> Spot display / replay state
```

Live mode and replay mode share the engine contracts. Replay uses recorded timestamps and never advances engines using wall-clock time.

## Important v0.7 issue fixed in v0.8

The first replay against 2026-10-05 processed 256795 records but reconstructed **0 complete depth books**. The supplied result showed 25855 futures inputs, 230940 spot inputs, `flow_missing_book=4991`, `events=0`, and `zones=0`. This was a data-reconstruction problem, not evidence that the Event/Zone engines had no activity. (Earlier supplied replay report; its chat attachment is not stored in this repository.)

The v0.8 reader no longer assumes `snapshot_id` represents a complete paired bid+ask book. It reconstructs bid/ask side packets using packet timestamps and the same 1500ms pairing tolerance used by the live OrderBookEngine. The old zero-depth replay artifacts must not be used for research.

## Live terminal

```text
/
```

Existing live dashboard remains the production UI. It now has a `↻ REPLAY` link to the interactive historical terminal.

## Interactive replay

```text
/replay
```

The replay UI provides:

- recorded-date selection
- cache preparation
- play/pause
- playback speed control: 0.5x to 20x
- seek timeline
- single-frame stepping
- jump to previous/next event
- historical 200-level DOM
- historical liquidity heatmap
- current historical liquidity zones
- event bubbles for absorption/exhaustion/continuation evidence
- event list + exact evidence detail
- replay LTP/volume/Delta/CVD/flow state

### Playback model

```text
Historical Parquet
        |
        v
Corrected deterministic Replay Engine V1
        |
        +--> TradeEngine
        +--> Liquidity Zone Engine V1
        +--> Event Engine V1
        |
        v
SQLite replay timeline cache
        |
        v
Interactive Replay UI
```

Every recorded engine input is still processed. The UI frame stream is only visually decimated to the configured frame interval (100ms by default) so the browser remains responsive.

## Historical runtime setup (superseded)

The earlier single-service restart/setup procedure is obsolete. Use the current [deployment guide](docs/DEPLOYMENT.md); do not apply legacy production commands from old release notes. The replay route remains `/replay`.

## CLI replay

The CLI replay is still available for research artifacts:

```bash
./.venv/bin/python -m tools.replay.replay_engine_v1 --date 2026-10-05
```

Windowed replay:

```bash
./.venv/bin/python -m tools.replay.replay_engine_v1 \
  --date 2026-10-05 \
  --start-time 09:15 \
  --end-time 10:30
```

Outputs:

```text
replay_runs/YYYYMMDD/
├── replay_summary.json
├── source_reader_stats.json
├── events.jsonl
├── events.csv
├── zone_updates.jsonl
├── zones.csv
└── result_manifest.json
```

The interactive cache is stored separately under:

```text
replay_cache/
```

## Historical data layout

```text
~/trading-bot/dhan-pipeline/data/nifty/
├── depth_200/YYYY/MM/DD/depth200_*.parquet
├── futures_full/YYYY/MM/DD/futures_*.parquet
└── spot/YYYY/MM/DD/spot_*.parquet
```

Options-chain files are not consumed by Replay Engine V1 yet.

## Validation commands

Run before deployment:

```bash
./.venv/bin/python -m tests.phase1_event_engine_test
./.venv/bin/python -m tests.phase2_liquidity_zone_test
./.venv/bin/python -m tests.replay_engine_v1_test
./.venv/bin/python -m tests.replay_depth_reader_test
./.venv/bin/python -m tests.replay_ui_cache_test
./.venv/bin/python -m tests.replay_ui_integration_test
./.venv/bin/python -m py_compile backend/*.py
```

## Research boundary

The replay currently validates microstructure state and event/zone behavior. It is **not** a profitability backtest. There is no simulated order fill, brokerage, slippage, MFE, MAE, target hit or P&L model yet.

The intended progression is:

```text
Event Engine V1                ✅
Liquidity Zone Engine V1       ✅
Deterministic Replay Engine    ✅
Interactive Replay UI V1       ✅
        |
        v
Zone + Event Interaction
        |
        v
Market Context Engine
        |
        v
Signal Engine V1
        |
        v
Execution / Backtest Layer
```

## Phase 2.1 lifecycle/accounting audit

v0.8.1 hardens the Liquidity Zone lifecycle. `zones_removed` is a true lifecycle-transition counter (one increment per transition into `REMOVED`), terminal zones are frozen, and a terminal level that later reappears begins a new lifecycle. Missing observations are reported separately from formal zone removal.

Run the offline comparison on a recorded day:

```bash
./.venv/bin/python -m tools.research.phase2_1_replay_compare --date 2026-10-06
```

Use `--start`, `--end`, and `--max-files` to scope the replay for quick experiments. The comparator uses the same reconstructed depth books for legacy and hardened engines and writes a machine-readable summary plus CSV lifecycle diagnostics.

## Phase 3 — Unified Feature Engine V1

Release `0.9.0-phase3-unified-feature-engine` adds a versioned `MarketState` contract that consumes the existing OrderBook/Trade, Liquidity Zone and Event Engine outputs. It is a feature/state layer only: **it does not generate LONG/SHORT signals or execute trades**.

Release `0.9.1-phase3-0-1-correctness` tightens feature semantics and data-quality visibility without adding a setup or signal engine. The live/replay state schema is now `NIFTYFlow-MarketState-V1.1`.

### Data contract

`backend/feature_engine.py` defines `FeatureEngineConfig`, `MarketState`, and `UnifiedFeatureEngineV1`.

- **Price / quote:** spot, futures LTP, book mid, best bid/ask, spread and spread in ticks.
- **DOM features:** top-N displayed bid/ask quantity and normalized imbalance `(bid_qty - ask_qty) / (bid_qty + ask_qty)`. This is displayed depth, not executed volume.
- **Flow features:** `delta` is the signed increment for the latest quote-classified packet (null if that packet has no directional classification); `cvd` is cumulative signed quote-classified volume since the current `TradeEngine` instance started. `estimated_delta` remains for backwards compatibility, but currently duplicates `cvd` and is not independent confirmation. Quantity confidence/evidence class describe the latest packet only, not the rolling window. `flow_imbalance_raw` and `delta_rate_raw` remain descriptive, while operational `flow_imbalance` and `delta_rate` are null until at least five distinct timestamped directional observations exist in the configured 10-second window. This is a conservative display threshold, not a validated trading threshold.
- **Liquidity:** nearest active bid/ask zones by absolute distance; strong-zone lists/counts; persistence, replenishment and displayed-reduction summaries. Distances are descriptive, not support/resistance predictions.
- **Event evidence:** most recent completed Event Engine result's component scores and bands. `strength` is only populated for a component if the event-level classifier selected that candidate family; otherwise it is `UNCONFIRMED`. The original raw component band remains available as `component_strength` for diagnostics. The event is not visible before its finalization/availability timestamp in replay. Scores remain candidate evidence, not ground-truth labels.
- **Price response:** 1s/5s/30s futures displacement in ticks and points using only a price observation at or before the target timestamp, with a bounded reference lag. Missing reference samples produce nulls.
- **Data quality:** source timestamps, source ages, `FRESH`/`STALE`/`MISSING` states, crossed-book status, spread classification (`NORMAL`, `WIDE`, `VERY_WIDE`, `CROSSED`, `MISSING`), flow-evidence status and quality flags. Defaults classify spread at >=10 ticks as `WIDE` and >=20 ticks as `VERY_WIDE`; warnings do not automatically discard otherwise valid data.
- **Future contexts:** AMT/5-minute fields (`VPOC`, `VAH`, `VAL`, `VWAP`, initial balance, auction state) and 1-minute execution context fields remain null/unavailable until Phase 4/5. No values are fabricated to fill the schema.

### Live API and feed

- `GET /api/market-state` — current feature contract.
- `GET /api/market-state/history?limit=100` — bounded recent snapshots.
- `GET /api/feature-engine` — engine health/counters/source timestamps.
- `GET /health` now includes the `feature_engine` health block.
- `/ws` publishes `type: "market_state"`; publication is rate-limited to about 4 updates/second except event updates. All raw engine inputs continue to be processed; only the websocket publication is throttled.

### Historical replay

Replay's shared `ReplayEngineV1` also feeds the Feature Engine. Each interactive replay frame now includes `market_state`, calculated as-of the frame's historical timestamp. Phase 3.0.1 uses cache version `NIFTYFlow-Replay-UI-V1.3-FeatureEngineV1.0.1` and cache filenames ending `_phase3_0_1` so older Phase 3 feature caches are not reused.

### Feature Engine configuration

Optional `.env` values (defaults are shown):

```dotenv
FEATURE_ENGINE_TICK_SIZE=0.05
FEATURE_ENGINE_TOP_DEPTH_LEVELS=10
FEATURE_ENGINE_FLOW_WINDOW_MS=10000
FEATURE_ENGINE_PRICE_REFERENCE_LAG_MS=2000
FEATURE_ENGINE_MAX_BOOK_AGE_MS=1500
FEATURE_ENGINE_MAX_FLOW_AGE_MS=2500
FEATURE_ENGINE_MAX_SPOT_AGE_MS=5000
FEATURE_ENGINE_MAX_LIQUIDITY_AGE_MS=2000
FEATURE_ENGINE_MAX_EVENT_AGE_MS=10000
FEATURE_ENGINE_MIN_DIRECTIONAL_OBSERVATIONS=5
FEATURE_ENGINE_SPREAD_WARNING_TICKS=10
FEATURE_ENGINE_SPREAD_CRITICAL_TICKS=20
```

### Validation

Run from the project root:

```bash
python -m tests.feature_engine_v1_test
python -m tests.phase1_event_engine_test
python -m tests.phase2_liquidity_zone_test
python -m tests.replay_engine_v1_test
python -m tests.replay_depth_reader_test
python -m tests.replay_ui_cache_test
python -m tests.replay_ui_integration_test
python -m tests.phase2_1_lifecycle_test
python -m tests.phase2_1_replay_compare_test
python -m py_compile backend/*.py
```

The Feature Engine adds no profitability claim. The `MARKET_SIDE_EXIT_OR_CROSS_LIKELY` multi-session result remains an offline research candidate and is not automatically promoted into a live signal feature: that offline exit classification is not yet emitted by the live engine as a finalized event.
## Historical unified-market candidate note (superseded)

The initial `feature/unified-dhan-market-data` review described an opt-in,
not-yet-deployed candidate. That release-time statement is not current deployment
evidence. See [CURRENT_STATUS](docs/CURRENT_STATUS.md). Earlier
[verification](docs/UNIFIED_MARKET_DATA_VERIFICATION.md),
[deployment](docs/UNIFIED_MARKET_DATA_DEPLOYMENT.md), and
[rollback](docs/UNIFIED_MARKET_DATA_ROLLBACK.md) records remain historical references.

</details>
