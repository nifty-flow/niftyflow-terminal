# NIFTYFlow v0.9.0 — Phase 3 Unified Feature Engine V1

> File paths and commands reflect the repository reorganization. Release-time scope and results are unchanged.

## Included

- Added `backend/feature_engine.py` with `FeatureEngineConfig`, typed `MarketState` contract, and `UnifiedFeatureEngineV1`.
- Standardized price/BBO, top-N DOM imbalance, quote-aware per-packet delta, cumulative CVD/session delta, rolling classified-flow imbalance/rate, nearest liquidity zones, zone persistence/replenishment/reduction summaries, causal event evidence, price displacement, source freshness, and data-quality flags.
- Integrated the feature layer into the live callback path and health snapshot.
- Added `GET /api/market-state`, `GET /api/market-state/history`, and `GET /api/feature-engine`.
- Added websocket `type: "market_state"` messages. UI publication is rate-limited; incoming engine observations are never throttled.
- Added a live dashboard panel for the standardized state.
- Integrated feature states into the shared deterministic Replay Engine and interactive replay frame cache.
- Bumped the replay cache version and added `_phase3` to cache filenames so feature-less caches are not reused.
- Added `tests/feature_engine_v1_test.py` and assertions that replay frames include a timestamp-aligned MarketState.
- Documented the config fields, REST endpoints and semantics in README.

## Design boundaries

- The engine emits features, not LONG/SHORT recommendations or orders.
- A non-classifiable packet delta is null rather than a fabricated zero.
- Displacement requires a causal prior price sample within the configured lag; no future price is used.
- Event evidence is not visible until its recorded available/finalized timestamp and is not treated as truth.
- AMT/5-minute fields and 1-minute execution context remain null until Phases 4 and 5.
- The offline `MARKET_SIDE_EXIT_OR_CROSS_LIKELY` research label is not exposed as live evidence because the existing live engine does not yet emit that offline label.

## Test status

`tests/feature_engine_v1_test.py`, event engine tests, liquidity-zone tests, replay tests, replay cache/UI integration tests, and Phase 2.1 lifecycle/comparison tests pass in the build environment. Python modules compile successfully; frontend JavaScript syntax is checked with Node.
