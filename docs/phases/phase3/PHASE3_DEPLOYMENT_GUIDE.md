# NIFTYFlow v0.9.1 — Phase 3.0.1 Correctness Upgrade

> File paths and commands reflect the repository reorganization. Release-time scope and results are unchanged.

This is a focused correctness pass over the deployed v0.9.0 Phase 3 package. It does not add trade signals or order execution.

## Before applying

1. Stop `niftyflow` and back up the current project folder.
2. Preserve the existing `.env`, raw Parquet datasets, research-validity manifest, Phase 2.1.3 audit results, and any unrelated local files.
3. Extract the v0.9.1 package into the existing project root and allow listed application files to overwrite. The archive excludes `.env` and raw datasets.

## What changes

- Market-state schema: `NIFTYFlow-MarketState-V1.1`.
- `delta` / dashboard Packet Δ: signed latest packet increment only when quote-classified BUY/SELL and `volume_delta > 0`; otherwise null/—.
- `cvd`: cumulative signed quote-classified quantity since the current TradeEngine instance started. The current implementation does not automatically reset at the trading-day boundary.
- `estimated_delta`: kept for compatibility; it currently mirrors CVD and must not be counted as separate confirmation.
- Rolling flow imbalance/rate: raw values remain available as `flow_imbalance_raw` and `delta_rate_raw`; operational `flow_imbalance` and `delta_rate` are null until at least 5 distinct timestamped directional observations occur in the 10-second window by default.
- Quantity confidence/evidence class: applies to the latest packet, not the whole 10-second window.
- Spread warning thresholds default to 10 ticks (`WIDE`) and 20 ticks (`VERY_WIDE`). Crossed books are flagged separately.
- Event component bands remain diagnostic; `strength` is shown as `UNCONFIRMED` unless the event-level classifier selected that candidate family.
- Replay cache version is `NIFTYFlow-Replay-UI-V1.3-FeatureEngineV1.0.1`; filenames now end `_phase3_0_1`, isolating the changed state contract from older caches.

## Optional configuration

Append only the desired overrides to the current `.env`:

```dotenv
FEATURE_ENGINE_MIN_DIRECTIONAL_OBSERVATIONS=5
FEATURE_ENGINE_SPREAD_WARNING_TICKS=10
FEATURE_ENGINE_SPREAD_CRITICAL_TICKS=20
```

## Validate after extraction

Activate the same virtual environment used by the service, then run from the project root:

```bash
python -m py_compile backend/*.py
python -m tests.feature_engine_v1_test
python -m tests.phase1_event_engine_test
python -m tests.phase2_liquidity_zone_test
python -m tests.replay_engine_v1_test
python -m tests.replay_depth_reader_test
python -m tests.replay_ui_cache_test
python -m tests.replay_ui_integration_test
python -m tests.phase2_1_lifecycle_test
python -m tests.phase2_1_replay_compare_test
python -m tests.smoke_test  # requires the project dependencies, including dhanhq
```

If any test fails, do not proceed to Phase 4 yet. Capture the first traceback and restore your backup or fix the specific regression.

## Restart and smoke test

```bash
sudo systemctl restart niftyflow
sudo systemctl status niftyflow --no-pager -l
curl -s http://127.0.0.1:8090/health | python3 -m json.tool
curl -s http://127.0.0.1:8090/api/market-state | python3 -m json.tool
curl -s http://127.0.0.1:8090/api/feature-engine | python3 -m json.tool
```

Expected: source connections and counters continue updating while the market feed is active; `/api/market-state` reports schema `NIFTYFlow-MarketState-V1.1`; inspect `flow_imbalance_status`, `flow_imbalance_raw`, `delta_rate_status`, `delta_rate_raw`, `spread_status`, `data_quality.quality_flags`, `flow_features.latest_packet`, `flow_semantics`, and candidate-family `evidence_status`. A flow imbalance of `null` with `INSUFFICIENT_OBSERVATIONS` is intentional until the threshold is met.

The first interactive replay cache built after this upgrade uses a new filename/version. Do not manually delete old caches; they may be retained as rollback/reference artifacts.

## Interpretation boundary

These are data-semantic and quality-visibility corrections, not validated trading rules. Wide spread is a warning, not a proven feed error. A selected event family is candidate evidence—not ground truth. Keep signal/strategy validation separate and do not enable automated trading on this basis.
