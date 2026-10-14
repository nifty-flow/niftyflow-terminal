# NIFTYFlow Phase 3.0.1 — Change Manifest

Release: `0.9.1-phase3-0-1-correctness`

## Purpose

Small correctness pass for live feature interpretation and replay consistency. No strategy signals, order routing, or automated execution are added.

## Changed behavior

1. **Packet delta vs cumulative values**
   - Dashboard `Packet Δ` represents the signed `volume_delta` from the latest packet only when the existing quote-aware classifier labels it BUY or SELL.
   - `CVD` remains the cumulative signed quote-classified volume from the active `TradeEngine` instance.
   - `estimated_delta` remains API-compatible but is explicitly documented as a duplicate of CVD in the current implementation.

2. **Minimum evidence for rolling flow imbalance**
   - Default minimum: 5 distinct millisecond timestamps with directionally classified observations in the configured rolling window.
   - `flow_imbalance_raw` is diagnostic only.
   - `flow_imbalance` and `delta_rate` are null until the minimum is met; `flow_imbalance_status` / `delta_rate_status` explain why. Raw values remain available for diagnostics.
   - Latest-packet quantity confidence is separated from rolling-window observation count.

3. **Quote quality**
   - `spread_status` reports `NORMAL`, `WIDE`, `VERY_WIDE`, `CROSSED`, or `MISSING`.
   - Default `WIDE` threshold: 10 ticks. Default `VERY_WIDE` threshold: 20 ticks.
   - `data_quality.quality_flags` provides machine-readable warnings; wide spread is a warning, not automatic rejection.

4. **Event score semantics**
   - `component_strength` preserves the raw component band.
   - Effective `strength` is only the component band when the overall event classification selects that family and `causal_window_complete` is true; otherwise it is `UNCONFIRMED`.
   - `evidence_status` makes the event-level decision/unknown window explicit.

5. **Replay compatibility**
   - Schema: `NIFTYFlow-MarketState-V1.1`.
   - Cache version: `NIFTYFlow-Replay-UI-V1.3-FeatureEngineV1.0.1`.
   - Cache filename suffix: `_phase3_0_1`.

## Overlay files

The overlay ZIP contains only changed/new files. Extract it at the existing project root after backing up the project and stopping the service. Preserve `.env`, raw Parquet data, manifests, audit outputs, and all caches. The old cache files are intentionally retained; the new key prevents reusing them.

## Regression coverage

The updated feature-engine tests cover low sample count vs raw flow ratio, flow readiness after the threshold, wide and crossed spreads, event-level classification vs component score band, and partial causal windows. Existing Phase 1/2/replay regression tests were also run. The Dhan-dependent smoke test requires the `dhanhq` package and should be run in the deployed virtual environment.
