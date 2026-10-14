# NIFTYFlow v0.9.1 — Phase 3.0.1 Correctness Pass

> File paths and commands reflect the repository reorganization. Release-time scope and results are unchanged.

## Scope

A small compatibility-preserving correction pass over the Phase 3 Unified Feature Engine. No trade setup engine, LONG/SHORT signals, broker orders, or automated execution are introduced.

## Corrections

- Bumped the `MarketState` contract to `NIFTYFlow-MarketState-V1.1` with explicit semantic fields.
- The main dashboard and replay header now show **Packet Δ**, calculated only from a positive `volume_delta` packet that the existing quote-aware TradeEngine classified as BUY or SELL. CVD remains cumulative.
- Preserved `estimated_delta` for backwards compatibility while explicitly marking that it currently duplicates CVD in the existing TradeEngine implementation; do not count it as independent confirmation.
- Added rolling `flow_imbalance_raw` for diagnostics. The operational `flow_imbalance` and `delta_rate` are `null` until at least five distinct timestamped directional observations occur in the configured window; a one- or two-observation ratio is no longer shown as actionable imbalance.
- Distinguished latest-packet status and quantity evidence from rolling-window flow evidence.
- Added spread quality statuses (`NORMAL`, `WIDE`, `VERY_WIDE`, `CROSSED`, `MISSING`) and data-quality flags. Default warning thresholds are 10 and 20 ticks; the thresholds are configurable.
- Event-family `strength` is no longer surfaced as effective strength unless the event-level classifier selects that family as its candidate. The original band remains visible as `component_strength`, and `evidence_status` reports the selected class.
- Bumped replay cache version and filename suffix so old Phase 3 cached frames cannot be reused after the contract change.
- Added tests for insufficient flow observations, ready flow imbalance, wide/crossed spread flags, CVD/estimated-delta duplication metadata, and event classification versus component score band.

## Default settings

```dotenv
FEATURE_ENGINE_MIN_DIRECTIONAL_OBSERVATIONS=5
FEATURE_ENGINE_SPREAD_WARNING_TICKS=10
FEATURE_ENGINE_SPREAD_CRITICAL_TICKS=20
```

Append these settings to the existing `.env` only if overriding defaults; do not replace credentials or data paths.

## Validation

Run `python -m py_compile backend/*.py`, then the feature-engine, Event Engine, Liquidity Zone, replay-engine, depth-reader, replay-cache/UI, Phase 2.1 lifecycle and replay comparison tests. Follow `docs/phases/phase3/PHASE3_DEPLOYMENT_GUIDE.md` for the full upgrade sequence.
