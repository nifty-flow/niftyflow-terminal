# NIFTYFlow Phase 6 — Release Notes

- **Release:** `0.12.0-phase6-major-liquidity`.
- **Dependency:** Phases 1–5, including Phase 4.0.1, already installed.
- **New data contract:** `NIFTYFlow-MarketState-V1.3`, `NIFTYFlow-MajorLiquidity-V1`.
- **Main API:** `GET /api/major-liquidity-zones`; also `major_liquidity` in `/api/market-state`, `/health`, live WebSocket initial snapshot, and historical replay MarketState.
- **Presentation:** an evidence-only major-region panel in both live dashboard and replay UI.
- **Rules:** within-side merging (<=10 tick gap, <=30 tick full width), >=2 meaningful independent price levels, >=1 STRONG, quantity-weighted score >=70. Qualifying means *candidate*, not actionable support/resistance.
- **Safety:** no inferred fills, no cancellations/executions inferred from disappearing depth, no auto-trading, no LONG/SHORT signals. Stale/incomplete input cannot promote major candidates.
- **Compatibility:** existing liquidity lifecycle logic unchanged; Phase 4 futures start-up recovery unchanged; independent replay cache namespace; original research-validity manifest/data untouched.
- **Limitations:** no Phase 6 full-session live backfill (only current active zone state available since process start); no cluster-based statistical edge proven; displayed quantity is ephemeral and quote quality needs separate gating.
