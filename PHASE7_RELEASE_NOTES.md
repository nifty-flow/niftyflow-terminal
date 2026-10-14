# Phase 7 — Setup Engine V1 · Release 0.13.0

Evidence-only, causal setup assembly atop Phase 6. No broker actions or trading signals.

- New deterministic `backend/setup_engine.py`: `NO_SETUP`, `WATCH`, `SETUP_CANDIDATE` with explicit checks/blockers, strict source timing, 1-minute price confirmation, 5-minute developing AMT location, major displayed liquidity region, classified directional flow, matching event family/direction/location and invalidation reference.
- Phase 6 major-region payload retains a **separate bounded complete candidate list**; unrelated UI presentation truncation no longer hides Phase 7 source regions.
- Live integrates Phase 7 on futures packet after Phase 5 execution context; API `/api/setup-context` and `/health` diagnostics.
- Unified MarketState V1.4 exposes `setup_v1` and context availability/status; frames suppress future source payloads.
- Replay uses the same Phase 7 engine, cache schema V1.7 and new `_phase7_setup_v1.sqlite` filename.
- Live and replay dashboards include explicit setup evidence panels; no trade controls.
- Scope excludes executable stops/entries/targets, performance forecasting, strategy profitability or signal automation.
