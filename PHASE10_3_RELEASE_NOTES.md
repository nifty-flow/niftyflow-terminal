# Phase 10.3 Release Notes

**Scope:** visual refinement of NIFTYFlow v0.15.2 Live/Replay Analyst, release `v0.15.3`.

## Implemented

- Temporal coalescing of individual strong/developing and major-liquidity observations into time-bounded amber bands with gaps and first-observed limits preserved.
- Tier-dependent prominence for developing, strong and major candidates; intensity considers reported constituent score and displayed quantity. Observed horizontal duration remains independent of evidence strength.
- Existing REST ranked-zone polling on the live frontend (5s while page visible); replay obtains historical zone data from causal cached frames.
- Family toggles A/E/C/M, BUY/SELL aggressor-side filter, marker density cap, and candle opacity slider.
- Narrower 5-minute candle body geometry.
- On-event contextual same-side liquidity lookup, linked highlight and explicit unknown-state messaging, plus post-event price response.
- Setup observation markers only from real Phase 7 `WATCH` and `SETUP_CANDIDATE` states, with structural invalidation context.
- Versioned assets `v=10.3.0` to prevent stale cached chart scripts.

## No engine / signal changes

No Event Engine classifications, scoring, Dhan data ingestion, backend routes, candle or AMT calculations, setup thresholds, replay causal policy, or paper-only execution restrictions are modified.

## Verification

- Phase 10.3 dedicated Node regression passed (coalescence, missing samples, lookahead, selected event side/location, rank sampling, tier brightness, structural setup marker provenance).
- Phase 10.2 / Phase 10 shared chart regression tests passed. Phase 10.1's legacy fixture was updated to reflect the real A=15 / E,C=10 score maxima introduced in Phase 10.2.
- Chromium synthetic 1M and 5M chart smoke render completed with zero browser-script errors.
- **Real Oracle VPS/Dhan feed and selected historical replay session still require user-side visual verification.** This is a presentation release, not historical strategy validation.
