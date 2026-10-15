# Phase 10.4.2 Release Notes

> File paths and commands reflect the repository reorganization. Release-time scope and results are unchanged.

**Release:** NIFTYFlow v0.15.4.2 (Liquidity Engine Hot-Path Optimization)

## Motivation

On the user's actual October 13, 2026 09:15–09:30 replay, 16,137 records/2,152 frames required 677.480 seconds of engine+frame processing in the instrumented Phase 10.4.1 benchmark. Measured nested components included `depth.zone_observe=132.414s`, `depth.zone_snapshot=119.341s`, `depth.zone_on_book=100.892s` (not additive with `record.depth_total`). `timeline.frame_sqlite_insert` was only 1.371s.

## Changes

- Eager and deferred replay archive modes. The interactive timeline uses deferred, object-backed archive materialized at end while preserving terminal/pruned-zone reference-price context; research replay defaults unchanged.
- Avoid creating change dictionaries and rewriting state metrics for unchanged zone observations.
- Ranked snapshots sort raw zone references by **rounded public score** and price, then serialize only selected top-100 zones. Public sorting semantics unchanged.
- Ordered BID/ASK zone key index for missing-level processing; insertion and deletion maintained, with direct-test-injection fallback rebuild.
- Timeline frames reuse the immediately preceding causal liquidity-zone snapshot from the same depth update.
- New parity suite including prior release's deterministic lifecycle golden totals, full replay eager/deferred archive parity, full frame payload equality, current and legacy lifecycle modes.

## Validation

- Prior release v0.15.4.1 vs new engine compared on 800 full 200-level synthetic books, prices and flows: snapshots, lifecycle, health and zone counters identical; 240-book legacy-v0.8 comparison also identical.
- Phase 10.4.2 parity suite: 6 passed. Phase 10.4.1 regression: 6 passed. Phase 10.4 tests: 7 passed; broader liquidity/major/setup/signal/AMT/replay regressions passed.
- Local replay-only, mixed-stream synthetic archive comparison (320 depth books, 2 iterations): median eager 2.689s, deferred 2.153s, ratio about 1.25x with matching zone, event and archive results. **Not an end-to-end production claim.** Individual on_book timing can vary; exact effect must be measured on the VPS.

## Compatibility and limitations

- No schema/cache version bump. Completed Phase 10.4 caches should remain ready when source signature unchanged.
- In-progress computation still cannot resume after server restart; browser refresh reconnects while server remains running.
- No source depth records are skipped, no thresholds are weakened, no future observations are leaked, no trading orders are placed.
- No actual Dhan Parquet benchmark was available in the build environment. Measure on Oracle VPS with `tools/benchmarks/phase10_4_1_profile.py` and share JSON before claiming improved full-session preparation time.
