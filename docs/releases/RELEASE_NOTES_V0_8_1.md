# NIFTYFlow v0.8.1

> File paths and commands reflect the repository reorganization. Release-time scope and results are unchanged.

## Phase 2.1 — Liquidity Zone lifecycle/accounting hardening

This release hardens the Liquidity Zone Engine V1 lifecycle semantics and adds a same-input replay comparison tool for validating the fix offline.

### Lifecycle fixes

- `zones_removed` is now counted once per actual `REMOVED` state transition.
- Once a zone reaches `REMOVED` or `CROSSED`, its lifecycle is frozen until it is pruned.
- A terminal zone that later reappears at the same price starts a new lifecycle with a new `zone_id`.
- Missing levels are counted separately as `level_missing_observations`.
- Stale pruning is exposed explicitly as `zones_stale_pruned`.
- State transitions are recorded with timestamp, zone id, side, price, reason, score and lifecycle counters.
- The old v0.8 lifecycle is available only as an internal compatibility mode used by the replay comparator.

### Diagnostics

`/health` and `/api/liquidity-zones` now expose `lifecycle_audit` containing:

- zones_created
- zones_removed
- zones_crossed
- zones_stale_pruned
- zones_cap_pruned
- level_missing_observations
- terminal_zone_reappearances
- zones_became_strong
- zones_became_weakening
- zone_state_transitions
- lifecycle_events_recorded

### UI

The live terminal and interactive replay UI now show lifecycle-accounting counters under the Liquidity Zone panel.

### Replay comparison

Run:

```bash
./.venv/bin/python -m tools.research.phase2_1_replay_compare --date 2026-10-06
```

The comparator reconstructs the recorded 200-level depth stream once and sends the exact same books to:

1. legacy v0.8 lifecycle/accounting semantics
2. hardened Phase 2.1 semantics

It writes:

- `comparison_summary.json`
- `zone_lifecycle_comparison.csv`
- `legacy_lifecycle_tail.csv`
- `hardened_lifecycle_tail.csv`

The comparison is depth-only by design because the Phase 2.1 defect is isolated to liquidity-zone lifecycle/accounting. Event Engine and Futures/Spot replay are not required to validate this fix.

### Compatibility

Live Dhan behaviour remains on the hardened path. No legacy mode is enabled in production.

## Validation

- Phase 1 Event Engine tests: PASS
- Phase 2 Liquidity Zone tests: PASS
- Phase 2.1 Lifecycle/Accounting tests: PASS
- Replay Engine tests: PASS
- Replay depth-reader tests: PASS
- Replay UI cache/integration tests: PASS
- Phase 2.1 Replay Comparison tests: PASS
- Python compilation: PASS
