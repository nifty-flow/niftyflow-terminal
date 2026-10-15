# Phase 10.4.1 ZIP contents

> File paths and commands reflect the repository reorganization. Release-time scope and results are unchanged.

1. `backend/liquidity_zone_engine.py` — exact percentile optimization, affects live and replay; semantics preserved.
2. `backend/replay_engine.py` — remove redundant replay zone scan; profiling counters and stage timings.
3. `backend/replay_timeline.py` — enable profiling, instrument frame stages, persist stage breakdowns.
4. `tests/phase10_4_1_test.py` — targeted offline regression tests.
5. `tools/benchmarks/phase10_4_1_profile.py` — isolated real-data replay benchmark; optional baseline comparison.
6. `VERSION` — release version label.
7. `docs/phases/phase10/PHASE10_4_1_DEPLOYMENT_GUIDE.md` — VPS deployment, benchmark, rollback.
8. `docs/phases/phase10/PHASE10_4_1_RELEASE_NOTES.md` — changes and limitations.
9. `docs/phases/phase10/PHASE10_4_1_FILE_MANIFEST.md` — this document.
