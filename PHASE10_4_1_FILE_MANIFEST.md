# Phase 10.4.1 ZIP contents

1. `backend/liquidity_zone_engine.py` — exact percentile optimization, affects live and replay; semantics preserved.
2. `backend/replay_engine.py` — remove redundant replay zone scan; profiling counters and stage timings.
3. `backend/replay_timeline.py` — enable profiling, instrument frame stages, persist stage breakdowns.
4. `phase10_4_1_test.py` — targeted offline regression tests.
5. `phase10_4_1_profile.py` — isolated real-data replay benchmark; optional baseline comparison.
6. `VERSION` — release version label.
7. `PHASE10_4_1_DEPLOYMENT_GUIDE.md` — VPS deployment, benchmark, rollback.
8. `PHASE10_4_1_RELEASE_NOTES.md` — changes and limitations.
9. `PHASE10_4_1_FILE_MANIFEST.md` — this document.
