# Phase 10.4.2 Overlay Manifest

> File paths and commands reflect the repository reorganization. Release-time scope and results are unchanged.

Apply **over installed Phase 10.4.1**, preserving other backend/frontend files.

1. `backend/liquidity_zone_engine.py` (updated)
2. `backend/replay_engine.py` (updated)
3. `backend/replay_timeline.py` (updated)
4. `tests/phase10_4_2_test.py` (new)
5. `tools/benchmarks/phase10_4_2_microbench.py` (new)
6. `VERSION` (updated)
7. `docs/phases/phase10/PHASE10_4_2_DEPLOYMENT_GUIDE.md` (new)
8. `docs/phases/phase10/PHASE10_4_2_RELEASE_NOTES.md` (new)
9. `docs/phases/phase10/PHASE10_4_2_FILE_MANIFEST.md` (new)

Backend-only. Requires service restart. No migration or historical cache deletion.
