# Phase 10.2 Overlay Manifest

> File paths and commands reflect the repository reorganization. Release-time scope and results are unchanged.

- `backend/app.py`: read-only AMT trail sample ingestion, bootstrap API and journal restore
- `backend/analyst_level_trail.py`: bounded sample buffer, true 5M recovery checkpoints and durable per-day live observation journal
- `backend/replay_timeline.py`: cache V1.10 with causal AMT sample table
- `backend/replay_api.py`: new Phase 10.2 cache suffix and `amt_levels` in replay load
- `frontend/analyst-ui.js`: shared live/replay chart rendering and causal overlays
- `frontend/analyst-ui.css`: AMT readout, filters and setup detail styles
- `frontend/index.html`: Phase 10.2 script/styles and AMT bootstrap
- `frontend/replay.html`: Phase 10.2 shared script/styles
- `tests/phase10_2_trail_test.py`: backend persistence, rollover and cache tests
- `tests/phase10_2_chart_test.js`: chart event/AMT causality and grouping tests
- `tests/phase10_1_chart_test.js`: adjusted obsolete synthetic out-of-range score assertion to actual A max 15
- `VERSION`, `docs/phases/phase10/PHASE10_2_DEPLOYMENT_GUIDE.md`, `docs/phases/phase10/PHASE10_2_RELEASE_NOTES.md`, `docs/phases/phase10/PHASE10_2_FILE_MANIFEST.md`
