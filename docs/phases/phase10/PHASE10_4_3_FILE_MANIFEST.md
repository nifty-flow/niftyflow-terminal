# Phase 10.4.3 file manifest

> File paths and commands reflect the repository reorganization. Release-time scope and results are unchanged.

Overlay applies to NIFTYFlow v0.15.4.2.

Updated existing files:

- `backend/replay_api.py`: bounded asynchronous history endpoint
- `backend/replay_view.py`: read-only contained history samples
- `backend/replay_timeline.py`: compact optional indexed samples during future preparations, legacy-cache fallback, bounded decoded-frame LRU
- `frontend/analyst-ui.js`: persistent replay history, causal seek handling, live retention, price anchoring, labels and off-axis status
- `frontend/replay.html`: independently fetched historical data, rolling coverage, restored seeking and on-demand pan/zoom reads
- `frontend/index.html`: frontend asset version cache busting
- `VERSION`: v0.15.4.3

New files:

- `tests/phase10_4_3_test.py`: backend source/cache-history tests
- `tests/phase10_4_3_chart_test.js`: browser-agnostic chart-history regression tests
- `tools/replay/phase10_4_3_cache_probe.py`: non-mutating VPS read-benchmark / completed-cache probe
- `docs/phases/phase10/PHASE10_4_3_DEPLOYMENT_GUIDE.md`
- `docs/phases/phase10/PHASE10_4_3_RELEASE_NOTES.md`
- `docs/phases/phase10/PHASE10_4_3_FILE_MANIFEST.md`

No live-service collection code, source Parquet files, strategy thresholds, or existing prepared cache files are included or altered by this overlay.
