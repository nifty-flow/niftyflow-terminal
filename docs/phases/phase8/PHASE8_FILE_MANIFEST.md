# Phase 8 Overlay File Manifest

> File paths and commands reflect the repository reorganization. Release-time scope and results are unchanged.

| File | Purpose |
|---|---|
| `VERSION` | Release identifier |
| `backend/signal_engine.py` | Paper-only eligibility engine |
| `backend/paper_signal_journal.py` | Per-day restart-safe JSONL audit |
| `backend/app.py` | Live wiring + endpoints + journal |
| `backend/feature_engine.py` | MarketState V1.5 `signal_v1` |
| `backend/replay_engine.py` | Same signal processor for replay |
| `backend/replay_timeline.py` | Replay cache version |
| `backend/replay_api.py` | Isolated Phase 8 cache filename |
| `frontend/index.html` | Live paper panel |
| `frontend/replay.html` | Replay paper panel |
| `tests/phase8_signal_engine_test.py` | Engine and journal tests |
| `tests/feature_engine_v1_test.py` | New MarketState schema expectation |
| `tests/replay_ui_integration_test.py` | Phase 8 field assertion |
| `docs/phases/phase8/PHASE8_DEPLOYMENT_GUIDE.md` | VPS install and verification |
| `docs/phases/phase8/PHASE8_RELEASE_NOTES.md` | Scope and limits |
| `docs/phases/phase8/PHASE8_FILE_MANIFEST.md` | This manifest |
