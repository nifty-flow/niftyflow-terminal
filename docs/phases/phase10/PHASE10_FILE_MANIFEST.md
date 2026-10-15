# Phase 10 overlay file manifest

> File paths and commands reflect the repository reorganization. Release-time scope and results are unchanged.

## New files

- `frontend/analyst-ui.js` — shared live/replay causal chart + event inspector
- `frontend/analyst-ui.css` — shared responsive dark analyst style
- `tests/phase10_analyst_ui_test.js` — pure JS causality, bar, event, quote-quality tests
- `tests/phase10_backend_test.py` — live candle bootstrap, event payload, actual replay cache candle capture tests
- `docs/phases/phase10/PHASE10_DEPLOYMENT_GUIDE.md`, `docs/phases/phase10/PHASE10_RELEASE_NOTES.md`, `docs/phases/phase10/PHASE10_FILE_MANIFEST.md`

## Replaced files (copy of existing Phase 8 with minimal Phase 10 additions)

- `backend/app.py` — read-only asset and chart-candle routes
- `backend/event_engine.py` — compact event UI price/finalization correction (full event logic unchanged)
- `backend/execution_context_engine.py` — 480-bar retention and read-only snapshot
- `backend/amt_context_engine.py` — read-only current-session 5m candle history
- `backend/replay_api.py` — candle history on replay load, seek_ts, Phase10 isolated cache path
- `backend/replay_timeline.py` — SQLite closed 1m/5m bars with first-observed availability timestamps
- `frontend/index.html` — live analyst mount and live WebSocket subscriptions
- `frontend/replay.html` — replay analyst mount, causal window/history wiring, replay 0.25× speed
- `VERSION` — 0.15.0-phase10-live-replay-analyst-ui
