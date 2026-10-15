# Phase 10.1 Overlay manifest

> File paths and commands reflect the repository reorganization. Release-time scope and results are unchanged.

Replaced (frontend-only):
- `frontend/analyst-ui.js` — shared live/replay chart refinements, read-only
- `frontend/analyst-ui.css` — styling, collapsible diagnostic screens
- `frontend/index.html` — live diagnostics collapsible, frontend cache-busting
- `frontend/replay.html` — replay diagnostics collapsible, frontend cache-busting
- `VERSION` — 0.15.1

New:
- `tests/phase10_1_chart_test.js` — targeted JS test suite
- `docs/phases/phase10/PHASE10_1_DEPLOYMENT_GUIDE.md`
- `docs/phases/phase10/PHASE10_1_RELEASE_NOTES.md`
- `docs/phases/phase10/PHASE10_1_FILE_MANIFEST.md`

No backend files included; Phase 9 is not modified.
