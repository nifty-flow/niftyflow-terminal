# Phase 10.3.1 Overlay Manifest

- `VERSION` — release identifier
- `frontend/analyst-ui.js` — shared live/replay chart behavior, preferences and gap presentation
- `frontend/analyst-ui.css` — controls and gap legend styling
- `frontend/index.html` — cache-busted JS/CSS URLs for live UI
- `frontend/replay.html` — cache-busted JS/CSS URLs for replay UI
- `phase10_3_1_chart_test.js` — tests for preference safety, gap semantics, replay causality
- `PHASE10_3_1_DEPLOYMENT_GUIDE.md` — installation, verification and rollback
- `PHASE10_3_1_RELEASE_NOTES.md` — scope and limitations
- `PHASE10_3_1_FILE_MANIFEST.md` — this manifest

No Python backend file is replaced; no collector or systemd changes are required.
