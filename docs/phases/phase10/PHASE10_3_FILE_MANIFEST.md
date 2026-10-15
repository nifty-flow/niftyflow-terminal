# Phase 10.3 minimal overlay

> File paths and commands reflect the repository reorganization. Release-time scope and results are unchanged.

| File | Description |
|---|---|
| `VERSION` | v0.15.3 release marker |
| `frontend/analyst-ui.js` | Shared live/replay chart renderer, historical band coalescing, filters, inspector and setup references |
| `frontend/analyst-ui.css` | Visual styles for new controls, liquidity legend and inspector |
| `frontend/index.html` | Uses v10.3 assets, consumes/polls existing ranked zone REST source |
| `frontend/replay.html` | Loads v10.3 chart assets, reuses existing causal replay frames |
| `tests/phase10_3_chart_test.js` | New focused behavior/causality tests |
| `tests/phase10_1_chart_test.js` | Updated legacy fixture to match Phase10.2 correct A/E/C score ranges |
| `docs/phases/phase10/PHASE10_3_DEPLOYMENT_GUIDE.md` | Install, verification, rollback and caveats |
| `docs/phases/phase10/PHASE10_3_RELEASE_NOTES.md` | Changes and validation summary |
| `docs/phases/phase10/PHASE10_3_FILE_MANIFEST.md` | This file |

No Python backend changes. Install **only on Phase 10.2**.
