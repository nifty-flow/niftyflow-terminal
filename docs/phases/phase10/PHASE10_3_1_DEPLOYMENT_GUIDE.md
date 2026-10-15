# NIFTYFlow Phase 10.3.1 — Analyst UI Usability Patch

> File paths and commands reflect the repository reorganization. Release-time scope and results are unchanged.

**Base requirement:** NIFTYFlow **Phase 10.3** already installed (`0.15.3-phase10-3-analyst-refinement`).  
**Scope:** Browser frontend only. No Python backend or Dhan collector changes. Phase 9 stays on hold.

## Changes

1. **Event A/E/C/M tooltips:** Hover the letters to see the full classification and its limitation. The green/red bubble still labels the *classified aggressive flow side*, **not** a trade direction or identified passive absorber.
2. **Visible History label:** Replaces the ambiguous 5/10/20/40/60-minute window control description. This is not the 1M/5M candle timeframe. Zoom +/- creates a labeled custom interval; that view is saved too.
3. **Heatmap intensity 0–100%:** The new slider scales **canvas presentation only**, and the existing Depth heatmap checkbox can turn the layer off entirely. Neither setting modifies recorded depth data or classification evidence.
4. **Liquidity gap semantics:** A zone missing from the bounded ranked sample is shown with a **gray cap** (`NOT OBSERVED` / `RANKED OMITTED`) and is never called a cancellation/fill. If an actual `REMOVED` or `CROSSED` state is present *for that zone identity in the API/replay source*, a **red X** marks an explicitly ended **tracked zone lifecycle**. This still does **not** prove an exchange execution or order cancellation. When the source does not provide explicit terminal states, no terminal inference is made.
5. **Light smoothing (optional, OFF by default):** Thin, translucent **dashed amber bridges** between two *actually observed* pieces of the same zone identity, at most 8.5 seconds apart, with compatible price location. It does not fill historical data, extend lifetime totals, modify classification or bypass explicit lifecycle termination. Exact gaps remain visible with smoothing OFF.
6. **Separate event-density presets:** 1M defaults to Balanced (22 markers); 5M defaults to Low clutter (12 markers). Change one and it won't overwrite the other's setting. All classified underlying events remain accessible in the journal and engine, regardless of plotted limits.
7. **Save browser preferences:** Display switches, opacity, heatmap intensity, 1M/5M interval, window/zoom, smoothing, event side/type/strength and per-timeframe marker density persist via the browser's `localStorage` on the same origin (`http://localhost:8090` or your tunnel endpoint). The same visual preferences apply to live and replay pages. **Reset view** clears the saved settings and restores defaults. Browsers blocking storage simply use defaults. Nothing is uploaded or sent to the VPS by preferences storage.

## Install on Oracle VPS

Upload **`NIFTYFlow_Phase10_3_1_Usability_Overlay.zip`** to `/home/ubuntu` by your preferred method.

```bash
cd ~/trading-bot/dhan-pipeline/niftyflow-terminal

# Safety: back up only the files this patch replaces.
mkdir -p ~/niftyflow-phase10-3-1-backup
cp -a frontend VERSION ~/niftyflow-phase10-3-1-backup/

# Leave the NIFTYFlow live systemd service RUNNING.
unzip -o ~/NIFTYFlow_Phase10_3_1_Usability_Overlay.zip

# Node.js is needed for tests only, not runtime.
node --check frontend/analyst-ui.js
node tests/phase10_3_1_chart_test.js
node tests/phase10_3_chart_test.js
node tests/phase10_2_chart_test.js
node tests/phase10_1_chart_test.js
node tests/phase10_analyst_ui_test.js
```

**Do not restart `niftyflow` for this patch.** Its existing static-file routes read the updated frontend files. Reload both browser pages with **Ctrl + Shift + R**; JS and CSS URLs now include `?v=10.3.1` for cache busting.

- Live: `http://localhost:8090/`
- Replay: `http://localhost:8090/replay`

If your access URL is not `localhost:8090`, use your normal SSH tunnel URL. `localStorage` preferences are separated by browser origin (host+port), so settings won't carry from one port to another without manual reconfiguration.

## Check in browser

1. On live 1M, hover A/E/C/M; ensure the full descriptions appear. Read the `Visible History` label alongside 20 min (or another choice).
2. Drag **Heatmap intensity** to 0%; heatmap is hidden but candles and amber zones remain. Drag to 35% to restore subtle heatmap. Uncheck **Depth heatmap** to disable it regardless of intensity.
3. Change **Liquidity gaps** from `Exact · gaps shown` to `Light · dashed bridge` to see short uncertain gaps connected as **dashed**, never a solid claim of order persistence. Use a known live session with repeated region samples to see the effect. Hover uncertain gaps to inspect the reason.
4. Switch to 5M: default 12 visible bubble markers. Choose Detailed · 42. Switch back to 1M: independently remains 22. Switch to 5M again: should return to 42.
5. Refresh the page and open replay. Display settings should remain saved (assuming browser storage enabled). Click **Reset view** to return to defaults.
6. Observe no change in `/health`, setup status or paper signal counts: visualization settings must never affect classification, execution or replay logic.

### Important provenance and limitations

- A sampled **ranked** response omitting a zone may reflect ranking or proximity changes, actual liquidity changes or data gaps. **Unknown means unknown.** Orange bars/gray gaps are rendering of sampled displayed liquidity, not an audited full-depth time series.
- Red X only appears when a matching `REMOVED`/`CROSSED` lifecycle record is explicitly present in the data supplied to the frontend. It does not equate to trade execution; many capped responses won't expose terminal states.
- Light smoothing is visual **only**, and explicit terminal records are never bridged.
- Event bubble sizes and filters do not establish predictive edge. AMT VWAP/VAH/VAL/VPOC trails and the paper-only trading boundary are unchanged.
- Full historical replay caches remain compatible; **no cache rebuild required** for this patch.

## Rollback

```bash
cd ~/trading-bot/dhan-pipeline/niftyflow-terminal
cp -a ~/niftyflow-phase10-3-1-backup/frontend/. frontend/
cp ~/niftyflow-phase10-3-1-backup/VERSION ./VERSION
```

Hard-refresh the browser. No backend service restart required.
