# NIFTYFlow Phase 10.3 — Bookmap-Inspired Visual Refinement

> File paths and commands reflect the repository reorganization. Release-time scope and results are unchanged.

Version: `0.15.3-phase10-3-analyst-refinement`  
Base: **Phase 10.2** (the UI/AMT trail patch must already be installed).  
This overlay changes **frontend files only** and adds chart tests; it does **not** modify Event, Liquidity, AMT, Setup, Paper Signal, Replay engines or Dhan adapters.

## What's new

- **Longer, persistent amber bands:** neighboring observations of the *same zone ID and side* are coalesced into time-bounded regions. Band length reflects the period during which that identity was repeatedly sampled. Disappearance from the **ranked display** does not prove a cancellation or fill; the band stops at the last observed sample. Sampling gaps >8.5s break the band.
- **Three visual tiers:** developing = faint thin amber; strong = brighter outlined amber; Phase 6 major candidates = thick luminous gold/orange bands. Relative score and current displayed quantity affect brightness, **not horizontal duration**. Major candidates come from the uncapped Phase 6 engine input; the *UI presentation* can be bounded.
- **More resting-zone evidence:** the live page samples existing `GET /api/liquidity-zones?limit=100` every 5s while visible, and reuses the ranked zone snapshot from the initial WebSocket. Replay uses historical `frame.zones` (when present), preserving replay causality. All these zone lists are *display-capped*, not full-depth evidence.
- **Bubble controls:** A/E/C/M checkbox filters, BUY/SELL aggressive-flow filter, Low/Balanced/Detailed display-density control (12/22/42), existing Medium+/High evidence filter; the unfiltered events stay in the underlying event journal.
- **1M/5M candles:** narrower 5M bodies, adjustable candle opacity. Does not recalculate original short causal-window A/E/C classes.
- **Contextual event inspector:** selecting an A/E/C event highlights a nearby *actually sampled* same-side book region (SELL pressure → BID, BUY → ASK), if one was present in the prior 8.5 seconds and within 8 points of event price. If none is supported, the inspector explicitly reports insufficient historical context rather than fabricating support/resistance.
- **Phase 7 overlay annotations:** only actual `WATCH` / `SETUP_CANDIDATE` values generate reentry/acceptance triangles and optional structural invalidation reference. `NO_SETUP` creates no annotations. No broker signals, stops, objectives, fills or hypothetical trade decisions are created by the UI.
- **Clear chart legend:** length = sampled persistence; intensity = relative displayed-liquidity evidence; colored A/E/C = classified aggressive-flow side (not confirmed passive absorber); diamonds = later *observed* price response, not confirmation.

## Deploy on the Oracle VPS

Download `NIFTYFlow_Phase10_3_VisualRefinement_Overlay.zip` and upload it to `/home/ubuntu/`.

```bash
cd ~/trading-bot/dhan-pipeline/niftyflow-terminal

# Backup Phase 10.2 frontend + version
mkdir -p ~/niftyflow-phase10-3-backup
cp -a frontend VERSION ~/niftyflow-phase10-3-backup/

# Frontend-only patch; Python service can remain up.
unzip -o ~/NIFTYFlow_Phase10_3_VisualRefinement_Overlay.zip

# Node.js is needed only for JavaScript test execution.
node --check frontend/analyst-ui.js
node tests/phase10_3_chart_test.js
node tests/phase10_2_chart_test.js
node tests/phase10_1_chart_test.js
node tests/phase10_analyst_ui_test.js
```

**No service restart is required for a frontend-only overlay** when the existing FastAPI static routes serve the updated files. A restart will re-run the historical AMT warmup (which previously took about two minutes), so avoid it during market hours unless necessary. Open `http://localhost:8090/` and `http://localhost:8090/replay` through your usual SSH tunnel and use **Ctrl+Shift+R** to hard-refresh. Frontend assets now use `?v=10.3.0` to bypass browser caching.

### API sanity checks

```bash
curl -fsS 'http://127.0.0.1:8090/api/liquidity-zones?limit=100' | python -m json.tool
curl -fsS 'http://127.0.0.1:8090/api/major-liquidity-zones' | python -m json.tool
curl -fsS 'http://127.0.0.1:8090/api/market-state' | python -m json.tool
```

## Recommended UI verification

1. **Live 1M:** Enable **Major regions** and **Resting zones**. Confirm that sustained amber bands extend to the most recent observed sample, **not** before first observation or across a feed gap. Hover a band: it should report score, displayed quantity, range, and *sampled* persistence.
2. **Bubble filters:** Toggle A / E / C separately, then BUY versus SELL aggressive flow, Medium+/High, and density 12/22/42. Underlying engine counts must not change.
3. **Inspector:** Click an absorption candidate. Look for contextual same-side liquidity or an explicit message that no near-price sample was retained. View the subsequent 1M price response without assuming reversal.
4. **5M:** Switch to 5M, check narrower candle bodies, and adjust candle opacity. Verify A/E/C remain summary groups of short causal-window events, not new 5M engine classifications.
5. **Replay:** Prepare a Phase 10.2+ cache for a selected session and use pause, step and seek. Visible bands, setup markers and event responses must never appear before their recorded observation timestamps.
6. **AMT:** Hover historical VWAP / VAH / VAL / VPOC trails. Phase 10.3 preserves the Phase 10.2 historical trail implementation unchanged.

### Important limitations

- **Live price/depth history is not reconstructed from archival Parquet on page load.** The frontend only retains sampled views observed while connected, apart from existing candle/AMT REST bootstraps. Strong or major regions may appear as short samples immediately after loading and lengthen only with real continued observations.
- **Ranked liquidity zones are capped at the top 100 API results and 34 nearby rendered resting zones per snapshot.** If an ID drops out of this sample, it may still exist in the underlying book. Never label that display change as a fill, cancellation or execution.
- **Historical replay major-region spans only cover received/replayed frame windows**; the UI doesn't invent unsampled historical states.
- The Dhan futures-derived flow classifications and volume-profile allocations are estimates, not true tick-by-tick exchange executions. No guaranteed absorption, exhaustion, continuation, institutional behavior, profitability or support/resistance is asserted.
- Historical forward-price diamonds use the existing one-minute observation logic (no lookahead), not a fill or a trade signal. No trading execution capability is enabled.

## Rollback (frontend only)

```bash
cd ~/trading-bot/dhan-pipeline/niftyflow-terminal
cp -a ~/niftyflow-phase10-3-backup/frontend/. frontend/
cp ~/niftyflow-phase10-3-backup/VERSION ./VERSION
```

Hard-refresh the browser. If the original files are overwritten again by another deployment, restore from the same saved backup. Phase 9 historical statistical research remains postponed.
