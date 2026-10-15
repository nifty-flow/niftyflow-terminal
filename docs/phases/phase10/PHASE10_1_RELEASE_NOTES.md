# Phase 10.1 (v0.15.1) — Live + Replay Analyst UI Refinement

> File paths and commands reflect the repository reorganization. Release-time scope and results are unchanged.

Frontend-only overlay on the working Phase 10 chart. No Engine/strategy/backend mutation.

## Fixes
- Colored A/E/C bubbles by aggressive BUY (green) / SELL (red), with a size scale driven by the exact candidate-type evidence score, separate outer styles for E and C.
- Groups close, same-class, same-side events into a single dominant evidence bubble with `×count` and inspectable individual constituents. Opposing pressure is never merged.
- Amber/orange area overlays for both major and nearest resting liquidity. Causal snapshot intervals prevent drawing present-day bands across earlier unseen price history.
- 5M flicker: preserved first closed-candle availability timestamp; developing candles no longer cleared by temporarily absent/stale AMT payload; follow time moves continuously rather than in 5M jumps.
- Candle body widths increased with timeframe; stable price range reduces rescaling; bounded heatmap sampling and capped redraws improve smoothness.
- Old duplicate full-size heatmap+DOM diagnostic sections collapsed by default in live and replay; re-openable with one click, and skipped during routine rendering while collapsed.
- Frontend asset cache-busting set to v10.1.0.

## Verification
- New `tests/phase10_1_chart_test.js` tests sides/scores, clusters, 5M availability and time follow, stable domain, and causal liquidity lifetimes.
- Existing `tests/phase10_analyst_ui_test.js` remains passing.
- Chromium smoke tested new canvas, marker click selection, and both 1M/5M modes with no JS errors (synthetic observations).

**No assumption of executed volume, fills, buy/sell certainty, or trading edge.**
