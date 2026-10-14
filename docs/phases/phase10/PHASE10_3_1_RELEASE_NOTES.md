# Phase 10.3.1 — Usability and Semantic Transparency

Release: `0.15.3.1-phase10-3-1-usability`  
Depends on: Phase 10.3  
Deployment: **frontend-only** overlay (keep backend running).

**Implemented:** descriptive A/E/C/M tooltips; Visible History labeling; 0–100% heatmap-opacity slider and existing heatmap-off switch; explicit distinction of ranked omissions / sampling gaps vs source-provided REMOVED or CROSSED zone lifecycle endings; opt-in dashed-only light gap smoothing capped at 8.5 seconds; independent 1M (22 default) and 5M (12 default) marker-density preferences; `localStorage` persistence + Reset view; versioned JS/CSS cache-busting on both live and replay pages.

**Not changed:** Dhan feed, depth storage, Event Engine, liquidity lifecycle/aggregation, 5M AMT and historical trails, 1M execution, Phase 7 setups, Phase 8 paper-only signal engine, replay causality, backend routes. Smoothing makes no claim about unobserved orders, does not change zone metrics and will not bridge explicit terminal observations.

**Verification:** Node.js compilation, focused Phase 10.3.1 gap/preference tests, prior Phase 10/10.1/10.2/10.3 regressions, and Chromium in-memory render/control/preference tests for live/replay chart modes. **Live Dhan/browser verification is required after deployment.**
