# Phase 10 release notes

**Phase 10 Live + Replay Analyst UI · version 0.15.0**

- Shared canvas component for live and replay with 1m/5m candles, depth heat, AMT overlay lines, major liquidity bands and event bubbles.
- Analyst controls: freeze/follow, zoom, drag/pan, time-window selection, layer toggles, classification filter, click-to-inspect event journal.
- Live last-session view stays anchored to the last observed futures time, not to the wall clock after market close.
- Read-only `/api/analyst/candles`, served chart CSS/JS, and expanded 1m in-memory candle retention to 480 bars.
- Replay cache stores closed candles with causal availability timestamps and supports seeking to an event timestamp.
- Corrected compact live Event Engine payload to expose a numeric event price and the event *finalization* timestamp. Nested price component evidence is now `price_evidence`.
- No new strategy rules, no order placement, no assumed executions or P&L.
- Local verification: Phase 10 Python and JS tests, existing Phase 1–8 regressions, replay UI integration, and Chromium browser-render smoke for chart and both HTML pages. Live Dhan feed still requires VPS verification.
