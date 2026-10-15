# NIFTYFlow v0.10.0 — Phase 4 AMT 5M Context

> File paths and commands reflect the repository reorganization. Release-time scope and results are unchanged.

Overlay on v0.9.1 (Phase 3.0.1). Preserve `.env`, `state/`, Parquet and audit data. Back up first.

## Features
- Causal 5-minute futures LTP OHLC bars, session 09:15–15:30 IST. In-progress bars remain incomplete.
- Approximate volume profile from broker cumulative futures volume increments allocated to packet LTP; developing VPOC/70% VAH/VAL, session VWAP, initial balance, prior-session value area, opening location and simple rule-based auction state.
- Live `/api/amt-context`, integrated MarketState and dashboard, historical replay context and prior-session seed safeguards.
- Source and coverage diagnostics; no trade signals or execution.

## Deploy
1. Stop service and back up project: `sudo systemctl stop niftyflow`
2. From project root: `unzip -o ~/NIFTYFlow_Phase4_AMT5M_Overlay.zip`
3. Run `python -m compileall -q backend` and tests: `python -m tests.amt_context_engine_v1_test`, `python -m tests.phase4_replay_amt_seed_test`, `python -m tests.feature_engine_v1_test`, `python -m tests.replay_ui_integration_test`, `python -m tests.smoke_test`.
4. Start: `sudo systemctl start niftyflow`
5. Check `curl -s http://127.0.0.1:8090/api/amt-context | python -m json.tool` and `/api/market-state`.
6. First historical replay rebuilds the Phase 4 cache. Verify with a healthy recorded session.

## Caveats
- Volume profile is **estimated**, not exact trade-by-trade volume at price. Sparse futures updates or incomplete session coverage weaken it.
- Live restart mid-session may have partial coverage; do not trust session-level reference levels unless coverage diagnostics are acceptable.
- Previous-session reference is only used when coverage is complete.
- Wide DOM spreads remain unresolved; Phase 4 does not validate them or use DOM for AMT profile.
- No live Dhan feed was available in the build environment; local tests and syntax checks passed, live integration must be checked on VPS.
