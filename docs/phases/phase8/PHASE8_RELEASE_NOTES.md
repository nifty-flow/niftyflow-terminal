# NIFTYFlow v0.14.0 — Phase 8 Paper Signal Engine V1

## Added
- `backend/signal_engine.py` — deterministic `NO_TRADE` / one-time `PAPER_SIGNAL` paper research eligibility engine.
- `backend/paper_signal_journal.py` — per-day JSONL audit journal, restart duplicate suppression, no broker calls.
- New REST endpoints `/api/signal-context` and `/api/paper-signal-history`.
- `signal_v1` in MarketState V1.5, with causal as-of staleness and future suppression.
- Live + replay Phase 8 panels; replay cache separate from all earlier phases.
- 17 focused tests for Phase 8 including quality, risk, duplicate, recovery and causal as-of assertions.

## Preserved
Phase 1 Event Engine, Phase 2/2.1 Liquidity Zone Engine, Phase 3 Feature Engine flow logic, Phase 4/4.0.1 AMT reconstruction, Phase 5 Execution Context, Phase 6 Major Liquidity Aggregation, and Phase 7 Setup Engine classification/thresholds. No new Dhan websocket connections or broker execution actions.

## Not included
Trade entry placement, stop/target orders, option selection, quantity, fill assumptions, fees/slippage model, P&L, historical profitability claims, or proof of predictive edge. Phase 8 paper eligibility != trade feasibility.
