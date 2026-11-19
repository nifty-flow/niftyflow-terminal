# Manual Futures → Options Planner

This experimental paper planner is separate from Event, Setup, Signal, PaperPlan and the native paper-signal journal. Every record says **External manual setup — FYERS**. FYERS labels are user input; the terminal does not validate an absorption edge or place an order.

## Open and run locally

Open the terminal `/` and use the **Manual Futures → Options** link in the top bar. Enter the exact Dhan/NIFTY futures security ID, segment 2 and expiry, plus the user-entered FYERS futures symbol and its identical expiry. The planner rejects a differing expiry; the FYERS symbol is a manual assertion because this repository has no authenticated FYERS contract master. Enter direction, entry trigger, SL, TP1 and optional TP2. Times are IST. Risk and allocation fields have illustrative defaults, not account settings. Generate a preview, inspect its rejected alternatives and scenario assumptions, then Save & Monitor. A saved original is immutable; cancel it before using **Edit as new revision**. View Saved Plans restores originals and lifecycle observations after refresh or restart.

For a credential-free synthetic UI demonstration, start the terminal with `NIFTYFLOW_FEED_SOURCE=local`, `NIFTYFLOW_MANUAL_OPTIONS_DEMO=1`, and `NIFTYFLOW_MANUAL_OPTIONS_ROOT` pointing to a fresh temporary private directory. Select **Synthetic demo mode**, generate a fictional LONG preview, save it, and use **Observe synthetic price**. Demo records are permanently labelled `SYNTHETIC_DEMO_NEVER_LIVE`. This mode has no broker connection and must remain off in production.

## Data boundary

Futures and spot arrive through the existing local IPC adapter. The collector's Dhan option chain is polled at a configured 15-second interval by default, saved to Parquet, and was not previously delivered to the terminal. `MANUAL_OPTIONS_IPC_ENABLED=0` by default. When explicitly enabled in a separately approved deployment, the existing collector publishes only up to eight nearest strikes (both sides) as a bounded `option_chain` IPC message. It uses the same already downloaded instrument master for contract metadata when complete and retained. It performs no second master request, new acquisition service or callback disk scan. The extra stream does not establish IPC bootstrap readiness.

The chain response has a receive timestamp but **no per-option exchange quote timestamp**. The adapter intentionally leaves `quote_ts_ms` unset. Live previews therefore return `BLOCKED_DATA` for option pricing even if the HTTP chain was just received. A future source-only extension in the same acquisition owner would need independently identified per-option bid/ask updates and source/receive timestamps, verified option master lot/tick/expiry/strike/side, continuity after disconnects, and a bounded IPC contract. Do not use LTP or chain polling time as a substitute for an executable quote. No production activation is included in this PR.

## Versioned paper rules

`MANUAL_OPTIONS_V1` requires exact futures identity and fresh futures/spot prices. LONG maps to CE, SHORT to PE. The nearest expiry on or before the futures expiry is considered unless an explicit available expiry is entered. Only ATM or slightly ITM strikes within three strike steps are examined. Initial illustrative filters: absolute delta 0.50–0.70, quote age ≤3 seconds, futures/spot age ≤2.5 seconds, spread ≤5%, positive top quantities, valid lot/tick metadata and on-tick bid/ask. Eligible candidates rank by distance of absolute delta to 0.60, relative spread, spot distance, strike and ID. A failed filter stays visible with its reason; no suitable contract is invented.

`NIFTYFLOW_MANUAL_OPTIONS_POLICY` can point to a small local JSON file such as `{"version":"MANUAL_OPTIONS_V1","min_abs_delta":0.50,"target_abs_delta":0.60,"max_abs_delta":0.70,"max_spread_pct":0.05}`. The exact bytes are hashed into each plan. These values remain paper hypotheses and must not change native research gates.

Entry estimate is ask plus one adverse option tick, rounded up. Exit liquidation anchors to bid minus two adverse ticks. Scenario ranges use the change in a spot-based Black–Scholes price, anchored to the observed bid, with the futures move mapped to spot through a *constant-basis approximation*. Basis is stressed ±5 spot points and IV ±3 absolute percentage points; elapsed time is included. This is a paper sensitivity range, not an exact conversion or guaranteed stop/target premium. The original futures levels remain the only setup barriers. Full premium plus known costs is the conservative sizing risk; both premium allocation and rupee risk must allow a whole lot. Stop-path loss is shown separately. One lot has a full TP1 planning objective; TP2 is informational. No partial fill is inferred.

With no independently reviewed options charge policy, gross estimates are shown and net fields are `null`/UNKNOWN. An optional `NIFTYFLOW_MANUAL_OPTIONS_COST_POLICY` file must contain `{"version":"OPTIONS_COST_V1","status":"REVIEWED","review_ref":"owner-review-id","roundtrip_per_lot_inr":100}`; the exact file SHA-256 is frozen in each preview. This fictional shape is an example, not a tariff recommendation. Futures charges are never reused.

## Persistence and monitoring

Originals and subsequent events live under `NIFTYFLOW_MANUAL_OPTIONS_ROOT` (default `data/nifty/manual_options`) in directories keyed by plan ID, separate from `paper_signals`. Save uses an exclusive original record and fsync; lifecycle events are keyed and append-only. Duplicate event keys are suppressed. Page reload and service restart load the same frozen values. A restart or source gap cannot prove that no barrier was crossed. Monitoring observes timestamped futures levels **after arming**, reports trigger, invalidation, expiry, futures stop/TP/time observations, cancellation and UNKNOWN. It never infers an option purchase, fill or realized P&L from futures LTP. This feature must not enter native research metrics.

## Limits

## Save boundary and monitoring

Save & Monitor rechecks the exact contract, validity, futures entry and stop conditions, fresh futures/spot and option quotes, spread, metadata, ranking and sizing. A changed underlying or selected quote, stale/missing quote, crossed market or newly passed entry requires a fresh preview. The immutable original retains the original preview and a distinct `save_time_evidence` snapshot. The open planner polls saved lifecycle records every five seconds and labels failed or disconnected monitoring STALE. Reconnect fetches fresh state. The card labels the ask-based figure **Indicative premium now**; premium at the later futures trigger is unknown. It separates estimated stop-path loss, premium allocation and maximum full-premium exposure. Sizing uses full-premium risk.

## Selected-option quote capability

The installed Dhan SDK decodes `MarketFeed.Quote` as LTP/LTT/volume without bid/ask. `MarketFeed.Full` decodes five bid/ask levels, but the existing unified acquisition owner subscribes Full only for NIFTY futures and Ticker for the index. It does not subscribe to selected NIFTY option Full packets. LTT is a last-trade timestamp, not a quote timestamp. The periodic option-chain HTTP receipt time cannot be substituted for an individual option quote timestamp. A separately reviewed source-only extension would need a bounded selected-option Full subscription **inside the existing owner**, authenticated daily option contract metadata, packet receive time, source generation/ordering, bid/ask and sizes, and continuity over the existing IPC. Subscription capacity and source behavior must be verified before activation. Until then live estimates remain `BLOCKED_DATA`; the fictional demo is the only end-to-end pricing path.

The live quote and contract path requires separate source validation before live paper options estimates. Source freshness, spread, and the model stress values above are illustrative defaults, not validated strategy thresholds. Existing Issue #35 and DPQ qualification gates are unchanged. A demo preview demonstrates software behavior only.
