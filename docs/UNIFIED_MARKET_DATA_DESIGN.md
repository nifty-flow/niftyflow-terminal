# NIFTYFlow — Unified Dhan Market-Data Architecture

**Status:** Candidate implementation with offline validation; not deployed or production-ready. Linux Unix-socket verification, explicit approved live smoke test and full next-session validation remain required. See `UNIFIED_MARKET_DATA_VERIFICATION.md`. **Baseline:** NIFTYFlow v0.15.4.3. **Work branch:** `feature/unified-dhan-market-data`. **Priority:** live-feed reliability before continuing Phase 9 strategy validation.

## 1. Problem statement and observed evidence

On 2026-10-15, the NIFTYFlow futures/spot socket and separate NIFTY-constituents socket received HTTP 429 handshakes; NIFTYFlow 200-level depth connected briefly and then disconnected without valid updates. The main `dhan-collector.service` continued writing depth data and receiving futures/spot after recovery. Three services opened overlapping broker data connections. This **supports but does not prove** account/socket contention as the root cause; SDK limits, Dhan throttling, connection lifecycle and credential validity require validation.

At the time of planning: `dhan-collector=active`, `niftyflow=inactive`, `nifty-constituents-collector=inactive`. Preserve the running collector until reviewed after-market cutover.

## 2. Target design

```text
Dhan centralized PIN/TOTP auth and token lifecycle
  |-- Socket A: NIFTY active futures 200-level depth
  |-- Socket B: NIFTY futures Full + spot Ticker + 50 NSE_EQ Quote
  |-- Option Chain via existing REST polling (not a WebSocket)
                   |
          Unified collector process
        normalize, validate, sequence,
       monitor, bounded queues, Telegram
            /                   \
 Existing Parquet writers       Local IPC publisher
 (depth/futures/spot/           (Unix socket; bounded;
 options/constituents)          versioned messages)
                                      |
                               NIFTYFlow adapter
                                      |
                         Existing engines + live UI
```

Target **two upstream WebSockets**; verify support for mixed subscription modes in the installed `dhanhq` package and actual Dhan protocol. No new broker socket in NIFTYFlow local mode. The constituent collector is retired only after parity testing, production verification and rollback readiness.

## 3. Ownership and security

- `dhan_depth_collector.py` is the starting production source of truth for TOTP generation, token preflight/recovery, session timing, futures rollover, integrity checks, Parquet writer, option chain, singleton lock and Telegram. Avoid rewriting it wholesale.
- `dhan_nifty_constituents_collector.py` is a reference source for 50 stock symbols, dynamic mapping, Quote binary parsing, previous close, Parquet schema and monitoring.
- Centralize Dhan secrets in the unified collector's protected environment. Terminal local mode must not require credentials, launch broker WebSockets or silently fail over to direct Dhan.
- Add explicit `NIFTYFLOW_FEED_SOURCE=local|dhan` (or documented equivalent). Direct mode is for rollback/dev only, never parallel broker consumption on production.
- No production restarts, auto-deployment, live orders or trading rule changes from Codex.

## 4. Market-feed subscriptions and routing

Existing collector runs separate FullDepth and mixed Futures Full / NIFTY index Ticker. Extend only its existing combined market-feed socket with 50 `NSE_EQ` Quote subscriptions, in supported batch sizes. Obtain exact stock security IDs via instrument master; validate unique, complete daily mapping and keep mapping metadata. Today's 50 constituents are not a historical membership record.

Route by `(exchange_segment, security_id, packet_type)` rather than ID alone. The existing market router recognizes only futures/spot and must be extended; simply subscribing to equities is insufficient. Verify mixed SDK modes and instrument tuples before implementation.

Preserve constituent field semantics and Parquet compatibility: `received_at`, `received_at_epoch_ms`, session date, symbol, ID, LTP, LTQ, LTT, ATP, cumulative volume, aggregate buy/sell quantity, OHLC, previous close and existing additional fields. The original design retained `data/dhan/nifty/constituents/date=YYYY-MM-DD/`; the separately approved storage-standardization change now uses `data/nifty/constituents/YYYY/MM/DD/`, with mapping metadata under `_metadata/`. See [copy-only migration and compatibility](CONSTITUENT_STORAGE.md); no historical file is automatically moved. Do not modify depth/futures/spot/options schemas or append to immutable Parquet parts.

## 5. IPC/event contract

Prefer a localhost-only Unix domain socket with strict permissions and a length-prefixed, bounded, versioned payload format. Confirm throughput and frame sizes by benchmarking, not assumption.

Each normalized event must include at least:

| Field | Contract |
|---|---|
| `schema_version` | Explicit version, reject unknown incompatible versions |
| `stream`, `event_type` | `depth`, `futures`, `spot`, `equity_quote` or control/health |
| `exchange_segment`, `security_id` | Instrument identity (with symbol when relevant) |
| `session_date` | Exchange-local trading session |
| `source_ts_ms` | Packet/exchange timestamp, nullable if unavailable |
| `received_ts_ms` | Collector ingestion time |
| `sequence` | Monotonic **transport** sequence, not an exchange sequence |
| `payload` | Validated normalized content preserving existing engine semantics |

Define session reset, reconnect handshake, frame length/max size, ordering across streams, snapshot boundaries, consumer-start behavior and protocol version negotiation. Do not claim complete exchange depth from local transport sequence numbers. Preserve bid/ask pairing and observation boundaries. On a missed depth event, mark derived book state stale and require safe resync. Never fabricate missing updates or reuse stale data as live.

IPC must not block or slow Parquet writing. Use bounded queues, explicit drops/gap counters, backpressure signals and slow-consumer disconnect/resync. The terminal may restart independently without restarting Dhan sockets; collector failure must be surfaced to the terminal. Parquet polling is not an acceptable live transport.

## 6. NIFTYFlow integration

Adapt `backend/dhan_adapter.py` and `backend/app.py` through the existing ingestion/callback contract. In `local` mode zero Dhan sockets are instantiated. Keep replay and prior analytical results independent of live feed selection, preserving Event, Liquidity, Feature, AMT, Execution Context, Major Liquidity, Setup and Paper Signal engine inputs and temporal causality. No changes to thresholds, setups or actual trading behavior.

Health must distinguish `DISCONNECTED`, `CONNECTING`, `RECEIVING`, `STALE`, `RECONNECTING`, `RATE_LIMITED`, `RECOVERING`; connection established alone is not healthy. Require recent **valid data** and stream-specific integrity. Reset previous-session AMT and signal state correctly; prevent prior session from looking current.

## 7. Reliability, monitoring and security

- Keep daily token generation/recovery centralized with existing PIN/TOTP rate-limit safeguards.
- Use exponential backoff and jitter, extended 429 cooldown and reset failure streak only after sustained valid messages.
- Monitor depth freshness/integrity, futures and spot freshness, per-equity update ages and all-50 coverage, invalid/unknown packets, queue backlog, IPC gaps, consumer lag and subscriber drop counters.
- Consolidate Telegram health alerts with cooldowns; report collector and consumer health separately; do not flood the channel.
- Address the known `datetime.utcfromtimestamp()` SDK warning noise narrowly without suppressing important errors.
- Restrict local IPC permissions; protect token values and never log query strings containing access tokens.
- Retain holiday/session handling, option-chain REST cadence and writer independence.

## 8. Implementation stages

**A. Contract audit:** Inventory exact schemas, SDK modes, service paths, timing and dependencies; create golden recorded/mock packet fixtures; no behavior changes.

**B. Unified subscription:** Add equity Quote support to the main combined market feed, preserve data/Parquet semantics, test futures/spot regression; keep behind an opt-in feature flag.

**C. Local IPC:** Add a collector publisher and NIFTYFlow subscriber with versioned data, bounded fan-out, gap detection, reconnect/resync and mock-based parity tests; local mode opens zero broker sockets.

**D. Reliability:** Verify backoff/token handling, stale-session protections, Telegram health and failure-isolation under simulated disconnects and slow subscribers.

**E. Cutover preparation:** Provide systemd units, environment templates, verification commands, backup instructions and tested rollback. NO production action from Codex; deploy a reviewed Git revision outside market hours and validate a full next market session before declaring stable.

## 9. Acceptance criteria

- Existing depth, futures, spot, options and equity Parquet schema/path golden tests pass.
- Correct mixed Full/Ticker/Quote routing, complete 50-stock mapping and realistic malformed/previous-close packet handling.
- Valid bid/ask book pairing and transport gap detection; no silent depth loss claimed as continuous data.
- The publisher cannot block primary acquisition/writers even under slow/disconnected consumer.
- Terminal restart has no broker-side effect; local mode starts zero Dhan WebSockets.
- Replay, feature/AMT/event/liquidity/setup/paper signal regressions pass without changed thresholds.
- Session rollover prevents stale previous-session values from appearing as current market state.
- Simulated 429, token recovery, disconnect, consumer queue overflow and IPC resync tests pass.
- Live next-session check confirms depth/futures/spot freshness, 50 equity updates, terminal UI and exactly two upstream data sockets.
- Documented rollback restores the last known working collector and service arrangement without losing captured Parquet data.

## 10. Codex deliverables and unresolved questions

Deliver implementation source, tests/fixtures, `.env.example` placeholders, systemd templates, `docs/UNIFIED_MARKET_DATA_DEPLOYMENT.md`, `docs/UNIFIED_MARKET_DATA_ROLLBACK.md`, README updates, dependency/compatibility report, test commands/results, change manifest and PR. Do not deploy or claim production readiness solely from unit tests.

Before implementation, verify: installed `dhanhq` mixed-mode subscription support; ID collisions between segments; baseline Parquet schemas; original NIFTYFlow callbacks; physical collector output paths; whether transport sequencing/resync preserves depth semantics; expected depth throughput and backpressure; and separate Python interpreter/dependency versions for the existing services. Clearly flag unknowns, don't invent fixes.

## 11. Research guardrails

The rolling 200-level DOM is an observable window: disappearance is **not** proof of cancellation/execution. `MARKET_SIDE_EXIT_OR_CROSS_LIKELY` is only a provisional continuation-related research feature from the completed eight-session Phase 2.1.3 audit. Phase 9 strategy research is incomplete and not modified by this infrastructure work.
