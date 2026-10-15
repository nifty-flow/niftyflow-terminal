# NIFTYFlow v0.5.1

## Reliability changes

- Reduced the NIFTYFlow Dhan feed topology to two sockets total.
- Combined NIFTY Futures FULL and NIFTY Spot TICKER on one Live Market Feed socket.
- Kept NIFTY Futures 200-level depth on its required separate socket.
- Added 5-second minimum inter-connect pacing.
- Added exponential reconnect backoff (5s -> 10s -> 20s -> 40s -> 60s cap) for ordinary failures.
- Added long HTTP 429/connection-limit backoff (30s -> 60s -> 120s -> 240s -> 300s cap).
- Added bounded feed receives (25s default) so dead sockets cannot hang forever.
- Replaced blocking close-handshake cleanup with best-effort WebSocket transport close, matching the collector's hardened lifecycle.
- Added combined-market-feed and spot health counters.

## Engine/UI safety

- Event Engine V1 thresholds and classification logic are unchanged.
- UI remains backward-compatible with existing event payloads.
- Existing SSH-tunnel / loopback deployment remains supported.

## Validation target

The next market session should validate:

1. both Dhan sockets connect once with pacing;
2. no rapid 429 reconnect loop;
3. depth and futures update counters rise;
4. spot update counter rises;
5. Event Engine V1 emits only after its causal 2-second window;
6. graceful service stop leaves no pending websocket cleanup errors.


## v0.5.1 Bug Fixes

- Fixed 200-level depth packet dispatch so Bid/Ask packets emitted by Dhan FullDepth reach the live OrderBookEngine.
- Added defensive compatibility for combined Bid/Ask depth payloads.
- Normalized Dhan Futures Full uppercase wire fields into the TradeEngine lower-case schema.
- Derived best bid/ask from the Futures Full 5-level depth for conservative quote-aware flow classification.
- Depth receive timeouts now trigger the same bounded reconnect path as the combined market feed.
- Event Engine V1 logic/thresholds unchanged.


## v0.5.2 Event Engine Hardening

- Fixed exact-window boundary ordering: book and price observations at anchor + 2000ms are processed before finalization.
- Enforced causal book anchoring: future DOM snapshots are never used for a flow candidate.
- Added monotonic timestamp guards for flow, book, and price inputs with explicit health counters.
- Hardened manual/capacity finalization so partial windows are labeled as partial rather than represented as a completed 2-second observation.
- Added top-level `classification` plus causal-window/finalization metadata to event payloads.
- Added `/health` classification counts and consistency validation.
- Kept Event Engine V1 thresholds unchanged.


# NIFTYFlow v0.6.0 — Liquidity Zone Engine V1

## Phase 2 Liquidity Zone Engine

- Added `backend/liquidity_zone_engine.py`.
- Tracks persistent displayed bid/ask liquidity from complete paired 200-level books.
- Uses size percentile, persistence, replenishment, interactions, survival and proximity in a transparent 0-100 zone score.
- Added zone lifecycle states: `NEW`, `DEVELOPING`, `STRONG`, `WEAKENING`, `REMOVED`, `CROSSED`.
- BUY flow interacts with ASK zones; SELL flow interacts with BID zones.
- Added `/api/liquidity-zones` and WebSocket `liquidity_zones` / `liquidity_zones_snapshot` messages.
- Added Liquidity Zone health diagnostics under `/health.liquidity_zones`.

## UI changes

- Added persistent zone lines over the liquidity heatmap.
- Added a dedicated Liquidity Zone Engine panel with per-zone score and lifecycle facts.
- Added active/strong zone counts to the terminal metrics.

## Design boundary

Liquidity Zone Engine V1 is a location/context engine. It does not emit LONG/SHORT trading signals and does not claim hidden liquidity, execution, intent, probability, or edge.
