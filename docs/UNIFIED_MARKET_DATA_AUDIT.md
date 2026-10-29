# Unified market data: preliminary contract audit

## Current candidate

Stages B-E now have an opt-in source implementation, synthetic contract tests,
candidate dependency/config/systemd templates and deployment/rollback guides.
See [verification and change manifest](UNIFIED_MARKET_DATA_VERIFICATION.md) and
[protocol](UNIFIED_MARKET_DATA_PROTOCOL.md) for current status and limitations.
No production deployment or live compatibility claim is made. Historical Stage A
findings below describe the earlier audit commit, not the current implementation.

## SDK prerequisite resolved (continuation)

The supplied production manifest identifies SDK **2.2.0**, not the terminal
deployment lock's 2.3.0. An isolated Python 3.14 development installation of the
PyPI 2.2.0 artifact matches all three manifest file sizes and SHA-256 hashes.
`tests/unified_sdk_test.py` verifies every supplied class/method signature and
mode constant and exercises actual subscription methods with a mocked socket.
Four tests passed. The historical blocker description below is retained as the
record of commit 4b4a396, rather than a current SDK blocker.

Inspected SDK methods: `validate_and_process_tuples`, `subscribe_instruments`,
`get_exchange_segment`, `process_data`, `process_ticker`, `process_quote`,
`process_full`, `process_prev_close`, `connect`, `get_instrument_data`.
V2 accepts uniform three-element tuples with different request modes, groups by
15/17/21, converts segment 1 (`MarketFeed.NSE`, no `NSE_EQ` constant) to `NSE_EQ`,
and sends separate JSON requests on the same socket in batches <=100. Receive
dispatch is by response code 2/4/8/6, independent of subscription group.
Source: PyPI `dhanhq==2.2.0`; upstream reference:
https://github.com/dhan-oss/DhanHQ-py/blob/v2.2.0/src/dhanhq/marketfeed.py
(the installed artifact hash is authoritative for these tests).

SDK Quote decoding rounds floats to two-decimal strings and converts LTT to a
display time. The existing constituent schema retains float32 precision and
epoch-derived IST timestamps, so equity routing must preserve raw binary bytes
instead of deriving storage rows from the SDK display dictionary. The SDK raises
on short packets and only dispatches the first packet of a buffer; unified mode
must bound/check framing explicitly. FullDepth's file hash was not included in
the supplied manifest; depth parser behavior still needs independent fixtures.
Live server acceptance remains unverified and requires explicit smoke-test approval.

Date: 2026-10-15. Baseline VERSION: `0.15.4.3-phase10-4-3-historical-liquidity`.
Branch: `feature/unified-dhan-market-data`.

## Historical status and blocking prerequisite (4b4a396)

Implementation is **incomplete**. Stage A is a preliminary source audit, not a
completed packet/schema certification. Stage B is blocked on verification of the
installed collector SDK and mixed Full/Ticker/Quote packet handling. Stages C-E
have not been implemented. No deployment or rollback has been exercised.

The available local interpreter is Python 3.14 at
`C:/Users/OMEN/AppData/Local/Programs/Python/Python314/python.exe`.
`py -c "import importlib.util; print(importlib.util.find_spec('dhanhq'))"`
returns `None`. The deployment lock declares `dhanhq==2.3.0`; the backend manifest
allows `>=2.2,<3`. Neither establishes the installed VPS collector SDK version,
its source, subscription batching, decoded segment identity, or previous-close
behavior. Production interpreter versions and physical output paths were not
queried. This is an unverified prerequisite, not evidence that Dhan rejects mixed
modes. Per the requested stop condition, no speculative acquisition patch was made.

To unblock, obtain a credential-free copy of the actual collector SDK distribution
and its version/dependency manifest. Inspect instrument tuple validation, mode
grouping/request codes, batch limits, binary header/packet framing, all three data
parsers, previous-close packets and concatenated/malformed frame behavior. Build
synthetic binary golden fixtures against that exact artifact before Stage B. Do
not import either collector as an audit shortcut: module initialization loads
environment configuration and the main collector creates data directories.

## Source contracts observed

| Component | Existing contract and required preservation |
|---|---|
| Main collector | Owns PIN/TOTP, token preflight/recovery, singleton `fcntl` lock, session event, rollover, integrity checks, Telegram, queues, writers and option REST. Preserve these functions. Windows cannot execute its Unix lock unchanged. |
| Market socket | `combined_market_collector` constructs Futures Full and index Ticker tuples. It calls `normalize_market_response`, then routes by market/security ID. Quote subscriptions alone would not route equities. Replace identity routing only after segment/type contracts are verified. |
| Success accounting | `note_feed_success` is called immediately after receive, before `None` and normalization checks. Sustained **valid** data accounting needs a focused reliability change and tests. |
| Depth | `normalize_depth_response` emits market, snapshot_id, received_at, security_id, side, level, price, quantity, orders. One side packet has its own snapshot ID; it is not proof of a paired book. Preserve side observation boundaries and bid/ask pairing. |
| Main output root | Script-relative `BASE_DIR/data/nifty`, with depth_200, futures_full, spot and options_chain. Writers use year/month/day partitions and immutable part names. Moving the script changes effective root; source paths do not certify VPS paths. |
| Market rows | Preserve packet_type, raw_payload, LTP/LTQ/LTT/volume, OI/OHLC, previous-close/OI, depth and extracted BBO price/size/orders. Futures accepts Full Data, excluding OI-only packets. Spot accepts Ticker Data/ticker/empty type in the baseline. Arrow types remain unverified without golden writes. |
| Constituents | Separate websocket-client parser: code 4 Quote requires at least 50 bytes, code 6 updates previous close. Current lookup is ID-only. Preserve symbol, string ID, NSE_EQ, received_at/epoch_ms/session_date, LTP/LTQ/LTT/ATP, volume, buy/sell totals, OHLC, previous_close and feed_response_code. |
| Equity output | Historical audited default: script-relative `./data/dhan/nifty/constituents`, partitioned `date=YYYY-MM-DD`. The subsequent approved storage change defaults to `$COLLECTOR_DATA_ROOT/nifty/constituents/YYYY/MM/DD`, preserving explicit overrides, Snappy/pyarrow/index=False and primary rows. Mapping CSVs use `_metadata/`; see [storage migration](CONSTITUENT_STORAGE.md). Historical data and protected paths are not silently relocated. |
| Backend adapter | Imports SDK at module load; construction requires client ID, token and futures ID. Callbacks are depth(side, rows, received_ms), futures(dict), spot(dict), status(feed, status, error). Futures normalization adds lower-case fields and BBO. |
| Application | Lifespan currently always constructs DhanAdapter. Local mode must select a credential-free subscriber before importing/constructing direct SDK transport. Existing on_depth admits only paired books to analytical engines. |
| Time semantics | Futures/spot callbacks currently use terminal wall-clock time in places. Collector event timestamps must be carried through explicitly; a delayed IPC message must not appear fresh. Session resets and gap invalidation require integration tests before enabling local mode. |

Authentication, feeds, writers and health are intertwined in the main script;
avoid wholesale replacement. Synthetic fixtures must compare actual normalized
rows and Arrow schemas, including all-null fields, with baseline behavior. No
market archives or credentials were read to infer types.

## Minimal implementation sequence after verification

1. Finish Stage A with exact SDK artifact, synthetic packet fixtures, mapping
   completeness/uniqueness and baseline schema/path goldens. Record package hashes.
2. Stage B: opt-in equity subscription on the existing market socket; route by
   segment/ID/type; reuse validated constituent semantics and independent writer.
3. Stage C: bounded nonblocking Unix-socket fan-out, length limits, protocol
   negotiation, publisher epoch/session and transport sequence; handshake must
   require a new complete paired book after reconnect or gap. No historical
   snapshot may masquerade as live. Local adapter must open zero broker sockets.
4. Stage D: valid-data freshness, bounded lag, sustained-success backoff reset,
   429/token fault simulations, session reset and slow-consumer tests. Monitor
   acquisition and subscriber health independently with alert cooldowns.
5. Stage E: only then produce executable systemd/environment templates and reviewed
   deployment/rollback procedures tied to tested revisions and actual paths.
   Require after-market approval and a full next-session validation on VPS.

Each stage needs a separate reviewed commit. No thresholds, engine rules, replay
decisions, raw datasets or service ownership should change as part of this audit.

## Phase 9 boundary and external dependencies

Source inspection confirms existing metadata inventory and single-day descriptive
replay tools, plus feature, AMT, execution, setup and paper-signal engines and the
append-only paper journal. Tests below establish a bounded offline baseline, not
strategy performance. Session certification remains absent from metadata
eligibility; realistic fills/costs/P&L and session-held-out evaluation remain
planned. Forward endpoint responses are not executable profit or full MFE/MAE.

Minimal next research step after feed reliability: certify one selected session's
coverage, timestamp order, contract identity and paired books before running the
existing descriptive replay. Do not rebuild analytical engines or reopen the
frozen Phase 2.1.3 audit.

The example terminal unit references the parent `dhan-pipeline` deployment and its
terminal venv. Collector scripts resolve data relative to their own location;
holidays, instrument mapping, interpreter and collector dependency versions are
additional operational dependencies. Actual parent services were not inspected.
Version code and sanitized manifests in Git (or pin a parent repository commit),
record SDK/wheel hashes and mapping provenance, and keep data, tokens, environment
files and runtime caches external. The terminal lock alone does not pin the
collector's pyotp/pandas/requests/websocket-client environment.

## Verification report

No acquisition, credentials, live services, datasets or broker orders were used.
No new source behavior was introduced. Test commands ran from the repository root
using the local `py` launcher because `python` resolves to the Windows Store alias.

| Command | Actual result |
|---|---|
| `py -m pytest -q` | Collection interrupted: 3 errors; missing fastapi in phase10_4_3_test.py and phase10_4_replay_test.py, missing dhanhq in smoke_test.py. Not a pass. |
| `py -m pytest -q --ignore=tests/phase10_4_3_test.py --ignore=tests/phase10_4_replay_test.py --ignore=tests/smoke_test.py` | 142 passed in 11.08s. |
| `py -m compileall -q backend` | Exit 0, no diagnostic output. |
| `node tests/phase10_1_chart_test.js` | PASS, exit 0. |
| `node tests/phase10_2_chart_test.js` | PASS, exit 0. |
| `node tests/phase10_3_chart_test.js` | PASS, exit 0. |
| `node tests/phase10_3_1_chart_test.js` | PASS, exit 0. |
| `node tests/phase10_4_3_chart_test.js` | PASS, exit 0. |
| `node tests/phase10_analyst_ui_test.js` | PASS, exit 0. |

Still required offline: full dependency-enabled Python suite, installed-SDK
contract tests, golden Parquet tests, IPC parity/overflow/resync/zero-broker tests,
session rollover, 429 and token recovery simulations, throughput/frame-size
benchmark and rollback rehearsal. No benchmark was run.

Still required on approved VPS/live validation: physical paths and interpreters,
Unix socket ownership/permissions, actual mixed subscription acceptance, exactly
two upstream sockets, freshness/integrity across all 50 equities plus futures,
spot and depth, independent terminal restart and a full next market session.

This branch is suitable for an **audit/blocker draft PR only**. It must not be
presented as the completed infrastructure implementation or deployed. Rollback
for this documentation-only commit is reverting the commit; production needs no
action. Runtime deployment and rollback guides/templates remain undelivered
because the required prerequisite and implementation are incomplete.
