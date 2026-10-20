> Current hardening acceptance: [UNIFIED_HARDENING_ACCEPTANCE.md](UNIFIED_HARDENING_ACCEPTANCE.md). Its regression matrix, isolated workflow, rollback and NO-GO gates supersede conflicting statements below. Earlier test counts and AMT/Linux limitations below describe the pre-hardening candidate, not current verification.

# Unified market data candidate verification and change manifest

Date: 2026-10-15. Branch: `feature/unified-dhan-market-data`.
Baseline: VERSION `0.15.4.3-phase10-4-3-historical-liquidity`.
**Offline-validated candidate, not production-ready or deployed.**

## SDK comparison and evidence

The production manifest added in `86107da` identifies `/home/ubuntu/miniconda/bin/python`,
Python 3.14.7 and `dhanhq==2.2.0`. The previous terminal lock's SDK 2.3.0 is a
different environment; it remains untouched for rollback. The new candidate lock
pins 2.2.0 with pandas 2.3.3 and pyarrow 22.0.0. Development Python is 3.14.8.

The installed PyPI 2.2.0 marketfeed.py (25,996 bytes), dhan_context.py (2,159 bytes)
and dhanhq.py (2,171 bytes) match **every supplied SHA-256 hash**. Tests compare
all supplied class/method signatures and constants, including the absence of
`MarketFeed.NSE_EQ`. Segment constant `NSE=1` maps to wire `NSE_EQ`.

Actual SDK `validate_and_process_tuples` groups three-element instrument tuples
by mode, and `subscribe_instruments` sends mode-specific JSON requests through
the same socket. Mocked sends verify 21/15/17 modes with 1/1/50 instruments and
100/100/1 batching for 201 equities. Dispatcher tests parse synthetic Full,
Ticker, Quote and previous-close bytes, including segment-ID collisions. This
establishes client behavior, not live acceptance. [Official protocol reference](https://dhanhq.co/docs/v2/live-market-feed/)
documents request batching and little-endian header/packet layouts; the installed,
hash-matched artifact is the exact client contract used in tests.

SDK Quote uses display-rounded float strings and time-of-day LTT; unified equity
storage parses raw Quote bytes to preserve the reference collector's precision,
signed integer interpretation, timestamp and previous-close semantics. Market
frame boundaries are checked before dispatching any stacked packets. Depth
packets retain separate bid/ask observation boundaries and validate declared
row/body lengths. The production manifest did not include a fulldepth.py hash;
its supplied signatures match, and package 2.2.0 depth behavior is covered with
synthetic stacked bid/ask frames. Independently confirming that file hash on VPS
remains a useful deployment check; no production source was accessed by this work.

## Change manifest

| Stage/commit | Changes and independently verified boundary |
|---|---|
| A, `ff56bbc` | Production-matched SDK hashes/signatures and mocked subscription tests; isolated dev environment ignored by Git. |
| B, `a94f45c` | `collectors/unified_market.py`, opt-in main collector subscriptions, segment/ID/type routing, complete unique daily mapping, raw equity normalization and bounded independent equity writer. |
| C, `4626994` | `collectors/local_ipc.py`, `backend/local_adapter.py`, app feed selection/reset, local UI invalidation and transport tests. No SDK import or broker fallback in local factory/app. |
| D, `762a48b` | Sustained-valid-data backoff, jitter/429 cooldown, centralized token-recovery simulations, freshness/lag/drop/coverage monitoring, UTC formatting fix, SDK startup artifact check and explicit path overrides. Synthetic benchmark tool. |
| Follow-up, `3080ca3` | Baseline-derived Parquet goldens; depth/frame/contract/session boundaries, raw exchange epochs, pre-auth equity mapping, bounded equity shutdown flush, paper-journal recovery failure gate, import compatibility. |
| E, final preparation commit | Candidate dependency lock, placeholder config and systemd templates, deployment/rollback/protocol/report/PR documentation, template isolation and live UI reset tests. |

Main collector PIN/TOTP, Profile validation/token generation/recovery, option REST,
original writer/normalizer functions, session supervisor, singleton semantics and
Telegram ownership remain in the original collector. Unified flags default off.
Path overrides default to original script-relative locations; deployment must
explicitly retain absolute original data/config/holiday/lock paths.

No Event, Liquidity, Feature, AMT, Execution, Major Liquidity, Setup, Signal, Trade
or replay engine implementation files changed. No threshold or trading behavior
was tuned. Local app resets conservatively warm up from new observations and use
collector timestamps through the existing trusted replay timestamp seam. Paper
journal observations restore cooldown/dedup state; failed restore blocks emission.

API compatibility: existing endpoints/callbacks remain; `/health` adds feed_source
and local_feed details. Live UI adds `feed_reset`. IPC is a new version-1 schema
(see protocol document), not a Parquet schema migration. Local mode deliberately
skips historical/persistent AMT recovery after restart/gap, so it has partial
context until warm-up. Daily equity mapping CSVs are additional metadata files.

Parquet compatibility: small synthetic fixtures derived from baseline commit
`86107da` compare exact Arrow schemas, values and partition/part names for depth,
futures, spot and options. Repeated writes preserve original part bytes. Equity
rows and Arrow schema match execution of the unchanged reference parser method.
No archived market dataset or immutable production part was read or rewritten.
Frozen normalizer/writer AST fingerprints additionally detect accidental edits.

## Commands and actual results

Commands ran from the repository root on Windows 11 build 26200, Intel64 Family 6
Model 183 Stepping 1, Python 3.14.8. `.venv-unified` is isolated and ignored.
No running service, production credential, Dhan endpoint connection or broker
order was used. Package downloads and public documentation browsing were the
only external access.

```powershell
.venv-unified/Scripts/python.exe -m pip install -r requirements-unified-dev.txt
# INSTALL_EXIT 0
.venv-unified/Scripts/python.exe -m pip check
# No broken requirements found.
.venv-unified/Scripts/python.exe -m pytest -q
# 180 passed, 1 skipped in 13.32s; PYTEST_EXIT 0
.venv-unified/Scripts/python.exe -m tests.smoke_test
# NIFTYFlow Event Engine V1 + feed reliability + packet normalization smoke test: PASS
# SMOKE_EXIT 0 (429 messages are expected synthetic tests)
Get-ChildItem tests/*test.js | ForEach-Object { node $_.FullName }
# All seven scripts PASS, each exit 0 (listed below).
.venv-unified/Scripts/python.exe -m compileall -q backend collectors tools/research
# No diagnostic output; COMPILE_EXIT 0.
git diff --check
# No whitespace errors; Windows line-ending notices only.
```

Seven JavaScript scripts: phase10_1_chart_test.js, phase10_2_chart_test.js,
phase10_3_chart_test.js, phase10_3_1_chart_test.js, phase10_4_3_chart_test.js,
phase10_analyst_ui_test.js and unified_live_reset_test.js. The latter executes the
live reset handler with stale state and verifies clearing/re-rendering.

The only skipped Python test is
`tests/unified_ipc_test.py::test_real_local_socket_restart_has_no_upstream_effect`:
this Windows Python build has no `socket.AF_UNIX`. Socketpair framing, mocked
subscriber state machines, simulated producer/subscriber queue overflow and app
engine integration run and pass. The factory/app subprocess tests forbid SDK
imports and omit broker credentials; they verify normalization parity, trusted
timestamps, book/trade reset, session rollover and failed-journal NO_TRADE gating.
Collector tests compile only selected definitions with synthetic globals; they
never import collectors or load dotenv configuration.

An initial broad dependency install was replaced with the candidate pins. During
lock assembly typing-inspection 0.4.2 conflicted with Pydantic; the final lock uses
0.4.4, installs successfully and passes `pip check`. Final test results above
were obtained with the candidate lock, not the earlier broad environment.

## Synthetic benchmark

```powershell
.venv-unified/Scripts/python.exe -m tools.research.unified_ipc_benchmark --events 5000
```

On the workstation described above: 5,000 synthetic 200-level side events;
9,549-byte frame; encoding 0.6925854 seconds, about 7,219.33 events/second;
full-queue enqueue p50 2.5 microseconds, p99 3.2 microseconds. Queue capacity one
was intentionally left unconsumed: 4,999 explicit drops demonstrate bounded
nonblocking overflow accounting, **not** production packet loss or capacity.
There was no original-collector comparison, socket traffic, disk load or VPS
hardware benchmark. Do not extrapolate these figures to end-to-end throughput.

## Known limitations and remaining acceptance gates

1. Actual mixed-mode Dhan server acceptance is unverified. It requires an
   explicitly approved production smoke test with the original collector stopped
   only as part of the approved cutover, never parallel competing consumption.
2. Real Unix-socket fan-out, permissions, independent terminal restarts, stale
   socket handling, systemd syntax and target CPU/wheels need isolated Linux
   verification. A full operator rollback rehearsal has not been performed.
3. Require a full next market session: exactly two upstream data sockets, valid
   depth pairing/integrity, futures/spot freshness, 50-equity updates/previous
   close, mapping/rollover, options, UI parity, lag, queues, drops and writer
   throughput. Confirm effective absolute paths and original lock identity.
4. 2,500-ms local freshness and bootstrap reset policy is conservative. Quiet
   streams can cause repeated warm-up; measure this before acceptance. No stale
   state is silently used and no missing book/flow is reconstructed.
5. Bounded queues can drop data under overload. IPC disconnect/resync is explicit;
   equity disk failures count discarded rows and expose errors. Validate disk
   failure, hard-kill/flush behavior, queue capacity and memory/CPU at real peak
   rates. Existing main-writer drop policies remain unchanged.
6. Unix socket access is OS group based; no remote transport/authentication is
   provided. Runtime directory creation/ownership and cleanup are operator tasks.
   Publisher refuses a preexisting socket; never auto-unlink an active endpoint.
7. Target Python patch version differs from production. This report does not
   certify all production dependencies, target ARM64 binaries, live exchange
   completeness, executable liquidity or research profitability.

Use the [deployment](UNIFIED_MARKET_DATA_DEPLOYMENT.md),
[rollback](UNIFIED_MARKET_DATA_ROLLBACK.md), and
[protocol](UNIFIED_MARKET_DATA_PROTOCOL.md) documents. Phase 9 remains unchanged:
certify session coverage/ordering/pairing before descriptive replay; executable
fills/costs/MFE/MAE/P&L and session-held-out evaluation remain separate research.

The branch is prepared for a **draft PR requiring Linux/live acceptance**, not
merge or deployment. No branch was pushed and no PR, service change or deployment
was performed automatically.
