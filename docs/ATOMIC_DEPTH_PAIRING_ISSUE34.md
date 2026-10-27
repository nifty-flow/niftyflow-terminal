# Atomic depth reconstruction — Issue #34

27 October 2026. Source-only implementation based on main
`567fb4ed976de195102632a0dca9d9eef4e3bb2b` and the approved design in
`reports/generated/issue34-atomic-pair-design-20261027/DESIGN.md` (private local
artifact). No deployment, production inspection, capture or historical replay
was performed.

Dhan's [engineering confirmation](https://github.com/hashimm10/niftyflow-terminal/issues/34#issuecomment-6440620232)
defines 41 BID followed by corresponding 51 ASK as one atomic snapshot. There
is no native shared timestamp or sequence. The previous latest-side analysis
emitted `B1/A1, B2/A1, B2/A2` for `B1,A1,B2,A2`. Synthetic regressions first
returned **17 failed / 1 passed**, including pending-side exposure, same-ms
loss and unsafe bootstrap replacement.

## Commit and continuity boundaries

`OrderBookEngine` stages a copy of BID separately. All public book, BBO, DOM
and history access remains the preceding committed pair. Only the next valid
ASK installs both sides under the existing lock and produces one frame at
ASK's collector observation time. Distinct complete pairs with identical
millisecond timestamps or content remain distinct observations. Futures between
sides see only the preceding committed pair; existing consumer freshness and
quality rules still apply.

An orphan ASK, duplicate BID, malformed side, reversed time, instrument/session
change or counterpart outside the existing 1,500 ms bound invalidates analytical
state. A causal read after a pending BID expires cannot revive it. Existing
history is not interpolated or used as a fresh current book. Errors use the
existing subscriber callback/reset path; no new upstream retry is introduced.

Before the first read of **each** newly constructed depth feed, including fast
token rotation, the collector publishes an ordered existing-schema
`control: RECONNECTING` with `reason: depth_generation_start`. This is an
intentional extra invalidation, not a new IPC contract/version or exchange
generation identifier. Subscriber warm-up still requires current RECEIVING
health and fresh depth/futures/spot. Existing publisher FIFO/global sequence,
loss disconnection and subscriber hello/gap reset prevent bypassing the barrier.
Dropping a control under queue pressure therefore cannot silently join sides.

The subscriber validates depth alternation **before** startup coalescing and
retains only a complete bootstrap pair. A newer pending BID delays flushing
until its ASK; startup cannot hide `B1,B2,A2` by replacing B1. An initial ASK
is counted and discarded, never associated with a cached BID. Reconnect,
upstream control, IPC loss, session and instrument resets clear pending state.

## Replay and compatibility

Strict replay is selected with `ReplayConfig(depth_pairing="atomic",
depth_continuity_generation="<reviewed input-interval identity>")`, or the
corresponding `--depth-pairing atomic --depth-continuity-generation ...` options
on the existing replay CLI. This is an interface description, **not authorization
to run historical research**. Missing continuity fails with
`SOURCE_CONTINUITY_UNKNOWN`. The assertion covers the entire supplied input;
do not use it across an uncertain generation boundary. Packet-level synthetic
inputs can carry explicit generation identities. Any generation, instrument or
session change aborts that strict input, even between completed pairs; separate
intervals must not silently carry analytical state across the boundary.

Strict reading preserves original row/file order, file-spanning side runs and
nanosecond receive time. It rejects missing identity, malformed rows, duplicate
positive prices, nonalternation and unmatched endpoints instead of silently
repairing them. Pair availability is ASK receive time. No exchange time or
artificial sub-millisecond timestamp is invented. Live IPC remains millisecond
precision; equal cross-stream receive times retain the existing replay priority
tie-break. Downstream same-ms aggregation behavior is unchanged.

Legacy reconstruction remains the default **compatibility diagnostic**:
`LegacyLatestSides-ReceiveOrderV2`. It does not receive atomic or source-qualified
status. Strict identity is `AtomicBidAskV1:<continuity-assertion digest>`.
Manifests/cache metadata record the reconstruction, continuity limitation and
`source_qualified: false`. Cache version adds `AtomicPairSupportV1`; explicit
preparation rejects an incompatible existing path, preserving its bytes. The
existing UI preparation manager serves only its configured legacy identity,
not an arbitrarily discovered strict cache. No automatic rebuild or migration.

Decoded sides, normalization, per-side collector receipt assignment, local
side IDs, IPC envelopes, primary Parquet schema/values/writer and singleton
acquisition remain unchanged. Tests compare primary output with the same
collector loop minus the control barrier, and with existing Parquet goldens.
Analysis cadence changes to one complete pair; persistence/held-book counts and
derived events can consequently change. No analytical threshold is retuned.

## Qualification remains separate

Complete does not mean valid: crossed/locked completed books, intrinsic row
anomalies and genuine gaps retain their existing exclusions. The 47 previously
reported intrinsic row-anomaly triggers, missing opening coverage/09:22 starts,
futures-volume discontinuities and queue/flush/contract operational evidence
remain independent blockers. Issues #5/#34/#35 gates are unchanged.

Historical side IDs are local per-side counters, not native pair IDs. Existing
archives do not persist every upstream generation barrier; adjacency and a
short time gap cannot prove correspondence. Even new unchanged-schema archives
still need independent continuity evidence for qualified reconstruction. Caller
assertions are labeled `CALLER_ASSERTED_NOT_CERTIFIED`; they do not reclassify
old results. Historical files, caches and exclusions remain untouched. A later
controlled comparison or operational validation requires separate authorization.

## Verification

Only synthetic inputs and existing offline regressions are used. Windows uses
Python 3.14.8. Its pre-existing environment had SDK 2.3.0; an isolated
`tmp/issue34-sdk` installation of **2.2.0** was selected with process-local
`PYTHONPATH` for the verified runs, without changing that environment or SDK
source. The artifact/version checks pass against the repository pin.

Focused Windows command (124 passed, 2 Unix-socket platform skips):

```text
python -m pytest -q tests/atomic_depth_pair_test.py tests/atomic_depth_generation_test.py tests/atomic_depth_replay_test.py tests/unified_ipc_test.py tests/depth_callback_test.py tests/replay_depth_reader_test.py tests/replay_receive_order_test.py tests/phase10_4_replay_test.py tests/phase10_4_1_test.py
```

The final Windows `python -m pytest -q` returned **1,125 passed, 6 skipped,
2 subtests passed in 164.65s**. The skips require real Linux Unix sockets and
are covered by the Linux checks below.

Native temporary-filesystem WSL Linux, Python 3.12.3, SDK 2.2.0 and the pinned
requirements: the above command **plus** the following files returned
**169 passed in 29.50s**, with no skips:

```text
tests/ipc_acceptance_incident_test.py tests/ipc_burst_test.py tests/ipc_end_to_end_test.py tests/ipc_load_acceptance_test.py
```

`python tools/ops/unified_linux_verify.py` returned **PASS** for all ten checks,
including real Unix permissions, subscriber/publisher restarts, bounded slow
consumer isolation, read-ahead/reconnect, child reaping and synthetic systemd
syntax. Sustained synthetic load: terminal drops **0**, transport gaps **0**;
the deliberate disconnect remains `PARTIAL_ACROSS_FORCED_DISCONNECT`. Broker
imports/connections **0/0**. `python -m tests.smoke_test` passed on both hosts.

`python -m compileall -q backend collectors tools` exited 0. All nine
`tests/*test.js` files passed under Node 24.21.0 using
`for %f in (tests\*test.js) do @node %f || exit /b 1` on Windows.

Local full-suite limitations were recorded rather than changing unrelated
tests: the first Windows run rejected SDK 2.3.0 and had one transient
capture-size failure (the individual capture-size regression passed immediately;
the pinned-SDK full run passed). The local Linux full archive-copy run returned
1,126 passed / 2 failed: a deployment **mock** test expected Git metadata absent
from the archive copy, and the frozen Python 3.14 AST fingerprints differ under
3.12. No deployment operation occurred. The final Draft PR's existing Linux CI
uses a real checkout and Python 3.14 with the full pinned requirements.

Passing these checks establishes source behavior, not installed/live integrity
or strategy eligibility. Git/PR metadata records the exact final source and CI
result; no historical session has been certified.
