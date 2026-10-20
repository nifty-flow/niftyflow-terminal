# Issue #5 replay timestamp fidelity: reproduced, awaiting contract approval

Related: [Issue #5](https://github.com/hashimm10/niftyflow-terminal/issues/5).
Status: **diagnostic draft, not an implemented fix**. No production, collector,
IPC, analytical engine, Signal Engine, deployment or eligibility-policy changes.

## Confirmed defect

The depth reader rounds recorded receive timestamps to integer milliseconds,
sorts each file by timestamp and side (ASK before BID), then groups side rows.
The pairer updates its latest side but emits only when the paired millisecond
timestamp strictly increases. Distinct recorded BID→ASK observations can reverse
order, lose their intermediate book, and finish without emitting the updated bid.

The synthetic regression uses four 200-level side packets. After a seed pair,
BID at `09:15:09.247646` precedes ASK at `09:15:09.248419` (IST). Both round to
`09:15:09.248`. Expected books are `(100,101)`, `(100.25,101)`,
`(100.25,101.25)`; current output is `(100,101)`, `(100,101.25)`.
These are synthetic prices and identifiers, not archived market data.

## Why a depth-only patch is insufficient

Two additional tests make the shared-contract conflict explicit:

1. `ReplayRecord.sort_key()` merges by `(timestamp_ms, feed priority, sequence)`.
   Depth priority 0 precedes futures priority 1 at the same millisecond, regardless
   of original receive order. Simply emitting extra depth books can therefore
   expose a depth update received at `...1.000800` to a futures quote received
   earlier at `...1.000700`. Stream-local sequence numbers cannot repair this.
2. Depth rounds forward, whereas futures/spot normalization truncates. A depth
   observation at `09:15:09.100800` becomes millisecond `...9101`, while a later
   futures quote at `09:15:09.100900` becomes `...9100`. Sorting precisely while
   preserving both existing values produces decreasing outward timestamps;
   replay's global-order guard then rejects the quote.

Preserving every old timestamp value, true source order and nondecreasing engine
timestamps is impossible for that example. Incrementing/fabricating timestamps
or ignoring dropped observations is not an acceptable correction.

## Specific approval required before changing behavior

The smallest proposed scope extension is within the existing replay machinery:

- Retain original receive precision and packet identity in depth reconstruction;
  preserve contiguous original packet/file order and distinct observations.
- Carry original receive-time ordering metadata through the existing
  `ReplayRecord` path for depth, futures and spot, and use it for their merge.
  Keep legacy/coarse input behavior explicit; do not invent fine timestamps.
- Make the millisecond projection consistent with truncation of recorded time.
  Depth's outward integer values can move **back by one millisecond** relative
  to the current rounding. Units/types remain integer epoch milliseconds.
- Use actual packet/pair identity to avoid duplicate emissions. Preserve the
  1,500 ms tolerance and strict data-quality exclusions.

This changes shared replay ordering and the depth timestamp projection, so the
user's requested approval boundary applies. No such change is implemented here.
No new framework, generalized sequencer or analytical threshold is proposed.

Analytical engines still operate at millisecond resolution: Event Engine ignores
book updates at/before a pending event's millisecond anchor; liquidity-zone
missing-level checks also use millisecond comparisons. A precise replay merge
would preserve arrival causality without making those engines microsecond-aware.
Any requirement to change those engine semantics needs separate approval.

## Bounded October 6 evidence

Only the first three `09:15` depth files were read: 300,000 rows / 1,500 side
packets, spanning `09:15:07.375332–09:18:07.435190` IST. The unchanged reader
produces **1,490 books**. A diagnostic original-microsecond pairing schedule has
**1,498 pairable side observations**, excluding initialization and one stale-side
gap. All three source hashes match before/after reading.

The eight-observation difference is a scheduling reference, **not** an implemented
corrected reader, book-content comparison, new eligibility decision or successful
engine replay. Crossed/locked, duplicate-price and limited-depth observations
remain subject to the existing Issue #5 exclusions. The complete private report
is `reports/generated/issue5-20261006/reader-contract-probe/bounded-comparison.json`;
the preceding policy review is under `eligibility-policy-review/POLICY_REVIEW.md`.
No historical files are included in Git.

## Regression status

Four tests are intentionally red on this diagnostic branch: two reproduce the
reader defect and two demonstrate the contract incompatibility. They are not
skipped or marked expected-failure. Existing pairing tests and new duplicate,
exact-tolerance, file-boundary and determinism guards remain separate checks.
The cross-stream test expresses the required causal ordering, not an existing
payload-parsing guarantee of `sort_key`; its source-metadata fixture must be wired
to the agreed explicit record metadata when that contract is approved.

Run:

```bash
python -m pytest -q tests/replay_depth_reader_test.py tests/replay_engine_v1_test.py
python -m compileall -q backend
```

Observed locally on 2026-10-20: **11 passed, 4 failed** in the focused pytest
command, with exactly the four documented failures; backend compilation passed.
The application source is unchanged from `origin/main` revision `2f5b8de`.

Do not merge this diagnostic draft. After approval, implement only the agreed
shared replay changes, make the red regressions pass, compare corrected bounded
output with the original, and rerun focused causal/deterministic checks. Full
AMT/zone/signal certification, the current data-quality policy and deployment
status remain unchanged.
