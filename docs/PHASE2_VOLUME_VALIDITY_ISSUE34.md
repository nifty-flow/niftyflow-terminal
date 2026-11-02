# Phase 2 volume validity and historical qualification — 2 November 2026

Source-only correctness changes under Issues #34/#5. **NO-GO: Phase 2 remains
blocked; full Phase 3 absorption research is not opened.** No deployment,
restart, collector activation, historical repair or strategy backtest occurred.

## Analytical contract

Atomic depth reconstruction is already implemented on main: BID is pending,
matching ASK commits the two-sided book; invalid ordering/counterparts and
source/reset boundaries fail closed. This change retains that implementation,
its 1,500ms bound and existing live/replay/generation tests. Analytical row checks
now also reject positive-price/zero-quantity levels consistently in live/strict
replay, and Feature labels a locked DOM spread LOCKED rather than NORMAL. Both
already violate the original Issue #5 masks; no exclusion threshold is changed.
Native side records,
timestamps, SDK, IPC schema, collector ownership and Parquet writers are unchanged.
Historical adjacency alone does not establish source-generation continuity.

TradeEngine now reports `volume_status` (`CONSISTENT` / `UNKNOWN`) and bounded
`volume_reasons`. **CONSISTENT means internal counter consistency, not independent
source qualification, exchange execution identity or complete session history.**

- Missing, malformed, nonfinite, negative or fractional counters are unavailable,
  not an observed zero. `100 → None → 110` retains the last actual baseline100;
  the diagnostic next difference is10, with persistent UNKNOWN lineage.
- The existing valid-counter estimator is retained. `100 → 90 → 105` still has
  diagnostic differences0,0,15, but UNKNOWN is sticky for that engine instance.
  A permitted feed decrease does not prove a reset or a correction algorithm.
- Unreset identity/date changes, receive reversals and gaps beyond the unchanged
  2.5s futures-age limit taint the instance. Caller-owned IPC/session resets remain
  in place. A fresh instance seeds its first observation; it does not recover lost
  activity. Repeated LTQ with an unchanged counter creates no new flow.
- UNKNOWN diagnostic deltas do not supply classified buy/sell flow, CVD additions,
  new volume-derived Event/Liquidity flow anchors or AMT profile weight. No LTQ
  sum, running maximum, signed reversal, missing-trade inference or rebasing is
  introduced. Existing accumulated prefix observations remain diagnostics.

Feature exposes UNKNOWN volume/flow/liquidity quality, hides dependent event
evidence and blocks Setup through existing quality checks. Emitted event/research
records retain volume uncertainty, including pending candidates completed after a
boundary. Frozen Event/Liquidity classifiers and setup thresholds are unchanged.

AMT preserves observed prices and partial prefix totals, but hides dependent
VPOC/VAH/VAL/VWAP and cannot remain OPEN_ANCHORED after unresolved volume lineage.
Same-day AMT preservation across transport reset explicitly taints volume history;
it does not restart a profile to manufacture completeness. Checkpoints persist
taint; older checkpoints lacking it load as UNKNOWN. Current/prior-session archive
recovery rejects original receive-order reversals, including sub-millisecond ties,
instead of sorting them away. These statuses alone are not receipt certification.

Replay uses the same TradeEngine/AMT rules. The UI cache identity gains
`VolumeLineageV1`; old caches remain intact and are rejected for incompatible reuse,
not deleted or rewritten. AMT engine identity is versioned accordingly. Missing
analytical `volume`/`volume_delta` may now be null rather than zero; primary rows
and persisted schemas remain unchanged. Legacy payloads with explicitly supplied
trade deltas remain approximate inputs, not independently qualified history.

### Previous-session checkpoint correction (3 November 2026)

Previous-session usability now requires COMPLETE coverage, explicit CONSISTENT
volume status and an explicitly recorded empty list of volume reasons. One guard
covers opening location, prior-dependent auction classification and exported
prior levels/migration for both checkpoint loading and directly seeded summaries.
Legacy, UNKNOWN, contradictory or malformed lineage retains its original nested
diagnostic values, but exposes `previous_session_usable=false`, null prior-level
references and unknown prior location/migration. COMPLETE-but-unusable summaries
carry `PREVIOUS_SESSION_VOLUME_LINEAGE_UNKNOWN`; current-session volume status,
developing profile and coverage remain independent. No missing metadata is added
to historical summaries. Existing valid summaries remain usable.

The AMT identity and prepared replay cache identity are advanced so previously
prepared contexts cannot silently retain the old prior-session behavior. Internal
CONSISTENT metadata remains necessary rather than sufficient for independent
source qualification: receipt, contract/source attribution and volume semantics
requirements remain unchanged. This correction does not unblock Phase 2.

Offline correction evidence: the 19 focused prior-lineage cases initially yielded
17 failures and two valid-case passes on the old implementation. After correction,
all 19 pass within the 78-test AMT/recovery/lineage suite. The full pinned Windows
suite reports 1,344 passed, six platform skips and two subtests passed; backend
compileall, smoke and all existing JavaScript tests pass. Exact-head Linux CI and
the correction commit are recorded on Draft PR #56. Independent delta review is
still required; no merge, deployment or historical-data modification occurred.

## Bounded historical qualification result

Predeclared six-date metadata/provenance preflight: the five previously researched
sessions plus October15 diagnostic; cap4,000 files /2GiB /300s. It checked
**3,570 files**, footer coverage/schema/row counts and before/after hashes/stats in
38.9s. **No Parquet row values or strategy outcomes were processed.** No reserved
October19–23 data was opened. All originals and prior masks/reports are preserved.

The mandatory evidence gate failed: no source receipt exists for these dates in
the local package; retained audits do not prove source generation/loss, independent
contract attribution or complete cumulative/zone/reset lineage. Per the task's stop
rule, no expensive atomic recount or full historical replay was attempted.

| Session | Depth rows | Futures / spot rows | Retained confirmations | Original qualified | Corrected view: proven qualified / status |
| --- | ---: | ---: | ---: | ---: | --- |
| 2026-09-25 | 38,557,200 | 27,899 /230,980 | 24 | 0 | 0 /UNKNOWN |
| 2026-09-29 | 38,436,800 | 27,777 /230,983 | 19 | 0 | 0 /UNKNOWN |
| 2026-10-05 | 38,498,800 | 25,855 /230,940 | 26 | 0 | 0 /UNKNOWN |
| 2026-10-07 | 38,330,400 | 26,019 /230,942 | 28 | 0 | 0 /UNKNOWN |
| 2026-10-14 | 38,132,400 | 26,073 /230,975 | 19 | 0 | 0 /UNKNOWN |
| 2026-10-15 diagnostic | 38,480,400 | 25,604 /226,708 | Not reevaluated | N/A | No certified window |

Baseline **0/116** remains **0/116 demonstrably qualified**; all116 candidate-view
decisions are UNKNOWN, not assertions that corrected pairing would fail every
window. Qualified contiguous duration is **0 seconds certified**, with no selected
qualified windows. This is not a fresh candidate enumeration or an estimate of
true signal frequency. Every original ID, pre-confirmation dependency start and
required response bound is retained in a separate versioned candidate ledger.

Retained original-policy diagnostics below are **latest-side composite counts,
not atomic completed-book counts**. They cannot be relabeled as corrected metrics.

| Session | Legacy unpaired / pairable side updates | Legacy crossed / locked composites | Duplicate-price / invalid-value sides | Futures decreases / >5s gaps | Spot >5s gaps |
| --- | ---: | ---: | ---: | ---: | ---: |
| Sep25 | 5 /192,781 | 252 /138 | 9 /4 | 9 /0 | 0 |
| Sep29 | 2 /192,182 | 851 /363 | 25 /13 | 0 /0 | 0 |
| Oct5 | 68 /192,426 | 284 /154 | 28 /7 | 4 /2 | 0 |
| Oct7 | 9 /191,643 | 187 /157 | 15 /2 | 1 /1 | 0 |
| Oct14 | 3 /190,659 | 192 /132 | 10 /3 | 6 /2 | 1 |

Original-order triage reports zero futures/spot reversals for those five dates;
that is retained evidence, not a new row-order audit. Missing-counter counts and
reset histories are UNKNOWN. Recorded IDs68407 (September) /48704 (October) are
not an independently authenticated expiry/contract mapping. New atomic pair counts,
percentages, crossed/locked atomic-book counts and candidate-corrected local mask
durations remain **UNKNOWN /NOT RECOMPUTED** at the provenance stop. Oct15 also
lacks opening futures/spot before09:22 and reports eight decreases /one gap each;
it supplies no alternative absorption certification.

The original-policy and candidate-derived view are explicitly separate; no old
integrity exclusion was removed. A code correction cannot manufacture old source
continuity, supply missing intermediate trade prices or validate uncertain volume
weights. Even one future qualified candidate would not satisfy meaningful
comparison sample requirements; the current confirmed count is zero. Price/DOM
descriptions may remain exploratory, but **no LIMITED GO for qualified windows**
is established by these records.

## Verification and bounded next action

New regressions reproduce missing/decreasing counters, normal monotone/repeated
snapshots, gaps/date/identity boundaries, preserved AMT/checkpoints, original-order
recovery and live/replay quality propagation. Existing atomic/IPC/receipt and golden
primary-persistence suites remain part of the full checks. Exact final test/CI
evidence is recorded on the focused PR; no live verification is claimed.

Local evidence directory:
`reports/generated/issue34-phase2-correctness-qualification-20261102/`.
It contains the predeclared scope, immutable-input metadata/hashes, original-policy
metrics, candidate ledger and stopped-study decision. These large local ledgers
and archives are deliberately excluded from Git; this document is the sanitized
review summary.

**Smallest remaining blocker:** independent source/state evidence is absent for
the historical cohort, and the permitted Full-volume fluctuation/LTQ semantics do
not establish an authoritative incremental-volume/price-attribution method. Do not
repeat historical replay to overcome missing evidence. Review the focused code PR;
before any prospective qualification proposal, obtain the precise worked vendor
volume semantics and verify a complete receipt-bound source/state history. No
collector redesign, capture activation or production action is authorized here.
