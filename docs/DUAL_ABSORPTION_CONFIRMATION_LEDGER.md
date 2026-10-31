# Offline dual-direction confirmation ledger

`tools.research.absorption_confirmation_ledger.ConfirmationLedger` implements the
candidate-formation portion of the unchanged Issue #35 dual-direction protocol.
It has no data loader, replay adapter, CLI, persistence, production registration,
signal creation or fill simulation. Do not point it at validation outcomes as a
side effect of importing or testing it. Phase 2 remains a separate prerequisite.

## Inputs and trust boundary

Instantiate one ledger per session date. Supply original integer
`(received_ns, stream_priority, original_sequence)` order to `observe`, with
existing Feature snapshots, original finalized Event payloads, original normalized
futures quotes, and 1m Execution / 5m AMT bar publications. Each bar envelope is
`{minutes: 1|5, bar: <existing completed bar>, available_order: <actual callback>}`.
An unchanged repeated envelope is ignored; altered, missing, incomplete or future
publication evidence fails closed. Process completed bars before the publishing
quote and new events, so an opening quote cannot retrospectively confirm a close.
When the first futures observation in a new interval omits its expected completed
bar, the attempt becomes UNKNOWN; a delayed cleaner snapshot cannot replace it.

The required `evidence` input is an **independently reviewed** source/state
interval, not something this ledger infers or verifies from a status label:

```text
status: PASS | FAIL | UNKNOWN
reference: nonempty review/interval reference
start_ns, end_ns: qualified half-open interval covering the true local lookback
session_open_ns: that day's 09:15 IST
identity: [positive security-ID string, 2]
generation: source generation identifier
cumulative_state, state_lineage: PASS only after independent review
dependency_start_ns: optional earlier feature/lifecycle dependency
reasons: failure reasons when applicable
```

The caller must establish actual original ordering, ASK-committed books, row and
freshness/gap masks, cumulative context from open, lifecycle/seed provenance and
source/analytical resets using the existing frozen policy. A receipt MAPPED,
collector HEALTHY or a candidate's own flags cannot supply this evidence. Missing
evidence records UNKNOWN/cancellation; this module never sets `source_qualified`
true. It checks witnessed freshness gaps/barriers and contradictory snapshot
quality, but does not replace the full interval validator or retroactive ±30s
gap-mask review. `PAST_EVIDENCE_PASS` denotes supplied coverage through C only.

## Recorded decisions

All absorption events remain in `events`, including rejected/UNKNOWN/outside-clock
admissions. Eligible initial events create both arm attempts. Directional groups
are fixed `[A,A+120s)`; later members do not delay A, move its boundary, extend its
deadline or become an earlier strength filter. New groups can overlap pending
ones. Barriers close groups to subsequent membership across uncertain state.
Explicit barriers also advance the analytical epoch and discard cached quotes/
bar snapshots. Internal event/group IDs use `epoch:original-ID`; every event and
attempt retains `original_event_id`, epoch and original publication order. Reused
Event Engine IDs in a new epoch remain accountable even with UNKNOWN evidence;
duplicates within the same epoch still raise. No qualification is inferred from
an epoch change, and confirmations/groups cannot link across it.

BUY near causal developing VAH maps to SHORT; SELL near VAL maps to LONG. Location
uses the latest original futures reference quote available at A, age <=2.5s,
within five analytical points. The shared strict first-close predicate is reused
from `absorption_reclaim`; an excursion must precede the nominal bar end. Both
arms use actual completion C <= A+600s, strict reclaim, and terminal failed/equal
first closes. Missing source/order/bar evidence cancels or remains UNKNOWN; no
later cleaner confirmation replaces it. No excursion/close by deadline expires;
an unfinished evidence suffix remains UNKNOWN rather than an inferred expiry.

`snapshot()` deduplicates identical direction/arm/original-C episodes, preserves
all attempt/group/event links, and selects disjoint episodes across both
directions in each arm using strict local-lookback-start > preceding retained
C+610s, before geometry/cost/outcome filtering. Later membership changes accounting
lookback, never original A/C decisions. This is not a complete study registry,
non-absorption control/matching implementation or inference module.

## Detached references

The first original futures quote E at/after C+250ms, no later than C+2.5s, is
terminal for geometry: invalid first evidence is UNKNOWN, never a better-quote
search. Book/flow/liquidity freshness and NORMAL uncrossed BBO are required. The
structural extreme is frozen at C from every completed 1m bar from A's bar through
C in **both** arms. Missing bars cannot be replaced by a 5m extreme.

The existing detached reclaim geometry helper supplies causal unrounded
references, current value/POC, available IB and complete current opposing-major
edges. Prior-session levels are explicitly omitted; prior candle extrema are not
added. Missing objectives/major completeness stay UNKNOWN, including when two
numerical levels happen to exist. Unfavorable levels are not targets.

Optional `contract` is `{metadata, sha256, review_reference}`: the hash pins
`json.dumps(metadata, sort_keys=True).encode()` of independently reviewed dated
source metadata accepted by the existing `paper_contract._contract` validator.
Identity, applicability, expiry and causal provenance must match E. The review
reference is a caller trust input, not a verification manufactured by this
component. No VERIFIED object, synthetic PAPER_SIGNAL or PaperPlan invocation is
created. Missing metadata permits labeled unrounded descriptive references only.

With applicable metadata, existing PaperPlan decimal rounding is reused: adverse
entry, outward structural SL ±0.10 analytical points, favorable objectives rounded
toward entry/front-run one exchange tick. The nearest two must remain distinct
and favorable; a too-close nearest target is terminal, never skipped to rescue a
farther plan. Targets retain source provenance. References use (1 lot,1 lot).
The complete favorable objective pool is rounded/front-run and deduplicated
before selecting those two; tick-equivalent objectives merge their provenance.
The older reclaim observer retains its unchanged nearest-two default; only this
ledger requests the complete unrounded pool from the shared helper.

Optional `reviewed_costs` follows the existing PaperPlan reviewed-policy contract.
Its unchanged charge calculator is reused with base slippage at least two ticks
and stress at least four ticks each side. Missing/invalid costs remain UNKNOWN,
never zero. Cost scenarios are risk/reward assumptions, not forward P&L or net-R
outcomes. No fill or executable-liquidity claim is made.

## Review and compatibility

The older reclaim observer keeps its original date/window/120s expiry, grouping,
geometry and historical outputs. Only its strict first-close expression was
extracted as a shared pure helper. Both frozen protocols and their original
source pins remain unchanged; the new implementation and changed helper-file
hash require separate review/compatibility admission before any qualifying run.
They do not silently replace the frozen baseline. Tests are entirely synthetic,
including actual existing Execution/AMT bar publications without persistence.

Verification: 34 synthetic ledger cases (including the permanent independent-review
regressions) cover both directions/timeframes,
the original engine publication path, first-failure and missing-publication
terminality, E timing/quality, grouping/deduplication, source barriers, targets,
metadata and conservative cost scenarios. The old reclaim regression suite also
passes. No qualifying study or historical replay was run. Detailed command/results
and remaining platform/CI limitations accompany the implementation review.
