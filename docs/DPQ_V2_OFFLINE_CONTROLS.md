# DPQ V2 offline controls — synthetic implementation only

`tools.research.dpq_controls.DPQSession` composes the PR62 source adapter and
streaming ledger. `match_sessions` performs deterministic matching;
`publish_matches` reads hash-verified sessions and atomically publishes sealed
matches. There is no archive CLI, prospective roster activation, production
integration, new zone engine, flow ingestion or change to any frozen protocol.

Dependency: reviewed PR62 commit
`9a5346c3719112f84a5ee1272c4810453ff04b2b`. This PR is stacked on that branch;
do not independently merge duplicated PR60 adapter changes. Neither dependency is
merged by this work. The DPQ V2 proposal and reservation reconciliation under
`reports/generated/*20261109/` remain governance prerequisites, not test inputs
or permission to process reserved sessions.

## Session contract

Construct with ISO day, CASE/CONTROL role, authenticated futures identity, explicit
verified tick, immutable masks and contract/mask references, and a new directory.
Feed the existing adapter event schema in independently evidenced receive order.
Input ordinals must increase within depth and price streams; cross-stream ties
require the caller's original-order evidence. This does not infer exchange order
or validate arbitrary provenance strings. Reviewed source/receipt readers must
establish that evidence before any independently qualifying real-data study.

The subclass intercepts existing research `_close`, `_interrupt` and `_drain`
boundaries. It sees original pending-BID/gap/mask taint before evidence drains and
uses the existing bar publication, not a second call to the bar engine. This
private-interface dependency is pinned and tested; a future PR62 change needs
compatibility review. No backend/collector/IPC or production contract changes.

CASE locks the first past-qualified second test before its close, using existing
case records and lexical side/price/ID ordering. CONTROL uses high/low of the most
recent complete qualified1m bar. Publication resolves pending first closes,
expires unfinished old boundaries, then creates new boundaries. The publishing
quote cannot test its own boundary. Same-time higher original order can be later.
Two visits need observed departure; equality/opposite first close fails permanently.
Missing bars/source context cannot be skipped. Unknown zone absence rejects
selection; a warm STRONG same-side nearby zone excludes the control. Zone scores
serve only that exclusion predicate, never as a price-only signal.

All control lifecycles are retained, including zero/one-test expiry, rejected
absence, cancelled/UNKNOWN and failed closes. They remain resident under the shared
record/memory budget and are written once as `control` rows in the existing SQLite
census during finalization. Case lifecycles use PR62's unchanged watermark drainage.
Control overlap clusters use all lifecycle metadata, not only selected successes.
Each control census row also retains its boundary bar's start/end and publication
order, original quote ordinal and source reference, without exporting OHLC values.
One selected case/control object remains referenced through finalization, even if
the underlying case row drained. This enables final status without replacement.

Only a later quote supplies a reference; no executable fill is claimed. Control
horizons record qualification/timestamps only: no response magnitude is calculated.
Case numerical internals remain sealed by the existing census. Missing endpoints,
known masks, original-BID taint, gaps and resets invalidate intersecting paths while
preserving earlier independent endpoints. Missing first matching range does not
permit a later session selection.

## Matching and output

The first second-test order D fixes the15m half-open bin and trailing(D-120s,D]
range. Keep one predecessor for coverage only; extrema never include it or later
same-time quotes. Qualified range requires continuous fresh state and a predecessor
covering its beginning. The selection binds original quote ordinal/reference,
origin, epoch, identities/generations, masks, contract and census hash. The pre-D
range is a matching covariate, not a sealed future response.

Match at most60 complete summaries, unique session dates, CASE date order, same
direction/bin and range ratio[0.5,2]. Choose unused control by clock difference,
absolute log ratio, earlier date. Confirmation success and response status never
rank controls. Preserve all unmatched sessions and their reasons. Late taint of
past selection evidence leaves the selection locked and ineligible; it cannot
trigger a replacement. Later response censoring does not alter assignments.

Output retains each full session selection summary, failure/missing-reference
status and per-horizon pair and member denominator/complete/censored counts. A failed close
can match but contributes no confirmed-response denominator. Once qualified
confirmation/reference was observed, subsequent response taint remains in that
denominator. Session/member reasons remain in the retained summaries. Empty
denominators are counts of zero, not a computed zero censoring rate.

`selection.json` contains one sealed session summary. Top-level `manifest.json`
binds it and the census; absence, corruption or INCOMPLETE rejects readback.
`publish_matches` writes `matches.json` and its atomic hash manifest. It accepts
verified sealed directories, while `match_sessions` is a pure synthetic testing
interface, not a source-certification API. Match outputs contain no outcomes.
`COMPLETE` means successful finalization of the supplied synthetic input, not proof
that a whole market session was supplied. Tests deliberately include short and
censored fixtures. The separately approved enrollment harness must authenticate
the complete fixed scope, immutable masks, source references and assigned role;
it must not present a partial prefix as a whole prospective session.

## Bounds and failure

Shared limits remain10,000 resident case/control records,100,000 calls,64MiB
measured resident research objects and256MiB total session output. Count rejected
calls before validation. Retained control records can exhaust the resident cap;
they are never silently dropped. This is deliberately not a second streaming
framework. Case engine/temporary allocations are outside the measured-object
bound; no RSS guarantee or full-session throughput claim is made. Match input
is at most60 summaries of at most8KiB each and match publication at most1MiB.

Existing SQLite transaction/output/disk requirements apply. Any input-order,
resource, serialization or write failure terminates the session; committed evidence
remains and top-level status is INCOMPLETE when writable. No automatic retry,
resume, cap increase or incomplete-prefix certification. Missing SEAL fails closed
even if writing the failure marker also fails.

## Before real data

Independent protocol/software review, roster/calendar/other-owner clearance and
explicit enrollment authorization are still required. This implementation does
not freeze DPQ V2, resolve the pending calendar-rule proposal, open Phase3 or claim
source/strategy qualification. Synthetic dates/values in tests are fabricated and
do not access any historical or prospective session archive.
