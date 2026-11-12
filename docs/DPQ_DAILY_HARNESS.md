# Offline DPQ daily accounting V1

Synthetic implementation only. DPQ V2 is **unapproved and inactive**. This module
does not approve a protocol, enroll November 16, or open Phase 3. The existing
proposal/freeze files are not valid activation manifests. No real-data run was
used to develop this change.

`python -m tools.research.dpq_daily --help` describes the manual `run` and
`account` commands. There is no scheduler, production import, network acquisition,
resume, retry, override, or force switch. An independent review and separately
authorized immutable protocol/enrollment package are prerequisites for real use.

## Trust and input contract

SHA-256 values supplied at invocation are **out-of-band approval anchors**, not
digital signatures. The owner/operator must authenticate their origin. A fabricated
approval JSON with a freshly calculated hash is not authorization. Synthetic tests
create obviously labelled temporary approvals; none are issued for a real cohort.
Filesystem permissions must protect the single registry and approved artifacts.
The harness is not an adversarial multi-user authorization server.

The `DPQ_DAILY_V1` manifest requires `APPROVED_ACTIVE`, explicit enrollment and
V1-supersession approval, approval before the first session, all 60 ordered unique
fixed dates with odd CASE/even CONTROL roles, unchanged 20/15/12 floors and
10,000/100,000/256 MiB budgets. It pins every executing research/source-review
module in `SOFTWARE`, the protocol, hypothesis, original mask policy, owner decision
and enrollment decision. It names all required attestors and source reviewers,
and pins one absolute registry location. No candidate manifest is generated.

Each hash-approved slot decision binds the protocol hash and exact slot/date/role,
includes every named attestor's immutable record, and declares calendar,
ownership and access status. OPEN requires retained calendar evidence. Decisions
must precede the approved prior-calendar-day 18:00 IST cutoff. The decision also
declares the execution deadline prospectively; a late run is rejected. This is
not permission to invent an execution deadline after observing the session.
Closed, UNKNOWN, incompatible, conflicting or accessed slots are consumed as
UNAVAILABLE without opening source files. Missing attestations are not clearance.

A source bundle and a **separately hash-approved source review** are required for
an available slot. The review must come from a manifest-named reviewer and bind
the exact bundle, slot and protocol. Required bundle contents:

- Exact receipt path/hash, collector/SDK/mapping fingerprints and receipt
  implementation hash; exact committed part path/hash set.
- Complete [09:15,10:30) assessment coverage for depth, futures and spot, including
  excluded and UNKNOWN periods. Coverage means fully assessed, not continuously
  clean. Individual clean packets or first/last timestamps are not this evidence.
- Original-policy evidence references for identity, original order, admission/loss,
  depth integrity, freshness, gaps/recovery, state lineage, delivery continuity and
  futures counter exclusions. Every check must be ACCOUNTED over the full scope.
- Hash-pinned original exclusion JSON, each half-open interval carrying its reason
  and evidence reference. The separate reviewer must establish that **all** existing
  exclusions, uncertainties, source boundaries and recovery masks are represented.

The current source validators include report-local retained audit outputs rather
than one reusable daily mask API. This harness **consumes independently reviewed
outputs**; it does not invent a new quality validator or validate their conclusions
from a boolean. Automating those auditors is not part of this change. Missing
input-bound validator/review evidence blocks the slot. MAPPED, COMPLETE and
metadata assertions alone never supply this review.

The harness reruns `review_receipt`, independently authenticates its master/row/tick
through the existing provenance reviewer, checks the complete part set and
collector identities, and explicitly passes the authenticated INR tick. It neither
alters the default tick nor any hypothesis multiplier. Receipt and input hashes
are rechecked after the analytical pass; there is no second analytical pass.

## Ordering and analytical isolation

Receipt ordinals determine per-stream part traversal; physical rows remain ordered.
Parquet reads use bounded 200-row batches. Depth sides may span parts; references
retain exact contiguous row ranges. No timestamp sort repairs a stream reversal.
The streams are merged only with monotonic receive timestamps. Equal depth/price
timestamps lack an independently recorded shared ordinal and stop processing as
ambiguous. Same-stream ties retain receipt ordinal order. This conservative rule
does not claim the receipt contains an exchange-wide sequence.

Fresh `DPQSession` is the only analytical instance. Its existing adapter, streaming
census, source interruptions, mask backdating, pending-BID guards, first selection,
first close, late taint, censoring and matcher are unchanged. No flow, AMT, production
Event/Feature/Setup or trading path is added. Source masks remain fail-closed.

## Consumption, durability, resource and sealing behavior

An exclusive per-slot directory consumes a slot before source review or analytical
access. START is fsynced; publication uses the existing atomic JSON writer and
directory fsync on platforms supporting it. Never remove failed directories or
choose another registry to retry. An unfinished directory blocks later invocation
even if a crash prevented HALT publication. Same-slot simultaneous calls cannot
both acquire the directory. A machine/filesystem rollback is outside this local
registry's durability guarantee and requires separate incident review.

Known source-preflight failures publish SOURCE_BLOCKED with a fixed reason and no
analytical run; other preauthorized dates remain available. Processing, resource,
write or interruption failures preserve INCOMPLETE and halt the cohort. No committed
prefix becomes a completed slot. Arbitrary exception payloads are not exported.

Existing DPQ resident-record, observation and census output budgets remain intact.
The harness also checks the total slot output plus the existing 64 KiB reserve
against 256 MiB before publishing success. Metadata JSON inputs/outputs are bounded
at 4 MiB; matching retains its existing 1 MiB limit. Receipt review still uses its
existing per-part allocations; these limits are **not a total-process RSS bound**.
No response magnitudes, prices, returns, MFE/MAE or raw payloads are published by
the harness. Approved matching covariates stay inside the existing sealed schema.

Success produces content-addressed slot metadata and a RESULT pointer to its
hash, plus the existing sealed session/census manifests. Input paths/hashes stay
in the approved source bundle; source-row references stay in the census. Preserve
all approval, decision, bundle and review files alongside their external anchors.

## Cohort accounting

`account` is forbidden before the final fixed slot ends, while HALT exists or while
any slot lacks completed immutable accounting. It rechecks all content addresses
and session seals before calling the unchanged matcher exactly once. UNAVAILABLE
and SOURCE_BLOCKED slots stay visible and supply no replacement selection. All
matcher failures and censoring remain visible. No cohort extension is provided.

Floors are >=20 past-qualified selections (>=5 each direction), >=15 cross-date
pairs, >=12 complete 120-second pairs (>=5 each direction), and <=20% paired
confirmation/reference censoring. Unique dates are enforced by the existing matcher
and roster. Empty denominators are insufficient. GO_FOR_SEPARATE_STUDY_APPROVAL is
technical eligibility for separate owner consideration, not predictive validation,
an outcome release, or automatic study activation. A halted/incomplete registry
must be reported as such without matching its favorable prefix.

## Remaining enrollment prerequisites

Independent software review and exact-head CI; approved final protocol and calendar
rule; authoritative per-slot calendar/ownership/access decisions; genuine named
owner/analyst/custodian attestations; reviewed unchanged-policy source evidence;
protected registry and external hash anchors; explicit enrollment authorization.
The existing frozen proposal/history and reservations remain untouched.
