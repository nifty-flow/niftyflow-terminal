# Bounded source-continuity receipt — Issue #34

29 October 2026. Offline implementation only. This implements Task 1 of the
approved Phase 2 unblocking review; no deployment, capture activation, new
acquisition owner, SDK/IPC contract, AMT change or research qualification.

## Scope and activation

`collectors/source_receipt.py` records metadata on the existing unified collector
path. The approved **PHASE2_DAILY_0915_1030_V1** policy now automatically prepares
one daily plan at existing pre-acquisition session startup, after the singleton
collector has resolved that day's instruments. This policy is the narrowly scoped
approval for collector-owned plan generation; it is not source qualification or
a general provenance/automatic research policy. No production environment,
deployment controller or installed service is changed by this source PR.
Deployment requires separate approval. PR #38 remains disabled.

No daily JSON, environment change or restart is required in automatic mode.
The fixed receipt window is **[09:15,10:30) IST**; the qualification block remains
**[09:45,10:15)** with unchanged rules. Calendar sessions that cannot contain the
fixed window remain UNKNOWN rather than shifting it. Legacy acquisition does not
gain a receipt or a new acquisition owner.
An initial startup after 10:30 also remains UNKNOWN; it cannot create an empty
receipt and report that the already-missed window completed.

The generated plan retains the existing reviewed plan contract:

- `start`, `end`: aware ISO timestamps in the chosen session, at most 75 minutes.
- `expected`: `depth`, `futures`, `spot`, each `["security_id", segment]`.
  The configured resolved futures identity/segment 2 and index identity/segment
  0 must match. These are reviewed mappings, not inferred from adjacency.
- `references`: `collector_sha256`, `sdk_manifest_sha256`,
  `instrument_mapping_sha256`. Startup compares the first two with installed
  collector source and `docs/sdk/dhan_sdk_manifest.json`. The last is SHA-256
  of UTF-8 `json.dumps(expected, sort_keys=True)`; the date and actual resolved
  mapping must also agree. Existing pinned-SDK startup validation still applies.

The resolved IDs, source/SDK fingerprints and canonical mapping hash are generated
from installed files and the day's normal instrument resolution, including expiry
rollover. `Operations.day(date)['source_receipt']` stores the plan, policy, UUID
and PREPARED/STARTED/COMPLETED/UNKNOWN state. The UUID reservation is saved before
any receipt is created. Repeated startup in the same process is idempotent;
after process interruption the same day is UNKNOWN, without resuming counters,
adopting generations or creating another receipt. A recorded completed day is
preserved. Existing same-day receipt evidence without a reservation also prevents
replacement. The next eligible day gets a fresh plan/UUID automatically.

An optional `NIFTYFLOW_SOURCE_RECEIPT_PLAN` remains an explicit reviewed-file
assertion: its four contract fields must exactly match the approved daily plan.
An invalid/stale override fails UNKNOWN, never silently falls back to automatic
mode. An obsolete date-pinned override must be removed once during a separately
approved configuration migration to use automatic mode; no daily edits follow.
The fixed policy does not accept an override that changes the receipt window.

START additionally records SHA-256 of the concatenated installed
`source_receipt.py` and `session_operations.py` bytes, so recorder/durability
implementation changes cannot hide behind an unchanged collector entry point.
Returned references still require independent review; they are not signatures.

Unknown/invalid configuration leaves acquisition unchanged and receipt
qualification UNKNOWN. Plans must not contain credentials. Only whitelisted
metadata is retained; tokens, client/account IDs and payloads are not copied.

The owner creates a fresh run UUID and companion at:

```text
<NIFTY market root>/_source_receipts/<session-date>/<run-id>.json
```

It never adopts a prior run's generations, side IDs or receipt. Existing receipts
are not resumed. New metadata does not retrofit historical files or make October
28 qualified; the frozen October 28 failure and October 29 plan remain unchanged.

29 October review correction: startup retires an unsealed prior receipt as
INCOMPLETE before clearing/replacing it, including missing or invalid next plans.
The shared primary writer always unwraps already queued batches independently of
recorder availability; deactivation, foreign runs and failed accounting cannot
discard their original payloads. Pending admission enforces the combined
`active + done` accounting cap before allocating another ticket. Limits are unchanged.

## Source, admission and persistence binding

- Existing depth generation controls and combined futures/spot feed construction
  establish stream generations before reads. Rotation/source errors are boundary
  facts; no broker-native completeness or losslessness is asserted.
- Source observations capture **actual decoded** security ID/segment before any
  primary fallback. Wrong identities remain in primary evidence exactly as
  before and are marked `identity_valid=false`. Existing analytical IPC
  invalidation/publication behaviour is unchanged.
- Depth retains original `snapshot_id`. Internal per-stream input ordinals make
  tied futures/spot timestamps distinguishable. A bounded metadata ticket wraps
  the existing queued object; it adds no row fields and does not copy its payload.
- `safe_queue_put` records actual accepted/rejected admission. A queue rejection
  is `loss_scope=acquisition`. Normalization/routing rejects are accounted inputs,
  not silently missing ordinals. Dequeue can acknowledge successful admission
  before the producer resumes from `queue.put`.
- The START record pins selection: futures `Full Data`, index `Ticker Data`,
  decoded depth observations. Known non-target SDK messages such as `Previous
  Close` are not invented acquisition losses. Unrecognized undecidable input
  invalidates the receipt; wrong identities on selected packet types are explicit
  routing rejections.
- The existing writer carries compact metadata spans beside each bucket. After
  the unchanged primary atomic write, it binds exact file row intervals to source
  generations, identities and input offsets. Affine ordinal/row spans preserve
  variable side sizes, file-spanning sides and timestamp ties. Rejections,
  identity faults and generation/other boundaries prevent merging across them.

Only three record families are emitted:

| Record | Meaning and fields |
| --- | --- |
| `START` / `BOUNDARY` | Version/run/session, reviewed references/identities, capture window, ordered receipt sequence; source generation, first affected input ordinal, original receive and monotonic boundary times; identity mismatch retains expected/observed identity; source errors retain unknown unobserved loss; rejected admission retains input ordinal/row count and acquisition scope. |
| `PART_COMMIT` | Relative immutable part path, SHA-256, physical row count, first/last receive time; exact row spans with generation, boundary, observed identity, input ordinal range/width/offset and original first side ID. `accounted_through` is a contiguous per-stream watermark of committed inputs plus explicitly recorded rejections, not an error-free/qualified-data watermark. |
| `SEAL` / `INCOMPLETE` | Observed and accounted input totals, admitted/rejected/persisted input/row counts and uncommitted/unresolved-admission counts. Unknown tails are explicit; no approximate count is promoted to a committed total. |

Publisher/subscriber drop counts appear only in a separately labelled
`downstream_ipc_cumulative` snapshot, with absent values remaining null. They do
not enter acquisition rejection or persisted-row totals. A source receipt does
not certify backend callback execution, terminal reset history or live AMT state.

## Durability and bounds

Primary durability ordering is unchanged: temporary Parquet write and footer
verification, file fsync, rename, then directory fsync on POSIX. Only afterward
can a `PART_COMMIT` be recorded. Receipt checkpoints reuse the Operations atomic
JSON/file-fsync/rename/POSIX-directory-fsync pattern. Windows retains the existing
file fsync/rename semantics; POSIX directory durability is verified by Linux CI.
Neither path claims guarantees beyond the local filesystem contract.

This is **not a two-file atomic transaction**. A crash after primary persistence
but before receipt acknowledgment leaves a real primary part with incomplete
receipt evidence. It must stay UNKNOWN; it is never deleted, rewritten, retried
as a duplicate or retroactively assigned a generation. An in-memory
`PART_COMMIT` is not durable until the encompassing JSON checkpoint succeeds.

Market callbacks do not read/write the receipt or hash files. Existing Parquet
writer and monitor threads perform persistence; disk I/O does not hold the
callback metadata lock. There is no new worker/service/subscriber. Unchanged
snapshots do not trigger another write. Sealed downstream counters are frozen.

The existing monitor and final drain/shutdown paths use Operations.once for
bounded daily STARTED/COMPLETED/UNKNOWN notifications, outside callbacks. STARTED
attests to a durable START, not fresh upstream observations. COMPLETED requires
the successfully persisted SEAL, not the in-memory sealed flag; independent
archive reconciliation and qualification remain pending. Failures use fixed
sanitized reason codes. Existing Telegram ATTEMPTED/DELIVERY_UNCONFIRMED semantics
still apply; a delivery failure never interrupts primary acquisition or retries
until green. These messages do not replace opening/EOD reporting.

Hard bounds: **512 records including closure, 2 MiB serialized output, 16,384
pending/accounting tickets, 512 spans per part, 200,000 observed inputs per
stream, 75 minutes**. Exhaustion, missing generations, row-association errors,
side-ID reuse, uncommitted drain or I/O failure stickily invalidate the receipt.
Primary acquisition continues under its existing failure policy. No benchmark,
callback-budget relaxation or source-quality threshold change is included.

A seal requires all selected streams to have observed the end boundary with no
pending input, or producer termination **after** the declared end with a complete
drain. An early stop is INCOMPLETE. A missing process/crash tail is never assumed
complete. The ordinary writer flush acknowledgment still depends on stopped
producers; the receipt does not weaken it or restart services to obtain a seal.

## Offline reconciliation is not qualification

Use the safe module, not a collector import (which can load live configuration):

```python
from collectors.source_receipt import review_receipt
result = review_receipt(receipt_path, nifty_market_root)
```

The read-only reviewer requires a complete seal and contiguous record sequence,
checks physical part hashes/row counts, exact input/row spans, generation and
boundary association, side-ID reuse, admission totals and durability watermarks.
It examines **all** final day parts intersecting the declared window, not merely
receipt-listed files: extra/unmapped rows and later parts cannot be hidden.
Missing/truncated/inconsistent/exhausted evidence returns `status=UNKNOWN`.

`status=MAPPED` means locally reconciled evidence only. Both successful and failed
results retain **`qualification=UNKNOWN`, `source_qualified=false`**. The reviewer
does not start replay, issue a continuity assertion or apply/relax research
masks. A reviewed mapping still needs row/book integrity, freshness, source-loss
exclusions, futures-volume semantics and complete causal AMT/Event/Liquidity
state. Receipt identity references also remain subject to independent review;
the file is not cryptographic broker attestation.

## October 28 operational-report interpretation

The supplied opening/EOD observations are supporting operational evidence, not
newly retrieved Telegram messages or retrospective source qualification.

`operational_report` samples `current=now_ist()` **before**
`checkpoint_received()` and `session_feed_metrics(current)`. The checkpoint
includes a durable save, and market threads continue updating feed state.
`session_feed_metrics` then copies state under `STATE_LOCK`; `calculate_age`
subtracts that potentially newer receive time from the earlier caller sample.
This code order can produce depth age **−0.224087s** and spot age **−0.002282s**
without a future-dated packet or an exchange clock error. A synthetic regression
reproduces both values and retains `0 <= age <= limit`, yielding opening FAIL.
The supplied aggregates do not uniquely prove the historical cause or exclude
clock skew. Freshness/sampling semantics are not changed.

EOD persisted counts **31,457,200 / 27,194 / 226,536** agree with the independently
audited depth/futures/spot archive. Readable final footers and empty reported
writer errors support recorded persistence, not upstream completeness, full row
integrity or causal analytical state. Operations `HEALTHY` depth checks side
activity/nonzero observations; it is not a per-row or generation audit.

`report_status` returns FAIL for failed core freshness/writer/flush/readability,
and can return DEGRADED for unknown/nonzero delivery drops or supplemental feed
conditions. Thus empty primary writer errors/readable parts coexist with EOD
DEGRADED when subscriber drops rise **1→17** and publisher drops are UNAVAILABLE.
Subscriber losses concern IPC delivery. `collected_rows_checkpoint_lower_bound`
and `collection_totals` explicitly leave crash tails UNAVAILABLE. A notification
delivery record attests only to the operational send attempt/outcome.

No notification redesign, clock clamping, threshold change, volume repair,
deployment, PR #38 activation or research promotion is made by this change.

## Offline tests

Daily futures master provenance is an optional START companion reference,
independent of row reconciliation and the original three plan fingerprints.
See [retained-byte identity and tick contract](DAILY_INSTRUMENT_PROVENANCE.md).
Legacy or missing master evidence remains UNKNOWN even when parts are MAPPED.

`tests/source_receipt_test.py` covers exact primary/schema parity, timestamp ties,
actual collector generation/identity and combined-stream hooks, acquisition vs
IPC loss, file splits, writer/receipt failures, partial commits, reused side IDs,
foreign runs, unmatched tails, corruption/missing evidence, resource bounds,
off-callback I/O and opt-in startup/reference failures. Reporting regressions in
`tests/session_operations_test.py` exercise the actual age/status functions.
Tests use synthetic records and private temporary directories only.
