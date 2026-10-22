# PaperPlan V1: reviewed inputs and decision-time calculation (Task 1)

Task 1 describes the calculation boundary. The subsequent
[Task 2 observation-delivery contract](PAPERPLAN_OBSERVATION_DELIVERY_ISSUE9.md)
adds live/API/replay delivery and compatibility checks; the delivery limitations
below describe Task 1 in isolation.

Base: main `1fbc9ca37545543e444f259b08e913aa5dbc6570`. Both PR #22 and
PR #23 implementation commits are ancestors of this main revision. PR #23 was
initially merged into its prerequisite branch; the subsequent main merge is
included here.

## Boundary and inputs

`backend.paper_plan_integration.PaperPlanIntegration` reads one explicit JSON
file once at construction. Live uses optional `NIFTYFLOW_PAPER_EVIDENCE_PATH`;
offline callers pass `ReplayEngineV1(paper_evidence_path=Path(...))`. Replay does
not inherit live environment metadata. There is no loader in market callbacks,
automatic discovery, refresh, network access, file writing or deployment change.

The JSON object has this envelope (field descriptions, not usable evidence):

```text
schema_version: "NIFTYFlow-ReviewedPaperEvidence-V1"
contracts: [candidate NIFTYFlow-FuturesContract-V1 records]
authoritative_records: [independently reviewed NIFTYFlow-FuturesContract-V1 records]
reviewed_cost_policy: optional NIFTYFlow-IndicativeFuturesCosts-V1 record
```

See [contract inputs](PAPERPLAN_VERIFIED_CONTRACT_ISSUE9.md) and
[calculator and cost inputs](PAPERPLAN_CALCULATION_ISSUE9.md) for existing field
contracts. No actual specifications or tariffs are provided. The operator must
independently review the source evidence, Dhan ID mapping, expiry, tick/lot,
effective dates, source availability and any cost policy before supplying this
non-secret, read-only file. Copying candidate fields into authoritative records
does not independently establish trust. Hashes identify content, not authority.
Keep private evidence files outside Git. No credentials belong in this bundle.

Selection requires exactly one candidate matching the observed futures ID,
segment and original signal session's effective date. Existing contract
validation then checks the reviewed reference, signal binding, source
availability, expiry and specifications. Underlying/type/expiry are obtained
from that explicitly reviewed mapping, never from a configured futures ID or
analytical tick setting. Missing, ambiguous, malformed or unverified input
produces an associated NO_PLAN; reasons are retained. Optional-input errors
do not disable original Signal eligibility or journal writes. Invalid file
diagnostics omit file contents and paths.

## Decision boundary

Live `app.on_futures` and replay `_process_futures` capture one snapshot after
Setup processing. `evaluate_signal` passes that exact object to Signal V1 and,
only for PAPER_SIGNAL, to the existing contract/calculation path. It returns
the original Signal object without adding fields or changing it. No additional
engine evaluation, candidate retry, eligibility, cooldown or daily-limit change
is introduced. The live journal still appends only the original paper signal.

`LocalAdapter` overwrites private `__local_futures_identity` metadata with ID
and segment from the already validated IPC envelope. Payload identity does not
override it. No IPC protocol or collector changes are needed. Replay uses the
original recorded packet fields and original observation timestamp; missing
historical identity fails closed. Legacy direct-Dhan terminal mode has no
checked-envelope binding here, so its plans remain unavailable rather than
falling back to configuration.

The coordinator retains detached results keyed by signal ID, independently of
later NO_TRADE updates, accessible through `paper_plans.observations()` (live
module state or replay instance). Duplicate evaluations of retained IDs do not
recalculate. Retention is bounded to the latest 256 observations per instance;
it is not a durable journal, position store, public API or replay as-of view.
Results include the loaded bundle's SHA-256. Missing reviewed costs preserve
gross geometry with COST_MODEL_UNAVAILABLE, as in PR #23.

## Deliberate limitations

No MarketState payload, UI, journal schema, replay frame delivery or cache policy
changes. Results survive NO_TRADE within the process, not process restarts.
Consumers must not use this unfiltered in-memory list as a historical as-of API.
Replay delivery/seek filtering and cache identities remain a separate task;
no historical cache is rebuilt or relabeled here.

Previous-session AMT contract attribution remains unavailable unless supplied
by existing explicit input; the calculator retains PREVIOUS_CONTRACT_UNVERIFIED
and does not invent attribution. This integration does not certify historical
coverage or microsecond-complete Feature/Setup/Signal semantics. Entry remains
a provisional reference, never an executed fill; no broker orders or positions.

## Verification

Synthetic `tests/paper_plan_integration_test.py` checks both actual production
call sites without importing app/config, envelope-vs-payload identity, exact
snapshot reuse, single calculation, subsequent NO_TRADE retention, detached
results, missing/invalid/mismatched/ambiguous/unverified metadata, future evidence
and objectives, explicit costs, load-once behavior and unchanged journal content.
All contract specifications and rates in tests are fictional.

Test results and CI evidence are recorded in the Draft PR. No production
verification or deployment is claimed.
