# PaperPlan V1 Task 2: live and replay observations

Base: main `3833d55e03a6358020571958db635a37cf26f20c`, merged PR #25.
This extends Task 1 delivery; calculation, Signal eligibility and original
paper-signal journal contents remain unchanged.

## Immutable observation boundary

`NIFTYFlow-PaperObservation-V1` envelopes have `type=paper_observation`,
`signal_id`, the original `timestamp_ms`, detached original `signal_context`
and associated `paper_plan`. Both PROVISIONAL_PLAN and explainable NO_PLAN
results are retained. Each new ID is captured once, before subsequent NO_TRADE
updates; public reads return detached copies. A lock protects callback/read
access. Task 1's latest-256 in-memory retention remains bounded; no durable
live journal or position lifecycle is added. Process restart loses that memory.

## Live contract

- The existing broadcaster receives each new observation directly, bypassing
  the 250 ms market-state publication throttle. It is not reconstructed from a
  later market-state snapshot.
- `/api/paper-observations` returns a `paper_observation_snapshot` containing
  retained observations available by the server's current clock.
- Existing websocket reconnect bootstrap sends the same snapshot. A UI queue
  overflow still closes clients and requires reconnect; it does not silently
  discard the coordinator's retained observations. Consumers deduplicate
  bootstrap/delta messages by `signal_id`.
- Delivery remains bounded by existing UI transport safeguards. This is
  recoverable delivery within process retention, not an acknowledgement-based
  durable messaging system. No UI changes are included.

## Replay contract and causality

The existing SQLite cache now contains `paper_observations`, keyed by signal ID
with original timestamp and input-record ordinal. The timeline captures each
futures decision before depth-frame sampling, including observations after the
last depth frame. No second Signal/plan calculation or full replay is added.

`ReplayCache.paper_observations(as_of_ms)` and
`ReplayCacheView.paper_observations(as_of_ms)` return only observations with
original timestamp <= the requested clock, in original record order. The view
also bounds results to its requested start/end; warmup observations are not
persisted as evaluation observations. Timestamp-only as-of reads include all
observations in the requested millisecond. They do not promise a microsecond
cursor contract.

Frames and frame windows include `paper_observations`, additionally gated by
the frame's input-record ordinal. A later futures signal within the same
millisecond cannot enter an earlier depth frame. Observation lists in decoded
frame reads are detached; later reads cannot mutate captured observations.

- `/api/replay/paper-observations?date=YYYY-MM-DD&as_of_ms=T&start=HH:MM&end=HH:MM&warmup=N`
  reads only a compatible already-prepared cache. It never starts preparation.
- Replay websocket load/playback includes frame-causal observations. Timestamp
  seek selects the frame at/before the requested time (first frame if earlier
  than all frames), and returns a separate `paper_observations` list at the
  explicit requested timestamp. Thus between-frame and post-final-depth signals
  remain accessible. Before-first-frame seek still shows the existing first
  visual frame, but its observation list is filtered to the requested clock.
- Sequence navigation uses the selected frame's record cutoff. Backward seek
  recalculates the list from the cache rather than retaining a later list.

## Evidence, policy and old caches

Cache version adds `PaperObservationsV1`. Metadata compatibility additionally
records observation/plan/cost schemas, explicit planning-policy identity,
reviewed cost-policy ID, loaded evidence SHA-256 and missing/invalid-input state.
The evidence hash covers dated contract references, cost rates, provenance and
policy contents, including changes made without changing a policy ID.

Replay preparation loads the explicit evidence bundle outside callbacks, pins
it for the manager lifetime, and forks empty per-replay coordinators without
re-reading the file or sharing live/replay observations. Terminal replay routes
use the same explicit evidence path configuration as live. Changing the file
requires a newly initialized manager; no runtime refresh is introduced.

Discovery rejects incompatible caches. Job IDs and new cache filenames include
the compatibility identity and cache version. Existing cache files are neither
deleted nor automatically rebuilt. Direct builder calls refuse to overwrite an
incompatible existing path. Legacy cache readers return no invented observations
when the table is absent. Operators must explicitly request preparation of a
new compatible cache; none is built by this implementation task.

## Tests and limitations

`tests/paper_observation_delivery_test.py` exercises the actual live futures
callback under publication throttling; duplicate/journal preservation; UI
broadcaster overflow with retained recovery; real timeline processing with
synthetic signals, same-ms packet ordering, decimated depth and no later depth;
backward/boundary websocket seeks; mutation isolation; and metadata/policy cache
invalidation with old-file preservation. Existing replay fixtures now supply
the new compatibility metadata and expected cache version.

Task 1 input rules and existing Feature/Setup/Signal precision limitations still
apply. No previous-session AMT attribution, UI rendering, fills, positions,
collector/IPC changes, thresholds, production access or deployment is included.
Exact test commands and CI results are recorded in the Draft PR.
