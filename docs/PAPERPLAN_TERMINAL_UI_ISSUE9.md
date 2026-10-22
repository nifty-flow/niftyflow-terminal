# PaperPlan V1 Task 3: terminal presentation

Base: main `54c10e18f616ebb38aa2af4da1a8af3e2b9eb8a2`, merged PR #26.
This is a frontend-only extension of the existing Phase 8 signal cards and
shared analyst context. It does not calculate plans or change eligibility.

## Presentation contract

`PaperObservationHistory` accepts `NIFTYFlow-PaperObservation-V1` messages with
consistent signal IDs and original timestamps across the envelope, original
signal, nested paper signal and plan. It retains detached copies, deduplicates
by signal ID and preserves the first received version. Memory remains bounded
to 256 observations, matching Task 2. Different IDs at the same timestamp are
not merged. Unrecognized/mismatched envelopes are not rendered as valid plans.

Each recorded observation is a collapsible entry in the existing presentation:
status, BUY/SELL side, setup family, original date/time in IST and signal ID.
PROVISIONAL_PLAN shows the supplied entry reference, structural SL, TP1, TP2
and each target's gross reward/risk. No price is inferred from a later LTP.
Net reward/risk is shown only from an INDICATIVE cost result with a supplied
policy ID and review reference. Missing costs show the supplied availability
status/reason; missing numeric fields say Unavailable rather than becoming zero.
NO_PLAN shows explicit reasons and no fabricated entry/targets.

Entry is labeled a planning reference, not an executed fill. SL/targets are
hypothetical levels, not orders. Every observation is labeled historical with
no active position; indicative cost scenarios are not realized P&L. Current
PAPER_SIGNAL/NO_TRADE eligibility remains displayed separately. If an old or
incomplete transport has no observation, the legacy signal display remains and
states that the PaperPlan is unavailable. No execution or position state exists.

All supplied labels/reasons/IDs are escaped before HTML insertion. Native
details/summary controls provide keyboard expansion. Unchanged observation HTML
is not replaced on market-state ticks, preserving expanded older observations.
Both live and replay pages use the same formatter; asset query versions change
to avoid combining cached pre-Task-3 JavaScript with the new markup.

## Live and replay handling

Live handles `paper_observation` deltas and `paper_observation_snapshot`
reconnect snapshots. Reconnect snapshots merge into retained history by ID;
subsequent NO_TRADE and feed-reset events do not erase recorded observations.
The backend-delivered availability boundary is authoritative for live: a
browser clock skew must not discard a received observation. No local clock is
used to invent or recompute evidence. The browser does not persist observations
to local storage; page reload depends on the bounded backend bootstrap.

Replay passes the complete websocket message to `setReplayFrame`, including
the top-level timestamp-seek observation list and its explicit as-of clock.
When present, that list takes precedence over sampled frame observations.
Otherwise the frame's record-ordered list is used. Replacement, rather than
merging old lists, prevents backward seeks or session changes from retaining
future observations. Extra timestamp gating rejects observations after the
delivered as-of clock. A same-millisecond frame with an empty list remains
empty; the UI does not repopulate it from cached observations or window frames.
No replay cache, API, seek contract or historical preparation is changed.

## Verification and limits

`node tests/paper_plan_ui_test.js` exercises production shared methods and the
actual live/replay page handlers using synthetic payloads: correct references
and ratios, reviewed/missing costs, NO_PLAN, escaping, immutable deduplication,
reconnects, NO_TRADE retention, unchanged disclosure markup, browser clock skew,
same-ms frame boundaries, explicit as-of precedence, backward seeks, missing
observations and session reset. All existing JS suites and relevant backend
acceptance are also run; exact results and CI links are in the Draft PR.

There are no backend/Signal/journal/collector changes, broker orders, simulated
fills, position management, new thresholds, deployments or historical rebuilds.
Existing Feature/Setup/Signal precision and previous-session attribution limits
remain unchanged. Tests use fictional plans; no live-market verification is
claimed. Automated handler/markup tests do not establish production browser or
live-feed verification.
