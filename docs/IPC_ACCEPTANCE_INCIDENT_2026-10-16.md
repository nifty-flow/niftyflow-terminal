# IPC acceptance failure: b7defbe, 16 October 2026

## Findings and limits

Read-only inspection retrieved the complete retained `live-validation-progress.json`,
controller acceptance result, completed rollback journal, Linux report, service
states and bounded systemd journals. No production staging, service action,
nonce generation, release modification or data rewrite was performed.

The validation worker **returned predicate failure**, not a worker crash or its
outer hard timeout: 70 attempts, `predicate_deadline`, final rejected phase
`ipc_observation`. The last probe's subprocess raised `TimeoutExpired`. The
previous implementation discarded that subprocess's partial result and reported
only a generic controller error. The old progress file retained the latest
successful IPC acquisition sample and terminal health alongside this later failed
probe. Those snapshots must not be presented as observations from attempt 70.

There were also two independently fatal cumulative predicates in that successful
sample: publisher `subscriber_drops=4` (required zero) and terminal
`invalid_events=1` (required zero). A terminal reporting ready/RECEIVING with fresh
data cannot erase these losses. Increasing the 420-second timeout would not
repair those cumulative failures. The worker made 57 successful `/health` and
51 `/api/market-state` HTTP requests; the old evidence does not retain every
attempt's predicates, so the complete sequence of 70 rejection causes cannot be
reconstructed.

Cold AMT preparation took 65,585 ms **before** IPC subscription. Callback maximum
was 495 ms with zero slow callbacks; the previous 49.8-second in-callback archive
stall is not supported as this incident's cause. Acquisition remained FRESH,
depth integrity HEALTHY and all 50 constituent quotes were fresh.

## Original IPC probe predicates

The table describes the b7defbe implementation, not newly added checks. "Passed"
means implicit in the retained **successful probe**, not the timed-out final
probe. Exact unretained values cannot be recovered from Parquet: it contains
market observations, not IPC envelope/control/consumer histories.

| Original predicate | Required | Retained observation |
|---|---|---|
| Connect, negotiate and exit child | Complete under 5 s; socket timeouts 2 s | Successful probes occurred; final child exceeded its subprocess deadline |
| Frame length | 1..1,048,576 bytes | Passed; lengths not retained |
| UTF-8 JSON decode | Valid JSON | Passed; no raw frames retained |
| Hello event/type/schema | `hello`, schema 1 | Passed; hello envelope not retained |
| Event schema | 1 | Passed |
| Epoch | Same as hello | Passed; UUID not retained |
| Each control-event age | 0..2500 ms | Passed; exact per-frame ages not retained |
| Each market-event age | 0..2500 ms | Passed; exact per-frame ages not retained |
| Depth side | bid or ask | Passed per frame; original probe did not require both sides itself |
| Depth row count | 1..200 | Passed; individual row counts not retained |
| Depth prices | Finite, nonnegative | Passed; values not retained |
| Depth quantities | Nonnegative | Passed; old probe omitted quantity finiteness and orders validation |
| Nonempty book side | At least one positive price and quantity | Passed |
| Futures/spot LTP | Finite, positive | Passed; prices not retained |
| Observation streams | Count depth/futures/spot/equity; ignore other streams except control | depth 14, futures 2, spot 21, equity quotes 111 |

The old probe had no explicit sequence-continuity, session-date or instrument
segment check. These are now checked in addition to the existing consumer checks.

## Original subsequent live predicates

| Gate | Required | Latest retained observation |
|---|---|---|
| Terminal feed/mode | local, market open, ready, RECEIVING | ready true, RECEIVING; successful live terminal, but exact mode/open fields not retained in progress summary |
| Terminal heartbeat and all three source ages | 0..2500 ms | Core timestamps retained; heartbeat age not retained |
| Terminal slow callbacks / maximum | 0 / <=2500 ms | 0 / 495 ms: pass |
| Terminal invalid events / subscriber drops | 0 / 0 | **invalid 1: fail**; terminal-local subscriber-drop field absent (default 0) |
| Independent core observations | >=2 each | 14 / 2 / 21: pass |
| Paired depth sides | exactly bid and ask | Not retained in progress summary |
| Collector control | RECEIVING | RECEIVING: pass |
| Constituent fresh count / age count | 50 / 50 | 50 / 50: pass |
| Constituent ages | all 0..120000 ms | 91..1013 ms: pass |
| Equity observations | >=1 | 111: pass |
| Publisher drops / subscriber drops | 0 / 0 | publisher absent/default 0; **subscriber 4: fail** |
| Equity writer errors / drops | 0 / 0 | 0 / 0: pass |
| Spot ID/segment; depth and futures agreement | 13/0; same futures ID/segment | Per-probe IDs not retained; independent logs resolved futures 48704, expiry 2026-10-27 |
| Independent core timestamps and market-state timestamp | 0..2500 ms | Source timestamps retained; exact evaluation time/API body not retained |
| Daily auth, current futures, retry ceiling | Today's successful profile auth; matching contract; <=3 retries | Auth/resolution independently logged; later gate not established by retained rejection phase |
| Parquet progress/footers then final freshness | New nonempty readable core parts, old files intact, repeat fresh IPC/API | Writer/footer audit below confirms retained parts; deployment never completed acceptance |

There is no evidence that the final IPC probe rejected a particular depth row,
control message or price. Its retained error is a subprocess timeout. The exact
failed wire predicate, if any, was not recorded. No integrity threshold is reduced
to turn these results into a pass.

## Subscribers, invalid event and gating

The candidate terminal PID was 231616. The expected second subscriber was the
short-lived validation observer launched as ubuntu through runuser. The aggregate
`consumers=2` sample **does not prove either consumer's PID or label**. b7defbe
retained neither peer credentials nor per-connection drop history. Thus all four
historical drops have unknown consumer attribution. Drops 1 and 2 were reported
together by 14:35:09.250 IST, drop 3 by 14:35:20.764 and drop 4 by 14:35:37.846.
Each increment arose from a subscriber's bounded send queue becoming full; this
is the only old code path incrementing `subscriber_drops`. Aggregate backlog zero
describes the publisher queue, not historical per-subscriber loss.

The drops overlap the 14:30 bucket Parquet flush: spot/futures completed at
14:35:02, options at 14:35:17 and depth at 14:35:20. CPU/I/O scheduling pressure
affecting the terminal or observer is plausible, but no process scheduling trace
or consumer identity was retained, so this is not a demonstrated attribution.
The Linux regression now reproduces an observer queue overflow while a separate
terminal remains healthy; that proves the failure mode, not the identity of the
historical four drops.

The single terminal `invalid_events` increment originated in `Subscriber.consume`:
its old catch grouped ValueError/KeyError/TypeError/OverflowError from envelope,
session, age, sequence, control payload, market semantics **and callbacks**.
Malformed frame headers/JSON thrown by `receive` were outside that counter.
The callback-budget exception already had its own catch and zero slow callbacks
exclude that particular path. The retained journals contain no rejection reason
or event metadata, so a malformed market update, invalid/stale control envelope,
transport gap, or ordinary callback exception cannot be distinguished historically.
The two unknown equity wire packets are a different collector parser counter;
they cannot be equated with this terminal event.

`upstream_gated_events=772` counts observations deliberately withheld while the
collector control state was not RECEIVING or its heartbeat was stale/missing.
Initial integrity NOT_CHECKED caused explicit STALE heartbeats, so some startup
gating was expected. The old counter lacks stream, reason, timestamp and interval
breakdown: it cannot establish that all 772 were startup-only, nor measure packet
loss. They are not 772 invalid packets. Gating and complete fresh bootstrap must
remain; forwarding those observations to make readiness pass would be incorrect.

## Focused changes

- `Publisher._accept/_distribute/_send/_disconnect/health`: separate existing
  bounded queues remain; add connection UUID, diagnostic role, Linux SO_PEERCRED
  PID/UID/GID, enqueued/sent counts, queue high-water mark and last enqueued
  sequence. Keep 32 recent disconnect records with timestamp, pending count and
  cause in control/acceptance evidence; no diagnostic I/O runs on the publisher
  distribution path. Role labels are
  self-declared, peer credentials kernel-supplied. No acceptance exemption uses
  a label. At most one labelled validation observer is accepted. Global losses
  remain cumulative and observer queue losses remain fatal.
- `Subscriber.consume/_receive/_deliver/_callback/_issue`: retain the last safe
  rejection metadata and separate wire/control/market/callback counters. Ordinary
  callback failures remain fatal to strict acceptance via `callback_errors`;
  relabelling them does not hide them. Record gating by reason/stream plus first
  and last timestamp. No market payloads or callback exception text are logged.
- `ipc_observation/observer_result`: replace bare asserts with named predicates,
  actual/required values and partial structured reports every 500 ms; enforce
  full-frame reads within the sampling deadline, session and sequence continuity,
  instrument segments and finite depth quantity/orders. Preserve the 2-second
  sample and 5-second subprocess bounds. The child uses isolated, no-site Python
  and lower CPU priority. It observes fresh events, never a cached snapshot.
- `command(isolated=True)`: only the IPC observer opts into an isolated process
  group. Timeout/interruption kills that group, including descendants, and reaps the launcher;
  partial stdout is retained. Previously subprocess.run killed just its launcher.
  The old evidence cannot establish that an orphan actually occurred on Oracle.
- `live_predicates/validate_live_sample/EmergencyServices._live_until`: evaluate
  every live gate with actual values, persist all failed predicates, consumer
  telemetry and up to 128 recent rejection records. Reject send timeouts,
  publisher invalid events and callback errors in addition to all existing strict
  gates. Overall acceptance remains 420 seconds, with the reporting margin intact.

No new deployment action, approval path, rollback policy, market-data schema,
trading logic, signal threshold or replay behavior is introduced. IPC v1 gains
optional diagnostic negotiation/health fields; old clients still negotiate and
are labelled unidentified. Each observer has its own sender and queue; it never
performs terminal callbacks or synchronous socket writes in distribution. The
real Linux test verifies a stalled observer is isolated without terminal loss.
Shared-host resource exhaustion cannot be ruled out solely by queue isolation.

## Retained data audit

All footers below were read using the retained collector environment with `-B`;
no market rows were decoded or copied. These are whole-day totals including the
earlier emergency run. All files were readable with zero footer errors.

| Dataset | Files | Rows |
|---|---:|---:|
| Depth | 8 | 708800 |
| Futures | 3 | 496 |
| Spot | 3 | 4119 |
| Options | 3 | 6345 |
| Constituents | 116 | 32117 |

Journals confirm final 14:35 bucket flushes for spot (1476), futures (178), options
(2115) and depth (266800 rows), then `All core Parquet writers drained before
singleton lock release` at 14:37:35.471 IST. Equity shutdown reported pending 0,
drops 0, errors 0, alive false. The old files and both failed transaction journals
remain. Footer validity and writer completion do not prove perfect upstream
coverage or recover IPC events lost to subscribers; no such claim is made.

## Why collection stopped, and an after-hours procedure

The first failure deliberately did not restart the known-broken 04e93fa collector.
The second deployment began with acquisition already inactive. Its rollback
restored that inactive baseline and old terminal, also enforcing the emergency
policy never to restart failed acquisition automatically. Both degraded outcomes
are intentional safety behavior, not singleton contention. The collector remains
enabled, so an unreviewed reboot could start the restored broken unit; do not use
a reboot or starting 04e93fa as a recovery shortcut.

Prefer one explicitly authorized after-hours maintenance window to repeated
market-hours emergency transactions. Separate acquisition/writer evidence from
terminal acceptance operationally. A healthy single collector can preserve data
while an operator diagnoses a terminal, but **keeping it after failed acceptance
requires an explicit operator decision**; this patch does not silently change the
automatic rollback policy or declare such a release live-verified.

1. Review this commit and run `bash deploy.sh --dry-run`, then the read-only
   `bash deploy.sh --recovery-status` and `bash deploy.sh --preflight`. Preserve
   the b7defbe and 9f048ae journals, progress reports, reconciliation archives,
   release directories and data. Do not reset consumed nonces.
2. Obtain separate, revision-specific maintenance authorization and a reviewed
   one-time recovery plan for the **inactive** baseline. Existing ordinary
   `--deploy` requires an active known baseline, and the consumed b7defbe inactive
   transaction cannot be resumed/repeated. There is intentionally no new command
   here that bypasses those guards. Do not run a command expecting it to turn the
   inactive baseline into a normal successful deployment automatically.
3. Under that approved maintenance plan, use the existing committed-source role
   packages, checksums, separate locked environments, Linux IPC acceptance and
   systemd unit validation to prepare a fresh immutable release. Preserve original
   credential/data paths and singleton inode. Snapshot installed units, enabled
   states and current transaction references before service changes. Never edit
   b7defbe or another running/staged source tree to apply this patch.
4. Recheck all five services, manual collectors, Dhan socket owners and the original
   unheld singleton lock. With **zero acquisition owners**, activate only the
   reviewed collector, then the reviewed local terminal, using the approved
   snapshot/restore procedure. Never start a legacy owner in parallel. If terminal
   validation fails, retain explicit degraded evidence; operator-approved continued
   acquisition or restoration must be chosen rather than automatic repeat cutovers.
5. After hours, validate units/process identities, IPC permissions/control status,
   diagnostic consumer labels and independent writer shutdown behavior. Market
   closure cannot satisfy live-data predicates. At the next open session validate
   actual fresh depth/futures/spot and terminal IPC, all 50 constituents, zero
   losses/invalid/callback faults and completed readable Parquet parts. Review the
   named predicate and consumer record on any rejection. Claim live readiness only
   after these actual observations; never substitute heartbeats for market data.

This is a recovery recommendation requiring a separately approved maintenance
transaction, not authorization to stage, restart, install units or cut over now.

## Validation

- `.venv-unified/Scripts/python.exe -m pytest -q`: **422 passed, 1 skipped**
  (35.86 seconds in the final pre-commit complete run); the skip is the Windows
  Unix-socket test. Deployment, approval, inactive recovery and rollback tests
  are included. The incident tests cover all simultaneous strict blockers,
  callback/control/wire distinction, incomplete/stale/malformed frames,
  sequence/side/value failures, retained timeout reports and process-group cleanup.
- `Get-ChildItem tests/*test.js | ForEach-Object { node $_.FullName; if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE } }`:
  all seven suites PASS.
- `.venv-unified/Scripts/python.exe -m tests.smoke_test`,
  `-m compileall -q backend collectors tools tests`, `-m pip check`,
  `-m tests.phase9_tests`: PASS; five Phase 9 tests and no broken requirements.
- `wsl -d Ubuntu --exec python3 -B /mnt/d/Projects/Trading/niftyflow-terminal/tools/ops/unified_linux_verify.py`:
  PASS, nine checks on Linux 6.6.87.2 / Python 3.12.3; zero broker imports and
  connections. Includes a real stalled labelled validation subscriber beside a
  healthy terminal, actual observer on a private socket, private process-group
  cleanup, publisher restart/resync and systemd syntax.
- A private offline WSL root/runuser check independently confirmed the
  runuser child inherits its launcher's isolated process group (tested using the
  unprivileged nobody account). No Oracle process was used for this test.

No validation establishes that this uninstalled patch has recovered production.
