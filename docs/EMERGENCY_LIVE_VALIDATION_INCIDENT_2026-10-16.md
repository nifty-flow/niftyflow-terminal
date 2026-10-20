# Emergency live validation incident — 16 October 2026

Target: `9f048aee924c7830abadcdf46d8ad1046875ec19`.
Result: **EMERGENCY_ROLLED_BACK_DEGRADED**. Investigation was read-only on Oracle.
The source fix is prepared locally; it has not been deployed or live-validated.

## Findings

The instrument fix worked: acquisition received live depth, futures, spot and
all 50 constituent quotes. This attempt failed downstream acceptance, with real
consumer stalls/drops, and its validator hid the final rejection reason. It also
exposed a separate daemon-writer shutdown defect that left the current core
bucket unpersisted. Do not classify this session as complete research data.

Read-only evidence: `/etc/niftyflow-deploy/state.json`, the target's retained
`transaction.json` and `linux.json`, bounded systemd journals, `/health`, process/
lock metadata and **Parquet footers only**. No credentials, raw market rows or
other sessions' archives were decoded; no production file or unit was modified.

| Time IST | Retained evidence |
| --- | --- |
| 12:30:23 | Original collector stop begins; old terminal stays running |
| 12:30:46 | Corrected collector service starts |
| 12:31:51 | NIFTY future 48704, expiry 2026-10-27, resolves |
| 12:32:05 | First authentication attempt rejected with Invalid TOTP |
| 12:34:01 | Daily authentication and Profile validation succeed |
| 12:34:02 | Depth, combined market and option workers start |
| 12:35:13–18 | Completed 12:30 bucket is persisted for all four core streams |
| 12:37:43 | Depth diagnostics: 1,825 packets, integrity HEALTHY; combined market: 14,547 packets |
| 12:37:45 | Last retained health/market-state API polling responses, HTTP 200 |
| 12:37:48 | Rollback stop begins, approximately 422 seconds after service start |
| 12:37:49 | Equity writer finishes; singleton lock is released |

Later journal packet counts exceed the earlier 1,573/12,549 snapshot supplied by
the operator; both are compatible with continued acquisition. The original Linux
report passed on Oracle Linux 5.15 / Python 3.14.7, with zero broker imports or
connections. That report established infrastructure behavior, not live throughput.

### Worker: deadline evidence and limits

The attempt lasted about 463 seconds from the last pre-cutover evidence sample
through rollback journal completion, including old-service stop/unit transitions.
Polling continued near the end: 48 `/health` and 38 `/api/market-state` HTTP 200
responses are present in the bounded interval. HTTP 200 does **not** mean the
payload was ready/fresh. The timing strongly supports acceptance deadline
exhaustion rather than an immediate worker startup crash.

The exact final predicate, syscall and exception type cannot be recovered.
The original parent merged `TimeoutExpired`, nonzero worker exit, protocol and
OS errors into one message and discarded captured stdout/stderr. Both the child
loop and parent kill timer used the same absolute deadline, leaving no allowance
to serialize/return the child's final reason. A healthy acquisition could coexist
with legitimately rejected terminal readiness; existing evidence does not justify
calling this a false-negative readiness check.

### Terminal callback, gating and drops

Retained terminal counters: 1,046 depth / 150 futures / 1,248 spot updates;
one slow callback, maximum **49,830 ms**, one `invalid_events`, 1,264 upstream-
gated events. Publisher counters record two subscriber queue overflows, zero
reported publisher/equity-writer loss, and 50 fresh constituents at the last
received heartbeat. These are retained observations, **not current live health**
after disconnection. The terminal has subsequently continued reconnect attempts.

The IPC receive thread invokes engines synchronously. In the failed source the
first futures callback can call `recover_local_amt`, which scans/normalizes the
nearest previous session and current-session futures before returning. That is
unbounded archive work inside a 2,500 ms consumer budget. The later recovery
snapshot preserves the 15 October prior and previously observed same-day context,
consistent with successful cold recovery followed by resync. This cold path is a
reproduced blocking risk and the strongest source-supported explanation, **not a
captured production stack proving which function consumed all 49.83 seconds**.

While a callback blocks, its subscriber is not reading. Its bounded publisher
queue can fill and disconnect it; source acquisition/writers continue independently.
The old subscriber also counted its own callback-budget `ValueError` as an invalid
event. Every slow-budget exception follows that path, so the recorded one slow
callback explains the one invalid-event count without proving malformed wire data.
Aggregate overflow counters cannot identify which subscriber suffered each drop;
the validator is also a subscriber, so neither drop is assigned to a specific
client without further evidence.

Initially the collector intentionally publishes STALE until depth integrity has
completed a healthy window. Missing/stale upstream controls also gate market
events during resync. `upstream_gated_events` counts discarded observations under
those gates; it is not a count of broker packet loss or execution events. The
source heartbeat later reports HEALTHY depth, fresh core observations and nearly
empty writer queues. Generic `Unified feed/IPC health degraded` messages continue
because `subscriber_drops` is cumulative and nonzero, even if acquisition is fresh.

### Predicate audit

The 420-second allowance included roughly 195 seconds from collector service
start until feeds began (master download/startup/authentication retry). Cold
terminal recovery then competed with the remaining live acceptance window.
Completed Parquet files existed before the deadline, so their complete absence
cannot explain the final failure. The exact last checked predicate was not saved.

Fresh local readiness, real counters, valid depth sides, contract identity, all
50 constituents, live terminal APIs and no reported delivery/writer loss remain
mandatory. In particular **two cumulative subscriber drops already violate the
zero-loss predicate** even if later samples recover. This fix does not waive that
predicate, widen freshness, enlarge queues, extend the 420-second deadline, or
silently turn resync losses into accepted continuity.

## Persisted data and shutdown defect

Read-only Arrow footer checks found no errors:

| Stream | Files | Persisted rows |
| --- | ---: | ---: |
| Depth | 1 | 91,600 |
| Futures | 1 | 67 |
| Spot | 1 | 554 |
| Options | 1 | 940 |
| Constituents | 45 | 12,370 |

All four core files are the **12:30 bucket**. There is no persisted 12:35 core
bucket, despite continuing acquisition until 12:37:48. Original shutdown set
force-flush/sentinels but did not retain/join the four daemon writer threads;
the main process released its lock and exited while final writes could still be
pending. The final equity writer did have a join, and its 45 parts remain readable.

Existing files and transaction evidence remain present; rollback code restores
units, not datasets. There are no pre-incident full-dataset hashes to prove every
historical byte unchanged. It would be incorrect to claim that every acquired
row survived. Missing buffered core data cannot be reconstructed from diagnostic
counts or terminal snapshots; nothing has been rewritten or invented.

## Local correction

- Cold AMT archive preparation runs before local IPC subscription, using a fixed
  startup cutoff. Live/reconnect callbacks may preserve only causally observed
  AMT/prior state and never scan archives. A prepared prior with no current-session
  packets survives handshake/reset; missing context stays partial. Replay and
  the default recovery helper retain their existing behavior.
- Slow callbacks remain freshness failures requiring resync, but have a distinct
  exception and maximum-callback stream label. They no longer masquerade as
  invalid market events. Retained collector metrics carry their receipt timestamp
  and a currentness flag so old 50-quote snapshots are not mistaken for live data.
- Health alerts distinguish acquisition freshness, constituent coverage, publisher
  loss, downstream subscriber loss and writer errors; unchanged cumulative counts
  no longer generate one generic log line per second. Gates/counters are preserved.
- The parent hard limit remains 420 seconds. The probe loop reserves five seconds
  for reporting. Root-protected `live-validation-progress.json` beside the new
  transaction records phases, attempts, safe errors and separate acquisition/
  terminal summaries. Parent diagnostics distinguish rejection deadline, hard kill,
  worker exit/stderr and protocol error. Final freshness is rechecked after footer
  I/O. Original incident evidence is not overwritten.
- Shutdown stops/joins session producers first, stops the independent equity
  writer, sends core writer sentinels and waits for final bucket writes before
  lock release. An incomplete drain is an explicit failure. No Parquet format,
  partitioning, immutable-part behavior or writer/normalizer function is replaced.

No analytical engine thresholds, strategy rules, replay decisions, credentials,
paths, singleton identity or approval/rollback protocols change. API additions
are operational health diagnostics; raw market/Parquet/IPC envelopes stay compatible.

## Present safety and next steps

At the read-only audit all three legacy units were inactive/disabled with PID 0.
The unified collector was inactive, PID 0, **enabled**, with the original lock
identity `[2049, 258212]` intact and no holder or recognized collector process.
The terminal PID 219020 was active on the **old 04e93fa release**, local feed mode,
HTTP accessible, but disconnected and not market-ready. This is a functioning UI/
API process, not a functioning live terminal. No competing known upstream owner
was found. Enabled means a future service start/reboot can start the restored
broken collector; do not treat this as an authorized recovery action.

1. Retain all staging, transaction/progress files, data partitions, AMT state and
   paper journals. Review this fix and run local `bash deploy.sh --dry-run`.
2. Do **not** reuse the spent 9f048ae approval or `--emergency-resume` it. It is a
   failed service transaction, not unused prevalidated staging.
3. Obtain separate operator authorization for maintenance and an explicit plan
   for the current **inactive collector baseline**. Existing normal-upgrade and
   market-hours emergency guards require an active known baseline and therefore
   are not a valid automatic restart command here. This patch deliberately does
   not relax those guards. Do not start the broken collector to satisfy a guard.
   The subsequent [inactive recovery implementation](INACTIVE_COLLECTOR_RECOVERY.md)
   adds that explicit path with retained reconciliation evidence and fresh approval.
   The operator may separately review the original frozen legacy rollback, or
   authorize a reviewed zero-owner recovery transaction for the new release.
4. Any approved recovery must stage immutable new role releases, preserve current
   evidence/data/lock identity, and replace the terminal as well: its changed
   runtime hashes must prevent preserving the old cold-callback implementation.
5. Require fresh loss-free observations, successful new footer writes, bounded
   callbacks and accurate terminal readiness. Inspect the new progress file on
   failure. Certify coverage/order/book pairing before any Phase 9 research claim.

No restart, active-release edit, staging cleanup, rollback or new cutover was
performed as part of this investigation.

## Verification commands and results

- `.venv-unified/Scripts/python.exe -m pytest -q`: **364 passed, 1 Windows
  Unix-socket skip** in 30.87 s before final shutdown bookkeeping. Includes
  normal/emergency deployment, IPC, SDK, causal replay, AMT and golden Parquet tests.
- `.venv-unified/Scripts/python.exe -m pytest -q tests/live_validation_incident_test.py`:
  incident regressions use synthetic fixtures, virtual callback time and delayed
  temporary-file writes; these are functional checks, not a VPS throughput benchmark.
- `.venv-unified/Scripts/python.exe -m compileall -q backend collectors tools tests`:
  exit 0. `-m tests.smoke_test`: PASS. `-m pip check`: no broken requirements.
- `Get-ChildItem tests/*test.js | ForEach-Object { node $_.FullName; if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE } }`:
  all seven suites PASS. `-m tests.phase9_tests`: five tests, OK.
- `wsl -d Ubuntu --exec python3 -B /mnt/d/Projects/Trading/niftyflow-terminal/tools/ops/unified_linux_verify.py`:
  PASS on Linux 6.6.87.2 / Python 3.12.3; real IPC/restart/resync, slow-consumer
  isolation, emergency observer and synthetic systemd syntax; no broker imports or
  connections. Oracle peak-load/cold-start behavior of this fix remains unverified.
