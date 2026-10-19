# Ordinary installation and reliable local IPC

The normal workflow, including recovery from the two completed degraded
rollbacks on 16 October 2026, is simply:

```bash
bash deploy.sh
```

Run this from a clean committed checkout in interactive Windows Git Bash during
after-hours maintenance. The existing `.env.deploy`/protected Oracle configuration
and original credential, data, holiday and singleton-lock paths are retained.
One-time host provisioning remains a prerequisite on a fresh machine; the tool
does not invent credentials or relocate historical data.

## Installation transaction

The existing controller runs all local Python/JS/smoke/compile/dependency checks,
packages committed immutable roles and inspects actual service processes, source
revisions, interpreters, lock ownership and Dhan socket owners. It supports active
healthy or unhealthy services, a stopped collector and running local terminal,
completed degraded rollback records, and a clean provisioned installation.
Unknown processes, multiple acquisition owners, ambiguous systemd state,
unresolved service journals and changed evidence are refused. During trading,
the ordinary command requires a fresh explicit `INTERRUPT-LIVE` approval and
strict live acceptance; see [the approval procedure](ONE_COMMAND_DEPLOYMENT.md).

Completed failure tickets are historical evidence, not a requirement to restart
their broken collector. The controller follows and checksum-validates retained
reconciliation archives and journals, then saves a protected prior-state copy
for its new ordinary attempt. Existing journals, releases, Parquet, replay cache,
AMT state, paper journals and credential files are not removed or replaced.
Separate attempt directories allow retrying failed staging without pruning it.

Both collector and terminal are staged with separate locked environments,
source checksums, Linux IPC/engine load acceptance, and systemd syntax validation
before any service stops. Only then does the operator see one prompt:

```text
cutover:<full committed revision> <new server nonce>
```

Approval expires after five minutes and is durably consumed before activation.
It travels through encrypted SSH stdin. Stored ordinary approval/environment
strings cannot bypass the prompt. If staging or input is interrupted, rerun the
same `bash deploy.sh`; it resumes/revalidates a completed unused stage or preserves
an incomplete stage and creates a separate attempt. It never automatically
repeats a failed cutover. No new deployment mode/controller was introduced.

The original serialized transaction lock protects mutation requests. Activation
rechecks the baseline and approval, snapshots unit contents/metadata and enabled
states, stops prior consumers, verifies PIDs, original singleton identity/lock
release and socket release, installs validated units, and starts one collector
then one local terminal. No old broken collector is started to satisfy eligibility.
Startup checks validate effective runtime configuration, actual release/PID/socket
and lock ownership, IPC permissions/current control, browser/API endpoints and zero
protocol/processing/writer faults. After hours, fresh market packets are not
required. Success reports:

```json
{
  "state": "DEPLOYED_AWAITING_LIVE_VALIDATION",
  "feed": "MARKET_CLOSED",
  "ipc": "HANDSHAKE_PASS",
  "installation_verified": true,
  "live_dhan_verified": false
}
```

Failure restores the prior unit/configuration snapshot and original local terminal.
Only a previously live-verified acquisition baseline may restart; failed/unverified
acquisition remains stopped and the degraded outcome is recorded. Unknown owners
or failure to release a collector stop the transaction rather than starting a rival.

## IPC defect and correction

The original terminal read a socket and ran analytical callbacks synchronously
in one loop. A callback below the 2500 ms freshness limit could still fill the
publisher's 128-frame subscriber queue under bursty full-book/equity traffic.
This is a reproduced defect. Historical aggregate counters do not identify
which consumer caused the four drops, or which event caused the one invalid
event, during b7defbe; those attributions remain unconfirmed.

The terminal now drains its socket on a dedicated reader into a bounded
1024-event queue, while one processor performs all engine callbacks in transport
order. No parallel engine mutation, coalescing or silent depth skipping occurs.
Existing per-event age, sequence, session, instrument and book checks remain.
Processing overflow or transport loss makes the consumer unready, closes only its
connection, explicitly accounts for pending market observations, resets analytical
state and bootstraps a fresh book/futures/spot boundary. Gaps remain partial research
windows; the persisted paper journal/dedup history is retained. Startup replacement
and gating counts are separate from invalid events, callback faults and real loss.

Hello-only health probes previously subscribed to the full market stream despite
not consuming it. The new `inspect` handshake returns hello and closes without
allocating a market-data queue. A deliberately stalled real observer still has a
bounded separate queue, and its actual overflow remains visible/fatal to strict
live acceptance; normal diagnostic disconnect is not reported as terminal loss.
Observer process-group timeout cleanup, per-consumer peer credentials/disconnect
history and exact predicate diagnostics from 46e4f9d remain in place.

Acquisition and disk queues never wait for terminal engine callbacks. The actual
core/equity Parquet writer implementations and shutdown drain policy are unchanged.
All strategy engines, signal thresholds, live/replay causal boundaries and frozen
foundation semantics are unchanged.

## Verification and next live session

The Linux load test uses 200-level bid/ask updates plus futures, spot and all 50
equities at 20 cycles/second. It runs real OrderBook/Trade/Feature/AMT processing,
cold AMT preparation before subscription, a 500 ms callback pause, a deliberately
stalled observer, a hello-only probe and a forced terminal reconnect. Ordering is
checked per synchronized segment; the forced disconnect is explicitly partial.
It checks zero terminal queue overflow, invalid packets and transport gaps.

The real IPC-plus-Parquet integration additionally runs the existing four core
writers and EquityWriter, including option rows. It checks every generated row
against readable footers, joins all writers after shutdown and proves pre-existing
synthetic parts are byte-for-byte unchanged. Linux testing uses an isolated local
venv; no production data or credentials are used.

Read-only Oracle preflight independently recognized the actual inactive collector,
old terminal PID 233676, unheld original lock and both completed emergency journals,
including their reconciliation archive. This was inspection only: no release was
staged, no nonce generated, and no production service changed during implementation.

At the next trading session, installation success is still not live verification.
Confirm daily authentication/current futures identity; both upstream feeds; fresh,
structurally paired depth, futures and spot counters increasing over successive
samples; all 50 fresh equities; fresh terminal IPC and market-state API timestamps;
zero invalid/callback/processing/real-consumer losses; and new completed readable
core, option and constituent Parquet parts. Existing strict acceptance predicates
remain; control heartbeats cannot stand in for market observations. A disconnect
or overrun remains a rejected/partial boundary even if later readiness recovers.

## Verification for this change

Windows Python regression: 468 passed, two Linux-only tests skipped; seven Node
suites, smoke, dependency consistency, compileall and five Phase 9 checks passed.
Linux acceptance passed all ten checks without broker imports/connections. Its
six-second load acquired 240 depth sides, 120 futures, 120 spot and 6,000 equity
events, with a 500 ms callback pause, one observer overflow and one deliberate
terminal reconnect. Terminal publisher drops and transport gaps were zero; all
50 equities recovered. The disconnected interval remains explicitly partial.
The separate Linux real-Parquet integration passed and verified exact acquired
row totals, historical fixture preservation and completed core/equity writer joins.
These are synthetic verification results, not a production/live-market claim.
