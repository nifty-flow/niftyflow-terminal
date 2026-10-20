# bb94029 live cutover: deadline exhaustion and retained integrity failures

## Exact retained attempt

Revision: `bb9402981fadfb06113f00c840cc523acfe6bd0b`.
Protected attempt directory:

```text
/home/ubuntu/trading-bot/unified-staging/bb9402981fadfb06113f00c840cc523acfe6bd0b-1e2c62a774aa1f13
```

Read `transaction.json`, `live-validation-progress.json`, the protected installation
ticket, and the service journal for that cutover. No configuration credentials or
market-data archives were read. The journal is `rolled_back_degraded`; the outer
controller reports `FAILED_ROLLED_BACK`. The approval is consumed.

The acceptance worker made 92 attempts in its 420-second outer allowance. Its
inner deadline reserves five seconds to return diagnostics. Rejections include:

- Two initial singleton-identity checks while the candidate started.
- Fifty checks waiting for both acquisition connections.
- Thirty-nine terminal/market-state rejections, including constituent observations
  and freshness, then terminal integrity failures.
- One final observer-process timeout, which became the displayed last failure.

Daily authentication/profile validation succeeded at 15:17:15 IST after an earlier
authentication retry; both feeds connected at 15:17:19. Depth integrity became
HEALTHY at 15:17:35. Those acquisition facts do not establish terminal integrity.

## Observer invocation, progress and deadline

The deployed `ipc_observation()` launches this exact argument shape, with the
embedded program in the committed remote controller supplied as the final argument:

```text
runuser -u ubuntu -g niftyflow-feed -- /home/ubuntu/miniconda/bin/python -I -S -B -c <embedded observer program>
```

The child lowers its scheduling priority with `os.nice(10)`, imports only stdlib,
subscribes as `validation_observer` to `/run/niftyflow-feed/market.sock`, checks
framing/schema/sequence/session/timestamps/instruments/book values, and observes
for two seconds after hello. It prints structured JSON on startup, after hello,
periodically, and on completion/rejection. It places no broker connection.

The final retained stdout report is **observing**, not complete:

- Report timestamp: `1792403479750` ms.
- Hello sequence **5157**, last validated sequence **5168**, contiguous in one epoch.
- Four depth sides and six spot observations; both bid/ask and 200 rows validated.
- Last event age approximately **4.31 ms**. No failed frame/sequence predicate.
- No futures or equity observation in that truncated report.
- Final rejection at `1792403479.9648824`; inner deadline recorded at approximately
  `1792403480.2475913` wall-clock seconds.

The original observer error always said "complete within 5 seconds". But
`command()` actually calls `io_timeout(5)`, shortening it to the remaining overall
deadline. The final child was launched without a full observation/process budget.
The historical effective timeout, complete stdout history and stderr were not
retained, so an exact historical duration or stderr traceback cannot be recovered.
The last structured report proves active valid delivery before termination.

A private Oracle reproduction using the **original staged controller**, actual
`runuser` identity/group and synthetic IPC reproduced the same false description:
with 0.8 seconds overall remaining, the effective timeout was **0.79996 seconds**,
yet the old error required completion "within 5 seconds". The observer received
ten depth, five futures, five spot and 50 equity observations, sequence **60→136**,
before being killed; stderr was empty. Its PID was gone and its socket released.

Timeout cleanup uses an isolated process group, SIGKILL, then communicate/wait to
reap the launcher. The original historical child exit/cleanup trace was not saved;
the source and exact-launcher regression confirm the cleanup behavior, and the
current ownership audit finds no remaining collector/observer acquisition owner.

## This was not solely an observer scheduling failure

The retained live run had independent, genuine failed integrity predicates before
the final timeout:

- Terminal `invalid_events=1`: depth sequence **4066** was **5504 ms** old against
  the unchanged **2500 ms** limit. Age at socket read was **5504.05 ms**, while
  processing-queue residence was **0.293 ms**. The delay preceded engine dispatch;
  its underlying transport/OS scheduling cause is not proven by these snapshots.
- Publisher `subscriber_send_timeouts=1`, attributable to the **terminal** connection:
  286 enqueued, 247 sent, 39 pending, closed as `send_timeout`. This was not an
  intentionally disconnected validation observer.
- Terminal discarded seven queued market observations across reconnects.
- Constituent fresh count **37/50**; thirteen ages exceeded 120 seconds. The final
  observer saw no constituent quote. Acceptance correctly refused that coverage.
- Last terminal snapshot was ready/RECEIVING with maximum callback **597 ms** and
  zero slow callbacks. That later readiness does not erase the cumulative failures.

Consequently, fixing deadline accounting must not make this historical run pass.
No claim is made that this patch fixes the underlying terminal send stall or the
constituent freshness deficit. They remain explicit next-session readiness blockers.

## Minimal correction

Only the existing remote controller's observer handling changes:

1. Do not launch a disposable observer without its full five-second allowance.
2. Finish live acceptance unsuccessfully when that budget is unavailable, retaining
   the previous actual quality rejection and sample rather than replacing them with
   a misleading observer timeout. Record the unused budget separately.
3. Retain observer PID, sequence, elapsed progress, invocation/source fingerprint,
   configured/effective timeout, bounded redacted stderr, return code and cleanup
   result for future failures. Nonzero exits explicitly require exit zero.

No process timeout, live acceptance deadline, freshness/coverage requirement,
subscriber-loss predicate, reconnect policy, credentials, unit, queue capacity,
market-data schema or strategy rule is relaxed. True full-budget observer timeouts
and observer losses remain fatal. Genuine delivery faults are not classified away.

## Rollback and ordinary after-hours recovery

`resume_acquisition=false` is intentional: the transaction refuses to automatically
restart the known-broken `bb602936` collector. It stops the candidate, drains its
writers, releases the original lock, restores prior units/enabled states and starts
the previous terminal. The journal records the degraded result and conservative
PARTIAL interruption window; it does not assert collection resumed.

Journal shutdown evidence: equity pending/drops/errors all zero, all core writers
drained before singleton release at 15:21:29. Candidate core/option Parquet flushes
are recorded. No historical files or failed transaction evidence were deleted.

Read-only `installation_baseline()` passed against the actual current host:
all legacy collectors and unified collector PID zero, original singleton unheld,
terminal PID **269823** active from `bb602936`, retained journals reconciled and no
unknown acquisition owner. This same ordinary path already handles the baseline;
no recovery mode or deployment controller is needed. Regression tests verify an
ordinary retry archives the consumed ticket and preserves the failed journal.

After the existing collection-hours guard has ended (for example **16:00 IST**),
from the clean committed corrected checkout in Windows Git Bash:

```bash
bash deploy.sh
```

Review staging results, then enter the newly displayed exact approval:
`cutover:<full corrected revision> <fresh nonce>`. Do not reuse the consumed ticket,
delete staging, restart the old collector or invoke a special recovery command.
Successful after-hours installation reports **DEPLOYED_AWAITING_LIVE_VALIDATION**;
it cannot certify live quality. Next session requires genuine fresh paired depth,
futures/spot, 50 constituents, clean terminal IPC/continuity/latency counters and
new readable Parquet parts. The retained send-stall and quote-coverage issues must
not recur before declaring live readiness.

## Verification

- Focused local observer/deployment/rollback tests: **132 passed**.
- Full Python suite: **561 passed, 5 Unix-only skips on Windows**.
- Oracle exact-identity real-socket reproduction, cleanup, corrected observer and
  full ten-check Linux acceptance passed. The corrected observer completed in
  approximately **2.09 seconds**, delivered 40 depth, 20 futures, 20 spot and 200
  equity observations, and passed all **39** live predicates. Injected subscriber
  drops and send timeouts were still rejected.
- Seven JavaScript suites, existing smoke test and compilation checks passed.
- Local Linux's broader incident-test collection lacked `dhanhq`; it was not called
  a pass. Its tests ran in the full Windows suite. The SDK-free Linux observer/load/
  writer integration subset, including the real clipped-process regression,
  passed **30 tests**.

Oracle checks used only private temporary synthetic sockets and sources loaded in
memory. Hashes prove protected state, failed transaction/progress, prior-state,
Linux report and deployed controller source unchanged. Service PIDs/start times
were unchanged. No staging, restart, cutover or production-data change was performed.
