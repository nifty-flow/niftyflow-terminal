# Retained e83e0fa staging failure

The exact protected diagnostic inspected was:

```text
/home/ubuntu/trading-bot/unified-staging/e83e0fad40ab2aae246d4fe432bf78ed1d1f8476-fe0ddbacec7d0275/staging-diagnostic-abe6d7fa047318f4.json
```

SHA-256: `e53bd502bc8b52e6306bcfc520d8560cb0a48d262d1c61dad3b55744b3b91ea0`.
Check: `preapproval_linux_ipc_acceptance`; exception: `CalledProcessError`;
exit: **1**; timeout: **null**; stdout: **empty**.

Exact command:

```text
/home/ubuntu/miniconda/bin/python /home/ubuntu/trading-bot/unified-staging/e83e0fad40ab2aae246d4fe432bf78ed1d1f8476-fe0ddbacec7d0275/collector/tools/ops/unified_linux_verify.py
```

Retained stderr stack (the common staging prefix is omitted below):

```text
Traceback (most recent call last):
  File "collector/tools/ops/unified_linux_verify.py", line 204, in <module>
    if __name__ == '__main__': main()
  File "collector/tools/ops/unified_linux_verify.py", line 141, in main
    report['sustained_load']=run_load(path,burst_equities=True)
  File "collector/tools/ops/unified_ipc_load_verify.py", line 111, in run_load
    assert forced and pauses and terminal.ready and len(equities)==50
AssertionError
```

The ticket is `FAILED_STAGING`, unused; no service transaction exists. The first
Linux report passed all ten checks, with 50 constituents, zero terminal drops and
gaps, 501 ms maximum callback and one deliberately dropped observer. This failed
repeat did not record the individual four boolean values or its runtime counters.

## Reproduction and classification

Eight standalone original load runs and two complete original acceptance runs on
Oracle passed. Instrumentation was applied in memory only. Reconnect timelines
showed normal recovery around 4.7–5.2 seconds after test start. There is no
reproduced application defect or persistent Oracle incompatibility in this evidence.

A deterministic real-socket regression reproduced the exact line-111 assertion:
pause only the test driver for 2.8 seconds at approximately 2.3 seconds. Acquisition,
socket readers, analytical callbacks and reconnect logic run normally. The driver
then forces its disconnect around 5.1 seconds, but the old test still stops at six
seconds. That is less than the subscriber's ordinary 2.0–2.4 second reconnect
backoff, even before synchronization. The original regression failed at line 111;
the corrected version passed with the same schedule.

The controlled failure was also reproduced on Oracle: the driver forced its
disconnect at 5.116 seconds and failed at 6.102 seconds. Captured predicates were
`forced=true`, `pauses=true`, `ready=false`, `equities=50`. Invalid/overflow/gap
counters and terminal drops were zero; maximum callback was 501 ms. The only
publisher drop was the intentionally stalled observer. The terminal connection
closed as `peer_closed`, with zero pending messages, then awaited normal reconnect.

One other controlled Oracle run hit the earlier terminal-drop guard before this
final assertion. Its counters were not captured in that probe, and its loss cause
remains uncharacterized. It is a distinct observation, not evidence that every
failure is harmless timing. That guard remains fatal and now prints its counters;
no deployment readiness or blanket production-capacity claim follows from this fix.

This proves a test timing defect. **It does not prove which conjunct was false in
the historical attempt**: those values were not retained. Claiming that original
failure was definitely caused by the injected schedule, or by application packet
loss, would exceed the evidence. The change fixes the demonstrated harness defect
and makes any remaining failure identify every failed predicate and its counters.

## Minimal correction

Only `tools/ops/unified_ipc_load_verify.py` changes executable behavior:

- Keep the six-second sustained-load interval. If the deliberate disconnect is
  late, continue traffic while allowing up to six seconds **from that disconnect**
  for recovery. The test does not retry itself or reset failure counters. Ordinary
  successful runs still end at six seconds; a failed recovery remains bounded.
- Clear synthetic constituent coverage on reset, so all 50 quotes must be observed
  on the current connection. Ready still requires the subscriber's actual paired
  depth, futures, spot and upstream-health synchronization.
- Preserve all former acceptance predicates; explicitly check fresh core timestamps,
  callback errors and the existing callback budget as well. Drops, gaps, invalid
  events and overflow remain fatal even if the subscriber later reconnects.
- Replace the compound final assertions with named predicates and a diagnostic
  snapshot taken before teardown. Snapshot reset reasons as a list, so teardown
  cannot append events to an already-created success report.

No collector, subscriber, engine, systemd unit, deployment controller, live
acceptance deadline, queue capacity or freshness threshold changes.

## Verification and preservation

The corrected full verifier ran twice from memory on Oracle Python 3.14.7:
all ten checks passed each time, zero broker imports/connections, zero terminal
drops/gaps, fresh synthetic core streams and 50 current-connection constituents.
The delayed-driver regression also passed on Oracle, with maximum callback 504 ms,
zero terminal drops/gaps and 50 constituents after reconnect.

The regression covers the failing schedule and 17 individual integrity rejection
cases. The Linux integration suite also verifies existing real Parquet writer
shutdown, row counts and preservation of its private historical fixtures.

Validation: full Python suite **552 passed, 4 Unix-only tests skipped on Windows**;
Linux regression/integration suite **43 passed**; all seven JavaScript suites,
the existing smoke test and compilation checks passed.

Protected state, the diagnostic, prior-state archive, saved Linux report and staged
load-verifier source remained byte-for-byte unchanged. Production collector PID
253472 and terminal PID 253475 remained active, both started 2026-10-18 23:00:22 IST
from `bb602936`. No production cutover, restart, staging deletion, credential read
or market-data modification was performed. These are synthetic acceptance results,
not live verification of a newly deployed release.

The sole deployment command remains `bash deploy.sh`; existing explicit approval
and all service/data protections remain in force.
