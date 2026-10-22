# After-hours startup timeout: 22 October 2026

## Retained evidence and exact timeout

Failed revision: `6953697e6dc6b239b5c59e3d9c3d14f1332d608a`.
Read-only Oracle inspection at 11:52 UTC found `FAILED_ROLLED_BACK`, transaction
`rolled_back_degraded`, and `resume_acquisition=false`. Attempt directory:
`unified-staging/6953697e6dc6b239b5c59e3d9c3d14f1332d608a-96c10565ef09ef37`.
Both installation `failure` and `health_failure` retain
`TimeoutExpired: controller failed; inspect transaction status before retrying`.

The failing subprocess is `ManagedServices.local_health()`'s
`subprocess.run([sys.executable, '-B', '-c', worker], input=json.dumps(request),
check=True, capture_output=True, text=True, timeout=remaining_startup_budget)`.
The interpreter is `/home/ubuntu/miniconda/bin/python`; the inline worker imports
`ManagedServices` from the candidate collector release and calls
`service._health_loop(deadline=request['deadline'])`. Its old shared budget was
120 seconds. This is the only caught `TimeoutExpired` path which sets the
retained `health_failure` to that value. `systemctl start` returned successfully:
these are Type=simple units. This was not the five-second live IPC observer.
No separate full TimeoutExpired traceback/stdout/stderr was retained for the
readiness worker; its identity follows from the saved health-failure field and
source, corroborated by journal timing, rather than an invented traceback.

Journal times (IST):

| Observation | Time |
|---|---|
| Both candidate units started | 17:08:48.368 / .385 |
| Uvicorn waiting for startup / AMT cutoff | 17:08:54.168 |
| Controller began stopping candidate terminal | 17:10:50.169 |
| AMT preparation returned, elapsed **124997 ms** | 17:10:59.166 |
| Application startup completed | 17:10:59.346 |
| Candidate terminal stopped | 17:10:59.652 |
| Candidate core writers drained before lock release | 17:11:00.061 |
| Restored terminal AMT preparation completed (**74321 ms**) | 17:12:34.575 |

AMT seeded 26993 prior-session and restored 27706 current-session packets from
77 files per day. A bounded read-only profile using the candidate terminal venv
and four existing files per session took 9.084 seconds with profiler overhead:
1446 prior / 1444 current packets; 4.858 seconds in archive reader calls,
2.514 seconds in AMT `on_trade` (including 2.251 in context construction).
Imports, decoding and reconstruction were measurable work, not a demonstrated
hung syscall. This small profile is not a full-run performance estimate. The
first probe used the controller interpreter, which lacks Parquet dependencies;
its `ParquetUnavailable` result was discarded and the correct role environment
was used. No production environment was modified.

## Focused lifecycle correction

`backend/app.py` now builds isolated local AMT state in `asyncio.to_thread` while
HTTP diagnostic endpoints can respond. `/health` adds `terminal_initialization`
with `PREPARING`, `READY` or `FAILED`. `READY` means initialization finished and
adapter startup returned; **live feed readiness remains a separate condition**.
The prepared AMT engine is installed on the async owner only after completion;
only then is the existing local adapter created/started. A failed build does not
start IPC. Cancellation cannot publish a late result or subscribe after shutdown.
Legacy/direct startup still awaits its adapter before yielding lifespan startup.

The existing controller grants a bounded **300-second initialization allowance**,
accommodating the measured 125-second preparation plus imports and host load.
It gives its worker five additional seconds to serialize/report failure, avoiding
the previous race which killed the report exactly at its own deadline. This
report allowance cannot make a late successful result pass. A truly stuck worker
is still killed/reaped by `subprocess.run`; its error now names the initialization
check and directs the operator to health preparation state and the terminal
journal. This is a budget/lifecycle correction, not a claim of faster AMT work.

Both ordinary and live acceptance explicitly reject advertised initialization
states other than READY. Older health payloads without this additive field retain
their existing compatibility. Fresh IPC heartbeat/control is still mandatory
after hours. Market-open freshness, genuine packets, sequence, callback, depth,
constituent and readable-new-Parquet checks are unchanged. No incomplete AMT
preparation can pass merely because HTTP responds. Existing PARTIAL/missing
historical coverage remains PARTIAL; READY does not certify historical coverage.

Historical cutoffs, futures normalization and AMT algorithms are unchanged. Cold
work remains before subscription, never in an IPC callback. A mid-session startup
still misses terminal observations while preparing; it does not fabricate or
backfill live Event/Setup/Signal inputs. That interval remains a research gap.

## Independent IPC diagnostic

Earlier attempt `...-46784e4791167f6e` retained
`staging-diagnostic-b72cc70151cc23a7.json`, check
`preapproval_linux_ipc_acceptance`, exit 1. Its command was the controller Python
running that attempt's `collector/tools/ops/unified_linux_verify.py`.
The stack was `main:141 -> run_load:136`, assertion:
`publisher.health().get('subscriber_drops_terminal',0)==0` before the deliberate
forced disconnect. This was a real terminal test-consumer loss, not the intended
validation-observer drop.

Retained values: terminal queue 128/128, terminal drop 1, observer drop 1,
publisher backlog 186; terminal reconnect 1; processing high-water 548,
residence max 503.904 ms; max callback 501 ms; decode max 67.028 ms; frame-read max
68.486 ms. Dropped terminal connection sent 2033 frames, maximum send 5.880 ms,
max queue residence 10.227 ms and max age-at-send 32.781 ms. The workload deliberately
pauses one depth callback for 500 ms. Therefore 501 ms alone is expected and below
the unchanged 2500 ms budget; it does not explain why the publisher queue filled.
No thread scheduling trace was retained, so sender/reader descheduling versus
burst/GIL contention cannot be conclusively attributed. There is no evidence to
justify changing IPC production behavior or the stress traffic profile here.

The same first directory later contained a passing linux.json, and the cutover
attempt also had PASS. Retained failed diagnostics remain authoritative evidence
of intermittency; later passes do not erase them. A new regression feeds the
sanitized failed values to the actual acceptance helper and proves terminal loss
remains fatal despite a 501 ms callback. **The IPC workload, queue limits, loss
and callback assertions are unchanged.**

## Verification

- Focused: `python -m pytest -q tests/terminal_initialization_test.py tests/deploy_finalization_test.py tests/live_validation_incident_test.py tests/one_command_deploy_test.py`: **87 passed**, 15.90 s.
- Full local Windows: `python -m pytest -q`: **674 passed, 6 platform skips**, 51.94 s.
- All eight JavaScript suites: PASS. `python -m compileall -q backend collectors tools tests`: PASS. `python -m tests.smoke_test`: PASS.
- Linux/WSL before changes: actual depth callback stress suite **4 passed**, max callback 504 ms, terminal queue high-water 126/128, zero unexpected drops/rejections/gaps/overflows. This does not disprove the retained intermittent failure.
- Oracle offline, disposable `/tmp/nf-startup-offline-*`, using candidate role dependencies: preparation success/failure/cancellation regressions all PASS. Three complete unchanged Linux IPC acceptance runs: **3/3 PASS**. Callback maxima **502/502/501 ms**, processing high-water **553/548/548**, zero unexpected terminal drops/transport gaps. Each run explicitly exercised one forced disconnect and one disposable-observer drop; continuity across forced disconnection remains PARTIAL. No production services, release directories or historical files were modified.

The 131-second fake-clock regression fails with the former 120-second allowance
and passes with the bounded initialization allowance. Pending/failed initialization,
wrong source, stale feed and never-ready cases remain rejected. Tests also prove
HTTP responsiveness during preparation, no early AMT publication/subscription,
no archive scans in the first live futures callback, and no late publication after
cancellation.

## Operator recovery after separate approval

Read-only inspection found all acquisition units inactive, the original lock
identity **[2049, 258212]** with no holders, no Dhan socket owner, and the restored
50638d64 terminal active. These observations are dated, not permanent authorization.
The old deployment was `DEPLOYED_AWAITING_LIVE_VALIDATION`, so existing rollback
policy correctly set resume_acquisition=false even though it had received data.
Only independently recorded eligible live verification permits automatic resume.
This policy and singleton/rollback logic were not changed.

After review/merge or explicit approval to install this committed branch, use a
clean checkout and the existing Windows Git Bash configuration:

```bash
bash deploy.sh
```

Do not manually start the old collector to satisfy eligibility. The ordinary
controller already recognizes an inactive collector with a running terminal and
completed degraded rollback. `completed_transactions` verifies retained journal
identities/hashes; installation preserves prior state in a new attempt. It
rechecks actual process/socket ownership, original lock and exclusive availability,
stages/tests immutable role releases, and requests a **new** displayed
`cutover:<full target SHA> <fresh nonce>` approval. Retain old journals, releases,
diagnostics and data. No journal editing or special recovery command is needed.

After-hours success is `DEPLOYED_AWAITING_LIVE_VALIDATION`, with initialization
READY, both intended unit revisions, local IPC current control and ordinary
runtime checks passing. It is not proof of next-session collection. Next session
still requires the existing real fresh depth/futures/spot, healthy paired books,
50-constituent coverage, no integrity loss, acceptable callbacks and new readable
Parquet output. If installation fails, retain evidence, inspect `bash deploy.sh
--status` and `--logs`, and obtain operator review before another attempt. Do not
restart acquisition merely because the previous terminal was restored.

Remaining risks: cold reconstruction may still exceed 300 seconds under extreme
load; Python thread work is not forcibly interruptible, although cancelled work
cannot install results and the existing systemd stop deadline still bounds process
shutdown. The exact intermittent IPC scheduling cause is unresolved. No corrected
production startup, full-archive benchmark or live-market verification was performed.
