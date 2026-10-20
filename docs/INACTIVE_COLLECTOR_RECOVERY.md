# Recovery from a completed degraded emergency rollback

The `fix/live-validation-diagnostics-20261016` branch includes the resolver
(`f05d940`), emergency controller (`9f048ae`), Windows approval/resume bridge
(`0becf50`) and cold AMT, acceptance diagnostics and writer-drain fixes
(`25f8887`). The original emergency command deliberately required an active
failed collector. It also refused the consumed failed transaction. Starting the
broken collector to satisfy that guard would be unsafe.

The new explicit `--emergency-recover-inactive` command supports only a completed
`EMERGENCY_ROLLED_BACK_DEGRADED` / `rolled_back_degraded` transaction with a used,
failed ticket and an intact configuration snapshot. It does not generalize the
ordinary deployment or active-collector emergency guards.

Before staging, after staging, on resume, and immediately before transition it
checks all five service states, PID consistency, disabled legacy units, retained
terminal runtime revision, restored unit contents/metadata and enabled states,
original singleton inode and an actual nonblocking exclusive lock acquisition.
Every acquisition service must be inactive with PID zero; an IPC listener is
refused. Known manual acquisition processes are refused. The socket audit checks
all current TCP/TCP6 established/connecting TLS connections against the public
Dhan API, auth, combined-feed and both depth-feed DNS endpoints, rejects any
Python TLS owner (including cached endpoint addresses), and refuses unattributed
or changing socket ownership. DNS or inspection failure aborts. This conservative
check can require operator diagnosis for an unrelated Python HTTPS application;
there is no override. It cannot establish ownership on another host or account.

Under the existing serialized deployment lock, preparation saves a protected
`reconciled-<target revision>.json` copy of the entire old controller state and
pins its SHA256 plus the old journal SHA256 in the new ticket. The old ticket
remains consumed in this archive. Old journals, staged releases, upload-only
artifacts and data are retained. The new target gets separate role environments
and immutable source packaging, checksum, Linux IPC and systemd validation.
Both roles are prepared before either service changes. The old terminal is
replaced in this path so that cold AMT preparation and callback fixes take effect.

Interrupted upload/staging or reconciliation is not automatically repeated.
Inspect retained evidence; an unused PREVALIDATED ticket alone can resume.
Existing archive/release/upload paths are never overwritten to retry staging.
If interruption happens after the reconciliation archive but before the new
ticket is persisted, retain that archive and obtain operator review; do not clear
it to force another attempt. A different reviewed revision can stage separately
after the original degraded state and journal are again verified.

## Operator procedure in Windows Git Bash

Use a clean committed checkout of this fix, the existing `.env.deploy` settings,
and an interactive Git Bash window. Do not set an ordinary deployment approval.
First run the read-only commands:

```bash
bash deploy.sh --recovery-status
bash deploy.sh --inactive-recovery-inspect
```

After separate explicit authorization to perform this production recovery:

```bash
bash deploy.sh --emergency-recover-inactive
```

This runs all local checks, packages committed HEAD, rechecks the degraded
baseline, preserves reconciliation evidence, uploads and prevalidates both roles.
It then displays a newly generated server-side nonce. Type exactly the displayed
line into the local interactive prompt:

```text
emergency-recovery:<full 40-character HEAD revision> <new server nonce>
```

Use the **new committed HEAD**, not `25f8887` or `9f048ae`. Approval travels over
encrypted SSH stdin, never a remote shell argument. It expires after 300 seconds
and is durably consumed before rechecking or changing services. The previous
nonce, `cutover:` approval and `NIFTYFLOW_DEPLOY_APPROVAL` cannot authorize this
operation. Git Bash uses the existing winpty bridge. If input fails while the
ticket remains unused PREVALIDATED, retain it and run:

```bash
bash deploy.sh --emergency-resume <full staged revision>
```

Resume repeats checksum, Linux IPC, systemd and inactive-owner validation; an
expired unused nonce is replaced only after successful validation. A consumed or
failed activation cannot resume. Emergency activation is restricted to weekdays
09:15 through before 15:23 IST, leaving the full seven-minute acceptance allowance.
Outside that window this command refuses; do not start the old collector or use
ordinary deployment to bypass a baseline guard.

## Acceptance and failure handling on Oracle

Require `EMERGENCY_LIVE_VERIFIED` and inspect `--recovery-status`, `--status` and
the protected new transaction journal and `live-validation-progress.json`.
Actual acceptance requires daily authentication, logged current futures identity,
both upstream connections, structurally paired depth, fresh real depth/futures/
spot IPC observations and terminal timestamps, 50 fresh constituent quotes, new
nonempty readable core Parquet parts and final freshness after footer I/O.
Publisher/subscriber losses, writer errors/drops, terminal invalid events or slow
callbacks and callback maxima over the existing 2500 ms freshness budget reject
acceptance. Control heartbeats alone cannot pass. Reconnect/rate-limit loops are
bounded. The inherited producer/writer completion and lock-release protections
remain intact. No trading logic, thresholds or market-data schemas change.

The hard acceptance timeout remains 420 seconds, including a reserved reporting
margin. On failure the original transaction restores the saved units/enabled
states and terminal baseline while keeping acquisition inactive; it does not
restart a failed collector. Inspect degraded outcomes before any further action.
An interrupted service transaction requires the existing explicitly approved
`--emergency-rollback` procedure; never automatically repeat a cutover.

During implementation, read-only Oracle inspection returned
`INACTIVE_RECOVERY_ELIGIBLE`: old terminal PID 219020, all four other PIDs zero,
legacy units disabled, singleton unheld, restored unit snapshot matching, four
TLS sockets audited and no Dhan owner. The original failed journal SHA256 was
`216dae3a60636dcadd4a6d2d26e0d205942c661d365cfeb5936c61809c18e211`.
This is point-in-time eligibility evidence, not live recovery acceptance.
No production staging, nonce generation, service changes or cutover were performed.

## Regression validation

- `.venv-unified/Scripts/python.exe -m pytest -q`: **401 passed, 1 skipped**
  (36.67 seconds); Windows Unix-socket skip. Includes real archive preparation of
  both roles before any service action, inactive baseline rejection cases,
  reconciliation tampering/interruption, nonce resumption, local approval,
  Git Bash forwarding, live ownership checks and degraded rollback.
- `Get-ChildItem tests/*test.js | ForEach-Object { node $_.FullName; if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE } }`:
  all seven suites PASS.
- `.venv-unified/Scripts/python.exe -m tests.smoke_test`,
  `-m compileall -q backend collectors tools tests`, `-m pip check`, and
  `-m tests.phase9_tests`: PASS; five Phase 9 tests, no broken dependencies.
- `wsl -d Ubuntu --exec python3 -B /mnt/d/Projects/Trading/niftyflow-terminal/tools/ops/unified_linux_verify.py`:
  PASS on WSL Linux 6.6.87.2 / Python 3.12.3, real private IPC permissions,
  publisher/subscriber restart and resync, bounded slow consumer isolation,
  actual emergency observer with synthetic fresh events and systemd unit syntax;
  zero broker imports/connections.

These checks establish offline correctness and point-in-time Oracle eligibility.
Only the operator-authorized deployment can stage this release on Oracle and
prove actual live acceptance; no successful recovery is claimed here.
