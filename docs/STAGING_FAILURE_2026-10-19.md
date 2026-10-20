# Remote staging failure: verifier child-reaping race

Target: `df9d93177d78522248cca84b4039ab481e029aed`.
Attempt: `df9d93177d78522248cca84b4039ab481e029aed-40b5062f49e7429e`.

## Retained evidence and limits

Read-only inspection found `FAILED_STAGING`, an unused installation ticket,
both staged role environments, rendered units and a passing `linux.json`.
The installation ticket already contains its plan and journal path, which are
assigned only after the first Linux and rendered-unit checks succeed. There is
**no transaction.json for this attempt**: service transition never began.
The controller ran from 13:15:21 to 13:20:36 IST; the first Linux report was
saved at 13:20:16. The sudo journal records that execution, not subprocess stderr.

Despite the old error's instruction to inspect protected diagnostics, no such
diagnostic was written. `command()` captures stderr, then `public_error()` drops
it in favor of a generic message. Consequently, the original stderr cannot be
recovered and its exact traceback must not be claimed as retained evidence.

Re-executing the retained checks without service changes produced:

- Rendered `systemd-analyze verify`: exit 0. Its snapd/loop-device warnings are
  nonfatal and do not explain exit 1.
- The following exact Linux acceptance command: exit 1.

```text
/home/ubuntu/miniconda/bin/python /home/ubuntu/trading-bot/unified-staging/df9d93177d78522248cca84b4039ab481e029aed-40b5062f49e7429e/collector/tools/ops/unified_linux_verify.py
```

The reproduction used `PYTHONDONTWRITEBYTECODE=1` to preserve staged sources.
Its stderr identifies `main -> until(exited) -> exited`, line 143:

```text
return not info.exists() or info.read_text().split(') ')[1].split()[0]=='Z'
FileNotFoundError: [Errno 2] No such file or directory: '/proc/262569/stat'
```

This command runs again during `prevalidate_installation`, before approval.
The reproduced defect explains how the first run passed and the repeat failed:
the test intentionally kills an observer process group, but a child can be reaped
between the procfs existence check and read. Successful cleanup becomes a false
acceptance failure. This is a verifier race, not a missing host prerequisite or
an upstream market-data failure. The original discarded traceback prevents
proving that its invocation hit the identical line; the retained command's
failure has been independently reproduced.

## Focused correction and adjacent audit

`unified_linux_verify.process_exited()` reads stat directly and accepts
FileNotFoundError/ProcessLookupError as exited. Zombies remain accepted; live
children remain pending. Permission errors and malformed records still fail.
No acceptance threshold, production process check or timeout is relaxed.

The Linux verifier and its load verifier have no other procfs exists/read
sequence. The surrounding ownership checks intentionally require live process
identity: a vanished production owner must continue to fail, unlike a test child
deliberately killed by the cleanup test. Those checks remain strict.

`unified_deploy_remote.staging_check()` now covers both role environment and
locked-version checks, both Linux acceptance invocations, rendered-unit checks
and preapproval ownership inspection. Failures retain the check name, command
(inline source omitted), exit/timeout, and bounded redacted stdout/stderr in a
unique root-owned mode-0600 `staging-diagnostic-*.json` inside the attempt.
The operator sees the check, exit and exact diagnostic path, plus instructions
to inspect before retrying and preserve the directory. Diagnostic write failure
reports permissions/free-space inspection while preserving the original error.
All existing staging-failure status handling and transaction protections remain.

## Validation and production preservation

- Focused staging/deployment regressions passed, including a final 132-test
  run of affected deployment modules.
- Full `python -m pytest -q`: **535 passed, 3 Unix-only tests skipped on Windows**.
- Seven existing JavaScript suites, smoke test, and
  `python -m compileall -q backend collectors tools`, and `python -m pip check`: passed.
- Corrected real Linux IPC acceptance: all ten checks passed locally in WSL.
- Linux staging diagnostics and IPC/Parquet integration: **25 passed**.
- Corrected verifier executed twice from memory on Oracle Python 3.14.7:
  both passed all ten checks, zero broker imports/connections, zero terminal
  drops/gaps, 50 synthetic constituents, one deliberate observer drop per run.
- The deterministic regression reproduces the old exists/read race, checks
  live-child and evidence failures, and tests redaction, protected diagnostics,
  timeouts, write failures and preapproval abort without any service transaction.

No production service, installed release, configuration, market data or journal
was changed during this investigation. Hash checks preserved protected state,
the original Linux report, prior-state archive, verifier source and rendered
units. Collector PID 253472 and terminal PID 253475 remained active from
`bb602936`, with unchanged 2026-10-18 23:00:22 IST start times. The user's failed
deployment itself created staging artifacts and changed its staging ticket;
it did not cut over production.

## Retry

From the clean committed corrected checkout in Windows Git Bash:

```bash
bash deploy.sh
```

The existing controller preserves the failed attempt and creates a new attempt;
do not delete staging or manually restart services. Give the displayed fresh
revision-specific approval only after prevalidation. During market hours this
includes the existing `INTERRUPT-LIVE` acknowledgement. No new deployment mode,
approval protocol, controller or manual systemd operation is required. Live
readiness of the corrected release remains unverified until an approved cutover.
