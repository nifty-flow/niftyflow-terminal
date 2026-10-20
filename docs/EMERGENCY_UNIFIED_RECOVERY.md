# Emergency unified collector recovery

Use this workflow only for a proven collector startup outage. Ordinary deployment
and rollback retain their existing after-hours guards and approval rules. The
emergency path currently recognizes the instrument-resolution failure documented
in the [16 October incident](UNIFIED_STARTUP_INCIDENT_2026-10-16.md); other causes
fail closed and require operator diagnosis. No strategy, signal, replay, IPC or
market-data schema changes are introduced.

## Operator command (Windows Git Bash)

Use the committed `feature/emergency-unified-recovery` branch, which includes the
`f05d9406d71d25ffe0244dbe422048a16b0deb68` resolver fix. The deployment target is
the **new current HEAD**, not the earlier resolver-only commit.

```bash
cd /d/Projects/Trading/niftyflow-terminal
git switch feature/emergency-unified-recovery
git status --short                 # must be clean
git rev-parse HEAD                 # review and record the exact target SHA
bash deploy.sh --dry-run           # local tests/checksum staging only
bash deploy.sh --recovery-status   # read-only transaction/staging inventory
bash deploy.sh --emergency-inspect # read-only failure proof; about 72 seconds
bash deploy.sh --emergency-recovery
```

The last command runs complete local checks and packages committed source,
inspects the failed deployment, uploads new artifacts, creates **new** separate
role environments, verifies source checksums, runs Linux IPC acceptance and
systemd validation, and collects failure evidence again. It stops nothing while
staging. It then displays target revision, failed baseline/services, evidence,
an expiring nonce and the final authorization prompt.

At that prompt type the **entire displayed string**, for example:

```text
emergency-recovery:<actual-40-character-HEAD> <fresh-displayed-nonce>
```

Do not literally type the placeholders. An interactive terminal is mandatory.
Saved configuration approvals and `NIFTYFLOW_DEPLOY_APPROVAL` are deliberately
ignored for emergency actions. `cutover:` cannot authorize an emergency. The
server binds the nonce to the staged revision and a five-minute expiry, consumes
it durably before re-observation, and checks expiry again before transition. A
declined, expired, consumed or failed authorization never triggers an automatic
second cutover. Staging can take several minutes; the nonce is issued afterward.

There must be at least seven minutes remaining before 15:30 IST. Eligibility is
checked again before stopping the collector. Outside that window use the normal
after-hours workflow under its existing approval requirements. Holidays, missing
IPC evidence and unfamiliar failure causes are not treated as permission to stop.

## Windows Git Bash input and interrupted approval

Mintty/MSYS `test -t 0` and native Windows Python `sys.stdin.isatty()` can disagree.
The original launcher directly executed native Python, which rejected the local
prompt even though Git Bash was interactive. This is local terminal transport,
not an SSH authorization failure. Emergency commands now use Git for Windows'
`winpty` when launched from an interactive MSYS terminal. Python still requires
a real tty and exact input; piped input and saved environment approvals do not
authorize anything. A missing adapter fails explicitly before the command starts.
An interactive Windows console can also run the Python deployment module directly.

SSH remains noninteractive (`BatchMode=yes`, strict known-host checking), with
controller code/request transmitted over encrypted stdin and responses captured.
The approval prompt runs locally **after** the SSH prevalidation returns. Neither
the nonce nor the approval is placed in SSH command arguments or a credential file;
SSH tty allocation is not used to repair a local terminal problem.

If local prompting failed while the server ticket is unused `PREVALIDATED`, use
the updated committed controller checkout and the **existing staged target**:

```bash
cd /d/Projects/Trading/niftyflow-terminal
bash deploy.sh --emergency-resume 9f048aee924c7830abadcdf46d8ad1046875ec19
```

This is the exact next command for the reported 9f048ae staging attempt. It runs
local checks, requires a clean committed controller, then takes the existing host
transaction lock. It checks ticket/revision/plan/journal identity, rechecks source
checksums, preflight, Linux acceptance and rendered units, and collects sustained
failure evidence again. It does not upload, rewrite release directories or stop
services during this preparation. A usable unused server nonce is retained. If
expired or too near expiry to complete activation's fresh observation, it is
replaced only after successful revalidation, with a new five-minute deadline;
the old nonce then fails server validation. The server returns the challenge for
local display. Type exactly:

```text
emergency-recovery:9f048aee924c7830abadcdf46d8ad1046875ec19 <displayed-nonce>
```

The fix commit is the **local controller**; this resume intentionally activates
the already tested staged 9f048ae runtime if separately authorized. Used tickets,
other revisions, failed/in-progress cutovers, an existing transaction journal,
modified source or a now-progressing collector cannot resume. Activation retains
all single-use/expiry checks, ownership checks, live acceptance and rollback rules.
No resume or final production approval was performed while implementing this fix.

Offline regression checks cover real Git Bash dispatch with modeled Windows tty
states, argument preservation, missing adapters, exact input/EOF, nonce retention/
rotation, source/health failures and SSH stdin transport. A separate real Windows
Git Bash/winpty pseudo-console probe reported native Python tty=true and accepted
only a synthetic offline challenge; it made no network/deployment calls.

## Eligibility and transaction guarantees

- All five service active/enabled states, MainPIDs, process start identities,
  deployed collector manifest revision and working directory must agree.
  Legacy collector/terminal/constituent services must be inactive. Unknown known-
  collector script/module owners or manually launched application owners fail.
- The original lock device/inode must match and `/proc/locks` must identify only
  the known collector's exclusive advisory flock. The IPC listener inode must
  belong to that process; accepted connections are not confused with listeners.
- Direct IPC observation, independent of terminal/browser HTTP, must show at
  least 60 seconds without **any** depth/futures/spot/constituent progress,
  explicit STALE collector controls, stable service/process identity, and recent
  matching collector-resolution errors. UI failure alone never qualifies.
- The existing host `deploy.lock` serializes staging, activation and rollback.
  Unresolved transactions or emergency tickets block further deployment.
  Checksum staging, protected configuration, original data paths and lock identity,
  separate environments and all historical datasets are preserved.
- Before transition the transaction snapshots both candidate units, file metadata,
  enabled states and all five active states. Evidence/state/journal files use
  atomic replacement with file and Linux parent-directory fsync.
- The collector is stopped before replacement; MainPIDs, process exit, singleton
  unlock and inherited old socket ownership are checked before starting anything.
  An unknown remaining owner blocks the transaction; it is never killed by guess.
- A running local terminal stays up when its runtime source/transport/dependency
  hashes match. Its PID/start identity is retained and checked. Otherwise it is
  restarted inside the transaction. Installing the new unit does not rewrite the
  preserved terminal's running release; a later restart uses the staged unit.

The process inventory recognizes the repository's known collector and app entry
points and the exact singleton/IPC owners. Established TLS socket counts alone
are not a classifier for every unrelated TLS connection on the host.

## Live acceptance on Oracle

A disposable validation worker has a **420-second hard timeout**, including all
I/O. The allowance covers the existing five-minute Parquet chunk flush; it does
not change the writer interval. A successful result is `EMERGENCY_LIVE_VERIFIED`
with `live_dhan_verified=true` and persisted evidence. Service activity, a
`MARKET_CLOSED` result or control heartbeats alone cannot pass.

The [16 October live-validation investigation](EMERGENCY_LIVE_VALIDATION_INCIDENT_2026-10-16.md)
documents the degraded attempt. Updated workers reserve five of the 420 seconds
for reporting and retain a protected `live-validation-progress.json` beside their
transaction. Freshness and zero-loss checks are unchanged. A used failed ticket
and the resulting inactive collector baseline require separate operator recovery
planning; `--emergency-resume` is only for unused PREVALIDATED staging.

Acceptance requires the target collector revision and unique original lock owner,
at least two established TLS connections owned by it, valid fresh IPC observations
from **both** acquisition feeds, multiple depth/futures/spot updates, nonempty
structurally valid bid/ask depth sides, index ID 13 and a futures ID matching the
logged active contract. It requires today's successful authentication/Profile
validation and contract resolution, no sustained reconnect/rate-limit loop,
50 constituent age entries with 50 fresh constituents and actual constituent
quote events, and no reported IPC/equity writer drops/errors.

`/health` must report local ready RECEIVING with fresh depth/futures/spot source
timestamps; `/api/market-state` must be fresh. Core Parquet partitions must gain
new parts with readable nonempty Arrow footers. All pre-cutover daily file
inodes/sizes are checked for disappearance, replacement or truncation. Only
filesystem metadata and new-file footers are inspected; archives are not decoded.
No historical Parquet, replay caches, AMT state or paper journals are deleted.

After the command, use:

```bash
bash deploy.sh --status
bash deploy.sh --recovery-status
```

Review the recorded live evidence, source timestamps, IPC counts, constituent
coverage, Parquet progress, error/drop counters, service PIDs and deployed SHA.
Status readiness is sampled, not a guarantee of uninterrupted later collection;
continue observing the remainder of the session. The acceptance tests use
synthetic data and do not by themselves establish actual Dhan service behavior.

## Failure, interruption and operator rollback

On failed live acceptance the same release transaction restores unit contents,
metadata and enabled states. It **does not restart the proven failed collector**
or any legacy acquisition owner. The persistent outcome is
`EMERGENCY_ROLLED_BACK_DEGRADED`; the terminal may remain up with stale/unavailable
data. This outcome must not be reported as successful recovery.

For an interrupted emergency service transaction, inspect status and explicitly
run:

```bash
bash deploy.sh --emergency-rollback
```

It issues a separate fresh challenge requiring
`emergency-rollback:<target-SHA> <nonce>`. It validates journal/plan and current
process ownership, stops only the recognized candidate/baseline owner, restores
configuration and leaves acquisition stopped. It refuses unrelated replacement
processes. If interruption preceded the saved unit snapshot, it reports
`EMERGENCY_ABORTED_NO_SERVICE_CHANGES` after checking the original owner instead.
Staging-only failures have no service transaction to roll back: retain their
artifacts and have the operator review them; directories are never auto-pruned or
overwritten. Further attempts require explicit reconciliation/new reviewed source.
Safe resumption of an older collector requires separate operator diagnosis and
authorization; this command never automatically repeats a failed cutover or
restarts a previously failed collector.

## Read-only Oracle findings during implementation

`--recovery-status` found `incoming-f05d9406d71d25ffe0244dbe422048a16b0deb68`
left by the rejected normal deployment, **without** a release directory or
transaction journal for that revision. The deployed state remained `04e93fa…`,
`DEPLOYED_AWAITING_LIVE_VALIDATION`. Its older `pending` pointer/journal records
the completed original cutover, not a failed f05d940 cutover. There is no f05d940
service transaction to roll back; retain the upload-only artifact for operator
review. A new target SHA stages separately without touching it.

The read-only eligibility audit independently observed the deployed 04e93fa
collector PID 219017, original lock ownership, all three legacy units inactive/
disabled and both unified units active/enabled. Over **72.07 seconds** (six IPC
observation windows) it saw no market-data progress and five recent matching
mapping failures. This is historical outage evidence; activation rechecks it.
Only inspection was performed. No production staging, service change, cutover,
rollback or successful live recovery was performed during implementation.

## Offline validation

- `.venv-unified/Scripts/python.exe -m pytest -q`: **329 passed, 1 Windows
  Unix-socket skip** (23.92 s in the pre-commit run). This includes 44 new
  emergency regressions and two additional real-archive emergency staging cases;
  existing after-hours/deployment/rollback regressions pass.
- `.venv-unified/Scripts/python.exe -m compileall -q backend collectors tools tests`:
  exit 0. `-m tests.smoke_test`: PASS. `-m pip check`: no broken requirements.
- `Get-ChildItem tests/*test.js | ForEach-Object { node $_.FullName; if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE } }`:
  all seven suites PASS. `-m tests.phase9_tests`: five tests, OK.
- `wsl -d Ubuntu --exec python3 -B /mnt/d/Projects/Trading/niftyflow-terminal/tools/ops/unified_linux_verify.py`:
  PASS on Linux 6.6.87.2 / Python 3.12.3. Includes the actual emergency observer
  with synthetic fresh events over a real private socket, socket permissions,
  restart/resync, active-socket refusal, slow-consumer isolation and systemd
  syntax. Broker imports and connections: **zero**.

No test requires a production service transition. Oracle runtime acceptance of
the staged recovery remains the operator's explicitly authorized next action.

For the subsequent completed degraded rollback with an inactive collector, see
[Inactive collector recovery](INACTIVE_COLLECTOR_RECOVERY.md). The ordinary
active-collector emergency path remains unchanged.
