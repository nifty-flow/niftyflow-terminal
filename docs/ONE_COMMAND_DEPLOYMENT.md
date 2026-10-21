# Unified One-Command Deployment V1

The normal operator command is `bash deploy.sh`. It handles reviewed active,
inactive, clean provisioned and completed degraded-rollback installations after
hours, or during trading with the fresh interruption approval described below.
Historical emergency commands remain for compatibility; ordinary recovery
does not require choosing one. See [current IPC and installation behavior](ORDINARY_INSTALLATION_AND_IPC.md).

Ordinary deployment now attempts one Telegram outcome notification after the
existing verification or failure, retaining its attempt identity and delivery
status. Notifications cannot authorize a transition or replace live acceptance.
See [session notifications and calendar operations](SESSION_NOTIFICATIONS_ISSUE14.md)
for evidence, restart behavior, persistence reporting and delivery limitations.

During market collection hours, the same command stages/tests both roles before
warning that collection and the terminal will stop and an unavoidable data gap
will be created. Approval must exactly match the displayed
`cutover:<full revision> <fresh nonce> INTERRUPT-LIVE`. An ordinary approval,
stored approval, expired nonce or approval staged before market open cannot
authorize this interruption. Declining leaves services running.

The existing transaction sends the unit's graceful SIGINT stop, verifies successful
core and constituent writer drain, process/socket exit and the original lock's
release, then starts both new services. It reuses the strict bounded 420-second
live acceptance: real fresh depth/futures/spot, paired books, all 50 constituents,
terminal sequence integrity and callback budget, current auth/contract identity,
both upstream connections and new readable core Parquet parts. Heartbeats alone
cannot pass. Success is `DEPLOYED_LIVE_VERIFIED`; after hours the existing
`DEPLOYED_AWAITING_LIVE_VALIDATION` behavior remains.

The journal records a conservative interruption window from service stop to fresh
data confirmation (or failure), explicitly PARTIAL for research. This is an upper
bound, not a claim that no events arrived until acceptance completed. Failed live
installation stops candidate acquisition and restores safe prior configuration;
it never restarts the old acquisition. Known-broken `bb602936` and `04e93fa5`
collectors are also excluded from automatic ordinary rollback resumption. Retain
all journals/releases/data. Inspect `bash deploy.sh --status` and `--logs`, then
retry a reviewed correction with `bash deploy.sh` and fresh approval. Unknown
ownership or an incomplete stop blocks further activation; never kill an
unidentified process or erase a journal to force eligibility. No production
installation was performed while implementing this change.

This feature branch dispatches `deploy.sh` to `tools.ops.unified_deploy`.
Legacy revisions without the unified lock retain the original deployment path.
No production deployment has been performed or approved by implementing this
workflow. Successful after-hours installation is **DEPLOYED_AWAITING_LIVE_VALIDATION**,
never proof of live Dhan compatibility or production readiness.

## One-time Windows / Oracle setup

Use Git Bash in `D:/Projects/Trading/niftyflow-terminal`. Install Git/OpenSSH,
Node.js and the isolated development environment with
`requirements-unified-dev.txt`. The entry point selects `.venv-unified` on Windows
or Linux; `PYTHON_BIN` can override it. Keep a clean committed feature checkout.
Use an existing SSH alias/agent/host key configuration. No key is read by Python,
packaged, uploaded, or written into a unit. Unknown host keys are rejected.

Copy `.env.deploy.example` to ignored `.env.deploy`. This is **JSON**, not a shell
script or dotenv file. Supply `ssh_host` with the existing Oracle alias/hostname.
The user is ubuntu. Do not replace existing SSH configuration. Never include
broker credentials or SSH private keys in these settings.

Copy `deploy/unified/one-command.json.example` to ignored `.deploy-settings.json`
and `deploy/unified/layout.json.example` to ignored `.deploy-layout.json`. Supply:

* The five exact existing data/constituents/dotenv/holiday/lock paths and matching
  baseline paths. Record the original lock's device/inode from read-only `stat`.
* Existing legacy venvs and the currently staged collector/terminal paths and
  their separate environments. The known staged revision is
  `c855ac63e0f31cb43e6027353b29949282f0b214`; confirm its actual directory rather
  than infer it. Both staged environments must remain untouched.
* Existing state and replay_cache directories, and the explicit terminal
  data/AMT-trail paths. Set `logging=journald`; no filesystem logs path or logs
  symlink is needed. Existing paths must be readable and writable by ubuntu.
  No data migration occurs.
* The approved paper root may be `COLLECTOR_DATA_ROOT/niftyflow/paper_journal`.
  `paper_journal_setup.create_if_missing=true` explicitly authorizes its later
  creation by bootstrap. List the original `NIFTY_DATA_ROOT/paper_signals` in
  `legacy_roots`. Bootstrap refuses a nonempty legacy journal and never moves
  records, follows journal symlinks or truncates an existing destination.
* `collector_env` must point at the original protected collector dotenv file.
  Only its metadata is inspected; bootstrap never reads or copies its contents.
  The new terminal environment is generated with local mode and persistence
  paths only. It contains no broker credentials.
* Keep the protected configuration locations under `/etc/niftyflow-deploy` and
  staging under `/home/ubuntu/trading-bot/unified-staging`. The existing production
  root `/home/ubuntu/trading-bot/dhan-pipeline` and its data are never relocated.

The layout template needs resolved values, including a pinned 40-character
revision and role-owned environment paths. Each release derives a new layout
with the actual new revision and directories; acceptance flags are set only after
running the Linux verifier and obtaining explicit maintenance approval.

Set `bootstrap_approval` in `.env.deploy` to
`bootstrap:niftyflow-unified-v1`, then run:

```bash
bash deploy.sh --bootstrap
bash deploy.sh --preflight
```

Bootstrap creates the system group if missing, adds ubuntu, creates only the
explicitly approved paper-journal directory/parent when missing, installs root-owned
non-secret deployment settings/layout plus a group-readable credential-free
terminal environment, and prepares staging. Systemd creates the runtime directory
on collector start. Bootstrap does not stop/start/enable services, read credentials,
overwrite an existing protected configuration directory, or deploy an application.
Remove the bootstrap approval afterwards. A partial bootstrap fails closed and
requires operator inspection; there is no delete/retry fallback.

Bootstrap is the **first command that modifies the VPS**. It does not stop the
original collector. `--preflight` is read-only and runs after bootstrap. The
ordinary deployment command is the command that eventually stops the original
collector, after both roles are staged/prevalidated and revision-specific
after-hours cutover approval has been supplied. Creating the paper directory
does not create a signal record; the application journal remains append-only.

SSH must already work and ubuntu must have non-interactive sudo permission for
`/home/ubuntu/miniconda/bin/python`. This executes the reviewed release controller
as root and is a privileged trust boundary, not a restricted sudo sandbox. The
workflow deliberately does not install a broad passwordless sudoers rule. If sudo
is unavailable, an administrator must grant the reviewed permission once.

All remote controller actions use `/home/ubuntu/miniconda/bin/python`, and require
Python 3.14. Ubuntu's `/usr/bin/python3` 3.8.10 is rejected. Each new release gets
fresh `.venv-collector` and `.venv-terminal` environments, pinned by the unified
lock including Dhan 2.2.0, with pip check and exact version validation. The original
runtime, legacy Dhan 2.3.0 environment, and earlier staged environments are retained.

## Routine commands

```bash
bash deploy.sh --dry-run
bash deploy.sh                       # same as --deploy
bash deploy.sh --status
bash deploy.sh --logs
bash deploy.sh --rollback
```

Dry-run runs Python, smoke, compilation, pip check and all JS regressions, packages
both roles from committed source, verifies hashes and stages both locally. It
does not load remote config, SSH, create a remote directory or touch services.
The artifact directory is printed and retained for review. Nothing is pruned.

Deployment runs the same local tests and packaging, performs read-only preflight,
uploads both artifacts, validates manifest revisions and
checksums, stages both roles and creates isolated environments. It runs real Linux
Unix-socket acceptance and validates rendered systemd syntax. All of this occurs
while the previous collector keeps running. A host lock serializes transactions.

Only after staging and validation, type the displayed
`cutover:FULL_40_CHARACTER_REVISION SERVER_NONCE`. This is one interactive,
revision-specific, five-minute, single-use approval. Stored config and
`NIFTYFLOW_DEPLOY_APPROVAL` do not authorize installation. Git Bash uses winpty for
native Windows Python input. Automatic transitions are refused
on weekdays 09:15–15:40 IST, including a fresh check immediately before cutover.
There is no `--force` bypass. If the prompt is interrupted, rerun `bash deploy.sh`;
it revalidates retained staging and requests a fresh challenge.

The transaction snapshots all five active/enabled states and both unified unit
files. It supports a reviewed legacy installation, healthy/unhealthy unified
installations, an inactive collector with an active terminal, completed degraded
rollback histories, and a clean provisioned host with no active services.
It refuses simultaneous legacy/unified owners or unknown standalone collector
processes. All previous consumers are confirmed stopped before units are changed.
New units use distinct venvs, ubuntu/niftyflow-feed, local terminal mode and
ordering without Requires/PartOf/BindsTo lifecycle coupling. Old units are disabled
and new units enabled so reboot cannot launch the original collector alongside
the unified collector. Unit files and enabled states are restored on rollback;
acquisition resumes only when its baseline was previously live-verified. A failed
or unverified collector remains inactive, with an explicit degraded outcome.
Existing candidate unit drop-ins, unexpected fragments or masked/static units
are blockers requiring explicit operator review.

Validation checks effective interpreter/workdir/user/group/order, positive PIDs
with the correct process working directories, an IPC hello under the real service
identity, socket owner/group/mode 0660, a control heartbeat no older than 2,500 ms,
local `/health`, browser HTML and `/api/market-state`, `/api/amt-context`, `/api/events`.
Cold startup has a bounded 120-second allowance in a disposable validation
process. Each probe is capped by its normal timeout and remaining budget;
subprocess probes also have a five-second ceiling. The controller kills a
blocked validation worker on timeout, and rejects results arriving after its
deadline. The 2,500 ms heartbeat/data freshness limits remain unchanged. This
replaces the former 40 retries with nominal 20 seconds of sleep, whose actual
duration was not bounded by 20 seconds.
Original Parquet/research destinations must exist and be writable; no sample
Parquet is written. Market-open acceptance also requires ready paired data,
RECEIVING upstream state, and fresh depth/futures/spot timestamps. Outside market
hours, the application's closed-session state plus working IPC/APIs is reported
as MARKET_CLOSED; no ticks or ready book are required. A blank screen alone fails
to establish application acceptance.

Status/logs/preflight do not package, install, start or stop anything. Status
includes recorded revision/result, service states, feed mode and local health.
Logs returns the last 100 journal entries across both unified services, with
credential-field and URL redaction. Inspect sensitive diagnostics on the host;
do not paste raw broker errors into issues. Deploy stderr is not echoed by the
local wrapper because broker errors may contain authenticated URLs.

## Rollback and interrupted transactions

`bash deploy.sh --rollback` requests `rollback:DEPLOYED_REVISION`. It stops and
verifies candidate services inactive, restores the previous unit files and enabled
states, reloads systemd, and restores the known safe active baseline. A
previously inactive `niftyflow.service` remains inactive on first-cutover rollback.
Upgrade rollback restarts a previously live-verified collector and the original
terminal from retained environments. It never restarts a known failed collector,
restores data from an old archive or deletes new
data. Original credentials, lock inode, holidays, Parquet and persistent state are
not overwritten.

Collector start, terminal start, configuration install or health failure triggers
the same rollback automatically and exits nonzero. If a candidate cannot stop,
another collector is not started. If the process/SSH session is interrupted,
inspect `--status`; CUTOVER_PENDING / FAILED_SEE_TRANSACTION blocks new deployment
and selects that transaction for explicitly approved rollback. A journal and state
file retain the previous configuration. There is no hidden fallback, pruning or
automatic repeat of a failed cutover. Repeating the ordinary command preserves
failed staging in its own attempt directory, revalidates an unused completed
stage, and requires a new approval for service changes. No deletion is needed.

After rollback, use `--status` and verify collector progress/health in the approved
maintenance procedure. Failure to restore the baseline is an operator incident,
not a successful rollback. The transaction checks service active states and enabled
states; live Parquet continuity still needs observation on Oracle.

## Example outputs (illustrative, not a VPS execution record)

```text
$ bash deploy.sh --dry-run
... Python/JS tests PASS ...
{"state":"STAGED_OFFLINE","revision":"<40-char-sha>","artifacts":"<local-temp>","vps_modified":false}

$ bash deploy.sh
After-hours maintenance: type cutover:<40-char-sha> to proceed:
{"state":"DEPLOYED_AWAITING_LIVE_VALIDATION","revision":"<40-char-sha>","feed":"MARKET_CLOSED","ipc":"HANDSHAKE_PASS","live_dhan_verified":false}

$ bash deploy.sh --status
{"deployment":{"revision":"<40-char-sha>","status":"DEPLOYED_AWAITING_LIVE_VALIDATION", ...},"last_result":"DEPLOYED_AWAITING_LIVE_VALIDATION","services":{...},"health":{"feed_source":"local","session":"closed","local_feed":{...}}}

$ bash deploy.sh --logs
{"state":"LOGS","logs":"... dhan-unified-collector ...\n... niftyflow-local ..."}

$ bash deploy.sh --rollback
After-hours maintenance: type rollback:<40-char-sha> to proceed:
{"state":"ROLLED_BACK","services":{...original active/enabled baseline...}}
```

## Release acceptance and offline evidence

Deployment automation does not waive [the hardening acceptance gates](UNIFIED_HARDENING_ACCEPTANCE.md).
Oracle group/permissions, actual systemd lifecycle/rollback and Miniconda/architecture
compatibility require an approved operational rehearsal. Real Dhan server acceptance
of combined Full/Ticker/50 Quote, exactly two upstream market sockets, Parquet
continuity, rollover/token refresh and peak-load freshness remain explicitly
approved live-validation gates. The workflow checks known process owners and the
original singleton lock; it cannot classify every TLS socket as market WebSocket
versus option REST. Do not claim that it verifies the two live market sockets.

Offline tests in `tests/one_command_deploy_test.py` mock SSH, sudo, systemd and
network endpoints, exercise real synthetic packaging/staging, first bootstrap,
upgrades, version mismatch, missing prerequisites, permission/config failures,
both service-start failures, health/IPC failure, market-closed validation and
rollback. Existing legacy deployment regressions remain required. No engine,
replay or signal rule is changed; the health API adds upstream state/timestamp
fields solely for operational validation.

Recorded local checks (Windows, Python 3.14.8): `python -m pytest -q`:
**251 passed, 1 skipped in 19.73 s** through the actual Git Bash
`bash deploy.sh --dry-run` entry point; **40 new orchestrator tests** passed.
`python -m compileall -q backend collectors tools/ops`, `python -m pip check`,
`python -m tests.smoke_test` and all seven Node `tests/*test.js` suites passed.
The real Linux verifier passed on WSL Ubuntu/Python 3.12.3: socket permissions,
independent subscriber/publisher restarts, active-socket protection, bounded
slow-consumer isolation and systemd syntax with synthetic paths; zero broker
imports/connections. The Windows skip is the separate Unix-socket integration;
this is not an Oracle Python 3.14 service rehearsal. Remote bootstrap, sudo,
service changes and SSH transfers were tested with mocks, never against the VPS.
The dry-run returned `STAGED_OFFLINE`, revision
`1e52a8742baa31cfdfa892c303352aab60ec5cbb`, `vps_modified=false`, and successfully
checksum-staged both artifacts locally. Later documentation/status bookkeeping
commits retain the same acceptance requirements.

## Approved finalization after baseline 1dd8611

Use the updated feature-branch HEAD containing the finalization changes; the
original 1dd8611 does not contain journald-only settings, approved journal
provisioning or the bounded cold-start worker. The ignored local files remain
outside every release archive. A verified older staged revision in the layout is
the baseline anchor, not the revision chosen for the next deployment: packaging
uses current committed HEAD and retains the older runtime.

The finalized profile uses a local SSH alias referencing the existing key,
`logging=journald`, state/replay-cache links only, and an explicitly approved
`COLLECTOR_DATA_ROOT/niftyflow/paper_journal`. The paper-journal class accepts this
absolute root and appends `YYYY-MM-DD.jsonl` observations without changing the
schema or loading/moving files from another root. Provisioning refuses a nonempty
legacy root; it creates only the approved missing directory and its `niftyflow`
parent, owner ubuntu/shared group, mode 0750. Existing directories and records
are not chmodded, rewritten or migrated.

Bootstrap has an explicit local bootstrap approval token. Deployment retains its
separate interactive `cutover:CURRENT_HEAD` approval and after-hours checks;
bootstrap approval does not authorize a service cutover. From Windows Git Bash:

```bash
cd /d/Projects/Trading/niftyflow-terminal
bash deploy.sh --bootstrap  # FIRST VPS changes: group/config/approved journal setup; collector keeps running
bash deploy.sh --preflight  # read-only, after successful bootstrap
bash deploy.sh             # full release; STOPS original collector only at approved, prevalidated cutover
```

The 120-second worker uses the configured Miniconda interpreter and only imports
the release-controller module, never the application or a broker SDK. Its probes
use local IPC/HTTP and systemd/process metadata. HTTP responses are size-bounded;
every command/HTTP timeout is clamped by the remaining deadline. The parent
enforces a hard timeout even if a response trickles or a probe fails to return.
No late success or stale heartbeat is accepted. Failed first installation also
handles absent candidate units safely: only a proven not-found/inactive/zero-PID
unit can be treated as already stopped; ambiguous process state remains a blocker.

Finalization verification through the actual Git Bash `bash deploy.sh --dry-run`:
**271 Python tests passed, 1 Windows Unix-socket skip** in 26.73 s; state
`STAGED_OFFLINE`, `vps_modified=false`, functional revision `18fce51`.
Focused deployment suites: **72 passed**. Added regressions cover
45-second cold startup, deadline expiry, stale/wrong-source rejection, remaining
I/O budgets, actual validation-worker termination, context cleanup, journald
schema, missing-unit rollback, approved journal creation, legacy-record refusal,
symlink refusal, Windows/Linux POSIX-path schema parity and append/deduplication
preservation. Compilation, pip check,
smoke, seven JS suites and real WSL Linux IPC/systemd syntax checks also passed.
Oracle inspection was read-only; actual unit installation, runtime socket/group
permissions after bootstrap, service cutover and live feed behavior remain
operational validation steps. READY for operator bootstrap is not a production
market-data readiness certification.
