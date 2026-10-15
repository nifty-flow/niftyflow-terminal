# Unified One-Command Deployment V1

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
* Existing state, replay_cache and logs directories, and the three explicit
  terminal journal/data/AMT-trail paths. These must already exist and be readable
  and writable by ubuntu with the shared feed group. No data migration occurs.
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

Bootstrap creates the system group if missing, adds ubuntu, installs root-owned
non-secret deployment settings/layout plus a group-readable credential-free
terminal environment, and prepares staging. Systemd creates the runtime directory
on collector start. Bootstrap does not stop/start/enable services, read credentials,
overwrite an existing protected configuration directory, or deploy an application.
Remove the bootstrap approval afterwards. A partial bootstrap fails closed and
requires operator inspection; there is no delete/retry fallback.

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

Deployment runs the same local tests and packaging, requests approval, performs
read-only preflight, uploads both artifacts, validates manifest revisions and
checksums, stages both roles and creates isolated environments. It runs real Linux
Unix-socket acceptance and validates rendered systemd syntax. All of this occurs
while the previous collector keeps running. A host lock serializes transactions.

At the prompt type `cutover:FULL_40_CHARACTER_REVISION`. For an approved unattended
maintenance window, put that exact string in `maintenance_approval` or export
`NIFTYFLOW_DEPLOY_APPROVAL`. Approval is action/revision-specific; a cutover approval
cannot authorize rollback or a different release. Automatic transitions are refused
on weekdays 09:15–15:40 IST, including a fresh check immediately before cutover.
There is no `--force` bypass. Remove stored approval after the approved operation.

The transaction snapshots all five active/enabled states and both unified unit
files. It supports first cutover from the active original collector with inactive
terminal/constituents, and upgrades from exactly the two active unified services.
It refuses simultaneous legacy/unified owners or unknown standalone collector
processes. All previous consumers are confirmed stopped before units are changed.
New units use distinct venvs, ubuntu/niftyflow-feed, local terminal mode and
ordering without Requires/PartOf/BindsTo lifecycle coupling. Old units are disabled
and new units enabled so reboot cannot launch the original collector alongside
the unified collector. Exact enabled and active baselines are restored on rollback.
Existing candidate unit drop-ins, unexpected fragments or masked/static units
are blockers requiring explicit operator review.

Validation checks effective interpreter/workdir/user/group/order, positive PIDs
with the correct process working directories, an IPC hello under the real service
identity, socket owner/group/mode 0660, a control heartbeat no older than 2,500 ms,
local `/health`, browser HTML and `/api/market-state`, `/api/amt-context`, `/api/events`.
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
states, reloads systemd, and restores exactly the original active baseline. A
previously inactive `niftyflow.service` remains inactive on first-cutover rollback.
Upgrade rollback restarts the previous unified collector and terminal from their
retained environments. It never restores data from an old archive or deletes new
data. Original credentials, lock inode, holidays, Parquet and persistent state are
not overwritten.

Collector start, terminal start, configuration install or health failure triggers
the same rollback automatically and exits nonzero. If a candidate cannot stop,
another collector is not started. If the process/SSH session is interrupted,
inspect `--status`; CUTOVER_PENDING / FAILED_SEE_TRANSACTION blocks new deployment
and selects that transaction for explicitly approved rollback. A journal and state
file retain the previous configuration. There is no hidden fallback, pruning or
automatic retry of a partially staged revision. Retained staging collisions fail
closed; inspect the failed attempt instead of deleting it automatically.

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
