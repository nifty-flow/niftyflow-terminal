# Unified collector + terminal deployment

This is the current operator entry point for the unified implementation branch. Read [CURRENT_STATUS](CURRENT_STATUS.md) for the source baseline, last observed installation and evidence date. A successful test run or an active unit alone is not live verification.

## Ordinary workflow

Use a clean committed checkout of the reviewed unified revision, with the existing ignored `.env.deploy` JSON configuration, trusted SSH configuration and protected Oracle settings already provisioned. Use the isolated `.venv-unified` development environment and the pinned `requirements-unified-dev.txt` / `requirements-unified.lock` dependencies; local Git/Bash/OpenSSH and Node.js are required. The existing Oracle controller uses `/home/ubuntu/miniconda/bin/python` 3.14 and builds separate role environments. Do not apply the legacy Python/service/environment assumptions archived below.

From the repository in Windows Git Bash (or a configured Bash environment):

```bash
bash deploy.sh
```

The same existing controller tests and packages immutable committed code, checks service/process ownership and the original singleton lock, stages both roles with checksums/Linux IPC/systemd validation, then requests one fresh revision-specific approval before service changes. Existing data, credentials, separate environments, failed journals and rollback snapshots are preserved.

Prefer after-hours maintenance. Type exactly the displayed `cutover:<full revision> <fresh nonce>` approval. During collection hours, the existing explicit warning and additional `INTERRUPT-LIVE` acknowledgement are mandatory; they authorize an interruption and its recorded data gap. Do not bypass that protection or add another deployment mode.

The controller gracefully stops services, checks writer completion and lock/process/socket release, starts one collector and one local terminal, and validates startup. Unrelated TLS alone is not proof of Dhan ownership; ambiguous acquisition ownership still blocks activation. On failure it retains evidence and restores a safe baseline. A failed/unverified or known-broken collector can remain inactive after rollback; do not manually restart it. The ordinary command already handles a supported inactive-collector/completed degraded-rollback baseline after fresh validation and approval.

## Services and result meanings

| Component | Unified service |
|---|---|
| Sole upstream Dhan acquisition, IPC publisher and collector writers | `dhan-unified-collector.service` |
| Credential-free IPC consumer, analytical engines, API and UI | `niftyflow-local.service` |

`dhan-collector.service`, `niftyflow.service` and `nifty-constituents-collector.service` are legacy rollback references, not additional services to start. Exact active/installed state belongs in CURRENT_STATUS with an evidence date.

- `DEPLOYED_AWAITING_LIVE_VALIDATION`: after-hours installation/startup checks passed; real market packets have not been certified.
- `DEPLOYED_LIVE_VERIFIED`: that transaction passed strict live acceptance: fresh paired depth, futures/spot, constituent coverage, clean IPC/continuity/latency and new readable Parquet writes. It is not a permanent health guarantee or strategy validation.
- Failure/rollback states: inspect the exact retained journal and acceptance evidence. Do not infer successful collection or automatically retry a cutover from a generic last error.

For diagnostics, `bash deploy.sh --status` and `bash deploy.sh --logs` are read-only. `bash deploy.sh --dry-run` runs local checks/packaging without contacting Oracle. None is a different installation workflow. Do not use a rollback/bootstrap/emergency command as an ordinary recovery shortcut.

Detailed controller background is in [ordinary installation and IPC](ORDINARY_INSTALLATION_AND_IPC.md) and [one-command deployment](ONE_COMMAND_DEPLOYMENT.md). Their dated provisioning/candidate examples and incident reports are historical evidence, not permission to reprovision an existing host or a statement of current installed status. This documentation change authorizes no deployment or VPS modification.

## Archived single-service procedure (superseded)

<details>
<summary>Legacy procedure and release-time verification record — do not execute for unified production</summary>

The following original material is retained for history. Its `niftyflow` service, `.venv`, `REMOTE_DIR`, `SSH_KEY`/`REMOTE_PYTHON` overrides, symlink activation and automatic-restart assumptions do not describe the unified dispatcher above. Its test counts and verification statements are release-time observations, not the current checkpoint.

# Local deployment to Oracle VPS

Run deploy.sh from Git Bash or WSL. The script anchors itself to its own repository, so your current directory does not select the upload source. It deploys a clean, committed revision only. It does not deploy uncommitted edits.

## Prerequisites

- Local Git, Bash, tar, SSH/scp, Node.js, and Python 3.12 or newer.
- Local test environment matching requirements-deploy.lock. The pinned versions were taken from the validated development environment. The lock includes test dependencies; optional uvloop is not installed by this lock.
- VPS Python 3.12 or newer with venv support, internet access for pinned packages, GNU utilities, and flock.
- Existing niftyflow service running as the SSH user, with WorkingDirectory equal to REMOTE_DIR, and its existing .env file. Passwordless sudo must allow the service checks, stop, start, and restart commands.
- Trusted SSH host key already recorded in known_hosts. Establish trust using your normal SSH workflow and verify the host fingerprint. The script does not disable host-key verification.

## Run

After reviewing and committing your changes, prepare the local environment if needed:

~~~bash
./.venv/Scripts/python.exe -m pip install --no-deps -r requirements-deploy.lock
bash deploy.sh --dry-run
SSH_KEY="/c/Users/OMEN/.ssh/id_oracle.key" bash deploy.sh
~~~

On Linux/WSL use .venv/bin/python instead. An SSH agent may be used by omitting SSH_KEY. The script never discovers other users' keys, changes key permissions, or copies a private key. If remote python3 is older, select an already installed compatible interpreter with REMOTE_PYTHON=python3.12. It does not install or upgrade the VPS operating system.

Defaults target ubuntu@140.245.244.224 and /home/ubuntu/trading-bot/dhan-pipeline/niftyflow-terminal, service niftyflow, and http://127.0.0.1:8090/health. Environment variables shown by bash deploy.sh --help override these values. Remote paths must be absolute and contain only letters, digits, underscore, dot, slash, and hyphen.

## Deployment behavior

1. Require a clean Git checkout, verify the pinned local package versions, and run Python tests, the offline smoke test, compilation, and JavaScript checks.
2. Archive only committed allowlisted source files. Credentials, .env, runtime state, archives, generated reports, Git metadata, and virtual environments are excluded even if accidentally tracked. Source symlinks are rejected.
3. Check remote prerequisites and upload into a new sibling release directory. Acquire a deployment lock. Build a new virtual environment with exact package versions and --no-deps, then run pip check and Python regression checks. The active source and environment are untouched during preparation.
4. Preserve the default parent data path. Stop the service only after validation. On the first deployment, retain the old installation as a legacy directory; switch REMOTE_DIR to a symlink to the new release. Later activations replace that symlink atomically. No systemd unit is rewritten.
5. Link the existing .env and runtime directories into the release. State, replay caches, logs, data, replay outputs, and reports/generated remain shared. Relative runtime symlinks in a legacy real directory must be converted to absolute targets before its first migration; the script refuses that unsafe migration.
6. Start the service and require an active process with its working directory in the new release plus a nonempty JSON HTTP 200 health response. This checks application availability, not broker connectivity or strategy quality. The polling budget is roughly two minutes.
7. On an activation error or handled interruption, restore the previous target, restart it, and verify health. A failed rollback is reported explicitly. Preparation failures do not change the active installation.

Releases and legacy runtime storage are retained. Do not delete them blindly: active runtime symlinks may refer to the original legacy installation. No historical datasets are pruned or rewritten by deployment. Rollback restores code and environment, not runtime writes made after activation; this workflow does not perform schema migrations. SIGKILL, power loss, or a host crash cannot be handled by a shell trap and may require manual recovery.

## Review boundary

This script is for you to execute when deployment is intended. Development and tests do not contact the VPS. Before the first real deployment, confirm the actual service paths, user, Python version, and sudo permissions match these assumptions. The first migration and rollback require real-VPS verification; local mock tests cannot establish those external facts.

## Local verification

- .venv/Scripts/python.exe -m pytest -q: 154 passed in 10.97s, including nine deployment packaging/refusal/rollback tests.
- .venv/Scripts/python.exe -m compileall -q backend tests tools: exit 0.
- Six JavaScript regression checks: PASS.
- bash -n deploy.sh and bash deploy.sh --help: PASS.
- The script’s exact package-version check: PASS against the local environment.

Deployment tests now explicitly intercept SSH/scp and use a loopback-only fallback. During the initial harness setup, Git Bash selected the real SSH binary and an authentication attempt to the VPS failed; no remote commands were executed. No deployment or VPS service operation was performed. Full Linux release migration remains untested against the actual VPS.

</details>
