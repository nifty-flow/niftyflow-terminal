#!/usr/bin/env bash
# Deploy a committed, tested release. Never run this through sudo locally.
set -Eeuo pipefail
umask 077
ROOT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
cd "$ROOT_DIR"
# Dispatch before legacy argument parsing; the legacy path below stays intact.
if git cat-file -e HEAD:requirements-unified.lock 2>/dev/null; then
  unified_python="${PYTHON_BIN:-}"
  if [[ -z "$unified_python" ]]; then
    if [[ -f .venv-unified/Scripts/python.exe ]]; then unified_python=.venv-unified/Scripts/python.exe
    elif [[ -x .venv-unified/bin/python ]]; then unified_python=.venv-unified/bin/python
    else unified_python=python3; fi
  fi
  # Mintty/MSYS can report a tty while native Windows Python sees a pipe.
  # Give interactive deployment prompts a real Windows console through winpty.
  # This only repairs transport: Python still requires a tty and exact input.
  emergency_prompt=1
  for argument in "$@"; do
    case "$argument" in
      --emergency-recovery|--emergency-recover-inactive|--emergency-resume|--emergency-rollback) emergency_prompt=1 ;;
      --dry-run|--status|--logs|--preflight|--recovery-status|--emergency-inspect|--inactive-recovery-inspect|--bootstrap) emergency_prompt=0 ;;
    esac
  done
  if [[ "$emergency_prompt" == 1 && "$OSTYPE" == msys* ]] && test -t 0; then
    if ! command -v winpty >/dev/null; then
      echo 'Interactive approval requires Git for Windows winpty; use a Windows console or repair Git installation.' >&2
      exit 1
    fi
    exec winpty "$unified_python" -m tools.ops.unified_deploy "$@"
  fi
  exec "$unified_python" -m tools.ops.unified_deploy "$@"
fi
usage() {
  cat <<'HELP'
Usage: bash deploy.sh [--dry-run]
  --dry-run  Test and package committed source without contacting the VPS.
Environment configuration:
  SSH_KEY          Explicit private key path; otherwise use the SSH agent.
  REMOTE_USER      ubuntu
  REMOTE_HOST      140.245.244.224
  REMOTE_DIR       /home/ubuntu/trading-bot/dhan-pipeline/niftyflow-terminal
  SERVICE_NAME     niftyflow
  REMOTE_PYTHON    python3 (must be Python >=3.12)
  PYTHON_BIN       Local Python; defaults to the repository virtual environment.
  HEALTH_URL       http://127.0.0.1:8090/health (evaluated on the VPS)
Requires a clean Git checkout and pinned dependencies. See docs/DEPLOYMENT.md.
HELP
}
DRY_RUN=0
case "${1:-}" in
  --help|-h) usage; exit 0 ;;
  --dry-run) DRY_RUN=1; shift ;;
  '') ;;
  *) usage >&2; exit 1 ;;
esac
[[ $# == 0 ]] || { usage >&2; exit 1; }
fail() { echo "ERROR: $*" >&2; exit 1; }
for command_name in git tar mktemp; do command -v "$command_name" >/dev/null || fail "$command_name is required"; done
[[ "$(git rev-parse --show-prefix)" == '' ]] || fail 'Script must live at the Git repository root'
[[ -z "$(git status --porcelain --untracked-files=normal)" ]] || fail 'Commit your changes and use a clean checkout before deploying'
REVISION="$(git rev-parse HEAD)"
[[ "$REVISION" =~ ^[0-9a-f]{40,64}$ ]] || fail 'Invalid Git revision'
# Refuse incomplete unified source rather than falling through to legacy packing.
if git cat-file -e HEAD:backend/local_adapter.py 2>/dev/null || git cat-file -e HEAD:requirements-unified.lock 2>/dev/null; then
  fail 'Incomplete unified infrastructure revision: legacy deploy.sh is forbidden.'
fi
# Explicit committed-source allowlist; .gitignore is not a deployment filter.
SOURCE_FILES=()
while IFS= read -r -d '' entry; do
  mode="${entry%% *}"
  path="${entry#*$'\t'}"
  case "$path" in
    */data/*|*/state/*|*/logs/*|*/secrets/*|*/credentials/*|*/reports/generated/*|*/__pycache__/*) continue ;;
  esac
  case "$path" in
    backend/*.py|backend/requirements.txt|frontend/*.html|frontend/*.js|frontend/*.css|frontend/*.svg|frontend/*.png|frontend/*.webp|tests/*.py|tests/*.js|tools/*.py|docs/*.md|README.md|AGENTS.md|VERSION|pytest.ini|requirements-dev.txt|requirements-replay.txt|requirements-deploy.lock|run.sh|run_replay.sh|deploy.sh)
      [[ "$mode" == 100644 || "$mode" == 100755 ]] || fail "Refusing non-regular source: $path"
      SOURCE_FILES+=("$path") ;;
  esac
done < <(git ls-tree -rz HEAD)
for required in backend/app.py frontend/index.html VERSION requirements-deploy.lock pytest.ini; do
  found=0
  for path in "${SOURCE_FILES[@]}"; do [[ "$path" != "$required" ]] || found=1; done
  [[ $found == 1 ]] || fail "Missing committed deployment input: $required"
done
PYTHON_BIN="${PYTHON_BIN:-}"
if [[ -z "$PYTHON_BIN" ]]; then
  if [[ -x "$ROOT_DIR/.venv/bin/python" ]]; then PYTHON_BIN="$ROOT_DIR/.venv/bin/python"
  elif [[ -f "$ROOT_DIR/.venv/Scripts/python.exe" ]]; then PYTHON_BIN="$ROOT_DIR/.venv/Scripts/python.exe"
  else PYTHON_BIN=python3; fi
fi
command -v "$PYTHON_BIN" >/dev/null || fail 'Set PYTHON_BIN to your test-environment Python'
"$PYTHON_BIN" - requirements-deploy.lock <<'VERIFY_LOCK'
import sys
from importlib.metadata import version
if sys.version_info < (3, 12):
    raise SystemExit('Deployment environment requires Python >=3.12')
for line in open(sys.argv[1], encoding='utf-8'):
    line = line.strip()
    if not line or line.startswith('#'):
        continue
    name, expected = line.split('==')
    actual = version(name)
    if actual != expected:
        raise SystemExit(f'{name}: expected {expected}, found {actual}; install requirements-deploy.lock')
VERIFY_LOCK
"$PYTHON_BIN" -m pytest -q
"$PYTHON_BIN" -m tests.smoke_test
"$PYTHON_BIN" -m compileall -q backend tests tools
command -v node >/dev/null || fail 'Node.js is required for chart regression checks'
for test_file in tests/*_test.js; do node "$test_file"; done
[[ "$(git rev-parse HEAD)" == "$REVISION" && -z "$(git status --porcelain --untracked-files=normal)" ]] || fail 'Source changed during verification'
TMP_DIR="$(mktemp -d)"
cleanup() {
  rm -f -- "$TMP_DIR/source.tar"
  rmdir -- "$TMP_DIR" 2>/dev/null || true
}
trap cleanup EXIT
git archive --format=tar "$REVISION" "${SOURCE_FILES[@]}" > "$TMP_DIR/source.tar"
echo "Validated and packaged revision $REVISION (${#SOURCE_FILES[@]} source files)"
if [[ $DRY_RUN == 1 ]]; then echo 'Dry run complete; no VPS connection made.'; exit 0; fi
REMOTE_USER="${REMOTE_USER:-ubuntu}"
REMOTE_HOST="${REMOTE_HOST:-140.245.244.224}"
REMOTE_DIR="${REMOTE_DIR:-/home/ubuntu/trading-bot/dhan-pipeline/niftyflow-terminal}"
SERVICE_NAME="${SERVICE_NAME:-niftyflow}"
REMOTE_PYTHON="${REMOTE_PYTHON:-python3}"
HEALTH_URL="${HEALTH_URL:-http://127.0.0.1:8090/health}"
[[ "$REMOTE_USER" =~ ^[a-zA-Z0-9_-]+$ && "$REMOTE_HOST" =~ ^[a-zA-Z0-9.-]+$ ]] || fail 'Invalid SSH destination'
[[ "$REMOTE_DIR" =~ ^/[a-zA-Z0-9_./-]+$ && "$REMOTE_DIR" != / && "$REMOTE_DIR" != */ && "$REMOTE_DIR" != *'/../'* && "$REMOTE_DIR" != */.. && "$REMOTE_DIR" != */. && "$REMOTE_DIR" != *'/./'* ]] || fail 'REMOTE_DIR must be a safe absolute application path'
[[ "$SERVICE_NAME" =~ ^[a-zA-Z0-9_.@-]+$ && "$SERVICE_NAME" != -* ]] || fail 'Invalid service name'
[[ "$REMOTE_PYTHON" =~ ^[a-zA-Z0-9_./-]+$ && "$REMOTE_PYTHON" != -* ]] || fail 'Invalid remote Python command'
[[ "$HEALTH_URL" =~ ^http://127\.0\.0\.1:[0-9]+/health$ ]] || fail 'HEALTH_URL must target the VPS loopback /health endpoint'
for command_name in ssh scp; do command -v "$command_name" >/dev/null || fail "$command_name is required"; done
SSH_OPTS=(-o BatchMode=yes -o StrictHostKeyChecking=yes -o ConnectTimeout=15 -o ServerAliveInterval=15 -o ServerAliveCountMax=3)
if [[ -n "${SSH_KEY:-}" ]]; then
  key="$SSH_KEY"
  if command -v cygpath >/dev/null; then key="$(cygpath -u "$key")"; fi
  [[ -f "$key" ]] || fail 'SSH_KEY does not exist'
  SSH_OPTS+=(-i "$key" -o IdentitiesOnly=yes)
fi
SSH_TARGET="$REMOTE_USER@$REMOTE_HOST"
RELEASE_ID="$(date -u +%Y%m%dT%H%M%SZ)-${REVISION:0:12}-$$"
RELEASES_DIR="${REMOTE_DIR}.releases"
RELEASE_DIR="$RELEASES_DIR/$RELEASE_ID"
# All interpolated remote command arguments above are restricted to safe characters.
ssh "${SSH_OPTS[@]}" "$SSH_TARGET" "bash -s -- $REMOTE_DIR $RELEASES_DIR $RELEASE_ID $SERVICE_NAME $REMOTE_PYTHON" <<'PREFLIGHT'
set -Eeuo pipefail
umask 077
app=$1; releases=$2; id=$3; service=$4; python=$5
for tool in tar flock readlink systemctl; do command -v "$tool" >/dev/null; done
command -v "$python" >/dev/null
"$python" -c 'import sys; assert sys.version_info >= (3,12), "VPS needs Python >=3.12; set REMOTE_PYTHON"'
[[ -d "$app" && -f "$app/.env" ]] || { echo 'Existing application directory and .env are required' >&2; exit 1; }
sudo -n systemctl is-active --quiet "$service"
[[ "$(sudo -n systemctl show "$service" -p WorkingDirectory --value)" == "$app" ]] || { echo 'Service WorkingDirectory must match REMOTE_DIR' >&2; exit 1; }
[[ "$(sudo -n systemctl show "$service" -p User --value)" == "$(id -un)" ]] || { echo 'SSH user must match the service user' >&2; exit 1; }
[[ ! -L "$releases" ]] || { echo 'Release storage must not be a symlink' >&2; exit 1; }
mkdir -p -- "$releases"
mkdir -- "$releases/$id"
PREFLIGHT
scp "${SSH_OPTS[@]}" "$TMP_DIR/source.tar" "$SSH_TARGET:$RELEASE_DIR/source.tar"
ssh "${SSH_OPTS[@]}" "$SSH_TARGET" "bash -s -- $REMOTE_DIR $RELEASES_DIR $RELEASE_ID $SERVICE_NAME $REMOTE_PYTHON $HEALTH_URL $REVISION" <<'DEPLOY_RELEASE'
set -Eeuo pipefail
umask 077
app=$1; releases=$2; id=$3; service=$4; python=$5; health_url=$6; revision=$7
release="$releases/$id"
exec 9>"$releases/deploy.lock"
flock -n 9 || { echo 'Another deployment is in progress' >&2; exit 1; }
old_target="$(readlink -f "$app")"
rollback_needed=0
health() {
  local target=$1
  for attempt in {1..30}; do
    if sudo -n systemctl is-active --quiet "$service"; then
      pid="$(sudo -n systemctl show "$service" -p MainPID --value)"
      if [[ "$pid" != 0 && "$(readlink -f "/proc/$pid/cwd")" == "$target" ]] && "$python" - "$health_url" <<'CHECK_HEALTH'
import json, sys, urllib.request
with urllib.request.urlopen(sys.argv[1], timeout=2) as response:
    payload = json.load(response)
    if response.status != 200 or not isinstance(payload, dict) or not payload:
        raise SystemExit(1)
CHECK_HEALTH
      then return 0; fi
    fi
    sleep 2
  done
  return 1
}
rollback() {
  status=$1
  trap - ERR INT TERM HUP
  set +e
  if [[ $rollback_needed == 1 ]]; then
    echo 'Activation failed; restoring the previous installation.' >&2
    if [[ -L "$app" || ! -e "$app" ]]; then
      link="$app.rollback-$id"
      ln -s -- "$old_target" "$link" && mv -Tf -- "$link" "$app"
    fi
    sudo -n systemctl restart "$service"
    if health "$old_target"; then echo 'Previous installation restored and healthy.' >&2
    else echo 'ROLLBACK HEALTH CHECK FAILED: inspect the service manually.' >&2; fi
  else echo 'Preparation failed; active installation was not changed.' >&2; fi
  exit "${status:-1}"
}
trap 'rollback $?' ERR
trap 'rollback 130' INT
trap 'rollback 143' TERM
trap 'rollback 129' HUP
tar -xf "$release/source.tar" -C "$release" --no-same-owner
rm -f -- "$release/source.tar"
cd "$release"
"$python" -m venv .venv
.venv/bin/python -m pip install --disable-pip-version-check --no-deps -r requirements-deploy.lock
.venv/bin/python -m pip check
.venv/bin/python -m pytest -q
.venv/bin/python -m tests.smoke_test
.venv/bin/python -m compileall -q backend tests tools
printf '%s\n' "$revision" > DEPLOYED_REVISION
# BASE_DIR.parent/data must still point to the original parent data directory.
parent_data="$(dirname -- "$app")/data"
if [[ -e "$releases/data" || -L "$releases/data" ]]; then
  [[ "$(readlink -m "$releases/data")" == "$(readlink -m "$parent_data")" ]]
else ln -s -- "$parent_data" "$releases/data"; fi
[[ -f "$app/.env" ]]
# Relative runtime symlinks cannot safely survive the first directory migration.
if [[ ! -L "$app" ]]; then
  for entry in .env state replay_cache logs data replay_runs replay_comparisons phase9_inventory phase9_research reports/generated; do
    if [[ -L "$app/$entry" && "$(readlink "$app/$entry")" != /* ]]; then
      echo "Relative runtime symlink requires an absolute target before deployment: $entry" >&2
      exit 1
    fi
  done
fi
rollback_needed=1
sudo -n systemctl stop "$service"
if [[ ! -L "$app" ]]; then
  legacy="$releases/legacy-$id"
  mv -T -- "$app" "$legacy"
  old_target="$legacy"
fi
# Runtime directories are shared; retained installations must never be pruned blindly.
for directory in state replay_cache logs data replay_runs replay_comparisons phase9_inventory phase9_research reports/generated; do
  target="$(readlink -m "$old_target/$directory")"
  mkdir -p -- "$target"
  mkdir -p -- "$(dirname -- "$release/$directory")"
  ln -s -- "$target" "$release/$directory"
done
ln -s -- "$(readlink -f "$old_target/.env")" "$release/.env"
link="$app.next-$id"
ln -s -- "$release" "$link"
mv -Tf -- "$link" "$app"
sudo -n systemctl start "$service"
health "$release"
rollback_needed=0
trap - ERR INT TERM HUP
echo "Deployment healthy: $revision"
echo "Previous installation retained: $old_target"
DEPLOY_RELEASE
echo "Deployment complete: $REVISION"
