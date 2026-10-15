"""Exercise deployment packaging and refusal paths without any VPS connection."""
import os
from pathlib import Path
import shutil
import subprocess
import tarfile

import pytest

ROOT = Path(__file__).resolve().parents[1]
BASH = ('C:/Program Files/Git/bin/bash.exe' if os.name == 'nt' and Path('C:/Program Files/Git/bin/bash.exe').exists() else shutil.which('bash'))
GIT = shutil.which('git') or ('C:/Program Files/Git/cmd/git.exe' if os.name == 'nt' else None)
pytestmark = pytest.mark.skipif(not BASH or not GIT, reason='Bash and Git are required')


def checked(args, cwd):
    return subprocess.run(args, cwd=cwd, check=True, capture_output=True, text=True)


@pytest.fixture
def checkout(tmp_path):
    repo = tmp_path / 'repo'
    repo.mkdir()
    checked([GIT, 'init'], repo)
    files = {
        'deploy.sh': (ROOT / 'deploy.sh').read_text(encoding='utf-8'),
        'backend/app.py': '# synthetic application fixture\n',
        'frontend/index.html': '<html></html>\n',
        'VERSION': 'synthetic-test\n',
        'requirements-deploy.lock': 'synthetic==1.0\n',
        'pytest.ini': '[pytest]\n',
        'tests/example_test.js': '// synthetic check\n',
        '.env': 'SYNTHETIC_ONLY=yes\n',
        'credentials.key': 'synthetic-key-not-a-real-credential\n',
        'data/day.parquet': 'synthetic-non-parquet\n',
        'state/checkpoint.json': '{}\n',
        'backend/state/private.py': '# excluded runtime fixture\n',
        'reports/generated/report.md': '# excluded report\n',
    }
    for name, text in files.items():
        path = repo / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding='utf-8', newline='\n')
    checked([GIT, 'add', '.'], repo)
    checked([GIT, '-c', 'user.name=Deployment Test', '-c', 'user.email=test@example.invalid',
             '-c', 'commit.gpgsign=false', 'commit', '-m', 'Synthetic deployment fixture'], repo)
    binaries = tmp_path / 'bin'
    binaries.mkdir()
    git_path = Path(GIT).as_posix()
    stubs = {
        'git': '#!/usr/bin/env bash\nif [[ "$1" == archive ]]; then\n'
               f'  "{git_path}" "$@" | tee "$ARCHIVE_COPY"\n'
               f'else exec "{git_path}" "$@"; fi\n',
        'fake-python': '#!/usr/bin/env bash\nif [[ "@{FAIL_TESTS:-0}" == 1 && "$*" == *"-m pytest"* ]]; then exit 9; fi\nexit 0\n',
        'node': '#!/usr/bin/env bash\nexit 0\n',
        'ssh': '#!/usr/bin/env bash\necho called >> "$NETWORK_LOG"\nexit 88\n',
        'scp': '#!/usr/bin/env bash\necho scp-called >> "$NETWORK_LOG"\nexit 89\n',
    }
    for name, text in stubs.items():
        path = binaries / name
        path.write_text(text.replace('@{', '$' + '{'), encoding='utf-8', newline='\n')
        path.chmod(0o755)
    env = dict(os.environ, PATH=str(binaries) + os.pathsep + os.environ['PATH'],
               PYTHON_BIN=(binaries / 'fake-python').as_posix(),
               ARCHIVE_COPY=(tmp_path / 'copied.tar').as_posix(),
               NETWORK_LOG=(tmp_path / 'network.log').as_posix(),
               TEST_BIN=binaries.as_posix(), REMOTE_HOST='127.0.0.1')
    return repo, env, tmp_path


def invoke(checkout, *args, **changes):
    repo, env, tmp_path = checkout
    env = dict(env, **changes)
    harness = 'if command -v cygpath >/dev/null; then TEST_BIN="$(cygpath -u "$TEST_BIN")"; fi; export TEST_BIN; export PATH="$TEST_BIN:$PATH"; hash -r; ssh() { "$TEST_BIN/ssh" "$@"; }; scp() { "$TEST_BIN/scp" "$@"; }; export -f ssh scp; exec bash "$@"'
    return subprocess.run([BASH, '-c', harness, 'test-deploy', (repo / 'deploy.sh').as_posix(), *args],
                          cwd=tmp_path, env=env, capture_output=True, text=True)


def test_dry_run_packages_only_allowed_committed_source(checkout):
    result = invoke(checkout, '--dry-run')
    assert result.returncode == 0, result.stdout + result.stderr
    repo, env, tmp = checkout
    with tarfile.open(tmp / 'copied.tar') as archive:
        names = set(archive.getnames())
    assert {'deploy.sh', 'backend/app.py', 'frontend/index.html', 'VERSION'} <= names
    assert not names & {'.env', 'credentials.key', 'data/day.parquet', 'state/checkpoint.json',
                        'backend/state/private.py', 'reports/generated/report.md'}
    assert not (tmp / 'network.log').exists()
    assert 'no VPS connection' in result.stdout


def test_dirty_checkout_is_rejected_before_network(checkout):
    repo, env, tmp = checkout
    (repo / 'VERSION').write_text('changed\n', encoding='utf-8')
    result = invoke(checkout, '--dry-run')
    assert result.returncode != 0
    assert 'clean checkout' in result.stderr
    assert not (tmp / 'network.log').exists()


def test_test_failure_prevents_upload(checkout):
    result = invoke(checkout, FAIL_TESTS='1')
    assert result.returncode != 0
    assert not (checkout[2] / 'network.log').exists()


def test_remote_shell_injection_is_rejected(checkout):
    result = invoke(checkout, REMOTE_DIR='/tmp/app;touch_marker')
    assert result.returncode != 0
    assert 'safe absolute' in result.stderr
    assert not (checkout[2] / 'network.log').exists()


def test_remote_preflight_failure_prevents_transfer(checkout):
    result = invoke(checkout)
    assert result.returncode == 88
    assert (checkout[2] / 'network.log').read_text().strip() == 'called'


def test_help_does_not_require_a_checkout_or_network(tmp_path):
    result = subprocess.run([BASH, (ROOT / 'deploy.sh').as_posix(), '--help'],
                            cwd=tmp_path, capture_output=True, text=True)
    assert result.returncode == 0
    assert '--dry-run' in result.stdout


def rollback_probe(tmp_path, *, active, healthy):
    # Execute the real rollback function with every filesystem/service operation mocked.
    script = (ROOT / 'deploy.sh').read_text(encoding='utf-8')
    remote = script.split("<<'DEPLOY_RELEASE'\n", 1)[1].split('\nDEPLOY_RELEASE', 1)[0]
    definitions = remote[remote.index('health() {'):remote.index("trap 'rollback $?' ERR")]
    log = tmp_path / 'rollback.log'
    harness = definitions + '\n' + r'''
app="$PROBE_APP"
old_target=/synthetic/previous
id=synthetic-test
service=synthetic-service
rollback_needed="$PROBE_ACTIVE"
ln() { printf 'ln %s\n' "$*" >> "$PROBE_LOG"; }
mv() { printf 'mv %s\n' "$*" >> "$PROBE_LOG"; }
sudo() { printf 'sudo %s\n' "$*" >> "$PROBE_LOG"; }
health() { return "$PROBE_HEALTH_STATUS"; }
rollback 7
'''
    env = dict(os.environ, PROBE_APP=(tmp_path / 'missing-active-link').as_posix(),
               PROBE_LOG=log.as_posix(), PROBE_ACTIVE=str(int(active)),
               PROBE_HEALTH_STATUS='0' if healthy else '1')
    result = subprocess.run([BASH, '-c', harness], cwd=tmp_path, env=env,
                            capture_output=True, text=True)
    return result, log.read_text() if log.exists() else ''


def test_activation_error_restores_target_and_restarts_previous_service(tmp_path):
    result, actions = rollback_probe(tmp_path, active=True, healthy=True)
    assert result.returncode == 7
    assert 'ln -s -- /synthetic/previous' in actions
    assert 'mv -Tf --' in actions
    assert 'systemctl restart' in actions
    assert 'restored and healthy' in result.stderr


def test_preparation_error_leaves_active_installation_untouched(tmp_path):
    result, actions = rollback_probe(tmp_path, active=False, healthy=True)
    assert result.returncode == 7
    assert actions == ''
    assert 'active installation was not changed' in result.stderr


def test_rollback_health_failure_is_reported(tmp_path):
    result, actions = rollback_probe(tmp_path, active=True, healthy=False)
    assert result.returncode == 7
    assert 'ROLLBACK HEALTH CHECK FAILED' in result.stderr
