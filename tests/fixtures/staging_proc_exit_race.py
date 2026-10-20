"""Sanitized read-only reproduction on Oracle, 2026-10-19 (no market data).

The original controller discarded stderr. This is the retained command's
reproduced failure, not a recovered original traceback.
"""
ATTEMPT = 'df9d93177d78522248cca84b4039ab481e029aed-40b5062f49e7429e'
ROOT = '/home/ubuntu/trading-bot/unified-staging/' + ATTEMPT
COMMAND = ['/home/ubuntu/miniconda/bin/python', ROOT + '/collector/tools/ops/unified_linux_verify.py']
EXIT_CODE = 1
STDERR = (
    'unified_linux_verify.py: main -> until(exited) -> exited\n'
    "return not info.exists() or info.read_text().split(') ')[1].split()[0]=='Z'\n"
    "FileNotFoundError: [Errno 2] No such file or directory: '/proc/262569/stat'\n"
)
RETAINED = dict(status='FAILED_STAGING',used=False,transaction_exists=False,
                first_linux_report='PASS',rendered_systemd_recheck_exit=0,
                protected_state_unchanged=True)
