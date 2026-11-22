"""Read-only SSH download of one recorded NIFTY session into the local archive."""
from __future__ import annotations

import argparse
from datetime import date
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import shlex
import shutil
import subprocess
import sys
import tarfile
import tempfile


REMOTE_SCRIPT = r'''
from datetime import date
import hashlib, json, pathlib, sys, tarfile

day = date.fromisoformat(sys.argv[1])
root_arg, mode = sys.argv[2:4]
yyyy, mm, dd = day.strftime('%Y'), day.strftime('%m'), day.strftime('%d')
candidates = [pathlib.Path(root_arg)] if root_arg != 'auto' else [
    pathlib.Path('/home/ubuntu/trading-bot/dhan-pipeline/data/dhan/nifty'),
    pathlib.Path('/home/ubuntu/trading-bot/dhan-pipeline/data/nifty'),
    pathlib.Path('/home/ubuntu/trading-bot/dhan-pipeline/truedata/data/dhan/nifty'),
    pathlib.Path('/home/ubuntu/trading-bot/data/dhan/nifty'),
]
matches = [p for p in candidates if (p/'futures_full'/yyyy/mm/dd).is_dir()]
if len(matches) != 1:
    raise SystemExit('Expected one futures_full date directory; supply --remote-root if auto discovery fails')
root = matches[0]
folders = [
    'depth_200/'+yyyy+'/'+mm+'/'+dd,
    'spot/'+yyyy+'/'+mm+'/'+dd,
    'futures_full/'+yyyy+'/'+mm+'/'+dd,
    'options_chain/'+yyyy+'/'+mm+'/'+dd,
    '_instrument_provenance/'+day.isoformat(),
    '_source_receipts/'+day.isoformat(),
    'constituents/'+yyyy+'/'+mm+'/'+dd,
    'constituents/_metadata/instrument_mapping-'+day.isoformat()+'.csv',
]
files, missing = [], []
for rel in folders:
    path = root/rel
    if not path.exists():
        missing.append(rel)
        continue
    for item in ([path] if path.is_file() else sorted(path.rglob('*'))):
        if item.is_symlink():
            raise SystemExit('Symlink in selected session archive: '+str(item))
        if not item.is_file():
            continue
        name = item.relative_to(root).as_posix()
        row = {'path':name, 'size':item.stat().st_size}
        if mode == 'manifest':
            digest = hashlib.sha256()
            with item.open('rb') as source:
                for chunk in iter(lambda: source.read(1024*1024), b''):
                    digest.update(chunk)
            row['sha256'] = digest.hexdigest()
        files.append(row)
if mode == 'manifest':
    print(json.dumps({'root':str(root), 'files':files, 'missing':missing}, separators=(',',':')))
elif mode == 'archive':
    with tarfile.open(fileobj=sys.stdout.buffer, mode='w|') as archive:
        for row in files:
            archive.add(root/row['path'], arcname=row['path'], recursive=False)
else:
    raise SystemExit('Unknown mode')
'''


def _safe_relative(name: str) -> Path:
    parts = PurePosixPath(name).parts
    if not parts or name.startswith('/') or any(p in ('', '.', '..') for p in parts):
        raise ValueError(f'Unsafe archive path: {name!r}')
    if parts[0] not in {
        'depth_200', 'spot', 'futures_full', 'options_chain',
        '_instrument_provenance', '_source_receipts', 'constituents',
    } or any(':' in p or '\\' in p for p in parts):
        raise ValueError(f'Unexpected archive path: {name!r}')
    return Path(*parts)


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open('rb') as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b''):
            digest.update(chunk)
    return digest.hexdigest()


def _ssh_args(host: str, identity_file: Path | None) -> list[str]:
    if not re.fullmatch(r'[A-Za-z0-9_.@-]+', host) or host.startswith('-'):
        raise ValueError('Use an SSH alias or user@hostname')
    args = ['ssh', '-o', 'BatchMode=yes', '-o', 'StrictHostKeyChecking=yes',
            '-o', 'ConnectTimeout=15', '-o', 'ServerAliveInterval=15',
            '-o', 'ServerAliveCountMax=3']
    if identity_file is not None:
        if not identity_file.is_file():
            raise ValueError('SSH identity file does not exist')
        args += ['-o', 'IdentitiesOnly=yes', '-i', str(identity_file)]
    return args + [host]


def download(day: str, local_root: Path, host: str, remote_root: str,
             identity_file: Path | None = None, manifest_only: bool = False) -> dict:
    date.fromisoformat(day)
    if remote_root != 'auto' and (not re.fullmatch(r'/[A-Za-z0-9_./-]+', remote_root)
                                  or '..' in PurePosixPath(remote_root).parts):
        raise ValueError('Remote root must be a safe absolute path')
    ssh = _ssh_args(host, identity_file)
    remote = lambda mode: shlex.join(['python3', '-', day, remote_root, mode])
    result = subprocess.run(ssh + [remote('manifest')], input=REMOTE_SCRIPT,
                            text=True, capture_output=True, timeout=3600)
    if result.returncode:
        raise RuntimeError(result.stderr.strip() or 'Remote manifest failed')
    manifest = json.loads(result.stdout)
    expected = {_safe_relative(row['path']).as_posix(): row for row in manifest['files']}
    if len(expected) != len(manifest['files']):
        raise ValueError('Duplicate remote archive paths')
    for required in ('futures_full', 'depth_200'):
        if not any(name.startswith(required + '/') for name in expected):
            raise ValueError(f'Remote recording lacks {required} for {day}')
    report = {'date': day, 'files': len(expected),
              'bytes': sum(row['size'] for row in expected.values()),
              'missing': manifest['missing'], 'copied': 0, 'already_present': 0}
    if manifest_only:
        return report
    local_root.mkdir(parents=True, exist_ok=True)
    for name, row in expected.items():
        target = local_root / _safe_relative(name)
        if target.exists() and (not target.is_file() or target.stat().st_size != row['size']
                                or _sha256(target) != row['sha256']):
            raise FileExistsError(f'Existing local file differs; refusing overwrite: {target}')
    if shutil.disk_usage(local_root).free < report['bytes']:
        raise OSError('Insufficient free space for verified staging copy')
    with tempfile.TemporaryDirectory(prefix='.nifty-session-', dir=local_root) as temp:
        stage = Path(temp)
        proc = subprocess.Popen(ssh + [remote('archive')], stdin=subprocess.PIPE,
                                stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        try:
            assert proc.stdin is not None and proc.stdout is not None
            proc.stdin.write(REMOTE_SCRIPT.encode('utf-8'))
            proc.stdin.close()
            seen = set()
            with tarfile.open(fileobj=proc.stdout, mode='r|') as archive:
                for member in archive:
                    rel = _safe_relative(member.name)
                    name = rel.as_posix()
                    if name not in expected or name in seen or not member.isfile():
                        raise ValueError(f'Unexpected remote archive member: {name}')
                    if member.size != expected[name]['size']:
                        raise ValueError(f'Remote file changed during transfer: {name}')
                    target = stage / rel
                    target.parent.mkdir(parents=True, exist_ok=True)
                    source = archive.extractfile(member)
                    if source is None:
                        raise ValueError(f'Unreadable remote archive member: {name}')
                    with source, target.open('wb') as output:
                        shutil.copyfileobj(source, output, 1024 * 1024)
                    if _sha256(target) != expected[name]['sha256']:
                        raise ValueError(f'SHA256 mismatch: {name}')
                    seen.add(name)
            if seen != set(expected):
                raise ValueError(f'Incomplete remote archive: {len(seen)}/{len(expected)} files')
            if proc.wait() != 0:
                raise RuntimeError(proc.stderr.read().decode(errors='replace').strip() or 'Remote archive failed')
            for name in sorted(expected):
                target = local_root / _safe_relative(name)
                if target.exists():
                    report['already_present'] += 1
                    continue
                target.parent.mkdir(parents=True, exist_ok=True)
                try:
                    os.link(stage / _safe_relative(name), target)
                    report['copied'] += 1
                except FileExistsError:
                    if _sha256(target) != expected[name]['sha256']:
                        raise
                    report['already_present'] += 1
        finally:
            if proc.poll() is None:
                proc.kill()
            proc.wait()
    return report


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--date', default='2026-11-20', help='Recorded session date (YYYY-MM-DD)')
    parser.add_argument('--local-root', type=Path,
                        default=Path(r'D:\Projects\Trading\truedata\data\dhan\nifty'))
    parser.add_argument('--host', default='ubuntu@140.245.244.224',
                        help='Existing SSH alias or user@hostname')
    parser.add_argument('--identity-file', type=Path, help='Existing private-key path; never copied')
    parser.add_argument('--remote-root', default='auto', help='NIFTY root on host, or auto')
    parser.add_argument('--manifest-only', action='store_true', help='List counts without downloading')
    args = parser.parse_args()
    try:
        report = download(args.date, args.local_root, args.host, args.remote_root,
                          args.identity_file, args.manifest_only)
    except (OSError, ValueError, RuntimeError, subprocess.TimeoutExpired) as exc:
        parser.exit(1, f'Download failed: {exc}\n')
    print(json.dumps(report, indent=2))


if __name__ == '__main__':
    main()
