"""Copy-only constituent migration. Plan first; apply a pinned exact manifest.

Never deletes sources or replaces destinations. Only closed historical sessions
are eligible; final files must be stable and held under a read-only source lease.
"""
from __future__ import annotations
import argparse
from contextlib import contextmanager
import csv
from datetime import datetime
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import stat
import sys
import tempfile
from zoneinfo import ZoneInfo

from collectors.constituent_storage import digest, discover_parts, mapping_path, partition_dir, session_day

IST = ZoneInfo('Asia/Kolkata')
MIN_AGE_SECONDS = 300
MIN_FREE_BYTES = 1024 * 1024 * 1024


def identity(path):
    s = Path(path).stat()
    return dict(dev=s.st_dev, ino=s.st_ino, size=s.st_size, mtime_ns=s.st_mtime_ns,
                mode=stat.S_IMODE(s.st_mode), uid=s.st_uid, gid=s.st_gid)


def canonical(path):
    p = Path(path).absolute()
    if p.resolve() != p or p.is_symlink():
        raise ValueError(f'Noncanonical/symlink path: {p}')
    return p


def capacity(root, required):
    ancestor=Path(root)
    while not ancestor.exists():ancestor=ancestor.parent
    if shutil.disk_usage(ancestor).free < required + MIN_FREE_BYTES:
        raise ValueError('Insufficient copy capacity plus 1GiB reserve')


def directories(parent, owner_root):
    missing=[];p=Path(parent)
    while not p.exists():missing.append(p);p=p.parent
    owner=Path(owner_root).stat()
    for p in reversed(missing):
        p.mkdir()  # Unexpected concurrent creation stops, never changes its owner.
        if os.name!='nt':
            os.chown(p,owner.st_uid,owner.st_gid)
            os.chmod(p,stat.S_IMODE(owner.st_mode))


@contextmanager
def source_lease(path):
    """Windows denies write/delete sharing; Linux checks open writer descriptors.

    Linux also holds an advisory read lock. Unreadable /proc ownership evidence
    fails closed. Closed-date + immutable final-name + before/after fingerprint
    checks are required in addition; no writer/controller configuration changes.
    """
    p = canonical(path)
    if os.name == 'nt':
        import ctypes
        from ctypes import wintypes
        import msvcrt
        kernel = ctypes.WinDLL('kernel32', use_last_error=True)
        create = kernel.CreateFileW
        create.argtypes = [wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD, wintypes.LPVOID,
                           wintypes.DWORD, wintypes.DWORD, wintypes.HANDLE]
        create.restype = wintypes.HANDLE
        handle = create(str(p), 0x80000000, 1, None, 3, 0x80, None)
        if handle == wintypes.HANDLE(-1).value:
            raise OSError(ctypes.get_last_error(), 'Source unavailable or actively open for writing')
        fd = msvcrt.open_osfhandle(handle, os.O_RDONLY | os.O_BINARY)
    elif sys.platform.startswith('linux'):
        import fcntl
        fd = os.open(p, os.O_RDONLY | os.O_NOFOLLOW)
        try:
            fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
            source_stat = os.fstat(fd)
            for process in Path('/proc').iterdir():
                if not process.name.isdigit():
                    continue
                try:
                    descriptors = list((process / 'fd').iterdir())
                    for entry in descriptors:
                        try:
                            s = entry.stat()
                            if (s.st_dev, s.st_ino) != (source_stat.st_dev, source_stat.st_ino):
                                continue
                            info = (process / 'fdinfo' / entry.name).read_text()
                            flags = int(next(x.split()[1] for x in info.splitlines() if x.startswith('flags:')), 8)
                            if flags & os.O_ACCMODE != os.O_RDONLY:
                                raise ValueError(f'Active writer: {p}')
                        except FileNotFoundError:
                            continue
                except FileNotFoundError:
                    continue
                except PermissionError as exc:
                    raise ValueError('Cannot establish complete /proc writer inventory') from exc
        except BaseException:
            os.close(fd)
            raise
    else:
        raise ValueError('Source leases require Windows or Linux')
    with os.fdopen(fd, 'rb') as source:
        yield source


def contents(path, kind):
    """Read every row for readability/count; inspect session/time without repair."""
    if kind == 'mapping':
        with Path(path).open(encoding='utf-8-sig', newline='') as source:
            reader = csv.DictReader(source)
            if not {'symbol', 'security_id', 'exchange_segment'} <= set(reader.fieldnames or []):
                raise ValueError('Mapping columns missing')
            count = sum(1 for _ in reader)
        if not count:
            raise ValueError('Empty mapping')
        return dict(rows=count, session_date=None, schema=None)
    import pyarrow.parquet as pq
    count = 0
    days = set()
    with pq.ParquetFile(path) as pf:
        schema = str(pf.schema_arrow)
        if not {'session_date', 'received_at', 'symbol', 'security_id', 'exchange_segment', 'ltp', 'volume'} <= set(pf.schema_arrow.names):
            raise ValueError('Constituent session/time columns missing')
        for batch in pf.iter_batches(batch_size=65536):
            for row in batch.to_pylist():
                day = session_day(row['session_date']).isoformat()
                at = datetime.fromisoformat(str(row['received_at']))
                if at.utcoffset() is None or at.astimezone(IST).date().isoformat() != day:
                    raise ValueError('Received timestamp/session date mismatch')
                days.add(day)
            count += len(batch)
        if count != pf.metadata.num_rows or not count or len(days) != 1:
            raise ValueError('Empty, mixed-session or inconsistent Parquet part')
    return dict(rows=count, session_date=days.pop(), schema=schema)


def inspect(path, kind):
    with source_lease(path):
        before = identity(path)
        result = contents(path, kind)
        h = digest(path)
        if identity(path) != before:
            raise ValueError('Source changed while inspecting')
    return dict(identity=before, sha256=h, **result)


def destination(root, entry):
    if entry['kind'] == 'parquet':
        return partition_dir(root, entry['day']) / Path(entry['source']).name
    if entry['day']:
        return mapping_path(root, entry['day'])
    return Path(root) / '_metadata' / 'legacy' / (entry['sha256'] + '-instrument_mapping.csv')


def verify_entry(entry, root):
    p = canonical(entry['source'])
    if inspect(p, entry['kind']) != {k:entry[k] for k in ('identity', 'sha256', 'rows', 'session_date', 'schema')}:
        raise ValueError('Source fingerprint/content changed')
    target = canonical(entry['destination'])
    if target != destination(root, entry):
        raise ValueError('Destination differs from canonical manifest mapping')
    if target.exists():
        if not target.is_file() or digest(target) != entry['sha256'] or contents(target, entry['kind'])['rows'] != entry['rows']:
            raise ValueError(f'Destination collision: {target}')
        if os.name!='nt':
            actual=identity(target)
            if any(actual[k]!=entry['identity'][k] for k in ('uid','gid','mode')):
                raise ValueError('Existing destination ownership/mode differs; never changed automatically')


def plan(source_root, destination_root, before_date, *, now=None):
    now = now or datetime.now(IST)
    cutoff = session_day(before_date)
    if cutoff > now.astimezone(IST).date():
        raise ValueError('Cutoff cannot include current/future sessions')
    source_root, destination_root = canonical(source_root), canonical(destination_root)
    if not source_root.is_dir():
        raise ValueError('Source root does not exist')
    if source_root != destination_root and (source_root.is_relative_to(destination_root) or destination_root.is_relative_to(source_root)):
        raise ValueError('Nested migration roots are ambiguous')
    candidates = set(source_root.glob('date=*/part-*.parquet'))
    candidates.update(source_root.glob('[0-9]*/[0-9]*/[0-9]*/part-*.parquet'))
    for pattern in ('instrument_mapping*.csv', '[0-9]*/[0-9]*/instrument_mapping*.csv',
                    '[0-9]*/[0-9]*/[0-9]*/instrument_mapping*.csv'):
        candidates.update(source_root.glob(pattern))
    entries, skipped, errors = [], [], []
    for p in sorted(candidates):
        try:
            canonical(p)
            kind = 'parquet' if p.suffix == '.parquet' else 'mapping'
            if kind == 'parquet':
                relative = p.relative_to(source_root)
                day = (relative.parts[0][5:] if relative.parts[0].startswith('date=')
                       else '-'.join(relative.parts[:3]))
                session_day(day)
            else:
                match = re.fullmatch(r'instrument_mapping-(\d{4}-\d{2}-\d{2})\.csv', p.name)
                if p.name != 'instrument_mapping.csv' and not match:
                    raise ValueError('Unknown mapping filename')
                day = match[1] if match else None
                if day:session_day(day)
            if day and session_day(day) >= cutoff:
                skipped.append(dict(path=str(p), reason='CURRENT_OR_AFTER_CUTOFF'));continue
            if now.timestamp() - p.stat().st_mtime < MIN_AGE_SECONDS:
                skipped.append(dict(path=str(p), reason='RECENT_OR_POTENTIALLY_ACTIVE'));continue
            e = dict(source=str(p), kind=kind, day=day, **inspect(p, kind))
            if kind == 'parquet' and e['session_date'] != day:
                raise ValueError('Partition does not match actual row date')
            e['destination'] = str(destination(destination_root, e))
            verify_entry(e, destination_root)
            entries.append(e)
        except (OSError, ValueError) as exc:
            errors.append(dict(path=str(p), reason=str(exc)))
    targets = {}
    for e in entries:
        if e['destination'] in targets and targets[e['destination']] != e['sha256']:
            errors.append(dict(path=e['destination'], reason='Conflicting planned destination'))
        targets[e['destination']] = e['sha256']
    required=sum(next(e['identity']['size'] for e in entries if e['destination']==target)
                 for target in targets if not Path(target).exists())
    try:capacity(destination_root,required)
    except ValueError as exc:errors.append(dict(path=str(destination_root),reason=str(exc)))
    return dict(version=1, mode='COPY_ONLY_SOURCES_PRESERVED', source_root=str(source_root),
                destination_root=str(destination_root), before_date=cutoff.isoformat(),
                minimum_age_seconds=MIN_AGE_SECONDS, entries=entries, skipped=skipped,
                minimum_free_bytes=MIN_FREE_BYTES,required_copy_bytes=required,
                errors=errors, status='BLOCKED' if errors else 'PLANNED')


def apply(manifest, *, emit=lambda value:None):
    if manifest.get('version') != 1 or manifest.get('status') != 'PLANNED' or manifest.get('mode') != 'COPY_ONLY_SOURCES_PRESERVED':
        raise ValueError('Unapproved/blocked manifest')
    root, source_root = canonical(manifest['destination_root']), canonical(manifest['source_root'])
    cutoff = session_day(manifest['before_date'])
    if cutoff > datetime.now(IST).date():raise ValueError('Future cutoff')
    entries = manifest['entries'];results=[]
    # All mandatory checks precede the first copy; repeat per-entry under lease.
    for e in entries:
        p = canonical(e['source'])
        if not p.is_relative_to(source_root):raise ValueError('Source outside manifest root')
        if e['day'] and session_day(e['day']) >= cutoff:raise ValueError('Date outside approved cutoff')
        if datetime.now(IST).timestamp()-p.stat().st_mtime < MIN_AGE_SECONDS:raise ValueError('Recent source')
        verify_entry(e, root)
    required={e['destination']:e['identity']['size'] for e in entries if not Path(e['destination']).exists()}
    capacity(root,sum(required.values()))
    emit(dict(phase='PREFLIGHT_PASS', entries=len(entries)))
    for e in entries:
        try:
            target = canonical(e['destination'])
            with source_lease(e['source']) as source:
                verify_entry(e, root)
                if target.exists():
                    result=dict(source=e['source'], destination=str(target), status='ALREADY_PRESENT', rows=e['rows'])
                else:
                    capacity(root,e['identity']['size'])
                    directories(target.parent,source_root)
                    canonical(target.parent)
                    fd, name = tempfile.mkstemp(prefix='.migration-', suffix='.tmp', dir=target.parent)
                    temporary = Path(name)
                    try:
                        with os.fdopen(fd, 'wb') as output:
                            for block in iter(lambda:source.read(1024*1024), b''):output.write(block)
                            if os.name!='nt':
                                os.fchown(output.fileno(),e['identity']['uid'],e['identity']['gid'])
                                os.fchmod(output.fileno(),e['identity']['mode'])
                            output.flush();os.fsync(output.fileno())
                        if digest(temporary) != e['sha256'] or contents(temporary,e['kind']) != {k:e[k] for k in ('rows','session_date','schema')}:
                            raise ValueError('Copied checksum/row/schema validation failed')
                        if identity(e['source']) != e['identity'] or digest(e['source']) != e['sha256']:
                            raise ValueError('Source changed during copy')
                        # Atomic no-clobber publication; never replace an existing file.
                        os.link(temporary, target)
                    finally:
                        temporary.unlink(missing_ok=True)  # Only this tool's exact staging file.
                    if os.name != 'nt':
                        fd=os.open(target.parent,os.O_RDONLY|os.O_DIRECTORY)
                        try:os.fsync(fd)
                        finally:os.close(fd)
                    result=dict(source=e['source'], destination=str(target), status='COPIED', rows=e['rows'])
            results.append(result);emit(result)
        except Exception as exc:
            emit(dict(phase='STOPPED', source=e['source'], reason=str(exc), completed=len(results)))
            raise
    unique = {}
    for e in entries:
        verify_entry(e, root)
        if e['kind']=='parquet':unique[(e['day'],Path(e['source']).name)]=e
    for (day,name),e in unique.items():
        visible = [p for p in discover_parts(root,day,legacy_roots=(source_root,)) if p.name==name]
        if len(visible)!=1 or digest(visible[0])!=e['sha256']:
            raise ValueError('Consumer discovery did not resolve exactly one verified part')
    report=dict(phase='VERIFIED', copied=sum(r['status']=='COPIED' for r in results),
                already_present=sum(r['status']=='ALREADY_PRESENT' for r in results),
                skipped=len(manifest['skipped']), sources_preserved=True,
                consumer_unique_parts=len(unique),consumer_selected_rows=sum(e['rows'] for e in unique.values()))
    emit(report)
    return report


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    sub=parser.add_subparsers(dest='command',required=True)
    p=sub.add_parser('plan',help='Read-only dry-run; create exact checksum/row manifest')
    p.add_argument('--source-root',type=Path,required=True);p.add_argument('--destination-root',type=Path,required=True)
    p.add_argument('--before-date',required=True);p.add_argument('--output',type=Path,required=True)
    p=sub.add_parser('apply');p.add_argument('--manifest',type=Path,required=True)
    p.add_argument('--sha256',required=True);p.add_argument('--report',type=Path,required=True)
    args=parser.parse_args()
    if args.command=='plan':
        value=plan(args.source_root,args.destination_root,args.before_date)
        with args.output.open('x',encoding='utf-8') as f:json.dump(value,f,indent=2)
        print(json.dumps(dict(status=value['status'],entries=len(value['entries']),skipped=len(value['skipped']),manifest_sha256=digest(args.output))))
        return 1 if value['errors'] else 0
    raw=args.manifest.read_bytes()
    if hashlib.sha256(raw).hexdigest()!=args.sha256:raise ValueError('Manifest checksum mismatch')
    with args.report.open('x',encoding='utf-8') as log:
        def emit(value):log.write(json.dumps(value)+'\n');log.flush();os.fsync(log.fileno())
        try:
            report=apply(json.loads(raw),emit=emit)
        except Exception as exc:
            emit(dict(phase='FAILED',reason=str(exc)));return 1
    print(json.dumps(report));return 0


if __name__=='__main__':raise SystemExit(main())
