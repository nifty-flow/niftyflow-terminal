"""Constituent paths and read-only mixed-layout discovery. No feed ownership."""
from datetime import date
import hashlib
from pathlib import Path


def session_day(value):
    day = date.fromisoformat(str(value))
    if day.isoformat() != str(value):
        raise ValueError('Expected YYYY-MM-DD session date')
    return day


def partition_dir(root, day):
    return Path(root) / session_day(day).strftime('%Y/%m/%d')


def mapping_path(root, day=None):
    return Path(root) / '_metadata' / (
        'instrument_mapping.csv' if day is None else f'instrument_mapping-{session_day(day).isoformat()}.csv')


def write_mapping(frame, root, day):
    """Preserve resolver CSV columns/values; separate metadata from quote parts."""
    target = mapping_path(root, day)
    target.parent.mkdir(parents=True, exist_ok=True)
    frame.to_csv(target, index=False)
    frame.to_csv(mapping_path(root), index=False)


def digest(path):
    result = hashlib.sha256()
    with Path(path).open('rb') as source:
        for block in iter(lambda: source.read(1024 * 1024), b''):
            result.update(block)
    return result.hexdigest()


def discover_parts(root, day, *, legacy_roots=()):
    """Prefer canonical copies; collapse only same-name, byte-identical mirrors.

    Different content under a shared part name is a collision, never silently
    discarded. Different filenames retain their multiplicity even if identical.
    """
    day = session_day(day).isoformat()
    found = {}
    for base in (Path(root), *(Path(p) for p in legacy_roots)):
        for directory in (partition_dir(base, day), base / f'date={day}'):
            for path in sorted(directory.glob('part-*.parquet')):
                if path.is_symlink() or path.resolve() != path.absolute():
                    raise ValueError('Symlink constituent part')
                previous = found.get(path.name)
                if previous is not None:
                    if previous != path and digest(previous) != digest(path):
                        raise ValueError(f'Constituent part collision: {path.name}')
                    continue
                found[path.name] = path
    return list(found.values())


def discover_mapping(root, day, *, legacy_roots=()):
    """A dated query never substitutes an undated latest-membership snapshot."""
    day = session_day(day)
    found = None
    for base in (Path(root), *(Path(p) for p in legacy_roots)):
        name = f'instrument_mapping-{day.isoformat()}.csv'
        for path in (mapping_path(base, day.isoformat()), base / name,
                     base / day.strftime('%Y/%m') / name):
            if not path.exists():
                continue
            if path.is_symlink() or path.resolve() != path.absolute():
                raise ValueError('Symlink instrument mapping')
            if found is not None and found != path and digest(found) != digest(path):
                raise ValueError('Conflicting dated instrument mappings')
            found = found or path
    return found
