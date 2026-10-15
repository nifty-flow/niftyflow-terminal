#!/usr/bin/env python3
"""Phase 9 metadata-first NIFTY recorder inventory. Never reads depth rows by default.

Eligibility is FILE-LEVEL only, not packet continuity, paired depth, or trading fitness.
"""
from __future__ import annotations
import argparse, csv, json, re
from collections import defaultdict
from datetime import date, datetime, timedelta
from pathlib import Path

KINDS = {'depth_200': 'depth200_', 'futures_full': 'futures_', 'spot': 'spot_'}
DATE_RE = re.compile(r'^\d{4}-\d{2}-\d{2}$')


def discover(root, kind, start=None, end=None):
    base = root / kind
    if not base.exists(): return {}
    found = defaultdict(list)
    # Filename/pattern-only walk: no parquet decode. Ignore stray directories.
    for p in base.rglob(KINDS[kind] + '*.parquet'):
        try:
            y, m, d = p.relative_to(base).parts[:3]
            day = date(int(y), int(m), int(d)).isoformat()
        except (ValueError, IndexError): continue
        if (start and day < start) or (end and day > end): continue
        found[day].append(p)
    return found


def metadata(files, parquet_module):
    total_bytes, rows, errors, schema_names = 0, 0, [], set()
    for path in files:
        try:
            total_bytes += path.stat().st_size
            if parquet_module:
                pf = parquet_module.ParquetFile(path)
                rows += pf.metadata.num_rows
                schema_names.update(pf.schema_arrow.names)
        except Exception as e:
            errors.append({'file': str(path), 'error': type(e).__name__ + ': ' + str(e)[:160]})
    return total_bytes, rows if parquet_module else None, sorted(schema_names), errors


def build_inventory(root, start=None, end=None, metadata_enabled=True):
    pq = None
    if metadata_enabled:
        try: import pyarrow.parquet as pq
        except ImportError: raise SystemExit('pyarrow is required for metadata checks; pip install pyarrow, or use --filesystem-only')
    discovered = {k: discover(root, k, start, end) for k in KINDS}
    dates = sorted(set().union(*(set(v) for v in discovered.values())))
    result = []
    for day in dates:
        row = {'date': day}
        errors = []
        for kind in KINDS:
            files = discovered[kind].get(day, [])
            size, count, names, errs = metadata(files, pq)
            row[f'{kind}_files'] = len(files)
            row[f'{kind}_bytes'] = size
            row[f'{kind}_rows'] = count
            row[f'{kind}_columns'] = '|'.join(names)
            errors.extend(errs)
        row['metadata_error_count'] = len(errors)
        row['metadata_errors'] = '|'.join(e['file'] + ' ' + e['error'] for e in errors[:3])
        if errors: label = 'METADATA_ERROR'
        elif not row['depth_200_files'] or not row['futures_full_files']: label = 'MISSING_REQUIRED_STREAM'
        elif (row['depth_200_rows'] == 0 or row['futures_full_rows'] == 0): label = 'EMPTY_STREAM'
        else: label = 'CANDIDATE_FOR_PACKET_AUDIT'
        row['inventory_status'] = label
        row['note'] = 'File existence/metadata only; timestamp coverage, paired book, gaps, futures contract identity NOT validated'
        result.append(row)
    return result


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--data-root', default='~/trading-bot/dhan-pipeline/data/nifty')
    p.add_argument('--output-dir', default='phase9_inventory')
    p.add_argument('--start'); p.add_argument('--end')
    p.add_argument('--filesystem-only', action='store_true', help='Skip pyarrow metadata; row counts unknown')
    args = p.parse_args(argv)
    for day in (args.start, args.end):
        if day and (not DATE_RE.match(day) or date.fromisoformat(day).isoformat() != day): p.error('Dates must be YYYY-MM-DD')
    if args.start and args.end and args.start > args.end: p.error('--start after --end')
    root = Path(args.data_root).expanduser().resolve(); out = Path(args.output_dir).expanduser(); out.mkdir(parents=True, exist_ok=True)
    rows = build_inventory(root, args.start, args.end, not args.filesystem_only)
    fields = list(rows[0]) if rows else ['date','inventory_status']
    with (out/'inventory.csv').open('w', newline='') as f:
        writer=csv.DictWriter(f, fieldnames=fields); writer.writeheader(); writer.writerows(rows)
    summary = {'data_root':str(root), 'days_found':len(rows), 'candidates':sum(r['inventory_status']=='CANDIDATE_FOR_PACKET_AUDIT' for r in rows), 'metadata_checked': not args.filesystem_only, 'days':rows}
    (out/'inventory.json').write_text(json.dumps(summary, indent=2))
    print('Days found:',len(rows),'Candidates requiring packet audit:',summary['candidates'])
    for r in rows: print(r['date'], r['inventory_status'], 'depth',r['depth_200_files'],'futures',r['futures_full_files'],'spot',r['spot_files'])
    print('Wrote',out/'inventory.csv',out/'inventory.json')

if __name__=='__main__':main()
