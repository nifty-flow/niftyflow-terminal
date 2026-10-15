#!/usr/bin/env python3
"""Read-only metadata inventory. No file contents, symlink traversal or deletion.

Estimated bytes are conditional review candidates, never permission to delete.
Market data, environments, backups and rollback assets are retained by default.
"""
import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import stat
import time

DEFAULT_ROOT = '/home/ubuntu/trading-bot/dhan-pipeline'


def classify(path):
    name=path.name.lower()
    if name in {'data','raw','backfills','captures'} or name.endswith(('.parquet','.parquet.tmp')): return 'market_data'
    if 'backup' in name or name.endswith('.releases') or name.startswith(('legacy-','release-')): return 'rollback_asset'
    if name.startswith(('.venv','venv')) or name in {'env','envs','miniconda','miniconda3'}: return 'environment'
    if name in {'replay_cache','replay_runs','replay_comparisons'} or name.endswith(('.sqlite','.sqlite3','.sqlite-wal','.sqlite-shm')): return 'replay_cache'
    if name.endswith('.zip') and 'overlay' in name: return 'overlay_zip'
    if name in {'__pycache__','.pytest_cache','benchmarks','logs','generated'} or name.endswith(('.pyc','.log')): return 'generated'
    if name.startswith('.env') or name.endswith(('.key','.pem','.token')) or name in {'.ssh','.aws','secrets','credentials'}: return 'protected_config'
    return 'other'


def inventory(root, inactive=(), protected=(), now=None, min_age_days=30):
    root=Path(root)
    if root.is_symlink() or not root.is_dir(): raise ValueError('Inventory root must be an existing non-symlink directory')
    root=root.resolve()
    device=root.stat().st_dev
    now=time.time() if now is None else now
    def relative(value):
        p=Path(value)
        if p.is_absolute(): p=p.relative_to(root)
        if '..' in p.parts: raise ValueError('Inventory path escapes root')
        return p.as_posix().rstrip('/')
    inactive={relative(p) for p in inactive}; protected={relative(p) for p in protected}
    rows=[]
    def walk(path, category, inherited_protected=False):
        rel=path.relative_to(root).as_posix()
        parent_category=category
        category_here=classify(path)
        if category_here != 'other': category=category_here
        keep=inherited_protected or category_here in {'market_data','rollback_asset','environment','protected_config'} or any(
            rel == p or rel.startswith(p+'/') for p in protected)
        try: info=path.lstat()
        except OSError as exc:
            return {'logical_bytes':0,'allocated_bytes':0,'errors':[type(exc).__name__], 'protected':True,'latest_mtime':now,'files':0}
        if stat.S_ISLNK(info.st_mode) or info.st_dev != device:
            return {'logical_bytes':0,'allocated_bytes':0,'errors':['SYMLINK_OR_MOUNT_NOT_TRAVERSED'], 'protected':True,'latest_mtime':now,'files':0}
        total={'logical_bytes':0,'allocated_bytes':0,'errors':[], 'protected':keep,'latest_mtime':info.st_mtime,'files':0}
        if stat.S_ISDIR(info.st_mode):
            if path.name in {'.git','.ssh','.aws','secrets','credentials'}:
                total['protected']=True
                total['errors']=['PROTECTED_DIRECTORY_NOT_TRAVERSED']
                return total
            try:
                for child in sorted(path.iterdir()):
                    result=walk(child,category,keep)
                    for key in ('logical_bytes','allocated_bytes','files'): total[key]+=result[key]
                    total['errors']+=result['errors']
                    total['protected']|=result['protected']
                    total['latest_mtime']=max(total['latest_mtime'],result['latest_mtime'])
            except OSError as exc:
                total['errors'].append(type(exc).__name__); total['protected']=True
        elif stat.S_ISREG(info.st_mode):
            total.update(logical_bytes=info.st_size,allocated_bytes=getattr(info,'st_blocks',0)*512,files=1)
            if info.st_nlink > 1: total['protected']=True
        else: total['protected']=True
        # Report recognized entries at every depth, but select only disjoint
        # candidates later so recoverable byte totals never double-count.
        if category_here != 'other' and (category_here != parent_category or category_here == 'overlay_zip'):
            old=now-total['latest_mtime'] >= min_age_days*86400
            reviewed_inactive=rel in inactive
            candidate=old and not total['protected'] and not total['errors'] and (
                category_here == 'overlay_zip' or reviewed_inactive and category_here in {'replay_cache','generated'})
            rows.append(dict(path=rel,category=category_here,**total,review_candidate=candidate,
                             backup_required=True, deletion_authorized=False))
        return total
    summary=walk(root,'other')
    selected=[]
    for row in sorted((r for r in rows if r['review_candidate']),key=lambda r:len(Path(r['path']).parts)):
        if not any(row['path'].startswith(p['path']+'/') for p in selected): selected.append(row)
    return dict(root=str(root),observed_at=datetime.fromtimestamp(now,timezone.utc).isoformat(),
                entries=sorted(rows,key=lambda r:r['path']),scanned_logical_bytes=summary['logical_bytes'],
                incomplete=bool(summary['errors']),errors=sorted(set(summary['errors'])),
                deletion_candidates=[r['path'] for r in selected],
                estimated_recoverable_logical_bytes_after_approval=sum(r['logical_bytes'] for r in selected),
                estimated_recoverable_allocated_bytes_after_approval=sum(r['allocated_bytes'] for r in selected),
                currently_authorized_deletion_bytes=0,
                requirements=['Verify off-VPS backup and restore test','Verify no active or rollback references',
                              'Review exact paths/inodes and approve separate manual cleanup manifest'])


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root',default=DEFAULT_ROOT)
    parser.add_argument('--inactive-path',action='append',default=[])
    parser.add_argument('--protected-path',action='append',default=[])
    parser.add_argument('--min-age-days',type=int,default=30)
    args=parser.parse_args()
    if args.min_age_days < 0: parser.error('min-age-days must be nonnegative')
    print(json.dumps(inventory(args.root,args.inactive_path,args.protected_path,min_age_days=args.min_age_days),indent=2))


if __name__ == '__main__': main()
