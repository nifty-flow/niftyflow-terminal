"""Synthetic storage/migration tests; never import collector config or archives."""
import ast
from datetime import datetime,timedelta,timezone
import json
import logging
import os
import sys
from pathlib import Path
import threading
import time
from types import SimpleNamespace

import pandas as pd
import pyarrow.parquet as pq
import pytest

from collectors.constituent_storage import (partition_dir,mapping_path,write_mapping,
    discover_parts,discover_mapping,digest)
from collectors.unified_market import EquityWriter
from tools.ops.migrate_constituents import plan,apply,source_lease


@pytest.fixture(autouse=True)
def private_process_inventory(monkeypatch):
    # Unprivileged CI cannot inspect unrelated root-owned /proc descriptors.
    # Unit fixtures are private to this process. Production code retains its
    # complete-inventory requirement; an explicit test below covers denial.
    if sys.platform.startswith('linux') and os.geteuid()!=0:
        original=Path.iterdir
        def private(path):
            if path==Path('/proc'):return iter([Path('/proc')/str(os.getpid())])
            return original(path)
        monkeypatch.setattr(Path,'iterdir',private)


def row(day='2026-10-15', at=None):
    return dict(received_at=at or day+'T09:15:00+05:30',received_at_epoch_ms=1,
                session_date=day,symbol='SYNTHETIC',security_id='99',exchange_segment='NSE_EQ',ltp=100.125,volume=5)


def part(root,day='2026-10-15',name='part-a.parquet',rows=None):
    p=root/f'date={day}'/name;p.parent.mkdir(parents=True,exist_ok=True)
    pd.DataFrame(rows or [row(day)]).to_parquet(p,index=False,compression='snappy')
    old=time.time()-3600;os.utime(p,(old,old));return p


def test_partition_and_mapping_paths(tmp_path):
    assert partition_dir(tmp_path,'2026-12-31')==tmp_path/'2026/12/31'
    assert partition_dir(tmp_path,'2027-01-01')==tmp_path/'2027/01/01'
    for bad in ('2026-1-1','2026-02-30','../escape'):
        with pytest.raises(ValueError):partition_dir(tmp_path,bad)
    frame=pd.DataFrame([dict(symbol='SYNTHETIC',security_id='99',exchange_segment='NSE_EQ')])
    write_mapping(frame,tmp_path,'2026-10-15')
    assert mapping_path(tmp_path,'2026-10-15').read_bytes()==frame.to_csv(index=False).encode()
    assert discover_mapping(tmp_path,'2026-10-15')==mapping_path(tmp_path,'2026-10-15')
    assert discover_mapping(tmp_path,'2026-10-16') is None  # no latest-as-historical fallback


def test_unified_writer_date_boundary_and_schema_values(tmp_path):
    writer=EquityWriter(tmp_path);rows=[row('2026-12-31'),row('2027-01-01')]
    for r in rows:writer.put(r)
    stop=threading.Event();stop.set();writer.run(stop)
    assert writer.errors==writer.drops==0
    for r in rows:
        files=discover_parts(tmp_path,r['session_date']);assert len(files)==1
        assert 'date=' not in str(files[0])
        assert pq.ParquetFile(files[0]).read().to_pylist()==[r]
        baseline=tmp_path/(r['session_date']+'.parquet');pd.DataFrame([r]).to_parquet(baseline,index=False,compression='snappy')
        assert pq.ParquetFile(files[0]).schema_arrow==pq.ParquetFile(baseline).schema_arrow
        assert pq.ParquetFile(files[0]).metadata.row_group(0).column(0).compression=='SNAPPY'


def test_reference_writer_uses_same_partitions_without_config_import(tmp_path):
    tree=ast.parse(Path('collectors/dhan_nifty_constituents_collector.py').read_text(encoding='utf-8'))
    cls=next(n for n in tree.body if isinstance(n,ast.ClassDef) and n.name=='Collector')
    methods=[n for n in cls.body if isinstance(n,ast.FunctionDef) and n.name in ('flush','_output_dir')]
    ns=dict(Path=Path,DATA_DIR=tmp_path,partition_dir=partition_dir,pd=pd,time=time,log=logging.getLogger('test'))
    exec(compile(ast.Module(body=methods,type_ignores=[]),'<reference writer>','exec'),ns)
    target=SimpleNamespace(buffer=[row('2026-12-31'),row('2027-01-01')],lock=threading.Lock(),part_counter=0,last_flush=0)
    target._output_dir=lambda day:ns['_output_dir'](target,day)
    ns['flush'](target)
    assert not target.buffer
    for day in ('2026-12-31','2027-01-01'):
        p=discover_parts(tmp_path,day);assert len(p)==1
        assert pq.ParquetFile(p[0]).read().to_pylist()==[row(day)]


def test_copy_manifest_dry_run_integrity_and_idempotent_consumers(tmp_path):
    old,new=tmp_path/'old',tmp_path/'new';source=part(old)
    dated=old/'2026/10/instrument_mapping-2026-10-15.csv';dated.parent.mkdir(parents=True)
    dated.write_text('symbol,security_id,exchange_segment\nSYNTHETIC,99,NSE_EQ\n')
    latest=old/'instrument_mapping.csv';latest.write_bytes(dated.read_bytes())
    for p in (dated,latest):os.utime(p,(time.time()-3600,)*2)
    original={str(p):digest(p) for p in (source,dated,latest)}
    manifest=plan(old,new,'2026-10-29');assert manifest['status']=='PLANNED'
    assert not new.exists() and len(manifest['entries'])==3
    report=apply(manifest);assert report['copied']==3 and report['sources_preserved']
    assert report['consumer_unique_parts']==report['consumer_selected_rows']==1
    assert all(digest(p)==h for p,h in original.items())
    dest=partition_dir(new,'2026-10-15')/source.name
    assert digest(dest)==digest(source)
    assert pq.ParquetFile(dest).schema_arrow==pq.ParquetFile(source).schema_arrow
    assert discover_parts(new,'2026-10-15',legacy_roots=(old,))==[dest]
    assert discover_mapping(new,'2026-10-15',legacy_roots=(old,))==mapping_path(new,'2026-10-15')
    assert len(list((new/'_metadata/legacy').glob('*-instrument_mapping.csv')))==1
    again=apply(manifest);assert again['copied']==0 and again['already_present']==3


def test_collisions_block_before_any_copy_and_discovery_rejects(tmp_path):
    old,new=tmp_path/'old',tmp_path/'new';a=part(old);b=part(old,name='part-b.parquet')
    target=partition_dir(new,'2026-10-15')/a.name;target.parent.mkdir(parents=True)
    target.write_bytes(b'not-the-original')
    m=plan(old,new,'2026-10-29');assert m['status']=='BLOCKED'
    with pytest.raises(ValueError):apply(m)
    assert not (target.parent/b.name).exists() and target.read_bytes()==b'not-the-original'
    with pytest.raises(ValueError):discover_parts(new,'2026-10-15',legacy_roots=(old,))


@pytest.mark.parametrize('mutation',['content','schema','source_mtime','destination'])
def test_apply_revalidates_entire_manifest_before_copy(tmp_path,mutation):
    old,new=tmp_path/'old',tmp_path/'new';a=part(old);b=part(old,name='part-b.parquet')
    m=plan(old,new,'2026-10-29');assert m['status']=='PLANNED'
    if mutation=='content':b.write_bytes(b'changed')
    elif mutation=='schema':pd.DataFrame([row(),row()]).to_parquet(b,index=False)
    elif mutation=='source_mtime':os.utime(b,(time.time()-900,)*2)
    else:
        target=Path(m['entries'][-1]['destination']);target.parent.mkdir(parents=True);target.write_bytes(b'collision')
    with pytest.raises(Exception):apply(m)
    assert not (partition_dir(new,'2026-10-15')/a.name).exists()


def test_current_recent_mixed_date_and_timezone_safety(tmp_path):
    old,new=tmp_path/'old',tmp_path/'new'
    part(old,'2026-10-29')
    recent=part(old,'2026-10-15');os.utime(recent,None)
    m=plan(old,new,'2026-10-29');assert not m['entries'] and len(m['skipped'])==2
    part(old,'2026-10-16',rows=[row('2026-10-16'),row('2026-10-17')])
    part(old,'2026-10-18',rows=[row('2026-10-18',at='2026-10-18T23:59:59+00:00')])
    m=plan(old,new,'2026-10-29');assert len(m['errors'])==2
    with pytest.raises(ValueError):plan(old,new,'2099-01-01')


def test_do_not_open_an_active_source_for_migration(tmp_path):
    p=part(tmp_path/'old')
    with p.open('ab'):
        with pytest.raises((OSError,ValueError)):
            with source_lease(p):pass


def test_identical_different_part_names_are_not_deduplicated(tmp_path):
    a=part(tmp_path);b=a.with_name('part-b.parquet');b.write_bytes(a.read_bytes())
    assert len(discover_parts(tmp_path,'2026-10-15'))==2


def test_migration_same_root_and_already_standardized_source(tmp_path):
    source=part(tmp_path)
    m=plan(tmp_path,tmp_path,'2026-10-29');assert apply(m)['copied']==1
    # Canonical + legacy are both present; a rebuilt plan still creates no rows.
    m=plan(tmp_path,tmp_path,'2026-10-29')
    assert apply(m)['copied']==0
    assert len(discover_parts(tmp_path,'2026-10-15'))==1 and source.exists()


def test_no_clobber_when_destination_appears_during_publication(tmp_path,monkeypatch):
    old,new=tmp_path/'old',tmp_path/'new';source=part(old);m=plan(old,new,'2026-10-29')
    real_link=os.link
    def race(src,dst):
        Path(dst).write_bytes(b'concurrent-owner')
        real_link(src,dst)
    monkeypatch.setattr(os,'link',race)
    with pytest.raises(FileExistsError):apply(m)
    assert Path(m['entries'][0]['destination']).read_bytes()==b'concurrent-owner'
    assert source.exists() and not list(new.rglob('.migration-*.tmp'))


def test_mapping_conflict_and_no_latest_date_fabrication(tmp_path):
    old,new=tmp_path/'old',tmp_path/'new';old.mkdir();new.mkdir()
    frame=pd.DataFrame([dict(symbol='SYNTHETIC',security_id='99',exchange_segment='NSE_EQ')])
    write_mapping(frame,old,'2026-10-15');write_mapping(frame,new,'2026-10-15')
    mapping_path(old,'2026-10-15').write_text('symbol,security_id,exchange_segment\nDIFFERENT,100,NSE_EQ\n')
    with pytest.raises(ValueError):discover_mapping(new,'2026-10-15',legacy_roots=(old,))
    assert discover_mapping(old,'2026-10-16') is None


def test_manifest_checksum_failure_never_creates_target(tmp_path,monkeypatch):
    from tools.ops import migrate_constituents as module
    old,new=tmp_path/'old',tmp_path/'new';part(old)
    manifest=tmp_path/'manifest.json';manifest.write_text(json.dumps(plan(old,new,'2026-10-29')))
    monkeypatch.setattr('sys.argv',['migrate','apply','--manifest',str(manifest),'--sha256','0'*64,'--report',str(tmp_path/'ledger.jsonl')])
    with pytest.raises(ValueError,match='checksum'):module.main()
    assert not new.exists()


def test_insufficient_space_never_starts_a_copy(tmp_path,monkeypatch):
    from tools.ops import migrate_constituents as module
    old,new=tmp_path/'old',tmp_path/'new';part(old)
    m=plan(old,new,'2026-10-29');assert m['status']=='PLANNED'
    monkeypatch.setattr(module.shutil,'disk_usage',lambda _:SimpleNamespace(free=0))
    assert plan(old,new,'2026-10-29')['status']=='BLOCKED'
    with pytest.raises(ValueError,match='capacity'):apply(m)
    assert not new.exists()


@pytest.mark.skipif(not sys.platform.startswith('linux'),reason='Linux /proc visibility contract')
def test_incomplete_writer_inventory_fails_closed(tmp_path,monkeypatch):
    p=part(tmp_path/'old');original=Path.iterdir
    def denied(path):
        if path==Path('/proc')/str(os.getpid())/'fd':raise PermissionError('synthetic denied inventory')
        return original(path)
    monkeypatch.setattr(Path,'iterdir',denied)
    with pytest.raises(ValueError,match='complete /proc'):
        with source_lease(p):pass
