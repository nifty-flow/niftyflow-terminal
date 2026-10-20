import os
import time
from tools.ops.cleanup_inventory import inventory


def test_metadata_inventory_estimates_candidates_without_touching_contents(tmp_path):
    files={'old-overlay.zip':b'x'*100,'backups/old.zip':b'x'*200,'data/day.parquet':b'x'*300,
           'replay_cache/old.sqlite':b'x'*400,'.venv/lib/file.py':b'x'*500,'logs/old.log':b'x'*50,
           '.env':b'SYNTHETIC_ONLY=do-not-read'}
    before={}
    old=time.time()-40*86400
    for name,data in files.items():
        p=tmp_path/name; p.parent.mkdir(parents=True,exist_ok=True); p.write_bytes(data); os.utime(p,(old,old))
    for directory in ('replay_cache','logs'): os.utime(tmp_path/directory,(old,old))
    for p in tmp_path.rglob('*'):
        if p.is_file(): before[str(p)]=(p.stat().st_size,p.stat().st_mtime_ns)
    result=inventory(tmp_path,inactive=['replay_cache','logs'])
    assert result['currently_authorized_deletion_bytes'] == 0
    assert result['estimated_recoverable_logical_bytes_after_approval'] == 550
    assert set(result['deletion_candidates']) == {'old-overlay.zip','replay_cache','logs'}
    assert not any('do-not-read' in str(r) for r in result['entries'])
    assert before == {str(p):(p.stat().st_size,p.stat().st_mtime_ns) for p in tmp_path.rglob('*') if p.is_file()}
    protected=inventory(tmp_path,inactive=['replay_cache','logs'],protected=['old-overlay.zip','replay_cache'])
    assert protected['estimated_recoverable_logical_bytes_after_approval'] == 50


def test_market_data_inside_candidate_prevents_deletion_and_no_double_count(tmp_path):
    directory=tmp_path/'replay_cache'; directory.mkdir()
    (directory/'preserve.parquet').write_bytes(b'data')
    result=inventory(tmp_path,inactive=['replay_cache'],min_age_days=0)
    assert result['estimated_recoverable_logical_bytes_after_approval'] == 0
