"""Targeted acquisition ownership, including the captured Oracle-agent race."""
import copy
import json
from pathlib import Path,PurePosixPath
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from tests.fixtures.tls_attribution_race import IDENTIFIED,UNATTRIBUTED,DISAPPEARED
from tools.ops import unified_deploy_remote as remote


KEY=('tcp','local','remote','3288459')


def setup_audit(monkeypatch,rows=None,owners=None):
    row={k:v for k,v in IDENTIFIED.items() if k!='owners'}
    snapshots=Mock(return_value={KEY:row}) if rows is None else Mock(side_effect=rows)
    monkeypatch.setattr(remote,'tls_connections',snapshots)
    info=copy.deepcopy(IDENTIFIED['owners'][0]); info.update(native_service=True,acquisition_hint=False)
    owner_scan=Mock(return_value={KEY:[info]} if owners is None else owners)
    monkeypatch.setattr(remote,'tls_process_owners',owner_scan)
    monkeypatch.setattr(remote.socket,'getaddrinfo',Mock(return_value=[(None,None,None,None,('13.235.195.107',443))]))
    monkeypatch.setattr(remote.time,'sleep',Mock())
    return row,snapshots,owner_scan


def test_exact_production_socket_close_race_no_longer_blocks(monkeypatch):
    row={k:v for k,v in UNATTRIBUTED.items() if k!='owners'}
    setup_audit(monkeypatch,rows=[{KEY:row},DISAPPEARED],owners={KEY:[]})
    assert remote.no_dhan_socket_owner()==dict(tls_sockets=0,dhan_owners=0)
    assert IDENTIFIED['owners'][0]['pid']==1410
    assert IDENTIFIED['remote']==['129.148.134.53',443]


def test_unrelated_oracle_native_service_not_classified_as_dhan(monkeypatch):
    setup_audit(monkeypatch)
    assert remote.no_dhan_socket_owner()['dhan_owners']==0


def test_temporary_missing_owner_is_retried_not_ignored(monkeypatch):
    row,snapshots,owners=setup_audit(monkeypatch)
    metadata=owners.return_value
    owners.side_effect=[{KEY:[]},metadata]
    assert remote.no_dhan_socket_owner()['dhan_owners']==0
    assert snapshots.call_count==4 and owners.call_count==2


@pytest.mark.parametrize('fault',['dhan_destination','unknown_python','unknown_native','acquisition_hint','no_owner'])
def test_possible_competing_acquisition_fails_with_endpoint_diagnostics(monkeypatch,fault):
    row,snapshots,owners=setup_audit(monkeypatch)
    info=owners.return_value[KEY][0]
    if fault=='dhan_destination': row['remote']=['13.235.195.107',443]
    elif fault=='no_owner': owners.return_value={KEY:[]}
    elif fault=='acquisition_hint': info['acquisition_hint']=True
    else: info.update(native_service=False,executable='/usr/bin/python3' if fault=='unknown_python' else '/tmp/unreviewed')
    with pytest.raises(ValueError) as error: remote.no_dhan_socket_owner()
    text=str(error.value)
    assert row['remote'][0] in text and row['local'][0] in text and row['inode'] in text
    assert 'owners' in text and 'Acquisition ownership unresolved' in text
    assert owners.call_count==3
    if fault!='no_owner': assert '1410' in text and 'cgroup' in text and 'units' in text


def test_independently_verified_collector_pid_is_allowed(monkeypatch):
    row,_,owners=setup_audit(monkeypatch)
    row['remote']=['13.235.195.107',443]
    owners.return_value[KEY][0].update(native_service=False,acquisition_hint=True)
    assert remote.no_dhan_socket_owner([1410])['dhan_owners']==0


def test_missing_critical_process_access_fails_safely(monkeypatch):
    _,_,owners=setup_audit(monkeypatch)
    owners.side_effect=PermissionError('sensitive text must not escape')
    with pytest.raises(ValueError,match='Cannot inspect TLS process ownership as root') as error:
        remote.no_dhan_socket_owner()
    assert 'sensitive' not in str(error.value)


@pytest.mark.parametrize('binary,unit,native,hint',[
    ('/usr/sbin/tailscaled','tailscaled.service',True,False),
    ('/snap/oracle-cloud-agent/94/plugins/gomon/gomon','snap.oracle-cloud-agent.oracle-cloud-agent.service',True,False),
    ('/usr/bin/python3','other.service',False,False),
    ('/usr/bin/curl','other.service',False,False),
    ('/usr/bin/worker','dhan-other.service',False,True),
    ('/usr/sbin/tailscaled','unreviewed.service',False,False),
    ('/usr/bin/unknown','other.service',False,False)])
def test_positive_process_metadata_and_no_argument_leaks(tmp_path,monkeypatch,binary,unit,native,hint):
    proc=tmp_path/'proc'; entry=proc/'1410'; entry.mkdir(parents=True)
    (entry/'cgroup').write_text('0::/system.slice/'+unit)
    (entry/'cmdline').write_bytes(b'worker\0https://example.invalid/?access_token=SECRET\0')
    monkeypatch.setattr(remote,'Path',lambda p:proc if str(p)=='/proc' else Path(p))
    class Executable:
        name=PurePosixPath(binary).name
        def __str__(self): return binary
        def stat(self): return SimpleNamespace(st_uid=0,st_mode=0o100755)
    original_resolve=Path.resolve
    monkeypatch.setattr(Path,'resolve',lambda p,**kw:Executable() if p==entry/'exe' else original_resolve(p,**kw))
    monkeypatch.setattr(remote,'process_sockets',lambda pid:['socket:[3288459]'])
    row={k:v for k,v in IDENTIFIED.items() if k!='owners'}
    result=remote.tls_process_owners({KEY:row})
    info=result[KEY][0]
    assert info['native_service'] is native and info['acquisition_hint'] is hint
    assert info['units']==[unit] and info['executable']==binary
    assert 'SECRET' not in json.dumps(result[KEY]) and 'access_token' not in json.dumps(result[KEY])
