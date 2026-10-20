"""Baseline equality must not depend on live socket inode inventories."""
import copy
import time
from unittest.mock import Mock

import pytest

from tests.fixtures.installation_baseline_socket_churn import SNAPSHOT
from tools.ops import unified_deploy_remote as remote


def test_production_snapshot_only_differs_in_rotating_sockets():
    expected,actual=SNAPSHOT['expected'],SNAPSHOT['actual']
    assert [key for key in expected if expected[key]!=actual[key]]==['collector_sockets']
    assert set(expected['collector_sockets'])-set(actual['collector_sockets'])=={
        'socket:[3253475]','socket:[3253476]','socket:[3253477]','socket:[3267856]'}
    remote.compare_installation_baseline(expected,actual,'test')


@pytest.mark.parametrize('field',[('pids','dhan-unified-collector.service'),
    ('identities','niftyflow-local.service','start'),('identities','dhan-unified-collector.service','revision'),
    ('services','dhan-unified-collector.service','active'),('unit_sha256','niftyflow-local.service'),
    ('journals','/reviewed/staging/transaction.json'),('lock_holders',)])
def test_genuine_changes_report_exact_field(field):
    changed=copy.deepcopy(SNAPSHOT['actual']); target=changed
    for key in field[:-1]: target=target[key]
    target[field[-1]]='changed'
    with pytest.raises(ValueError) as error:
        remote.compare_installation_baseline(SNAPSHOT['expected'],changed,'test')
    assert '.'.join(field) in str(error.value)


def test_pre_stop_refresh_keeps_current_socket_evidence(monkeypatch,tmp_path):
    service=remote.ManagedServices({}, {},tmp_path)
    service.installation_evidence=copy.deepcopy(SNAPSHOT['expected'])
    service.installation_previous={}; service.approval_expires=time.time()+300
    service.live_installation=True
    verify=Mock(return_value=copy.deepcopy(SNAPSHOT['actual']))
    monkeypatch.setattr(remote,'installation_baseline',verify)
    service.installation_precheck()
    verify.assert_called_once()
    assert service.installation_evidence==SNAPSHOT['actual']
    assert SNAPSHOT['expected']['collector_sockets']!=service.installation_evidence['collector_sockets']


def test_ownership_conflict_is_not_filtered_as_churn(monkeypatch,tmp_path):
    service=remote.ManagedServices({}, {},tmp_path)
    service.installation_evidence=copy.deepcopy(SNAPSHOT['expected'])
    service.installation_previous={}; service.approval_expires=time.time()+300; service.live_installation=True
    monkeypatch.setattr(remote,'installation_baseline',Mock(side_effect=ValueError('Unknown IPC listener owner')))
    with pytest.raises(ValueError,match='Unknown IPC listener owner'): service.installation_precheck()
    assert service.installation_evidence==SNAPSHOT['expected']


def test_prevalidation_accepts_exact_production_churn_without_service_actions(monkeypatch,tmp_path):
    p=dict(revision='a'*40,collector_release=str(tmp_path/'collector'),terminal_release=str(tmp_path/'terminal'),
           collector_service=remote.SERVICES[3],terminal_service=remote.SERVICES[4])
    state=dict(installation=dict(plan=p,root=str(tmp_path),journal=str(tmp_path/'transaction.json'),
                                baseline=copy.deepcopy(SNAPSHOT['expected'])))
    monkeypatch.setattr(remote,'installation_previous',Mock(return_value={}))
    monkeypatch.setattr(remote,'installation_baseline',Mock(return_value=copy.deepcopy(SNAPSHOT['actual'])))
    monkeypatch.setattr(remote.release,'verify_staged_inputs',Mock())
    monkeypatch.setattr(remote.release,'market_collection_hours',lambda:True)
    calls=[]
    def command(args):
        calls.append(args)
        return '{"status":"PASS","broker_connections":0}' if args[0]==remote.sys.executable else ''
    monkeypatch.setattr(remote,'command',command)
    result=remote.prevalidate_installation(dict(state_file=str(tmp_path/'state.json')),{},state)
    assert result['state']=='INSTALLATION_PREVALIDATED' and result['interruption']
    assert result['services_modified'] is False and not state['installation']['used']
    assert result['nonce']
    assert all(args[0] in (remote.sys.executable,'systemd-analyze') for args in calls)
