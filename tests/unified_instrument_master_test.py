"""Synthetic public-schema regressions; never import the configured collector."""
from datetime import datetime
import logging
from types import SimpleNamespace
from unittest.mock import Mock

import pandas as pd
import pytest

from collectors.unified_market import IST, SYMBOLS, resolve_equities, RetryPolicy, safe_error
from tests.unified_reliability_test import definitions


def detailed():
    return pd.DataFrame([dict(EXCH_ID='NSE', SEGMENT='E', SECURITY_ID=i+1,
        INSTRUMENT='EQUITY', UNDERLYING_SYMBOL=s, SYMBOL_NAME=s+' COMPANY LTD',
        DISPLAY_NAME=s+' COMPANY', INSTRUMENT_TYPE='ES', SERIES='EQ',
        SM_EXPIRY_DATE=None) for i, s in enumerate(SYMBOLS)])


def test_current_detailed_schema_all_50_and_normalization():
    master = detailed()
    assert resolve_equities(master) == {str(i+1):s for i,s in enumerate(SYMBOLS)}
    master.columns = [' \ufeff'+c.lower()+' ' for c in master.columns]
    for c in master.columns:
        if master[c].dtype == object:
            master[c] = master[c].map(lambda v: ' '+v.lower()+' ' if isinstance(v,str) else v)
    assert len(resolve_equities(master)) == 50


@pytest.mark.parametrize('changes', [dict(EXCH_ID='BSE'), dict(SEGMENT='D'),
    dict(INSTRUMENT='FUTSTK'), dict(INSTRUMENT_TYPE='ETF'), dict(SERIES='BE'), dict(SM_EXPIRY_DATE='2026-10-27')])
def test_underlying_symbol_never_admits_ineligible_rows(changes):
    master = detailed()
    decoy = master.iloc[:1].assign(SECURITY_ID=999, **changes)
    assert resolve_equities(pd.concat([master,decoy])) == resolve_equities(master)
    with pytest.raises(ValueError, match='RELIANCE: 0 matches; eligible_cash_rows=49'):
        resolve_equities(pd.concat([master.iloc[1:],decoy]))


def test_exact_symbols_and_ambiguity_remain_strict():
    master = detailed()
    master.loc[0, 'UNDERLYING_SYMBOL'] = 'RELIANCE-OTHER'
    with pytest.raises(ValueError, match='symbol_columns=.*UNDERLYING_SYMBOL'):
        resolve_equities(master)
    master = detailed()
    with pytest.raises(ValueError, match='RELIANCE: 2 matches'):
        resolve_equities(pd.concat([master,master.iloc[:1].assign(SECURITY_ID=999)]))
    master['SECURITY_ID'] = master['SECURITY_ID'].astype(object)
    master.loc[0, 'SECURITY_ID'] = 'invalid'
    with pytest.raises(ValueError, match='Invalid equity security ID'):
        resolve_equities(master)


def futures_namespace():
    return definitions({'_first_existing_column','resolve_nearest_futures_security_id'},
        dict(pd=pd, MARKETS={'NIFTY':{}}, now_ist=lambda:datetime(2026,10,16,tzinfo=IST),
             logger=logging.getLogger('test')))


def futures():
    return pd.DataFrame([dict(EXCH_ID='NSE', SEGMENT='D', SECURITY_ID=i,
        INSTRUMENT='FUTIDX', UNDERLYING_SYMBOL='NIFTY', SYMBOL_NAME='NIFTY-CONTRACT-FUT',
        SM_EXPIRY_DATE=expiry) for i,expiry in ((101,'2026-09-29'),(102,'2026-10-27'),
                                               (103,'2026-11-23'))])


def test_nearest_futures_uses_underlying_and_causal_expiry():
    resolve = futures_namespace()['resolve_nearest_futures_security_id']
    frame = futures()
    assert resolve('NIFTY',frame) == 102
    assert resolve('NIFTY',pd.concat([frame,frame.iloc[1:2]])) == 102
    with pytest.raises(ValueError, match='Ambiguous nearest futures'):
        resolve('NIFTY',pd.concat([frame,frame.iloc[1:2].assign(SECURITY_ID=999)]))
    with pytest.raises(ValueError, match='Invalid nearest futures'):
        resolve('NIFTY',frame.assign(SECURITY_ID='broken'))


def test_mapping_retry_bounds_downloads_and_deduplicates_alerts():
    waits=[]
    stopped=[False]
    def wait(delay):
        waits.append(delay)
        if len(waits)==5: stopped[0]=True
    resolve=Mock(side_effect=ValueError('synthetic invalid master'))
    ns=definitions({'resolve_instruments_until_ready'}, dict(
        STOP_EVENT=SimpleNamespace(is_set=lambda:stopped[0],wait=wait),
        RetryPolicy=lambda **kw:RetryPolicy(**kw,jitter=lambda:0),
        resolve_market_instruments=resolve, safe_error=safe_error,
        logger=logging.getLogger('test'),send_throttled_error=Mock()))
    ns['resolve_instruments_until_ready']('2026-10-16')
    assert waits == [300,600,1200,1800,1800]
    assert resolve.call_count==5
    assert ns['send_throttled_error'].call_count==1
    stopped[0]=False
    resolve.side_effect=None
    ns['resolve_instruments_until_ready']('2026-10-16')
    assert resolve.call_count==6 and len(waits)==5


def test_master_download_exception_redacts_urls():
    import io
    ns=definitions({'load_instrument_master'},dict(requests=SimpleNamespace(
        get=Mock(side_effect=RuntimeError('https://example.invalid/?token=secret'))),
        INSTRUMENT_MASTER_URL='unused',INSTRUMENT_MASTER_TIMEOUT_SECONDS=1,
        pd=pd,BytesIO=io.BytesIO,safe_error=safe_error,logger=logging.getLogger('test')))
    with pytest.raises(RuntimeError,match='<redacted-url>') as exc:
        ns['load_instrument_master']()
    assert 'secret' not in str(exc.value)


def test_option_poll_keeps_index_identity_and_queues_rows():
    import threading
    import time
    stop=threading.Event()
    active=threading.Event(); active.set()
    rows=[{'synthetic':'option row'}]
    ns=definitions({'fetch_option_chain','option_collector'},dict(
        STOP_EVENT=SimpleNamespace(is_set=stop.is_set,wait=lambda delay:stop.set()),
        SESSION_STOP_EVENT=threading.Event(),SESSION_ACTIVE=active,
        option_chain_pause_state=lambda:(False,None,0),time=time,
        MARKETS={'NIFTY':dict(index_security_id=13,index_segment='IDX_I')},
        get_option_expiry=Mock(return_value='2026-10-20'),
        _option_request=Mock(return_value={'data':{}}),
        now_ist=lambda:datetime(2026,10,16,tzinfo=IST),
        normalize_option_chain=Mock(return_value=rows),safe_queue_put=Mock(),
        options_queue=object(),STATE_LOCK=threading.Lock(),STATE={'option_requests':0},
        MARKET_STATE={'NIFTY':{'option_requests':0}},OPTION_CHAIN_INTERVAL=15))
    ns['option_collector']()
    ns['_option_request'].assert_called_once_with('https://api.dhan.co/v2/optionchain',
        {'UnderlyingScrip':13,'UnderlyingSeg':'IDX_I','Expiry':'2026-10-20'})
    ns['safe_queue_put'].assert_called_once_with(ns['options_queue'],rows,'options_nifty')
    assert ns['STATE']['option_requests']==ns['MARKET_STATE']['NIFTY']['option_requests']==1
