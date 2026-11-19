"""Only the new collector helpers are compiled; no SDK, credentials or collector startup."""
import ast
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import pandas as pd


def helpers():
    tree=ast.parse((Path(__file__).resolve().parents[1]/'collectors/dhan_depth_collector.py').read_text(encoding='utf-8'))
    chosen=[node for node in tree.body if isinstance(node,ast.FunctionDef) and node.name in
            {'resolve_manual_option_contracts','manual_option_chain_payload'}]
    scope={'pd':pd,'_first_existing_column':lambda frame,names:next((x for x in names if x in frame.columns),None),
           'OPTION_CONTRACTS':{},'INSTRUMENT_PROVENANCE':{'status':'VERIFIED','master_path':'_instrument_provenance/2026-11-19/abc.csv'},
           'MANUAL_FUTURES_CONTRACT':{'underlying':'NIFTY','security_id':'61471','segment':2,'expiry':'2026-11-26'}}
    exec(compile(ast.Module(body=chosen,type_ignores=[]),'collector-helper','exec'),scope)
    return scope


def test_same_master_option_metadata_and_unverified_quote_time():
    scope=helpers()
    frame=pd.DataFrame([dict(SECURITY_ID='900001',EXCH_ID='NSE',SEGMENT='D',INSTRUMENT='OPTIDX',
        UNDERLYING_SYMBOL='NIFTY',SYMBOL_NAME='NIFTY-DEMO-CE',SM_EXPIRY_DATE='2026-11-26',
        TICK_SIZE='5.0000',LOT_SIZE='50',STRIKE_PRICE='24500',OPTION_TYPE='CE')])
    scope['OPTION_CONTRACTS']=scope['resolve_manual_option_contracts'](frame,scope['INSTRUMENT_PROVENANCE'])
    assert scope['OPTION_CONTRACTS']['900001']['tick_size']==.05
    assert scope['OPTION_CONTRACTS']['900001']['lot_size']==50
    now=datetime(2026,11,19,10,0,tzinfo=ZoneInfo('Asia/Kolkata'))
    row=dict(underlying_ltp=24501,strike=24500,expiry='2026-11-26',ce_security_id='900001',
        ce_bid_price=100,ce_ask_price=100.5,ce_bid_qty=50,ce_ask_qty=50,ce_delta=.60,ce_iv=14)
    payload=scope['manual_option_chain_payload']([row],now)
    assert payload['rows'][0]['metadata_ref'].endswith('#security_id=900001')
    assert payload['rows'][0]['quote_ts_ms'] is None
    assert payload['rows'][0]['chain_ts_ms']==int(now.timestamp()*1000)
    assert payload['futures_contract']['security_id']=='61471'


def test_missing_master_fields_fail_closed():
    scope=helpers()
    frame=pd.DataFrame([dict(SECURITY_ID='900001',EXCH_ID='NSE')])
    assert scope['resolve_manual_option_contracts'](frame,scope['INSTRUMENT_PROVENANCE'])=={}
    assert scope['resolve_manual_option_contracts'](frame,{'status':'UNKNOWN'})=={}
