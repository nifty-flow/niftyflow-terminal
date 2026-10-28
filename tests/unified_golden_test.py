"""Synthetic baseline goldens; selected definitions only, no collector import."""
import ast
from datetime import datetime, timezone, timedelta
from itertools import count
import json
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq
from collectors.source_receipt import TrackedBatch

ROOT = Path(__file__).resolve().parents[1]
AT = datetime(2026, 10, 15, 10, 2, tzinfo=timezone(timedelta(hours=5, minutes=30)))


def contracts(source=None):
    source = source or (ROOT/'collectors/dhan_depth_collector.py').read_text(encoding='utf-8')
    names = {'safe_float', 'safe_int', 'json_safe', 'extract_dict', 'get_first', 'market_from_security_id',
             'normalize_depth_response', 'normalize_market_response', 'normalize_option_chain',
             'to_ist', 'get_chunk_start', 'write_parquet_atomic', 'write_rows_to_chunk'}
    tree = ast.parse(source)
    selected = [n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name in names]
    ns = dict(datetime=datetime, timezone=timezone, timedelta=timedelta, json=json, pd=pd, Path=Path,
              IST=AT.tzinfo, CHUNK_MINUTES=5, MAX_ROWS_PER_PART=100000, SNAPSHOT_COUNTER=count(1),
              MARKETS={'NIFTY':{'futures_security_id':99}}, FUTURES_ID_TO_MARKET={'99':'NIFTY'},
              INDEX_ID_TO_MARKET={'13':'NIFTY'}, TrackedBatch=TrackedBatch)
    exec(compile(ast.Module(body=selected, type_ignores=[]), '<safe collector contracts>', 'exec'), ns)
    return ns


def synthetic_rows(ns):
    depth = ns['normalize_depth_response'](dict(type='Bid',security_id=99,
        depth=[dict(price=100.0, quantity=10, orders=2)]), AT, 'NIFTY')
    futures = ns['normalize_market_response'](dict(type='Full Data',exchange_segment=2,security_id=99,
        LTP='100.25',LTQ=2,LTT='04:32:00',volume=1000,OI=100,depth=[dict(bid_price='100',ask_price='100.5',
        bid_quantity=10,ask_quantity=20,bid_orders=2,ask_orders=3)]), AT)
    spot = ns['normalize_market_response'](dict(type='Ticker Data',exchange_segment=0,security_id=13,
        LTP='99.25',LTT='04:32:00'), AT)
    options = ns['normalize_option_chain'](dict(data=dict(last_price=100,oc={'100':{
        'ce':{'security_id':1001,'last_price':3,'oi':10,'volume':50,'greeks':{'delta':.5}},
        'pe':{'security_id':1002,'last_price':4,'oi':20,'volume':60,'greeks':{'delta':-.5}}}})), '2026-10-20', AT, 'NIFTY')
    return {'depth_200':depth,'futures_full':[futures],'spot':[spot],'options_chain':options}


def golden_result(source, directory):
    ns = contracts(source)
    result = {}
    for kind, rows in synthetic_rows(ns).items():
        assert rows and all(isinstance(r,dict) for r in rows)
        prefix = {'depth_200':'depth200','futures_full':'futures','spot':'spot','options_chain':'options'}[kind]
        base = directory/kind
        assert ns['write_rows_to_chunk'](rows,base,prefix) == len(rows)
        files = list(base.rglob('*.parquet'))
        assert len(files) == 1
        pf = pq.ParquetFile(files[0])
        result[kind] = dict(path=files[0].relative_to(directory).as_posix(),
                           schema=[(field.name,str(field.type)) for field in pf.schema_arrow],
                           rows=pf.read().to_pylist())
        pf.close()
        original = files[0].read_bytes()
        # Existing immutable-part behavior: another write creates a new part.
        ns['write_rows_to_chunk'](rows,base,prefix)
        assert files[0].read_bytes() == original and len(list(base.rglob('*.parquet'))) == 2
    return json.loads(json.dumps(result,default=str))


def test_baseline_parquet_schemas_paths_and_values(tmp_path):
    expected = json.loads((ROOT/'tests/fixtures/unified_collector_golden.json').read_text(encoding='utf-8'))
    assert golden_result(None,tmp_path) == expected
