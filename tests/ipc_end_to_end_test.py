"""Real Linux IPC, analytical callbacks and the existing Parquet writers."""
import ast
from collections import Counter
from datetime import datetime
import logging
from pathlib import Path
from queue import Queue,Empty
import socket
import threading
import time
from unittest.mock import Mock

import pytest
import pyarrow.parquet as pq

from collectors.unified_market import EquityWriter
from tools.ops.unified_ipc_load_verify import run_load
from tests.unified_golden_test import contracts,synthetic_rows,AT


@pytest.mark.skipif(not hasattr(socket,'AF_UNIX'),reason='Real Unix sockets required; exercised by the Linux suite')
def test_sustained_ipc_engines_and_all_real_writers_shutdown(tmp_path):
    ns=contracts(); stop=threading.Event(); equity_stop=threading.Event()
    writer=EquityWriter(tmp_path/'constituents')
    equity_thread=threading.Thread(target=writer.run,args=(equity_stop,),daemon=True)
    errors=Mock()
    ns.update(STOP_EVENT=stop,SESSION_STOP_EVENT=threading.Event(),SESSION_ACTIVE=threading.Event(),
        FORCE_FLUSH_EVENT=threading.Event(),EQUITY_WRITER_STOP=equity_stop,EQUITY_THREAD=equity_thread,EQUITY_WRITER=writer,
        IPC_PUBLISHER=None,SESSION_FEED_THREADS_LOCK=threading.Lock(),SESSION_FEED_THREADS=[],
        stop_session_feeds=Mock(),time=time,Empty=Empty,STATE_LOCK=threading.Lock(),STATE=Counter(),
        MARKET_STATE={'NIFTY':Counter()},logger=logging.getLogger('ipc-integration-writers'),
        send_throttled_error=errors,now_ist=lambda:AT,market_data_dir=lambda m,k:tmp_path/k)
    tree=ast.parse((Path(__file__).resolve().parents[1]/'collectors/dhan_depth_collector.py').read_text())
    selected=[n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name in ('_multi_market_writer','should_force_flush','shutdown')]
    assert len(selected)==3
    exec(compile(ast.Module(body=selected,type_ignores=[]),'<existing writer definitions>','exec'),ns)
    prefixes=dict(depth_200='depth200',futures_full='futures',spot='spot',options_chain='options')
    old={}; expected=Counter()
    # A real pre-existing synthetic dataset must remain byte-for-byte intact.
    for kind,rows in synthetic_rows(ns).items():
        ns['write_rows_to_chunk'](rows,tmp_path/kind,prefixes[kind]); expected[kind]+=len(rows)
        for f in (tmp_path/kind).rglob('*.parquet'): old[f]=f.read_bytes()
    queues={}; threads=[]
    for key,kind in zip(('depth_queue','futures_queue','spot_queue','options_queue'),prefixes):
        queue=queues[kind]=ns[key]=Queue(maxsize=10000)
        thread=threading.Thread(target=ns['_multi_market_writer'],args=(queue,kind,prefixes[kind],kind,kind),daemon=True)
        threads.append(thread); thread.start()
    ns['PARQUET_WRITER_THREADS']=threads; equity_thread.start()
    def acquire(stream,payload,ts):
        when=datetime.fromtimestamp(ts/1000,AT.tzinfo)
        if stream=='depth':
            rows=ns['normalize_depth_response'](dict(type=payload['side'].title(),security_id=99,depth=payload['rows']),when,'NIFTY')
            kind='depth_200'
        elif stream in ('futures','spot'):
            rows=[ns['normalize_market_response'](payload,when)]; assert rows[0]
            kind='futures_full' if stream=='futures' else 'spot'
        elif stream=='options':
            rows=synthetic_rows(ns)['options_chain']; kind='options_chain'
        elif stream=='equity_quote':
            writer.put(dict(payload,session_date=when.date().isoformat(),received_ts_ms=ts))
            expected['constituents']+=1; return
        else: return
        expected[kind]+=len(rows); queues[kind].put_nowait(rows)
    try:
        report=run_load(tmp_path/'market.sock',acquire=acquire,burst_equities=True)
        assert report['status']=='PASS' and report['equity_coverage']==50
        assert report['terminal_drops']==0 and report['observer_drops']==1
        assert report['research_continuity']=='PARTIAL_ACROSS_FORCED_DISCONNECT'
    finally: ns['shutdown']()
    assert not any(t.is_alive() for t in threads+[equity_thread])
    errors.assert_not_called()
    assert writer.errors==writer.drops==0 and writer.queue.empty()
    for f,raw in old.items(): assert f.read_bytes()==raw
    for kind,count in expected.items():
        files=list((tmp_path/kind).rglob('*.parquet')); assert files
        rows=0
        for f in files:
            with pq.ParquetFile(f) as pf: rows+=pf.metadata.num_rows
        assert rows==count,(kind,rows,count)
