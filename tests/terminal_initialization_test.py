"""Offline startup regressions: no broker, production data or service calls."""
import os
from pathlib import Path
import subprocess
import sys

import pytest


@pytest.mark.parametrize('outcome',['ready','failed','cancelled'])
def test_local_preparation_is_observable_and_gates_ipc_atomically(tmp_path,outcome):
    code=r'''
import asyncio, threading, time
from types import SimpleNamespace
from backend import app
from backend.amt_context_engine import AMTContextEngineV1
entered=threading.Event(); release=threading.Event(); finished=threading.Event()
original=app.amt_context_engine
prepared=AMTContextEngineV1(original.config)
prepared.seed_previous_session({'session_date':'2026-10-21','coverage_status':'PARTIAL'})
started=[]
def recover(*args):
 entered.set()
 try:
  assert release.wait(5)
  if OUTCOME=='failed': raise ValueError('synthetic preparation failure')
  return prepared,{'cutoff_ms':args[2],'synthetic':True}
 finally: finished.set()
app.recover_local_amt=recover
class Adapter:
 def start(self):
  assert finished.is_set() and app.amt_context_engine is prepared
  started.append(True)
 def stop(self): pass
app.create_adapter=lambda **kw:Adapter()
async def scenario():
 async with app.lifespan(app.app):
  while not entered.is_set(): await asyncio.sleep(.001)
  before=time.monotonic()
  health=await asyncio.wait_for(app.health(),timeout=.5)
  assert time.monotonic()-before<.5
  assert health['terminal_initialization']['status']=='PREPARING'
  assert not health.get('local_feed',{}).get('ready',False)
  assert app.adapter is None and app.amt_context_engine is original
  assert not (await app.api_amt_context())['available']
  if OUTCOME!='cancelled':
   release.set()
   for _ in range(1000):
    if app.state.health['terminal_initialization']['status']!='PREPARING':break
    await asyncio.sleep(.001)
   expected='READY' if OUTCOME=='ready' else 'FAILED'
   assert app.state.health['terminal_initialization']['status']==expected
   assert started==([True] if OUTCOME=='ready' else [])
   if OUTCOME=='failed': assert app.amt_context_engine is original
 release.set()
 while not finished.is_set(): await asyncio.sleep(.001)
 await asyncio.sleep(.01)
 if OUTCOME=='cancelled':
  assert started==[] and app.adapter is None
  assert app.amt_context_engine is original
asyncio.run(scenario())
'''.replace('OUTCOME',repr(outcome))
    env=dict(os.environ,NIFTYFLOW_FEED_SOURCE='local',NIFTY_DATA_ROOT=str(tmp_path/'data'),
             PAPER_SIGNAL_JOURNAL_ROOT=str(tmp_path/'journal'),ANALYST_AMT_TRAIL_ROOT=str(tmp_path/'trail'))
    r=subprocess.run([sys.executable,'-B','-c',code],env=env,capture_output=True,text=True,timeout=15)
    assert r.returncode==0,r.stdout+r.stderr


def test_retained_terminal_loss_is_fatal_despite_501ms_callback(monkeypatch):
    from collections import Counter
    from types import SimpleNamespace
    from tools.ops import unified_ipc_load_verify as load
    monkeypatch.setattr(load.time,'time',lambda:1000)
    terminal=SimpleNamespace(ready=True,max_lag_ms=2500,
        freshness={k:1000000 for k in ('depth','futures','spot')},
        counters=Counter(reconnects=1,processing_queue_high_water=548,max_callback_ms=501))
    health={'publisher_drops':0,'subscriber_drops_terminal':1,
            'subscriber_drops_validation_observer':1}
    with pytest.raises(AssertionError,match='terminal_drops'):
        load.require_load_acceptance(terminal,health,True,[True],set(range(50)),
            Counter(depth=74,futures=37,spot=37,equity_quote=1892),['disconnect_or_gap'])
    # Callback value alone is not the failure: the same sample without loss
    # satisfies these predicates. No real run's counters are reset or forgiven.
    health['subscriber_drops_terminal']=0
    load.require_load_acceptance(terminal,health,True,[True],set(range(50)),
        Counter(depth=74,futures=37,spot=37,equity_quote=1892),['disconnect_or_gap'])
