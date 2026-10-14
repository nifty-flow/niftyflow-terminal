import unittest
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
from backend.execution_context_engine import ExecutionContextEngineV1
IST=ZoneInfo('Asia/Kolkata')

def ms(h,m,s=0): return int(datetime(2026,10,12,h,m,s,tzinfo=IST).timestamp()*1000)
def state(ts, price, coverage='OPEN_ANCHORED'):
 return {'timestamp_ms':ts,'futures':price,'data_quality':{'source_status':{'flow':'FRESH','book':'FRESH'},'spread_status':'NORMAL'},'amt_5m':{'session_coverage':coverage,'vah':100.5,'val':99},'flow_features':{'distinct_directional_timestamps':6,'classified_volume':200},'flow_imbalance_status':'READY','flow_imbalance':0.5,'flow_window_direction':'BUY','nearest_bid_zone':{'price':99,'side':'BID','state':'STRONG','zone_id':2,'score':80}}
class Tests(unittest.TestCase):
 def test_bars_close_only_on_next_minute(self):
  e=ExecutionContextEngineV1();a=e.on_market_state(state(ms(9,15,10),100));self.assertEqual(a['completed_bar_count'],0)
  b=e.on_market_state(state(ms(9,16),101));self.assertEqual(b['completed_bar_count'],1);self.assertEqual(b['last_completed_bar']['close'],100)
 def test_out_of_order_ignored(self):
  e=ExecutionContextEngineV1();e.on_market_state(state(ms(9,15,10),100));e.on_market_state(state(ms(9,15,9),200));self.assertEqual(e.health()['stats']['out_of_order_ignored'],1)
 def test_no_future_or_prior_day(self):
  e=ExecutionContextEngineV1();e.on_market_state(state(ms(9,15),100));e.on_market_state(state(ms(9,16),101));self.assertEqual(e.health()['completed_bar_count'],1)
  e.on_market_state(state(ms(9,15)+24*3600*1000,100));self.assertEqual(e.health()['completed_bar_count'],0)
 def test_missing_flow_does_not_produce_direction(self):
  e=ExecutionContextEngineV1();x=state(ms(9,15),100);x['flow_imbalance_status']='INSUFFICIENT_OBSERVATIONS';x['flow_features']['distinct_directional_timestamps']=2
  c=e.on_market_state(x);self.assertFalse(c['flow_window']['ready']);self.assertIsNone(c['flow_window']['imbalance'])
 def test_partial_amt_disables_acceptance(self):
  e=ExecutionContextEngineV1()
  for m in range(15,19): e.on_market_state(state(ms(9,m),101,'PARTIAL'))
  c=e.context();self.assertIsNone(c['acceptance']);self.assertIn('AMT_SESSION_COVERAGE_INCOMPLETE',c['data_quality']['flags'])
 def test_no_automatic_signal(self):
  e=ExecutionContextEngineV1();x=e.on_market_state(state(ms(9,15),100));self.assertNotIn('signal',x);self.assertNotIn('entry',x)
 def test_staleness(self):
  e=ExecutionContextEngineV1();e.on_market_state(state(ms(9,15),100));self.assertFalse(e.context(ms(9,16))['available'])
if __name__=='__main__': unittest.main(verbosity=2)
