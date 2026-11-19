"""Credential-free selected-option Full-packet and same-owner subscription checks."""
import ast
from datetime import datetime
from pathlib import Path
import struct
import threading

import pytest

from dhanhq import MarketFeed

from collectors.manual_option_full import desired_option_ids, full_option_payload


def packet(sid=900001, bid=148.0, ask=148.5, bid_qty=50, ask_qty=40):
    raw=bytearray(162)
    struct.pack_into('<BHBI',raw,0,8,162,2,sid)
    struct.pack_into('<IIHHff',raw,62,bid_qty,ask_qty,1,1,bid,ask)
    return bytes(raw)


def metadata():
    return dict(symbol='NIFTY-CE',segment=2,underlying='NIFTY',expiry='2026-11-26',
                strike=24500.0,type='CE',lot_size=50,tick_size=.05,
                metadata_ref='retained-master-sha256.csv#security_id=900001')


def test_raw_full_packet_matches_sdk_depth_and_uses_receive_time_only():
    raw=packet()
    sdk=MarketFeed.__new__(MarketFeed)
    sdk.utc_time=lambda value:'LAST_TRADE_TIME_NOT_QUOTE_TIME'
    decoded=sdk.process_full(raw)
    assert float(decoded['depth'][0]['bid_price'])==148.0
    assert float(decoded['depth'][0]['ask_price'])==148.5
    decoded['_wire_packet']=raw
    result=full_option_payload(decoded,1795053600123,metadata(),7)
    assert result['quality']=='VALID' and result['bid']==148.0 and result['ask']==148.5
    assert result['quote_receive_ts_ms']==1795053600123
    assert result['source_quote_ts_ms'] is None
    assert result['quote_time_kind']=='COLLECTOR_PACKET_RECEIVE'


@pytest.mark.parametrize('bid', [.05, 2.15, 50.05, 250.10, 500.05,
                                      1000.05, 5000.05, 10000.05])
def test_float32_fractional_ticks_normalize_to_verified_grid(bid):
    ask=round(bid+.05, 2)
    response=dict(type='Full Data',exchange_segment=2,security_id=900001,
                  _wire_packet=packet(bid=bid,ask=ask))
    result=full_option_payload(response,1795053600123,metadata(),7)
    assert result['quality']=='VALID'
    assert result['bid']==bid and result['ask']==ask
    assert result['bid']/.05==pytest.approx(round(result['bid']/.05))
    assert result['ask']/.05==pytest.approx(round(result['ask']/.05))


def test_normalized_raw_quote_passes_downstream_planner_tick_validation():
    from backend.manual_options_planner import IST, preview, synthetic_demo_market
    now=int(datetime(2026,11,19,10,0,tzinfo=IST).timestamp()*1000)
    market=synthetic_demo_market(now)
    raw=packet(bid=250.10,ask=250.15)
    quote=full_option_payload(dict(type='Full Data',exchange_segment=2,
        security_id=900001,_wire_packet=raw),now,metadata(),7)
    assert quote['quality']=='VALID'
    option=next(o for o in market['options'] if o['security_id']=='900001')
    option.update(bid=quote['bid'],ask=quote['ask'],bid_qty=quote['bid_qty'],
        ask_qty=quote['ask_qty'],quote_ts_ms=quote['quote_receive_ts_ms'],
        quote_source='DHAN_FULL_PACKET_RECEIVE',quote_time_kind=quote['quote_time_kind'],
        source_generation=quote['source_generation'],
        source_ref={'epoch':'synthetic-ipc-epoch','sequence':1})
    contract=market['futures_contract']
    setup=dict(futures_contract=contract,
        external_contract={'underlying':'NIFTY','instrument':'FUTIDX',
                           'symbol':'NIFTY-DEMO-FUT','expiry':contract['expiry']},
        direction='LONG',entry=24520,sl=24480,tp1=24580,tp2=24620,
        setup_at='2026-11-19T09:58:00+05:30',valid_until='2026-11-19T10:45:00+05:30',
        max_hold_minutes=15,max_rupee_risk=30000,max_premium_allocation=30000,
        max_lots=1,expiry_policy='NEAREST')
    result=preview(setup,market,now)
    assert result['status']=='PREVIEW_READY'
    assert result['selected']['security_id']=='900001'
    assert result['selected']['bid']==250.10 and result['selected']['ask']==250.15


def test_malformed_crossed_off_tick_and_identity_fail_closed():
    base=dict(type='Full Data',exchange_segment=2,security_id=900001)
    for raw,reason in ((packet(900002),'FULL_PACKET_HEADER_MISMATCH'),
                       (packet(ask=147.5),'INVALID_TOP_OF_BOOK'),
                       (packet(ask=148.0),'INVALID_TOP_OF_BOOK'),
                       (packet(bid_qty=0),'INVALID_TOP_OF_BOOK'),
                       (packet(ask_qty=0),'INVALID_TOP_OF_BOOK'),
                       (packet(bid=148.03),'OFF_TICK_TOP_OF_BOOK'),
                       (packet(bid=250.1003,ask=250.15),'OFF_TICK_TOP_OF_BOOK'),
                       (packet(bid=500.052,ask=500.10),'OFF_TICK_TOP_OF_BOOK'),
                       (packet()[:-1],'FULL_PACKET_IDENTITY_OR_LENGTH')):
        result=full_option_payload({**base,'_wire_packet':raw},1795053600123,metadata(),7)
        assert result['quality']=='INVALID' and result['reason']==reason

    raw=bytearray(packet())
    struct.pack_into('<B',raw,3,1)
    result=full_option_payload({**base,'_wire_packet':bytes(raw)},1795053600123,metadata(),7)
    assert result['reason']=='FULL_PACKET_HEADER_MISMATCH'


def test_bounded_verified_selection_and_same_owner_subscription_delta():
    meta=metadata()
    rows=[{**meta,'security_id':'900001'},
          {**meta,'security_id':'900002','metadata_ref':'other-master'}]
    assert desired_option_ids(rows,{'900001':meta,'900002':meta})==('900001',)
    assert desired_option_ids(rows*9,{'900001':meta})==()
    tree=ast.parse((Path(__file__).resolve().parents[1]/'collectors/dhan_depth_collector.py').read_text(encoding='utf-8'))
    function=next(node for node in tree.body if isinstance(node,ast.FunctionDef) and node.name=='sync_option_full_subscriptions')
    scope={'OPTION_FULL_SELECTION_LOCK':threading.Lock(),'DESIRED_OPTION_FULL_IDS':('900001',),
           'MarketFeed':MarketFeed}
    exec(compile(ast.Module(body=[function],type_ignores=[]),'same-owner-selection','exec'),scope)
    class ExistingFeed:
        def __init__(self): self.calls=[]
        def subscribe_symbols(self,symbols): self.calls.append(('add',symbols))
        def unsubscribe_symbols(self,symbols): self.calls.append(('remove',symbols))
    feed=ExistingFeed()
    active=scope['sync_option_full_subscriptions'](feed,())
    assert active==('900001',) and feed.calls==[('add',[(MarketFeed.NSE_FNO,'900001',MarketFeed.Full)])]
    scope['DESIRED_OPTION_FULL_IDS']=()
    assert scope['sync_option_full_subscriptions'](feed,active)==()
    assert feed.calls[-1]==('remove',[(MarketFeed.NSE_FNO,'900001',MarketFeed.Full)])
