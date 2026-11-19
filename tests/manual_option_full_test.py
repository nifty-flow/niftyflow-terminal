"""Credential-free selected-option Full-packet and same-owner subscription checks."""
import ast
from datetime import datetime
from pathlib import Path
import struct
import threading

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


def test_malformed_crossed_off_tick_and_identity_fail_closed():
    base=dict(type='Full Data',exchange_segment=2,security_id=900001)
    for raw,reason in ((packet(900002),'FULL_PACKET_HEADER_MISMATCH'),
                       (packet(ask=147.5),'INVALID_TOP_OF_BOOK'),
                       (packet(bid_qty=0),'INVALID_TOP_OF_BOOK'),
                       (packet(bid=148.03),'OFF_TICK_TOP_OF_BOOK'),
                       (packet()[:-1],'FULL_PACKET_IDENTITY_OR_LENGTH')):
        result=full_option_payload({**base,'_wire_packet':raw},1795053600123,metadata(),7)
        assert result['quality']=='INVALID' and result['reason']==reason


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
