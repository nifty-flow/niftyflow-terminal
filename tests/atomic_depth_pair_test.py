"""Synthetic atomic-book contracts; no collector import or historical inputs."""
from copy import deepcopy
import time
from queue import Queue
import threading

import pytest

from backend.engine import OrderBookEngine
from backend.replay_engine import pair_depth_side_packets
from tests.unified_ipc_test import event, handshake, subscriber, warm


def rows(price):
    return [dict(price=price, quantity=10, orders=1)]


def test_bid_does_not_mutate_committed_book_or_any_accessor():
    book = OrderBookEngine(99)
    assert book.apply_side('bid', rows(100), 1000) is None
    assert book.apply_side('ask', rows(101), 1001)
    before = deepcopy((book.snapshot(), book.normalized_book(), book.current_dom()))
    assert book.apply_side('bid', rows(102), 1002) is None
    assert (book.snapshot(), book.normalized_book(), book.current_dom()) == before
    assert book.causal_book(1002)['best_bid'] == 100
    assert book.apply_side('ask', rows(103), 1003)['best_bid'] == 102
    assert len(book.history) == 2


def test_distinct_pairs_in_same_millisecond_are_not_dropped():
    book = OrderBookEngine(99)
    for bid, ask in [(100, 101), (102, 103), (102, 103)]:
        assert book.apply_side('bid', rows(bid), 1000) is None
        assert book.apply_side('ask', rows(ask), 1000)
    assert len(book.history) == 3


@pytest.mark.parametrize('bad', ['orphan', 'duplicate', 'late', 'backward', 'malformed'])
def test_bad_pair_invalidates_book_without_repair(bad):
    book = OrderBookEngine(99)
    book.apply_side('bid', rows(100), 1000)
    book.apply_side('ask', rows(101), 1001)
    with pytest.raises(ValueError):
        if bad == 'orphan': book.apply_side('ask', rows(103), 1002)
        else:
            book.apply_side('bid', rows(102), 1002)
            if bad == 'duplicate': book.apply_side('bid', rows(104), 1003)
            elif bad == 'late': book.apply_side('ask', rows(103), 2503)
            elif bad == 'backward': book.apply_side('ask', rows(103), 1001)
            else: book.apply_side('ask', [{'price': float('nan'), 'quantity': 1, 'orders': 1}], 1003)
    assert book.normalized_book() is None
    assert book.best_bid is None and book.best_ask is None
    assert len(book.history) == 1


def test_pending_rows_are_copied_and_missing_ask_expires_on_causal_read():
    book = OrderBookEngine(99)
    source = rows(100)
    book.apply_side('bid', source, 1000)
    source[0]['price'] = 999
    book.apply_side('ask', rows(101), 1001)
    assert book.best_bid == 100
    book.apply_side('bid', rows(102), 1002)
    assert book.causal_book(2503) is None
    with pytest.raises(ValueError): book.apply_side('ask', rows(103), 2504)


def test_bootstrap_cannot_hide_duplicate_bid_or_pair_on_old_ask():
    s, emitted, resets, _ = subscriber()
    ts = int(time.time()*1000)
    handshake(s, ts)
    s.consume(event(1, ts=ts), ts)
    with pytest.raises(ValueError): s.consume(event(2, ts=ts+1), ts+1)
    assert not emitted and resets[-1] == 'invalid_or_gap'


def test_bootstrap_waits_for_new_pending_bid_ask_before_flushing():
    s, emitted, _, _ = subscriber()
    ts = int(time.time()*1000); handshake(s, ts)
    for e in [event(1, ts=ts), event(2, side='ask', ts=ts+1),
              event(3, ts=ts+2), event(4, 'futures', ts=ts+3), event(5, 'spot', ts=ts+4)]:
        s.consume(e, ts+4)
    assert not s.ready and not emitted
    s.consume(event(6, side='ask', ts=ts+5), ts+5)
    assert s.ready
    assert [e['sequence'] for e in emitted if e['stream']=='depth'] == [3, 6]


def test_generation_barrier_and_gap_clear_pending():
    s, emitted, resets, _ = subscriber()
    ts = int(time.time()*1000); handshake(s, ts); warm(s, ts)
    s.consume(event(5, ts=ts+1), ts+1)
    barrier = event(6, ts=ts+2)
    barrier.update(stream='control', payload={'state':'RECONNECTING','feed':'depth_nifty'})
    s.consume(barrier, ts+2)
    assert not s.ready and resets[-1]=='upstream'
    fresh = event(7, ts=ts+3); fresh.update(stream='control',payload={'state':'RECEIVING'})
    s.consume(fresh, ts+3)
    s.consume(event(8, side='ask', ts=ts+4), ts+4)
    assert not s.ready
    with pytest.raises(ValueError): s.consume(event(10, ts=ts+5), ts+5)
    assert resets[-1]=='invalid_or_gap'


def packet(side, price, ns, generation='fixture-generation'):
    return dict(side=side, levels={price:10}, orders={price:1}, timestamp_ms=ns//1000000,
                source_timestamp_ns=ns, generation=generation, security_id=99)


def test_strict_replay_matches_live_and_uses_ask_precision():
    t=1700000000000000000
    stream=[packet('BID',100,t),packet('ASK',101,t+100),
            packet('BID',102,t+200),packet('ASK',103,t+300)]
    records=list(pair_depth_side_packets(stream, mode='atomic'))
    assert [(r.payload['best_bid'],r.payload['best_ask']) for r in records]==[(100,101),(102,103)]
    assert [r.source_timestamp_ns for r in records]==[t+100,t+300]
    assert [r.timestamp_ms for r in records]==[t//1000000]*2
    live=OrderBookEngine(99)
    for p in stream: live.apply_side(p['side'],rows(next(iter(p['levels']))),p['timestamp_ms'])
    assert live.normalized_book()['best_bid']==records[-1].payload['best_bid']
    assert len(live.history)==2


@pytest.mark.parametrize('bad', ['unknown','generation','duplicate','orphan','identity','late'])
def test_strict_replay_fails_closed(bad):
    t=1700000000000000000
    bid=packet('BID',100,t); ask=packet('ASK',101,t+1)
    if bad=='unknown': bid.pop('generation'); ask.pop('generation')
    elif bad=='generation': ask['generation']='different'
    elif bad=='identity': ask['security_id']=100
    elif bad=='late': ask['source_timestamp_ns']=t+1500000001; ask['timestamp_ms']=ask['source_timestamp_ns']//1000000
    stream=[bid,ask] if bad not in ('orphan','duplicate') else [ask] if bad=='orphan' else [bid,dict(bid),ask]
    with pytest.raises(ValueError): list(pair_depth_side_packets(stream, mode='atomic'))


@pytest.mark.parametrize('boundary', ['control', 'hello', 'gap', 'identity', 'session', 'late', 'malformed'])
def test_subscriber_boundaries_invalidate_pending_and_committed_engine(boundary):
    from collectors.local_ipc import Subscriber
    current = [OrderBookEngine(99)]
    observations, resets = [], []
    def deliver(e):
        if e['stream'] == 'depth':
            result = current[0].apply_side(e['payload']['side'], e['payload']['rows'], e['received_ts_ms'])
            if result: observations.append(result)
        elif e['stream'] == 'futures':
            observations.append(current[0].causal_book(e['received_ts_ms']))
    def reset(reason):
        current[0] = OrderBookEngine(99)
        resets.append(reason)
    s = Subscriber('unused', deliver, reset, lambda _:None)
    ts = int(time.time()*1000)
    handshake(s, ts); warm(s, ts)
    s.consume(event(5, ts=ts+1), ts+1)
    assert current[0].best_bid == 100
    next_event = event(6, side='ask', ts=ts+2)
    if boundary == 'control':
        next_event.update(stream='control', payload=dict(state='RECONNECTING', reason='depth_generation_start'))
    elif boundary == 'hello':
        next_event = dict(schema_version=1, event_type='hello', epoch='new', sequence=0)
    elif boundary == 'gap': next_event['sequence'] = 7
    elif boundary == 'identity': next_event['security_id'] = '100'
    elif boundary == 'session': next_event = event(6, side='ask', ts=ts+86400000)
    elif boundary == 'late': next_event = event(6, side='ask', ts=ts+1502)
    elif boundary == 'malformed': next_event['payload']['rows'][0]['quantity'] = -1
    if boundary in ('control', 'hello', 'session'):
        s.consume(next_event, next_event.get('received_ts_ms', ts+2))
    else:
        with pytest.raises(ValueError): s.consume(next_event, next_event['received_ts_ms'])
    assert not s.ready and current[0].normalized_book() is None
    assert len([o for o in observations if o and o.get('type') == 'orderbook']) == 1
    assert resets


def test_publisher_loss_discards_queued_counterpart_and_forces_handshake():
    from collectors.local_ipc import Publisher
    from tests.unified_ipc_test import wait_for
    p = Publisher('unused', capacity=1)
    disconnected = []
    class Peer:
        def shutdown(self, *_): disconnected.append(True)
        def close(self): pass
    peer = Peer()
    p.clients[peer] = Queue()
    assert p.publish('depth', {'side':'bid','rows':rows(100)}, 1000, 99, 2)
    # The generation control is lost under real queue pressure. The existing
    # distributor must disconnect instead of publishing the queued BID/ASK.
    assert not p.publish('control', {'state':'RECONNECTING'}, 1001)
    worker = threading.Thread(target=p._distribute)
    worker.start()
    try:
        wait_for(lambda: bool(disconnected))
        assert peer not in p.clients and p.queue.empty()
        assert p.counters['publisher_drops'] == 1
    finally:
        p.stop_event.set()
        worker.join(timeout=2)
        assert not worker.is_alive()


@pytest.mark.parametrize('boundary', ['identity', 'session'])
def test_live_engine_cannot_pair_across_identity_or_session(boundary):
    import pandas as pd
    ts = pd.Timestamp('2026-10-06T23:59:59.999+05:30').value//1_000_000
    book = OrderBookEngine(99)
    book.apply_side('bid', rows(100), ts)
    if boundary == 'identity': book.security_id = 100
    with pytest.raises(ValueError):
        book.apply_side('ask', rows(101), ts+(1 if boundary == 'session' else 0))
    assert book.normalized_book() is None
