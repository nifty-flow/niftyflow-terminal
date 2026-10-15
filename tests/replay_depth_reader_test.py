from backend.replay_engine import pair_depth_side_packets


def packet(ts, side, p0, q=100, snap='x'):
    return {
        'timestamp_ms': ts,
        'side': side,
        'snapshot_id': snap,
        'levels': {p0: q, p0 - 0.5 if side == 'BID' else p0 + 0.5: q - 10},
        'orders': {p0: 2, p0 - 0.5 if side == 'BID' else p0 + 0.5: 1},
    }


def test_side_ids_pair_by_timestamp():
    packets=[
        packet(1_700_000_000_000,'BID',100.0,snap='B001'),
        packet(1_700_000_000_100,'ASK',100.5,snap='A999'),
    ]
    books=list(pair_depth_side_packets(packets))
    assert len(books)==1
    b=books[0].payload
    assert b['best_bid']==100.0 and b['best_ask']==100.5
    assert b['bid_orders'][100.0]==2 and b['ask_orders'][100.5]==2
    print('PASS depth side packets pair by timestamp, not snapshot_id')


def test_outside_tolerance_does_not_pair():
    packets=[packet(1000,'BID',100.0),packet(3000,'ASK',100.5)]
    assert list(pair_depth_side_packets(packets,tolerance_ms=1500))==[]
    print('PASS depth packets outside tolerance are rejected')


def test_latest_side_state_pairs_when_opposite_arrives():
    packets=[
        packet(1000,'BID',100.0,q=100),
        packet(1100,'BID',100.0,q=150),
        packet(1200,'ASK',100.5,q=200),
    ]
    books=list(pair_depth_side_packets(packets))
    assert len(books)==1
    assert books[0].payload['bids'][100.0]==150
    print('PASS latest side state is paired with arriving opposite side')


def main():
    test_side_ids_pair_by_timestamp()
    test_outside_tolerance_does_not_pair()
    test_latest_side_state_pairs_when_opposite_arrives()
    print('Replay depth reader hardening tests: PASS')

if __name__=='__main__': main()
