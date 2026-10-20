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


def _write_timestamp_tie_fixture(tmp_path):
    """Synthetic BID→ASK evidence; no historical prices/data are bundled."""
    import pandas as pd

    rows = []
    for snapshot, (received, side, best) in enumerate([
        ('2026-10-06T09:15:09.000000+05:30', 'Bid', 100.0),
        ('2026-10-06T09:15:09.100000+05:30', 'Ask', 101.0),
        ('2026-10-06T09:15:09.247646+05:30', 'Bid', 100.25),
        ('2026-10-06T09:15:09.248419+05:30', 'Ask', 101.25),
    ], start=1):
        for level in range(1, 201):
            rows.append({
                'received_at': pd.Timestamp(received), 'side': side,
                'snapshot_id': snapshot, 'security_id': 999,
                'level': level,
                'price': best + (level - 1) * (-0.1 if side == 'Bid' else 0.1),
                'quantity': 100, 'orders': 1,
            })
    path = tmp_path / 'depth200_synthetic.parquet'
    pd.DataFrame(rows).to_parquet(path, index=False)
    return path


def test_recorded_bid_then_ask_order_survives_millisecond_rounding(tmp_path):
    """Known failure: the current reader sorts the later ASK ahead of BID."""
    from collections import Counter
    from backend.replay_engine import _iter_depth_side_packets

    packets = list(_iter_depth_side_packets([_write_timestamp_tie_fixture(tmp_path)], Counter()))
    assert [p['side'] for p in packets] == ['BID', 'ASK', 'BID', 'ASK']


def test_distinct_side_updates_both_produce_their_intermediate_book(tmp_path):
    """Known failure: a valid intermediate book and the final BID update disappear."""
    from collections import Counter
    from backend.replay_engine import iter_depth_books

    books = list(iter_depth_books([_write_timestamp_tie_fixture(tmp_path)], Counter()))
    assert [(b.payload['best_bid'], b.payload['best_ask']) for b in books] == [
        (100.0, 101.0), (100.25, 101.0), (100.25, 101.25),
    ]


def test_same_millisecond_merge_needs_original_cross_stream_order():
    """Known incompatibility: no current ReplayRecord field carries source precision."""
    from backend.replay_engine import ReplayRecord

    # The later depth update must not become available to the earlier quote.
    depth = ReplayRecord(1000, 0, 1, 'depth', {'received_at': '1970-01-01T00:00:01.000800+00:00'})
    futures = ReplayRecord(1000, 1, 1, 'futures', {'received_at': '1970-01-01T00:00:01.000700+00:00'})
    ordered = sorted([depth, futures], key=lambda r: r.sort_key())
    assert [r.kind for r in ordered] == ['futures', 'depth']


def test_depth_and_futures_timestamp_projection_is_monotone_in_source_order():
    """Known incompatibility: depth rounds forward while the quote normalizer truncates."""
    from collections import Counter
    import pandas as pd
    from backend.replay_engine import _vectorized_depth_timestamp_ms, normalize_futures_packet

    earlier = pd.Series([pd.Timestamp('2026-10-06T09:15:09.100800+05:30')])
    later = pd.Timestamp('2026-10-06T09:15:09.100900+05:30')
    depth_ms = int(_vectorized_depth_timestamp_ms(earlier, pd).iloc[0])
    futures_ms, _ = normalize_futures_packet({'received_at': later, 'ltp': 100.5}, Counter())
    assert depth_ms <= futures_ms


def test_pairing_tolerance_includes_1500_ms_but_not_1501_ms():
    for difference, expected in [(1500, 1), (1501, 0)]:
        books = list(pair_depth_side_packets([
            packet(1000, 'BID', 100), packet(1000 + difference, 'ASK', 101),
        ]))
        assert len(books) == expected


def test_identical_repeated_side_does_not_duplicate_a_book():
    ask = packet(1001, 'ASK', 101)
    books = list(pair_depth_side_packets([packet(1000, 'BID', 100), ask, dict(ask)]))
    assert len(books) == 1


def test_one_side_split_across_files_is_reconstructed_once(tmp_path):
    import pandas as pd
    from collections import Counter
    from backend.replay_engine import _iter_depth_side_packets, iter_depth_books

    source = pd.read_parquet(_write_timestamp_tie_fixture(tmp_path)).iloc[:400]
    first, second = tmp_path / 'first.parquet', tmp_path / 'second.parquet'
    source.iloc[:100].to_parquet(first, index=False)
    source.iloc[100:].to_parquet(second, index=False)
    packets = list(_iter_depth_side_packets([first, second], Counter()))
    assert [len(p['levels']) for p in packets] == [200, 200]
    assert len(list(iter_depth_books([first, second], Counter()))) == 1


def test_depth_reconstruction_is_deterministic(tmp_path):
    from collections import Counter
    from backend.replay_engine import iter_depth_books

    source = _write_timestamp_tie_fixture(tmp_path)
    assert list(iter_depth_books([source], Counter())) == list(iter_depth_books([source], Counter()))


def main():
    test_side_ids_pair_by_timestamp()
    test_outside_tolerance_does_not_pair()
    test_latest_side_state_pairs_when_opposite_arrives()
    print('Replay depth reader hardening tests: PASS')

if __name__=='__main__': main()
