"""Optional bounded NIFTY option Full packets on the existing market-feed owner.

Packet receive time is an observation time, never an exchange quote timestamp.
The raw v2 Full header and first five-level depth row are checked before IPC.
"""
import math
import struct

MAX_OPTION_FULL = 16


def desired_option_ids(rows, contracts):
    """Only the already bounded chain shortlist with retained master identity."""
    if not isinstance(rows, list) or len(rows) > MAX_OPTION_FULL:
        return ()
    selected = set()
    for row in rows:
        if not isinstance(row, dict): continue
        sid = str(row.get('security_id') or '')
        metadata = contracts.get(sid)
        if not metadata or not row.get('metadata_ref'): continue
        if any(row.get(key) != metadata.get(key) for key in
               ('symbol', 'segment', 'underlying', 'expiry', 'strike', 'type',
                'lot_size', 'tick_size', 'metadata_ref')):
            continue
        selected.add(sid)
    return tuple(sorted(selected, key=int))


def full_option_payload(response, received_ms, metadata, generation):
    """Return one validated packet observation or an explicit invalidation."""
    packet = response.get('_wire_packet') if isinstance(response, dict) else None
    sid = str(response.get('security_id') or '') if isinstance(response, dict) else ''
    if not metadata or not sid.isdigit() or not isinstance(received_ms, int) or generation < 1:
        raise ValueError('Option Full identity or generation unavailable')
    base = dict(market='NIFTY', security_id=sid, source_generation=generation,
                quote_time_kind='COLLECTOR_PACKET_RECEIVE', source_quote_ts_ms=None,
                metadata_ref=metadata['metadata_ref'], quality='INVALID')
    if (response.get('type') != 'Full Data' or str(response.get('exchange_segment')) != '2'
            or not isinstance(packet, (bytes, bytearray)) or len(packet) != 162):
        return {**base, 'reason':'FULL_PACKET_IDENTITY_OR_LENGTH'}
    code, size, segment, raw_sid = struct.unpack_from('<BHBI', packet)
    if (code, size, segment, raw_sid) != (8, 162, 2, int(sid)):
        return {**base, 'reason':'FULL_PACKET_HEADER_MISMATCH'}
    bid_qty, ask_qty, _, _, bid, ask = struct.unpack_from('<IIHHff', packet, 62)
    tick = metadata.get('tick_size')
    if (not isinstance(tick, (int, float)) or not math.isfinite(tick) or tick <= 0
            or not math.isfinite(bid) or not math.isfinite(ask)
            or bid <= 0 or ask <= bid or bid_qty <= 0 or ask_qty <= 0):
        return {**base, 'reason':'INVALID_TOP_OF_BOOK'}
    if abs(bid/tick-round(bid/tick)) > 1e-4 or abs(ask/tick-round(ask/tick)) > 1e-4:
        return {**base, 'reason':'OFF_TICK_TOP_OF_BOOK'}
    return {**base, 'quality':'VALID', 'bid':round(bid, 4), 'ask':round(ask, 4),
            'bid_qty':bid_qty, 'ask_qty':ask_qty, 'quote_receive_ts_ms':received_ms}
