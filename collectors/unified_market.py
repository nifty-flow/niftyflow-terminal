"""Side-effect-free unified feed contracts. No authentication or sockets here."""
from __future__ import annotations

from collections import Counter, deque
from datetime import datetime
import math
import hashlib
import inspect
import json
import random
import re
from pathlib import Path
from queue import Queue, Full, Empty
import struct
import time
from zoneinfo import ZoneInfo
if __package__:
    from .constituent_storage import partition_dir
else:
    from constituent_storage import partition_dir

IST = ZoneInfo('Asia/Kolkata')
RUNTIME_PATH_KEYS = ('COLLECTOR_DATA_ROOT','CONSTITUENTS_DATA_DIR','COLLECTOR_ENV_FILE',
                     'NSE_HOLIDAY_FILE','COLLECTOR_LOCK_FILE')


def validate_absolute_overrides(environ):
    for key in RUNTIME_PATH_KEYS:
        if key in environ and not Path(environ[key]).is_absolute():
            raise ValueError('Explicit absolute override required: '+key)


def verify_runtime_layout(environ):
    """Read only the operator's sanitized layout, never credential contents."""
    validate_absolute_overrides(environ)
    manifest=environ.get('UNIFIED_LAYOUT_MANIFEST','')
    if not manifest or not Path(manifest).is_absolute(): raise ValueError('Absolute UNIFIED_LAYOUT_MANIFEST required')
    plan=json.loads(Path(manifest).read_text(encoding='utf-8'))
    for key in RUNTIME_PATH_KEYS:
        if not environ.get(key) or environ[key] != plan['paths'][key] or environ[key] != plan['baseline_paths'][key]:
            raise ValueError('Original runtime path mismatch: '+key)
    info=Path(environ['COLLECTOR_LOCK_FILE']).stat()
    if [info.st_dev,info.st_ino] != plan['baseline_lock_identity']: raise ValueError('Singleton lock identity mismatch')


def verify_sdk_artifact(marketfeed_class):
    path = Path(inspect.getfile(marketfeed_class))
    if hashlib.sha256(path.read_bytes()).hexdigest() != 'ffa0b8d131b9912e2e620e17902153ffd184d57a84dd1bba95a7d520d5fb46b7':
        raise RuntimeError('Unified acquisition requires the verified production MarketFeed artifact')


def safe_error(error):
    """Never expose authentication query strings in feed error messages."""
    return re.sub(r'(wss?://|https?://)[^\s\'\"]+', '<redacted-url>', str(error))[:500]


class RetryPolicy:
    def __init__(self, initial=15, maximum=300, rate_initial=60, rate_maximum=300,
                 sustained_seconds=30, clock=time.monotonic, jitter=random.random):
        self.initial, self.maximum = initial, maximum
        self.rate_initial, self.rate_maximum = rate_initial, rate_maximum
        self.sustained_seconds, self.clock, self.jitter = sustained_seconds, clock, jitter
        self.streaks, self.valid_since = {}, {}

    def success(self, key):
        now = self.clock()
        since = self.valid_since.setdefault(key, now)
        if now - since >= self.sustained_seconds:
            self.streaks[key] = 0

    def failure(self, key, error):
        self.valid_since.pop(key, None)
        count = self.streaks.get(key, 0) + 1
        self.streaks[key] = count
        rate_limited = '429' in str(error) or 'too many requests' in str(error).lower()
        initial, maximum = (self.rate_initial, self.rate_maximum) if rate_limited else (self.initial, self.maximum)
        return min(maximum, initial * 2 ** min(count-1, 16)) * (1 + .2*self.jitter())
SYMBOLS = ('RELIANCE BHARTIARTL HDFCBANK ICICIBANK SBIN TCS BAJFINANCE LT '
           'KOTAKBANK HINDUNILVR SUNPHARMA INFY ADANIPORTS AXISBANK TITAN MARUTI '
           'ADANIENT M&M ITC HCLTECH ULTRACEMCO ETERNAL NTPC JSWSTEEL ONGC '
           'BAJAJFINSV BEL BAJAJ-AUTO NESTLEIND COALINDIA POWERGRID ASIANPAINT '
           'SHRIRAMFIN TATASTEEL HINDALCO GRASIM EICHERMOT INDIGO SBILIFE TRENT '
           'TECHM JIOFIN BSE HDFCLIFE APOLLOHOSP CIPLA TMPV DRREDDY TATACONSUM MAXHEALTH').split()


def resolve_equities(master):
    """Resolve exactly one cash-EQ security per current symbol; fail closed."""
    columns = {str(c).strip().lstrip('\ufeff').upper(): c for c in master.columns}
    def col(*names):
        return next((columns[n] for n in names if n in columns), None)
    sid = col('SEM_SMST_SECURITY_ID', 'SECURITY_ID', 'SECURITYID')
    exchange = col('SEM_EXM_EXCH_ID', 'EXCH_ID')
    segment = col('SEM_SEGMENT', 'SEGMENT')
    series = col('SEM_SERIES', 'SERIES')
    symbols = [columns[n] for n in ('UNDERLYING_SYMBOL', 'SEM_TRADING_SYMBOL', 'TRADING_SYMBOL', 'SM_SYMBOL_NAME',
               'SYMBOL_NAME', 'SEM_CUSTOM_SYMBOL', 'CUSTOM_SYMBOL', 'DISPLAY_NAME', 'SEM_SYMBOL_NAME') if n in columns]
    if not all((sid, exchange, segment, symbols)):
        raise ValueError('Instrument master lacks required equity identity columns')
    # Filter/normalize the master once. Never iterate the full derivatives-heavy
    # master separately for each requested symbol.
    norm = lambda key: master[key].astype(str).str.strip().str.upper()
    mask = norm(exchange).eq('NSE') & norm(segment).isin({'E', 'EQ', 'EQUITY'})
    instrument = col('INSTRUMENT', 'SEM_INSTRUMENT_NAME')
    instrument_type = col('INSTRUMENT_TYPE', 'SEM_EXCH_INSTRUMENT_TYPE')
    expiry = col('SM_EXPIRY_DATE', 'SEM_EXPIRY_DATE')
    if instrument:
        mask &= norm(instrument).eq('EQUITY')
    if instrument_type:
        mask &= norm(instrument_type).eq('ES')
    if expiry:
        mask &= norm(expiry).isin({'', 'NAN', 'NAT', 'NONE', '<NA>'})
    if series:
        mask &= norm(series).isin({'EQ', '', 'NAN'})
    cash = master.loc[mask, list(dict.fromkeys([sid] + symbols))]
    by_symbol = {symbol: set() for symbol in SYMBOLS}
    for column in symbols:
        values = cash[column].astype(str).str.strip().str.upper()
        selected = values.isin(by_symbol)
        for symbol, raw_id in zip(values[selected], cash.loc[selected, sid]):
            value = str(raw_id).strip().removesuffix('.0')
            if not value.isdigit() or int(value) <= 0:
                raise ValueError('Invalid equity security ID')
            by_symbol[symbol].add(str(int(value)))
    result = {}
    for symbol in SYMBOLS:
        ids = by_symbol[symbol]
        if len(ids) != 1:
            raise ValueError(f'Expected unique NSE cash mapping for {symbol}: {len(ids)} matches; '
                             f'eligible_cash_rows={len(cash)}; symbol_columns={symbols}; '
                             'required NSE/equity segment, EQUITY instrument, ES type, EQ or blank series, no expiry; '
                             'inspect public master identities; no subscription started')
        value = ids.pop()
        if value in result:
            raise ValueError('Equity security ID collision')
        result[value] = symbol
    return result


def split_packets(data):
    """Validate a complete market frame before returning any constituent packet."""
    if not isinstance(data, (bytes, bytearray)) or len(data) > 1024 * 1024:
        raise ValueError('Invalid market frame')
    packets = []
    offset = 0
    minimum = {2: 16, 3: 112, 4: 50, 5: 12, 6: 16, 7: 8, 8: 162, 50: 10}
    while offset < len(data):
        if len(data) - offset < 8:
            raise ValueError('Truncated market header')
        code, size = struct.unpack_from('<BH', data, offset)
        if size < minimum.get(code, 8) or offset + size > len(data):
            raise ValueError('Invalid market packet length')
        packets.append(bytes(data[offset:offset + size]))
        offset += size
    if not packets:
        raise ValueError('Empty market frame')
    return packets


def source_timestamp(packet):
    code = packet[0]
    offset = 12 if code == 2 else 14 if code in {4, 8} else None
    if offset is None: return None
    epoch = struct.unpack_from('<I', packet, offset)[0]
    return epoch*1000 if epoch > 0 else None


def futures_ltt_raw_epoch(packet, security_id):
    """Original SDK uint32 LTT, not a verified exchange instant.

    Accept only a complete pinned-v2 NSE_FNO Full packet for the routed ID.
    Zero is unavailable, as in source_timestamp; never infer from SDK LTT/receipt.
    """
    if not isinstance(packet, (bytes, bytearray)) or len(packet) != 162:
        return None
    code, size, segment, sid = struct.unpack_from('<BHBI', packet)
    if (code, size, segment) != (8, 162, 2) or sid <= 0 or str(sid) != str(security_id):
        return None
    value = struct.unpack_from('<I', packet, 14)[0]
    return value if value > 0 else None


def validate_depth_frame(data, *, check_identity=True):
    """Validate framing; acquisition preserves evidence before IPC rejection.

    The default retains the existing futures-only boundary. The acquisition
    caller may preserve structurally decodable wrong-identity observations in
    primary storage and invalidate analytical IPC using the decoded identity.
    """
    if not isinstance(data, (bytes, bytearray)) or not 12 <= len(data) <= 1024*1024:
        raise ValueError('Invalid depth frame size')
    offset = 0
    while offset < len(data):
        if len(data)-offset < 12: raise ValueError('Truncated depth header')
        size, code, segment, sid, rows = struct.unpack_from('<hBBiI', data, offset)
        if size < 12 or offset+size > len(data): raise ValueError('Invalid depth packet length')
        if code in {41, 51}:
            if (not 1 <= rows <= 200 or size != 12+rows*16 or
                    (check_identity and (segment != 2 or sid <= 0))):
                raise ValueError('Invalid futures depth observation boundary')
        elif code != 50:
            raise ValueError('Unknown depth response code')
        offset += size


def market_route(response, futures_id, spot_id, equities):
    if not isinstance(response, dict):
        return None
    identity = (str(response.get('exchange_segment')), str(response.get('security_id')), response.get('type'))
    if identity == ('2', str(futures_id), 'Full Data'):
        return 'futures'
    if identity == ('0', str(spot_id), 'Ticker Data'):
        return 'spot'
    if identity[0] == '1' and identity[1] in equities and identity[2] in {'Quote Data', 'Previous Close'}:
        return 'equity_quote'
    return None


class EquityQuotes:
    def __init__(self, mapping):
        self.mapping = mapping
        self.previous_close = {}
        self.session = None
        self.ages = {}
        self.counters = Counter()

    def parse(self, packet, received_at):
        day = received_at.astimezone(IST).date().isoformat()
        if day != self.session:
            self.session = day
            self.previous_close.clear()
            self.ages.clear()
        code, size, segment, sid = struct.unpack_from('<BHBI', packet)
        if segment != 1 or str(sid) not in self.mapping:
            self.counters['unknown'] += 1
            return None
        if code == 6:
            if len(packet) < 16:
                raise ValueError('Short previous-close packet')
            value = struct.unpack_from('<f', packet, 8)[0]
            if not math.isfinite(value) or value <= 0:
                raise ValueError('Invalid previous close')
            self.previous_close[str(sid)] = value
            return None
        if code != 4 or len(packet) < 50:
            return None
        # Preserve the existing reference collector's field types/precision,
        # including signed LTQ/volume semantics, rather than SDK display strings.
        ltp, ltq, epoch, atp, volume, sell, buy, op, close, high, low = struct.unpack_from('<fhifiiiffff', packet, 8)
        if not all(math.isfinite(v) for v in (ltp, atp, op, close, high, low)) or ltp <= 0:
            raise ValueError('Invalid equity prices')
        row = dict(received_at=received_at.isoformat(), received_at_epoch_ms=int(received_at.timestamp()*1000),
                   session_date=day, symbol=self.mapping[str(sid)], security_id=str(sid), exchange_segment='NSE_EQ',
                   ltp=float(ltp), ltq=int(ltq), ltt=datetime.fromtimestamp(epoch, IST).isoformat() if epoch > 0 else None,
                   atp=float(atp), volume=int(volume), total_sell_qty=int(sell), total_buy_qty=int(buy),
                   day_open=float(op), day_close=float(close), day_high=float(high), day_low=float(low),
                   previous_close=self.previous_close.get(str(sid)), feed_response_code=code)
        self.ages[str(sid)] = row['received_at_epoch_ms']
        self.counters['quotes'] += 1
        return row

    def accept(self, packet, received_at):
        """A bad equity observation cannot reconnect the core market socket."""
        try:
            return self.parse(packet, received_at)
        except (ValueError, struct.error, OverflowError, OSError):
            self.counters['invalid_packets'] += 1
            return None


class EquityWriter:
    """Bounded independent writer; acquisition only performs put_nowait."""
    def __init__(self, root, maxsize=100000):
        self.root = Path(root)
        self.queue = Queue(maxsize=maxsize)
        self.drops = 0
        self.errors = 0
        self.parts = 0

    def put(self, row):
        try:
            self.queue.put_nowait(row)
        except Full:
            self.drops += 1

    def run(self, stop):
        import pandas as pd
        pending = []
        last = time.monotonic()
        while not stop.is_set() or not self.queue.empty() or pending:
            try:
                pending.append(self.queue.get(timeout=.25))
            except Empty:
                pass
            if pending and (len(pending) >= 500 or time.monotonic()-last >= 5 or stop.is_set()):
                # Never mix trading sessions in a partition, including at shutdown.
                for day in sorted({r['session_date'] for r in pending}):
                    rows = [r for r in pending if r['session_date'] == day]
                    try:
                        directory = partition_dir(self.root, day)
                        directory.mkdir(parents=True, exist_ok=True)
                        self.parts += 1
                        path = directory / f'part-{time.time_ns()}-{self.parts:05d}.parquet'
                        temp = path.with_suffix('.parquet.tmp')
                        pd.DataFrame(rows).to_parquet(temp, index=False, engine='pyarrow', compression='snappy')
                        temp.replace(path)
                    except Exception:
                        self.errors += 1
                        self.drops += len(rows)
                pending.clear()
                last = time.monotonic()
