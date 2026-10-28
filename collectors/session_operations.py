"""Session calendar and durable operational evidence for the existing collector."""
from datetime import datetime, time, timedelta, timezone
import json
import os
from pathlib import Path
import threading
import time as clock

IST = timezone(timedelta(hours=5, minutes=30))


def write_durable_json(path, document):
    """Existing collector checkpoint ordering: file fsync, rename, directory fsync.

    Call from an operations/writer thread, never a market-data callback. A
    successful return attests to this local filesystem contract, not acquisition
    completeness or successful notification delivery.
    """
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix('.tmp')
    with temporary.open('w', encoding='utf-8') as output:
        json.dump(document, output, sort_keys=True)
        output.flush(); os.fsync(output.fileno())
    temporary.replace(path)
    if os.name != 'nt':
        fd = os.open(path.parent, os.O_RDONLY)
        try: os.fsync(fd)
        finally: os.close(fd)
# NSE equities/F&O calendar, reviewed 2026-10-21:
# https://www.nseindia.com/resources/exchange-communication-holidays
HOLIDAYS_2026 = dict.fromkeys((
    '01-15', '01-26', '03-03', '03-26', '03-31', '04-03', '04-14',
    '05-01', '05-28', '06-26', '09-14', '10-02', '10-20', '11-08',
    '11-10', '11-24', '12-25'), 'NSE holiday')
_CALENDARS = {}


def _calendar(path):
    # Session checks also run on the packet path: never read JSON per packet.
    key = str(path)
    now = clock.monotonic()
    cached = _CALENDARS.get(key)
    if cached and 0 <= now - cached[0] < 30:
        return cached[1]
    config = json.loads(Path(path).read_text(encoding='utf-8'))
    _CALENDARS[key] = (now, config)
    return config


def session_for(now, path):
    """Known calendar coverage only. Explicit special hours override closures."""
    now = now.astimezone(IST)
    day = now.date().isoformat()
    result = dict(date=day, status='UNKNOWN', reason='Calendar unavailable/uncovered')
    try:
        config = _calendar(path)
        if not isinstance(config, dict): raise ValueError('Calendar must be an object')
        structured = 'years' in config
        holidays = config.get('holidays', {}) if structured else config
        special = config.get('special_sessions', {}) if structured else {}
        years = config.get('years', [2026])
        if config and not structured and all(k.isdigit() and len(k) == 4 for k in config):
            # Existing Oracle calendar: {"2026": {"10-20": "Dussehra"}}.
            years = [int(year) for year in config]
            if not all(isinstance(entries, dict) for entries in config.values()):
                raise ValueError('Invalid year calendar')
            holidays = {year+'-'+day: name for year, entries in config.items() for day, name in entries.items()}
        if not isinstance(holidays, dict) or not isinstance(special, dict): raise ValueError('Invalid calendar')
        for key, value in holidays.items():
            datetime.strptime(key, '%Y-%m-%d')
            if not isinstance(value, str): raise ValueError('Invalid holiday')
        if now.year not in years: return result
        # A stale legacy file cannot silently reopen a verified exchange holiday.
        holiday = holidays.get(day) or (HOLIDAYS_2026.get(day[5:]) if now.year == 2026 else None)
        hours = special.get(day)
        if hours is None and (holiday or now.weekday() >= 5):
            return dict(result, status='CLOSED', reason=holiday or 'Weekend')
        hours = hours or dict(open='09:15', close='15:40', auth='08:50', report='09:20')
        opening = datetime.combine(now.date(), time.fromisoformat(hours['open']), IST)
        closing = datetime.combine(now.date(), time.fromisoformat(hours['close']), IST)
        auth = (datetime.combine(now.date(), time.fromisoformat(hours['auth']), IST)
                if 'auth' in hours else opening - timedelta(minutes=25))
        report = (datetime.combine(now.date(), time.fromisoformat(hours['report']), IST)
                  if 'report' in hours else opening + timedelta(minutes=5))
        if not auth <= opening < report < closing: raise ValueError('Invalid session hours')
        return dict(result, status='TRADING', reason='Configured session', open=opening,
                    close=closing, auth=auth, report=report)
    except (OSError, ValueError, TypeError, KeyError):
        return result


class Operations:
    """One collector owner; reserve notification attempts durably before sending.

    Telegram has no idempotency key: a crash/network timeout may lose a report,
    but must not repeatedly send it. Delivery state is retained for inspection.
    """
    def __init__(self, path, sender):
        self.path, self.sender = Path(path), sender
        self.lock = threading.RLock()
        self.state = json.loads(self.path.read_text()) if self.path.exists() else {'sessions': {}}
        self.started = None
        for session in self.state['sessions'].values():
            for item in session['incidents'].values():
                item.pop('good_since', None)
                item.pop('progress', None)

    def save(self):
        with self.lock:
            self._save_locked()

    def _save_locked(self):
        write_durable_json(self.path, self.state)

    def day(self, date):
        return self.state['sessions'].setdefault(date, {'reports': {}, 'incidents': {}, 'received': {}})

    def once(self, date, key, text):
        with self.lock:
            reports = self.day(date)['reports']
            if key in reports: return False
            reports[key] = 'ATTEMPTED'
            self.save()
            try: delivered = self.sender(text)
            except Exception: delivered = False
            reports[key] = 'SENT' if delivered else 'DELIVERY_UNCONFIRMED'
            self.save()
            return delivered

    def authentication_validated(self, date, now):
        """Profile validation confirms auth recovery; market recovery is separate."""
        with self.lock:
            item = self.day(date)['incidents'].get('auth', {})
            if item.get('open'):
                item['seconds'] += max(0, now - item['opened_at'])
                item['open'] = False
                item.pop('bad_since', None)
                self.once(date, f'auth:{item["number"]}:recovered',
                          'RECOVERED auth: Dhan token Profile validated; market-data health checked separately')
            elif not item.get('number'):
                self.once(date, 'auth-result', 'AUTH SUCCESS: Dhan token Profile validated; session '+date)
            self.save()

    def observe(self, date, component, healthy, now, *, active=True, progress=None,
                detail='', grace=60, persistence=30, failure_key=None):
        with self.lock:
            if not active: return
            if self.started is None: self.started = now
            incidents = self.day(date)['incidents']
            item = incidents.setdefault(component, {'open': False, 'number': 0, 'seconds': 0})
            if healthy:
                item.pop('bad_since', None)
                if item['open']:
                    # Require two fresh progressing observations, not a socket or cached packet.
                    first = item.setdefault('good_since', now)
                    previous = item.get('progress')
                    item['progress'] = progress
                    if now - first >= 5 and progress is not None and previous is not None and progress > previous:
                        item['seconds'] += max(0, now - item['opened_at'])
                        item['open'] = False
                        self.once(date, f'{component}:{item["number"]}:recovered',
                                  f'RECOVERED {component}: fresh valid observations; {detail}')
            else:
                item.pop('good_since', None)
                item.pop('progress', None)
                since = item.setdefault('bad_since', now)
                if not item['open'] and now - self.started >= grace and now - since >= persistence:
                    item.update(open=True, number=item['number'] + 1, opened_at=since)
                    self.once(date, failure_key or f'{component}:{item["number"]}:failed', f'FAILED {component}: {detail}')
            self.save()


def parquet_evidence(directories, date):
    """Read-only footer/schema audit of immutable final parts, never collection counters."""
    import pyarrow.parquet as pq
    result = {}
    for kind, directory in directories.items():
        root = Path(directory) / date.replace('-', '/')
        files = sorted(root.glob('*.parquet'))
        rows, errors = 0, 0
        for path in files:
            try:
                part = pq.ParquetFile(path)
                rows += part.metadata.num_rows
                _ = part.schema_arrow
            except Exception: errors += 1
        result[kind] = dict(files=len(files), rows=rows, unreadable=errors,
                            temporary=len(list(root.glob('*.tmp'))), evidence='READABLE_PARQUET_FOOTERS')
    return result


class FlushBarrier:
    def __init__(self):
        self.done = threading.Event()
        self.ok = False


def report_status(feeds, persisted, writer_ok, drops):
    core = ('depth', 'futures', 'spot')
    if not writer_ok or any(not feeds.get(k, {}).get('valid_fresh') or
            persisted.get(k, {}).get('rows', 0) <= 0 or persisted[k]['unreadable'] or
            persisted[k]['temporary'] for k in core): return 'FAIL'
    options = persisted.get('options', {})
    if (any(v is None or v > 0 for v in drops.values()) or not feeds.get('options', {}).get('valid_fresh')
            or options.get('rows', 0) <= 0 or options.get('unreadable', 0) or options.get('temporary', 0)):
        return 'DEGRADED'
    return 'PASS'
