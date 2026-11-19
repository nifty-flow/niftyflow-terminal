import asyncio
import contextlib
import fcntl
import io
import hashlib
from io import BytesIO
import json
import logging
import os
import sys
import threading
import time
import uuid
from datetime import datetime, time as dt_time, timedelta, timezone
from itertools import count
from pathlib import Path
from queue import Empty, Full, Queue

import pandas as pd
import pyotp
import requests
from dotenv import load_dotenv
from dhanhq import DhanContext, FullDepth, MarketFeed

if __package__:
    from .session_operations import Operations, session_for, parquet_evidence, FlushBarrier, report_status
    from .unified_market import (EquityQuotes, EquityWriter, RetryPolicy, market_route, resolve_equities,
                                split_packets, safe_error, verify_sdk_artifact, source_timestamp, validate_depth_frame,
                                validate_absolute_overrides, verify_runtime_layout, futures_ltt_raw_epoch)
    from .local_ipc import Publisher
    from .source_receipt import SourceReceipt, TrackedBatch, daily_plan, DAILY_POLICY
    from .constituent_storage import write_mapping
    from .instrument_provenance import preserve_provenance, review_provenance
    from .manual_option_full import desired_option_ids, full_option_payload
else:
    from session_operations import Operations, session_for, parquet_evidence, FlushBarrier, report_status
    from unified_market import (EquityQuotes, EquityWriter, RetryPolicy, market_route, resolve_equities,
                                split_packets, safe_error, verify_sdk_artifact, source_timestamp, validate_depth_frame,
                                validate_absolute_overrides, verify_runtime_layout, futures_ltt_raw_epoch)
    from local_ipc import Publisher
    from source_receipt import SourceReceipt, TrackedBatch, daily_plan, DAILY_POLICY
    from constituent_storage import write_mapping
    from instrument_provenance import preserve_provenance, review_provenance
    from manual_option_full import desired_option_ids, full_option_payload


# ============================================================
# CONFIGURATION
# ============================================================

BASE_DIR = Path(__file__).resolve().parent
ENV_FILE = Path(os.getenv("COLLECTOR_ENV_FILE", str(BASE_DIR / ".env")))
NSE_HOLIDAY_FILE = Path(os.getenv("NSE_HOLIDAY_FILE", str(BASE_DIR / "nse_holidays.json")))

# Load environment variables before evaluating configuration values.
if os.getenv('COLLECTOR_ENV_FILE'):
    validate_absolute_overrides({'COLLECTOR_ENV_FILE':os.environ['COLLECTOR_ENV_FILE']})
load_dotenv(ENV_FILE)
if os.getenv('UNIFIED_EQUITIES_ENABLED','0') == '1' or os.getenv('UNIFIED_IPC_ENABLED','0') == '1':
    verify_runtime_layout(os.environ)

DATA_ROOT = Path(os.getenv("COLLECTOR_DATA_ROOT", str(BASE_DIR / "data")))
UNIFIED_EQUITIES = os.getenv("UNIFIED_EQUITIES_ENABLED", "0") == "1"
EQUITY_ROOT = Path(os.getenv("CONSTITUENTS_DATA_DIR", str(DATA_ROOT / "nifty" / "constituents")))
if not EQUITY_ROOT.is_absolute():
    EQUITY_ROOT = BASE_DIR / EQUITY_ROOT
EQUITY_WRITER = EquityWriter(EQUITY_ROOT)
EQUITY_QUOTES = None
EQUITY_THREAD = None
EQUITY_WRITER_STOP = threading.Event()
PARQUET_WRITER_THREADS = []
OPERATIONS = None
WRITER_ERRORS = {}
RECEIVED_ROWS = {}
IPC_PUBLISHER = None
SOURCE_RECEIPT = None
INSTRUMENT_PROVENANCE = None
OPTION_CONTRACTS = {}
MANUAL_FUTURES_CONTRACT = None
MANUAL_OPTIONS_IPC_ENABLED = os.getenv('MANUAL_OPTIONS_IPC_ENABLED', '0') == '1'
MANUAL_OPTIONS_FULL_ENABLED = os.getenv('MANUAL_OPTIONS_FULL_ENABLED', '0') == '1'
UNIFIED_ACTIVE = UNIFIED_EQUITIES or os.getenv("UNIFIED_IPC_ENABLED", "0") == "1"
OPTION_FULL_SELECTION_LOCK = threading.Lock()
DESIRED_OPTION_FULL_IDS = ()
OPTION_FULL_GENERATIONS = count(1)
UNIFIED_RETRY = None
SESSION_STOP_EVENT = threading.Event()


def publish_local(stream, payload, received_at, security_id=None, segment=None, source_ts_ms=None):
    if IPC_PUBLISHER is not None:
        return IPC_PUBLISHER.publish(stream, payload, int(received_at.timestamp()*1000),
                                     security_id, segment, source_ts_ms)
    return False


def source_receipt_call(method, *args, **kwargs):
    """Receipt uncertainty must never interrupt primary acquisition."""
    receipt = globals().get('SOURCE_RECEIPT')
    if receipt is not None:
        try: return getattr(receipt, method)(*args, **kwargs)
        except Exception: receipt.fail('RECEIPT_HOOK_FAILED')


def start_source_receipt():
    """One approved daily attempt, after resolution and before acquisition."""
    global SOURCE_RECEIPT
    operations = globals().get('OPERATIONS')
    date = now_ist().date().isoformat()
    recorder = None
    try:
        if operations is None: raise ValueError('RECEIPT_OPERATIONS_UNAVAILABLE')
        with operations.lock:
            existing = operations.day(date).get('source_receipt')
            if existing is not None:
                if SOURCE_RECEIPT is not None and SOURCE_RECEIPT.run_id == existing['run_id']:
                    return
                if existing['state'] not in ('COMPLETED', 'UNKNOWN'):
                    existing.update(state='UNKNOWN', reason='INTERRUPTED_RECEIPT_RUN')
                    operations.save()
                return  # Never resume or create a second same-day receipt.
            record = dict(run_id=uuid.uuid4().hex, policy=DAILY_POLICY, state='PREPARED', reason=None)
            operations.day(date)['source_receipt'] = record
            operations.save()  # Reserve durably before creating any receipt.
        if SOURCE_RECEIPT is not None and not SOURCE_RECEIPT.sealed:
            source_receipt_call('fail', 'RECEIPT_DEACTIVATED')
            source_receipt_call('checkpoint')
        SOURCE_RECEIPT = None
        if not UNIFIED_ACTIVE: raise ValueError('UNIFIED_RECEIPT_OWNER_REQUIRED')
        if next((MARKET_DIRS['NIFTY']['root']/'_source_receipts'/date).glob('*.json'), None) is not None:
            raise ValueError('EXISTING_RECEIPT_EVIDENCE')
        expected = {'depth': [str(MARKETS['NIFTY']['futures_security_id']), 2],
                    'futures': [str(MARKETS['NIFTY']['futures_security_id']), 2],
                    'spot': [str(MARKETS['NIFTY']['index_security_id']), 0]}
        plan = daily_plan(now_ist(), expected, __file__, BASE_DIR.parent/'docs/sdk/dhan_sdk_manifest.json',
                          session_for(now_ist(), NSE_HOLIDAY_FILE))
        path = os.getenv('NIFTYFLOW_SOURCE_RECEIPT_PLAN')
        if path:
            reviewed = json.loads(Path(path).read_text(encoding='utf-8'))
            if any(reviewed[k] != plan[k] for k in plan): raise ValueError('REVIEWED_RECEIPT_PLAN_MISMATCH')
        # An optional companion reference leaves the existing reviewed plan's
        # three fingerprints and receipt row-accounting contract unchanged.
        proof = review_provenance(MARKET_DIRS['NIFTY']['root'],
            globals().get('INSTRUMENT_PROVENANCE'), date, expected['futures'][0])
        plan['instrument_provenance'] = (proof['reference'] if proof['status'] == 'VERIFIED'
                                        else dict(status='UNKNOWN', reason=proof['reason']))
        with operations.lock:
            record.update(plan=plan, mode='REVIEWED_FILE' if path else 'AUTOMATIC')
            operations.save()
        recorder = SourceReceipt(MARKET_DIRS['NIFTY']['root'], plan, run_id=record['run_id'])
        recorder.checkpoint()
        if recorder.failed: raise ValueError(recorder.failed)
        with operations.lock:
            record['state'] = 'STARTED'
            operations.save()
        SOURCE_RECEIPT = recorder
    except Exception as exc:
        reason = str(exc)
        if not reason or any(c not in 'ABCDEFGHIJKLMNOPQRSTUVWXYZ_' for c in reason): reason = type(exc).__name__
        if recorder is not None:
            recorder.fail(reason)
            recorder.checkpoint()
            SOURCE_RECEIPT = recorder
        elif SOURCE_RECEIPT is not None: source_receipt_call('fail', reason)
        if operations is not None:
            try:
                with operations.lock:
                    record = operations.day(date).get('source_receipt')
                    if record is not None: record.update(state='UNKNOWN', reason=reason)
                    operations.save()
            except Exception: pass
        logger.error('Source receipt unavailable; qualification UNKNOWN; primary acquisition unchanged: %s', reason)


def report_source_receipt():
    """Existing monitor/shutdown only: durable Operations notifications, no callbacks."""
    operations = globals().get('OPERATIONS')
    if operations is None: return
    try:
        date = now_ist().date().isoformat()
        with operations.lock:
            record = operations.day(date).get('source_receipt')
            if record is None: return
            previous = (record['state'], record.get('reason'))
            if SOURCE_RECEIPT is not None and SOURCE_RECEIPT.run_id == record['run_id']:
                status = SOURCE_RECEIPT.status()
                if status['state'] == 'UNKNOWN': record.update(state='UNKNOWN', reason=status['reason'])
                elif status['state'] == 'SEAL': record.update(state='COMPLETED', reason=None)
            if previous != (record['state'], record.get('reason')): operations.save()
            prefix = 'SOURCE RECEIPT '+date+' run='+record['run_id']+'; '
            if record['state'] in ('STARTED','COMPLETED'):
                operations.once(date, 'source-receipt-started', prefix+'STARTED durable START; window 09:15-10:30 IST; qualification UNKNOWN')
            if record['state'] == 'COMPLETED':
                operations.once(date, 'source-receipt-completed', prefix+'COMPLETED durable seal; independent reconciliation/qualification pending')
            elif record['state'] == 'UNKNOWN':
                operations.once(date, 'source-receipt-failed', prefix+'UNKNOWN: '+str(record.get('reason')))
    except Exception:
        logger.error('Source receipt operational report unavailable; qualification UNKNOWN')


def ipc_monitor():
    last_report=None
    last_report_at=0.0
    while not STOP_EVENT.wait(1):
        if IPC_PUBLISHER is None:
            continue
        fresh, reason = market_data_gate("NIFTY")
        metrics = IPC_PUBLISHER.health()
        if EQUITY_QUOTES is not None:
            current_ms = int(now_ist().timestamp()*1000)
            ages = dict(EQUITY_QUOTES.ages)
            metrics.update(equity_ages_ms={sid: current_ms - ages[sid]
                           if sid in ages else None for sid in EQUITY_QUOTES.mapping},
                           equity_fresh_count=sum(0 <= current_ms-ts <= 120000 for ts in ages.values()),
                           equity_packet_counters=dict(EQUITY_QUOTES.counters),
                           equity_writer_drops=EQUITY_WRITER.drops, equity_writer_errors=EQUITY_WRITER.errors,
                           equity_backlog=EQUITY_WRITER.queue.qsize())
        publish_local("control", {"state": "RECEIVING" if fresh else "STALE", "reason": str(reason),
                                  "collector": metrics}, now_ist())
        coverage_low = UNIFIED_EQUITIES and EQUITY_QUOTES is not None and metrics.get("equity_fresh_count", 0) != 50
        signature=(fresh,coverage_low,metrics.get('publisher_drops',0),metrics.get('subscriber_drops',0),
                   EQUITY_WRITER.errors,EQUITY_WRITER.drops)
        unhealthy=not fresh or coverage_low or any(signature[2:])
        if SESSION_ACTIVE.is_set() and unhealthy and (signature!=last_report or
                time.monotonic()-last_report_at>=ERROR_ALERT_COOLDOWN_SECONDS):
            send_throttled_error('unified-ipc-health',
                f'Unified health: acquisition={"FRESH" if fresh else "STALE"} reason={reason}; '
                f'constituent_coverage_low={coverage_low}; publisher_drops_total={signature[2]}; '
                f'subscriber_drops_total={signature[3]} (downstream delivery); '
                f'equity_writer_errors={signature[4]} drops={signature[5]}')
            last_report,last_report_at=signature,time.monotonic()

# Dhan publishes the instrument master with current Security IDs.  We use it
# to resolve the nearest active index-futures contract each trading day so
# that expiry rollover does not require a code change.
INSTRUMENT_MASTER_URL = os.getenv(
    "INSTRUMENT_MASTER_URL",
    "https://images.dhan.co/api-data/api-scrip-master-detailed.csv",
)
INSTRUMENT_MASTER_TIMEOUT_SECONDS = int(
    os.getenv("INSTRUMENT_MASTER_TIMEOUT_SECONDS", "30")
)

NIFTY_DATA_DIR = DATA_ROOT / "nifty"

# NIFTY is the only actively collected market in this version.
# Existing BANKNIFTY data on disk is left untouched.
MARKET_DIRS = {
    "NIFTY": {
        "root": NIFTY_DATA_DIR,
        "depth": NIFTY_DATA_DIR / "depth_200",
        "futures": NIFTY_DATA_DIR / "futures_full",
        "spot": NIFTY_DATA_DIR / "spot",
        "options": NIFTY_DATA_DIR / "options_chain",
    },
}

IST = timezone(timedelta(hours=5, minutes=30))

MARKET_OPEN = dt_time(9, 15)
MARKET_CLOSE = dt_time(15, 40)

HEALTH_CHECK_TIME = dt_time(9, 10)
EOD_REPORT_TIME = dt_time(15, 40)

OPTION_CHAIN_INTERVAL = int(os.getenv("OPTION_CHAIN_INTERVAL", "15"))

# Dhan documents a minimum 3-second interval for unique Option Chain
# requests. We deliberately stay above that limit even if the interval is
# configured aggressively.
OPTION_CHAIN_MIN_INTERVAL_SECONDS = float(
    os.getenv("OPTION_CHAIN_MIN_INTERVAL_SECONDS", "3.5")
)
OPTION_CHAIN_RETRY_ATTEMPTS = int(os.getenv("OPTION_CHAIN_RETRY_ATTEMPTS", "5"))
OPTION_CHAIN_BACKOFF_BASE_SECONDS = float(
    os.getenv("OPTION_CHAIN_BACKOFF_BASE_SECONDS", "3")
)
OPTION_CHAIN_BACKOFF_MAX_SECONDS = float(
    os.getenv("OPTION_CHAIN_BACKOFF_MAX_SECONDS", "60")
)
OPTION_CHAIN_HTTP_TIMEOUT_SECONDS = int(
    os.getenv("OPTION_CHAIN_HTTP_TIMEOUT_SECONDS", "20")
)
OPTION_EXPIRY_CACHE_SECONDS = int(os.getenv("OPTION_EXPIRY_CACHE_SECONDS", "3600"))

# The SDK's websocket receive call can otherwise wait indefinitely while a
# feed is already dead. Dhan documents a 40-second server-side keepalive
# cutoff, so force our own receive timeout below that value.
FEED_RECEIVE_TIMEOUT_SECONDS = float(os.getenv("FEED_RECEIVE_TIMEOUT_SECONDS", "25"))
FEED_RECONNECT_INITIAL_SECONDS = float(
    os.getenv("FEED_RECONNECT_INITIAL_SECONDS", "15")
)
FEED_RECONNECT_MAX_SECONDS = float(os.getenv("FEED_RECONNECT_MAX_SECONDS", "300"))
FEED_429_BACKOFF_INITIAL_SECONDS = float(
    os.getenv("FEED_429_BACKOFF_INITIAL_SECONDS", "60")
)
FEED_429_BACKOFF_MAX_SECONDS = float(os.getenv("FEED_429_BACKOFF_MAX_SECONDS", "300"))
FEED_CLOSE_TIMEOUT_SECONDS = float(os.getenv("FEED_CLOSE_TIMEOUT_SECONDS", "3"))
TOKEN_PREFLIGHT_TIMEOUT_SECONDS = float(
    os.getenv("TOKEN_PREFLIGHT_TIMEOUT_SECONDS", "10")
)
TOKEN_PREFLIGHT_RETRIES = int(os.getenv("TOKEN_PREFLIGHT_RETRIES", "3"))
TOKEN_RECOVERY_COOLDOWN_SECONDS = float(
    os.getenv("TOKEN_RECOVERY_COOLDOWN_SECONDS", "120")
)

CHUNK_MINUTES = int(os.getenv("CHUNK_MINUTES", "5"))

MAX_ROWS_PER_PART = int(os.getenv("MAX_ROWS_PER_PART", "100000"))

QUEUE_MAXSIZE = int(os.getenv("QUEUE_MAXSIZE", "100000"))

STALE_AFTER_SECONDS = int(os.getenv("STALE_AFTER_SECONDS", "30"))

OPTION_STALE_AFTER_SECONDS = int(os.getenv("OPTION_STALE_AFTER_SECONDS", "90"))

# 200-level depth integrity checks. The collector evaluates each market
# continuously during the trading session. A healthy window must contain
# both Bid and Ask packets, and each side must contain at least one
# non-zero price/quantity level.
DEPTH_INTEGRITY_WINDOW_SECONDS = float(
    os.getenv("DEPTH_INTEGRITY_WINDOW_SECONDS", "15")
)

DEPTH_INTEGRITY_MIN_PACKETS = int(os.getenv("DEPTH_INTEGRITY_MIN_PACKETS", "20"))

DEPTH_INTEGRITY_MIN_SIDE_PACKETS = int(
    os.getenv("DEPTH_INTEGRITY_MIN_SIDE_PACKETS", "2")
)

ERROR_ALERT_COOLDOWN_SECONDS = int(os.getenv("ERROR_ALERT_COOLDOWN_SECONDS", "300"))

# Dhan exchange segment enum:
# NSE_FNO = 2
FUTURES_EXCHANGE_SEGMENT = int(os.getenv("FUTURES_EXCHANGE_SEGMENT", "2"))

# Dhan Index Value segment:
# IDX_I = 0
INDEX_SEGMENT = os.getenv(
    "INDEX_SEGMENT",
    "IDX_I",
)

# Fixed index Security IDs.  Futures Security IDs are resolved from the
# current Dhan instrument master each trading day, with optional .env
# overrides for resilience.
MARKETS = {
    "NIFTY": {
        "index_security_id": int(os.getenv("NIFTY_INDEX_SECURITY_ID", "13")),
        "index_segment": INDEX_SEGMENT,
        "futures_security_id": None,
        "futures_security_id_override": os.getenv(
            "NIFTY_FUTURES_SECURITY_ID",
        ),
    },
}


# ============================================================
# ENVIRONMENT
# ============================================================

CLIENT_ID = os.getenv("CLIENT_ID")
DHAN_PIN = os.getenv("DHAN_PIN")
DHAN_TOTP_SECRET = os.getenv("DHAN_TOTP_SECRET")

TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN")

TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID")


# ============================================================
# DIRECTORIES
# ============================================================

for _market_dirs in MARKET_DIRS.values():
    for _directory in _market_dirs.values():
        if isinstance(_directory, Path):
            _directory.mkdir(
                parents=True,
                exist_ok=True,
            )


# ============================================================
# LOGGING
# ============================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)

logger = logging.getLogger("nifty_collector")
COLLECTOR_VERSION = "v5.7.5-nifty-only-token-recovery-fix"

# Cross-process singleton lock. The collector is normally started by
# systemd, but this also protects against an accidental manual invocation
# of the same script while the service is already running. The lock is
# held for the entire lifetime of this Python process and is released by
# the OS automatically if the process exits unexpectedly.
INSTANCE_LOCK_FILE = Path(os.getenv("COLLECTOR_LOCK_FILE", str(BASE_DIR / "dhan_depth_collector.lock")))
INSTANCE_LOCK_FH = None

# V5.5 data-integrity changes:
# - Preserve Dhan packet type on normalized market rows.
# - Futures queue accepts only ``Full Data`` packets; ``OI Data`` packets are
#   intentionally excluded from the futures dataset.
# - Extract and store the best bid/ask price, quantity, and order count from
#   the first Full-feed depth level for later quote-aware aggressor analysis.
# - Keep raw LTP/LTQ/LTT/volume/depth/raw_payload unchanged.
# - No Delta calculation is performed in the collector. Delta remains a
#   separate research-layer reconstruction problem.
# - Option-chain CE/PE schema is unchanged because CE/PE is already preserved
#   explicitly as separate ``ce_*`` and ``pe_*`` fields.


# ============================================================
# SINGLE-INSTANCE PROCESS LOCK
# ============================================================


def acquire_single_instance_lock():
    """Acquire an OS-level advisory lock for the whole collector process."""
    global INSTANCE_LOCK_FH

    INSTANCE_LOCK_FILE.parent.mkdir(parents=True, exist_ok=True)
    fh = open(INSTANCE_LOCK_FILE, "a+", encoding="utf-8")

    try:
        fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        holder_pid = "unknown"
        try:
            fh.seek(0)
            contents = fh.read().strip()
            if contents:
                holder_pid = contents
        except Exception:
            pass
        fh.close()
        logger.critical(
            "Another collector process already holds the singleton lock "
            "(%s, holder PID=%s). Exiting to prevent duplicate market feeds.",
            INSTANCE_LOCK_FILE,
            holder_pid,
        )
        return False
    except Exception:
        fh.close()
        raise

    fh.seek(0)
    fh.truncate()
    fh.write(str(os.getpid()))
    fh.flush()
    os.fsync(fh.fileno())

    INSTANCE_LOCK_FH = fh
    logger.info(
        "Single-instance lock acquired: %s (PID=%s).",
        INSTANCE_LOCK_FILE,
        os.getpid(),
    )
    return True


def release_single_instance_lock():
    """Release the singleton lock during orderly shutdown."""
    global INSTANCE_LOCK_FH

    if INSTANCE_LOCK_FH is None:
        return

    try:
        try:
            INSTANCE_LOCK_FH.seek(0)
            INSTANCE_LOCK_FH.truncate()
            INSTANCE_LOCK_FH.flush()
        except Exception:
            pass

        fcntl.flock(INSTANCE_LOCK_FH.fileno(), fcntl.LOCK_UN)
    except Exception as exc:
        logger.warning("Failed to release single-instance lock cleanly: %s", exc)
    finally:
        try:
            INSTANCE_LOCK_FH.close()
        except Exception:
            pass
        INSTANCE_LOCK_FH = None

    logger.info("Single-instance lock released.")


# ============================================================
# QUEUES
# ============================================================

depth_queue = Queue(maxsize=QUEUE_MAXSIZE)

futures_queue = Queue(maxsize=QUEUE_MAXSIZE)

spot_queue = Queue(maxsize=QUEUE_MAXSIZE)

options_queue = Queue(maxsize=QUEUE_MAXSIZE)


# ============================================================
# GLOBAL STATE
# ============================================================

DHAN_ACCESS_TOKEN = None

STATE = {
    "last_depth": None,
    "last_futures": None,
    "last_spot": None,
    "last_options": None,
    "depth_rows": 0,
    "futures_rows": 0,
    "spot_rows": 0,
    "options_rows": 0,
    "depth_snapshots": 0,
    "option_requests": 0,
    "last_health_report_date": None,
    "last_eod_report_date": None,
}

MARKET_STATE = {}

for _market in MARKETS:
    MARKET_STATE[_market] = {
        "last_depth": None,
        "last_futures": None,
        "last_spot": None,
        "last_options": None,
        "depth_rows": 0,
        "futures_rows": 0,
        "spot_rows": 0,
        "options_rows": 0,
        "depth_snapshots": 0,
        "option_requests": 0,
        "reported_stale_depth": False,
        "reported_stale_futures": False,
        "reported_stale_spot": False,
        "reported_stale_options": False,
        "depth_integrity_status": "NOT_CHECKED",
        "depth_integrity_checked_at": None,
        "depth_integrity_packets": 0,
        "depth_integrity_bid_packets": 0,
        "depth_integrity_ask_packets": 0,
        "depth_integrity_bid_nonzero_packets": 0,
        "depth_integrity_ask_nonzero_packets": 0,
    }

STATE_LOCK = threading.Lock()

ERROR_LAST_SENT = {}
ERROR_LOCK = threading.Lock()

SNAPSHOT_COUNTER = count(1)

# Explicitly configured only after separate approval; no environment activation.
DEPTH_PROVENANCE = None
DEPTH_PROVENANCE_USED = False


def arm_depth_provenance(output_dir=None, security_id=None, *, enabled=False, limits=None):
    """One-shot passive observer; never called by normal collector startup."""
    global DEPTH_PROVENANCE, DEPTH_PROVENANCE_USED
    if not enabled:
        return None
    if DEPTH_PROVENANCE_USED:
        raise ValueError('Depth provenance cannot be rearmed in this process')
    DEPTH_PROVENANCE_USED = True
    if __package__:
        from .depth_provenance import DepthProvenance
    else:
        from depth_provenance import DepthProvenance
    observer = DepthProvenance(output_dir, security_id, enabled=True, limits=limits,
                               forbidden_roots=(DATA_ROOT, BASE_DIR / 'logs'))
    observer.start()
    DEPTH_PROVENANCE = observer
    return observer


def depth_provenance_call(method, *args):
    """Diagnostic failures and timing overruns never alter primary processing."""
    observer = globals().get('DEPTH_PROVENANCE')
    if observer is None or not observer.active:
        return None
    began = time.monotonic_ns()
    try:
        return getattr(observer, method)(*args)
    except Exception:
        try:
            observer.stop('HOOK_ERROR')
        except Exception:
            pass
        return None
    finally:
        try:
            if time.monotonic_ns() - began > observer.limits.hook_budget_ns:
                observer.hook_over_budget()
        except Exception:
            pass


# Session supervisor / feed lifecycle.
SESSION_ACTIVE = threading.Event()
STOP_EVENT = threading.Event()
FORCE_FLUSH_EVENT = threading.Event()

FEED_OBJECTS = {}
FEED_OBJECTS_LOCK = threading.Lock()

# Session collector threads are created once per trading session and must be
# fully unwound before another session can start. Tracking them explicitly
# prevents accidental duplicate depth/feed threads and duplicate WebSockets.
SESSION_FEED_THREADS = []
SESSION_FEED_THREADS_LOCK = threading.Lock()

# REST Option Chain protection. Expiry is cached for the session so the
# collector does not make an expiry-list request on every polling cycle.
OPTION_API_LOCK = threading.Lock()
OPTION_API_LAST_REQUEST_MONOTONIC = 0.0
OPTION_EXPIRY_CACHE = {}
OPTION_EXPIRY_CACHE_LOCK = threading.Lock()
# Option Chain is supplemental; repeated endpoint 401s must not flood REST or
# obscure the core Futures/Spot/Depth collector. An explicit 806 disables it
# for the rest of the session; an ambiguous 401 pauses it before one retry.
OPTION_CHAIN_STATE_LOCK = threading.Lock()
OPTION_CHAIN_DISABLED_FOR_SESSION = False
OPTION_CHAIN_DISABLED_REASON = None
OPTION_CHAIN_RETRY_NOT_BEFORE = 0.0
OPTION_CHAIN_AUTH_PAUSE_SECONDS = int(
    os.getenv("OPTION_CHAIN_AUTH_PAUSE_SECONDS", "300")
)

DAILY_AUTH_HOUR = int(os.getenv("DAILY_AUTH_HOUR", "8"))
DAILY_AUTH_MINUTE = int(os.getenv("DAILY_AUTH_MINUTE", "50"))
AUTH_RETRY_ATTEMPTS = int(os.getenv("AUTH_RETRY_ATTEMPTS", "3"))
AUTH_RETRY_DELAY_SECONDS = float(os.getenv("AUTH_RETRY_DELAY_SECONDS", "5"))
TOKEN_RATE_LIMIT_WAIT_SECONDS = float(os.getenv("TOKEN_RATE_LIMIT_WAIT_SECONDS", "125"))
TOTP_ROLLOVER_SAFETY_SECONDS = float(os.getenv("TOTP_ROLLOVER_SAFETY_SECONDS", "3"))
DAILY_SESSION_POLL_SECONDS = int(os.getenv("DAILY_SESSION_POLL_SECONDS", "15"))

TOKEN_LOCK = threading.RLock()
TOKEN_GENERATION = 0
TOKEN_EXPIRY = None
AUTHENTICATED_SESSION_DATE = None
LAST_TOKEN_GENERATION_MONOTONIC = 0.0
TOKEN_RECOVERY_LOCK = threading.Lock()
LAST_TOKEN_RECOVERY_MONOTONIC = 0.0

# Feed reconnect state is per logical WebSocket.  Backoff is intentionally
# much slower than the old 3-second loop so a Dhan-side rejection cannot turn
# into a connection storm.
FEED_BACKOFF_LOCK = threading.Lock()
FEED_BACKOFF_STATE = {}


# ============================================================
# NSE HOLIDAYS
# ============================================================


# ============================================================
# TIME / SESSION HELPERS
# ============================================================


def now_ist():
    return datetime.now(IST)


def to_ist(value):
    if value is None:
        return now_ist()

    if isinstance(value, datetime):
        if value.tzinfo is None:
            return value.replace(tzinfo=IST)

        return value.astimezone(IST)

    if isinstance(value, pd.Timestamp):
        if value.tzinfo is None:
            return value.tz_localize(IST).to_pydatetime()

        return value.tz_convert(IST).to_pydatetime()

    return now_ist()


def get_nse_holiday_name(value=None):
    current = to_ist(value)

    date_key = current.strftime("%Y-%m-%d")

    session = session_for(current, NSE_HOLIDAY_FILE)
    return None if session['status'] == 'TRADING' else session['reason']


def is_nse_trading_day(value=None):
    current = to_ist(value)
    return session_for(current, NSE_HOLIDAY_FILE)['status'] == 'TRADING'


def is_trading_session(value=None):
    current = to_ist(value)

    if not is_nse_trading_day(current):
        return False

    session = session_for(current, NSE_HOLIDAY_FILE)
    return session['open'] <= current < session['close']


def trading_day_status():
    current = now_ist()
    session = session_for(current, NSE_HOLIDAY_FILE)
    return session['status'] == 'TRADING', session['reason']


# ============================================================
# TELEGRAM
# ============================================================


def _deliver_telegram(message):
    if not TELEGRAM_BOT_TOKEN:
        return False

    if not TELEGRAM_CHAT_ID:
        return False

    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"

    payload = {
        "chat_id": TELEGRAM_CHAT_ID,
        "text": message,
    }

    try:
        response = requests.post(
            url,
            json=payload,
            timeout=10,
        )

        response.raise_for_status()

        return response.json().get('ok') is True

    except Exception as exc:
        logger.error(
            "Telegram send failed: %s",
            type(exc).__name__,
        )

        return False


def send_telegram(message, *, routine=False, key=None):
    # Only explicitly classified routine messages may be suppressed.
    if globals().get('OPERATIONS') is not None:
        cleaned = safe_error(message)
        if routine:
            logger.info('Routine notification: %s', cleaned)
            return False
        import hashlib
        return OPERATIONS.once(str(now_ist().date()),
            'critical:'+(key or hashlib.sha256(cleaned.encode()).hexdigest()[:16]), cleaned)
    return _deliver_telegram(message)


def send_telegram_error(message):
    if OPERATIONS is not None:
        import hashlib
        cleaned = safe_error(message)
        OPERATIONS.once(now_ist().date().isoformat(), 'critical:'+hashlib.sha256(cleaned.encode()).hexdigest()[:16],
                        'CRITICAL: '+cleaned)
    else:
        send_telegram(f"🚨 NIFTY-ONLY COLLECTOR ERROR\n\n{message}")


def send_throttled_error(
    key,
    message,
):
    if OPERATIONS is not None:
        with OPERATIONS.lock:
            logger.error('%s: %s', key, safe_error(message))
            date = now_ist().date().isoformat()
            if 'writer' in key.lower() or 'flush' in key.lower():
                WRITER_ERRORS[key] = WRITER_ERRORS.get(key, 0) + 1
                OPERATIONS.day(date)['writer_errors'] = dict(WRITER_ERRORS)
                OPERATIONS.save()
                OPERATIONS.observe(date, 'writer:'+key.split('_')[0], False, time.time(), detail=safe_error(message), grace=0, persistence=0)
                return
            if 'queue_full' in key:
                OPERATIONS.once(date, 'loss:'+key, 'DATA LOSS: '+safe_error(message))
                OPERATIONS.day(date).setdefault('queue_loss', {})[key] = True
                OPERATIONS.save()
                return
            # Transport errors are evidence for health, not proof of recovery.
            # Feed incidents are emitted by the single validity-aware monitor.
            if any(x in key for x in ('depth', 'market_feed', 'combined', 'option', 'unified-ipc')):
                return
            if 'auth' in key or 'token' in key:
                first_result = 'auth-result' not in OPERATIONS.day(date)['reports']
                OPERATIONS.observe(date, 'auth', False, time.time(), detail='Token validation unsuccessful; inspect journal',
                    grace=0, persistence=0, failure_key='auth-result' if first_result else None)
            else:
                OPERATIONS.once(date, 'error:'+key, f'OPERATIONAL ERROR {key}: {safe_error(message)}')
            return
    current_timestamp = time.time()

    with ERROR_LOCK:
        last_sent = ERROR_LAST_SENT.get(
            key,
            0,
        )

        if current_timestamp - last_sent < ERROR_ALERT_COOLDOWN_SECONDS:
            logger.error(message)
            return

        ERROR_LAST_SENT[key] = current_timestamp

    logger.error(message)

    send_telegram_error(message)


# ============================================================
# MARKET / INSTRUMENT HELPERS
# ============================================================


def _first_existing_column(dataframe, candidates):
    for candidate in candidates:
        if candidate in dataframe.columns:
            return candidate
    return None


def load_instrument_master():
    """Download and validate Dhan's detailed instrument master once."""
    try:
        response = requests.get(
            INSTRUMENT_MASTER_URL,
            timeout=INSTRUMENT_MASTER_TIMEOUT_SECONDS,
        )
        response.raise_for_status()
        retrieved_at = now_ist().isoformat()

        dataframe = pd.read_csv(
            BytesIO(response.content),
            low_memory=False,
        )
        dataframe.attrs['instrument_master_response'] = dict(raw=response.content,
            retrieved_at=retrieved_at, source=response.url)
    except Exception as exc:
        raise RuntimeError(f"Unable to download Dhan instrument master: {safe_error(exc)}") from None

    logger.info(
        "Instrument master downloaded: rows=%s columns=%s",
        len(dataframe),
        len(dataframe.columns),
    )

    return dataframe


def resolve_nearest_futures_security_id(
    market,
    dataframe,
):
    config = MARKETS[market]

    if config.get("futures_security_id_override"):
        security_id = int(config["futures_security_id_override"])
        logger.info(
            "%s futures Security ID override: %s",
            market,
            security_id,
        )
        return security_id

    security_col = _first_existing_column(
        dataframe,
        ["SECURITY_ID", "SEM_SMST_SECURITY_ID", "SEM_SECURITY_ID"],
    )
    exchange_col = _first_existing_column(
        dataframe,
        ["EXCH_ID", "SEM_EXM_EXCH_ID"],
    )
    segment_col = _first_existing_column(
        dataframe,
        ["SEGMENT", "SEM_SEGMENT"],
    )
    instrument_col = _first_existing_column(
        dataframe,
        ["INSTRUMENT", "SEM_INSTRUMENT_NAME"],
    )
    underlying_symbol_col = _first_existing_column(
        dataframe,
        ["UNDERLYING_SYMBOL"],
    )
    symbol_col = _first_existing_column(
        dataframe,
        ["SYMBOL_NAME", "SM_SYMBOL_NAME"],
    )
    expiry_col = _first_existing_column(
        dataframe,
        ["SM_EXPIRY_DATE", "SEM_EXPIRY_DATE"],
    )

    required = {
        "security": security_col,
        "exchange": exchange_col,
        "segment": segment_col,
        "instrument": instrument_col,
        "symbol": symbol_col,
        "expiry": expiry_col,
    }

    missing = [name for name, column in required.items() if column is None]

    if missing:
        raise RuntimeError(
            "Dhan instrument master is missing required columns: " + ", ".join(missing)
        )

    expiry = pd.to_datetime(
        dataframe[expiry_col],
        errors="coerce",
    )

    exchange_values = dataframe[exchange_col].astype(str).str.upper().str.strip()
    segment_values = dataframe[segment_col].astype(str).str.upper().str.strip()
    instrument_values = dataframe[instrument_col].astype(str).str.upper().str.strip()

    # In Dhan's detailed master, SYMBOL_NAME is the contract symbol
    # (for example BANKNIFTY-Sep2026-...-FUT), while UNDERLYING_SYMBOL
    # identifies the underlying as NIFTY or BANKNIFTY.  Matching the
    # contract SYMBOL_NAME directly to "NIFTY" yields no futures rows.
    if underlying_symbol_col is not None:
        underlying_values = (
            dataframe[underlying_symbol_col].astype(str).str.upper().str.strip()
        )
        symbol_mask = underlying_values == market
    else:
        symbol_values = dataframe[symbol_col].astype(str).str.upper().str.strip()
        symbol_mask = symbol_values.isin(
            [
                market,
                f"{market}-FUT",
                f"{market} FUT",
            ]
        )

    today = pd.Timestamp(now_ist().date())

    mask = (
        symbol_mask
        & (exchange_values == "NSE")
        & (segment_values == "D")
        & (instrument_values == "FUTIDX")
        & expiry.notna()
        & (expiry.dt.normalize() >= today)
    )

    candidates = dataframe.loc[mask].copy()
    candidates["_expiry"] = expiry.loc[mask].dt.normalize()

    if candidates.empty:
        raise RuntimeError(
            f"No active NSE index-futures contract found for {market}. "
            "Check Dhan instrument-master column values/filtering."
        )

    nearest = candidates[candidates['_expiry'] == candidates['_expiry'].min()]
    identities = nearest[security_col].astype(str).str.strip().str.replace(r'\.0$', '', regex=True)
    if not identities.str.fullmatch(r'[0-9]+').all() or (identities.astype(int) <= 0).any():
        raise ValueError(f'Invalid nearest futures security ID for {market}')
    if identities.nunique() != 1:
        raise ValueError(f'Ambiguous nearest futures mapping for {market}: {identities.nunique()} IDs')
    security_id = int(identities.iloc[0])
    expiry_date = nearest.iloc[0]['_expiry'].date()

    logger.info(
        "%s nearest futures resolved: Security ID=%s expiry=%s",
        market,
        security_id,
        expiry_date,
    )

    return security_id


def resolve_manual_option_contracts(dataframe, provenance):
    """Conservative option metadata from the same retained daily master.

    Incomplete columns or rows never acquire a verified lot/tick identity.
    """
    if not isinstance(provenance, dict) or provenance.get('status') != 'VERIFIED':
        return {}
    from decimal import Decimal, InvalidOperation
    aliases = {
        'id': ('SECURITY_ID', 'SEM_SMST_SECURITY_ID', 'SEM_SECURITY_ID'),
        'exchange': ('EXCH_ID', 'SEM_EXM_EXCH_ID'),
        'segment': ('SEGMENT', 'SEM_SEGMENT'),
        'instrument': ('INSTRUMENT', 'SEM_INSTRUMENT_NAME'),
        'underlying': ('UNDERLYING_SYMBOL',),
        'symbol': ('SYMBOL_NAME', 'SM_SYMBOL_NAME'),
        'expiry': ('SM_EXPIRY_DATE', 'SEM_EXPIRY_DATE'),
        'tick': ('TICK_SIZE', 'SEM_TICK_SIZE'),
        'lot': ('LOT_SIZE', 'SEM_LOT_UNITS', 'SEM_LOT_SIZE'),
        'strike': ('STRIKE_PRICE', 'SEM_STRIKE_PRICE'),
        'type': ('OPTION_TYPE', 'SEM_OPTION_TYPE'),
    }
    cols = {key: _first_existing_column(dataframe, names) for key, names in aliases.items()}
    if not all(cols.values()): return {}
    master_ref = provenance.get('master_path') or provenance.get('reference', {}).get('master_path')
    if not master_ref: return {}
    result = {}
    for ordinal, row in enumerate(dataframe.itertuples(index=False, name=None), 2):
        values = dict(zip(dataframe.columns, row))
        if (str(values[cols['exchange']]).strip().upper() != 'NSE' or
            str(values[cols['segment']]).strip().upper() != 'D' or
            str(values[cols['instrument']]).strip().upper() != 'OPTIDX' or
            str(values[cols['underlying']]).strip().upper() != 'NIFTY'):
            continue
        try:
            sid = str(values[cols['id']]).strip().removesuffix('.0')
            if not sid.isdigit(): continue
            tick = Decimal(str(values[cols['tick']])) / 100  # Dhan master tick is paisa.
            lot = Decimal(str(values[cols['lot']]))
            strike = Decimal(str(values[cols['strike']]))
            kind = str(values[cols['type']]).strip().upper()
            expiry = pd.Timestamp(values[cols['expiry']]).date().isoformat()
            if kind not in ('CE', 'PE') or tick <= 0 or lot <= 0 or lot != int(lot) or strike <= 0:
                continue
            result[sid] = dict(symbol=str(values[cols['symbol']]), segment=2, underlying='NIFTY', expiry=expiry,
                strike=float(strike), type=kind, lot_size=int(lot), tick_size=float(tick),
                metadata_ref=f'{master_ref}#security_id={sid}',
                master_row_ordinal=ordinal)
        except (ValueError, TypeError, InvalidOperation, OverflowError):
            continue
    return result


def resolve_market_instruments():
    dataframe = load_instrument_master()
    global EQUITY_QUOTES
    if UNIFIED_EQUITIES:
        mapping = resolve_equities(dataframe)
        # Resolve and validate before consuming the daily authentication slot.
        EQUITY_ROOT.mkdir(parents=True, exist_ok=True)
        frame = pd.DataFrame([{"symbol": symbol, "security_id": sid, "exchange_segment": "NSE_EQ"}
                              for sid, symbol in mapping.items()])
        write_mapping(frame, EQUITY_ROOT, now_ist().date().isoformat())
        EQUITY_QUOTES = EquityQuotes(mapping)
    futures_id_map = {}

    for market, config in MARKETS.items():
        security_id = resolve_nearest_futures_security_id(
            market,
            dataframe,
        )
        config["futures_security_id"] = security_id
        futures_id_map[str(security_id)] = market

    global FUTURES_ID_TO_MARKET
    FUTURES_ID_TO_MARKET = futures_id_map

    global INDEX_ID_TO_MARKET
    INDEX_ID_TO_MARKET = {
        str(config["index_security_id"]): market for market, config in MARKETS.items()
    }
    prepare_instrument_provenance(dataframe)
    global MANUAL_FUTURES_CONTRACT
    MANUAL_FUTURES_CONTRACT = None
    if globals().get('MANUAL_OPTIONS_IPC_ENABLED', False) and INSTRUMENT_PROVENANCE.get('status') == 'VERIFIED':
        checked = review_provenance(MARKET_DIRS['NIFTY']['root'], INSTRUMENT_PROVENANCE,
            now_ist().date().isoformat(), str(MARKETS['NIFTY']['futures_security_id']))
        if checked['status'] == 'VERIFIED':
            contract = checked['contract']
            MANUAL_FUTURES_CONTRACT = dict(underlying='NIFTY', segment=2,
                security_id=str(contract['security_id']), expiry=str(contract['expiry'])[:10],
                metadata_ref=INSTRUMENT_PROVENANCE['metadata_path'])
    # Read the already downloaded master once at initialization. No extra
    # request or callback I/O; incomplete option rows remain unavailable.
    global OPTION_CONTRACTS
    OPTION_CONTRACTS = resolve_manual_option_contracts(dataframe, INSTRUMENT_PROVENANCE) if globals().get('MANUAL_OPTIONS_IPC_ENABLED', False) else {}
    if globals().get('OPTION_FULL_SELECTION_LOCK') is not None:
        global DESIRED_OPTION_FULL_IDS
        with OPTION_FULL_SELECTION_LOCK:
            DESIRED_OPTION_FULL_IDS = ()

    logger.info(
        "Active instruments: %s",
        {
            market: {
                "futures_security_id": config["futures_security_id"],
                "index_security_id": config["index_security_id"],
            }
            for market, config in MARKETS.items()
        },
    )


def prepare_instrument_provenance(dataframe):
    """Publish identity readiness only after immutable evidence and readback.

    Missing evidence affects research identity, never primary acquisition. No
    fallback to configured tick sizes, stale downloads or resolver assertions.
    """
    global INSTRUMENT_PROVENANCE
    INSTRUMENT_PROVENANCE = dict(status='UNKNOWN', reason='MASTER_PROVENANCE_UNAVAILABLE')
    date = now_ist().date().isoformat()
    try:
        response = dataframe.attrs.pop('instrument_master_response')
        INSTRUMENT_PROVENANCE = preserve_provenance(MARKET_DIRS['NIFTY']['root'],
            response['raw'], response['retrieved_at'], response['source'], date,
            str(MARKETS['NIFTY']['futures_security_id']))
        operations = globals().get('OPERATIONS')
        if operations is None: raise ValueError('MASTER_OPERATIONS_UNAVAILABLE')
        with operations.lock:
            operations.day(date)['instrument_provenance'] = INSTRUMENT_PROVENANCE
            operations.save()
    except Exception as exc:
        INSTRUMENT_PROVENANCE = dict(status='UNKNOWN', reason=type(exc).__name__)
        operations = globals().get('OPERATIONS')
        if operations is not None:
            try:
                with operations.lock:
                    operations.day(date)['instrument_provenance'] = INSTRUMENT_PROVENANCE
                    operations.save()
            except Exception: pass
        logger.error('Instrument provenance UNKNOWN; primary acquisition unchanged: %s', type(exc).__name__)


def resolve_instruments_until_ready(current_date):
    """Bound full-master retries; alert once per distinct failure per session.

    Retry the public source to permit vendor corrections, never reuse a stale
    successful mapping or authenticate/start feeds after a validation failure.
    """
    retry = RetryPolicy(initial=300, maximum=1800, rate_initial=300, rate_maximum=1800)
    reported = set()
    while not STOP_EVENT.is_set():
        try:
            resolve_market_instruments()
            return
        except Exception as exc:
            delay = retry.failure('instrument_resolution', exc)
            message = f'Instrument resolution failed for {current_date}: {safe_error(exc)}'
            logger.error('%s; next public-master attempt in %.0fs', message, delay)
            if message not in reported:
                send_throttled_error('instrument_resolution', message)
                reported.add(message)
            STOP_EVENT.wait(delay)


def market_from_security_id(security_id, mapping):
    if security_id is None:
        return None
    return mapping.get(str(security_id))


def market_data_dir(market, kind):
    try:
        return MARKET_DIRS[market][kind]
    except KeyError as exc:
        raise RuntimeError(f"Unknown market/data kind: {market}/{kind}") from exc


def reset_market_instrument_maps():
    global FUTURES_ID_TO_MARKET
    global INDEX_ID_TO_MARKET

    FUTURES_ID_TO_MARKET = {}
    INDEX_ID_TO_MARKET = {
        str(config["index_security_id"]): market for market, config in MARKETS.items()
    }


reset_market_instrument_maps()


# ============================================================
# DHAN AUTHENTICATION
# ============================================================


def generate_access_token():
    """Generate a Dhan access token with explicit rate-limit discipline."""
    global LAST_TOKEN_GENERATION_MONOTONIC

    if not CLIENT_ID:
        raise RuntimeError("CLIENT_ID is missing in .env")
    if not DHAN_PIN:
        raise RuntimeError("DHAN_PIN is missing in .env")
    if not DHAN_TOTP_SECRET:
        raise RuntimeError("DHAN_TOTP_SECRET is missing in .env")

    url = "https://auth.dhan.co/app/generateAccessToken"

    for attempt in range(1, AUTH_RETRY_ATTEMPTS + 1):
        try:
            with TOKEN_LOCK:
                elapsed = time.monotonic() - LAST_TOKEN_GENERATION_MONOTONIC
            if (
                LAST_TOKEN_GENERATION_MONOTONIC > 0
                and elapsed < TOKEN_RATE_LIMIT_WAIT_SECONDS
            ):
                wait_for = TOKEN_RATE_LIMIT_WAIT_SECONDS - elapsed
                logger.warning(
                    "Dhan token-generation cooldown active; waiting %.1fs before requesting another token.",
                    wait_for,
                )
                STOP_EVENT.wait(wait_for)
                if STOP_EVENT.is_set():
                    raise RuntimeError(
                        "Collector stopping during token-generation cooldown."
                    )

            _wait_for_totp_window()
            totp = pyotp.TOTP(DHAN_TOTP_SECRET).now()

            with TOKEN_LOCK:
                LAST_TOKEN_GENERATION_MONOTONIC = time.monotonic()

            response = requests.post(
                url,
                params={
                    "dhanClientId": CLIENT_ID,
                    "pin": DHAN_PIN,
                    "totp": totp,
                },
                timeout=15,
            )
            response.raise_for_status()

            payload = response.json()
            access_token = payload.get("accessToken")
            expiry_time = payload.get("expiryTime")
            if not access_token:
                raise RuntimeError(f"Access token missing in response: {payload}")

            logger.info(
                "Dhan authentication endpoint accepted token request. Token expiry: %s",
                expiry_time,
            )
            return access_token, expiry_time

        except Exception as exc:
            logger.error(
                "Authentication attempt %d/%d failed: %s",
                attempt,
                AUTH_RETRY_ATTEMPTS,
                exc,
            )
            if attempt >= AUTH_RETRY_ATTEMPTS:
                break
            message = str(exc).lower()
            if (
                "once every 2 minutes" in message
                or "rate limit" in message
                or "429" in message
            ):
                delay = TOKEN_RATE_LIMIT_WAIT_SECONDS
            else:
                delay = AUTH_RETRY_DELAY_SECONDS
            STOP_EVENT.wait(delay)

    raise RuntimeError(
        f"Unable to generate Dhan access token after {AUTH_RETRY_ATTEMPTS} attempts."
    )


def validate_access_token(token=None):
    """Validate a token through Profile and preserve HTTP error diagnostics.

    Returns (False, details) only for an explicit 401. Other non-2xx responses
    include status and response body so a bad request/entitlement/service error
    is not incorrectly described as an expired token.
    """
    if token is None:
        with TOKEN_LOCK:
            token = DHAN_ACCESS_TOKEN

    if not token:
        return False, "missing token"

    url = "https://api.dhan.co/v2/profile"
    headers = {"access-token": token}
    last_exc = None

    for attempt in range(1, TOKEN_PREFLIGHT_RETRIES + 1):
        try:
            response = requests.get(
                url,
                headers=headers,
                timeout=TOKEN_PREFLIGHT_TIMEOUT_SECONDS,
            )
            body = (response.text or "").strip().replace("\n", " ")[:800]

            if response.status_code == 401:
                return False, f"HTTP 401 Unauthorized; body={body or '<empty>'}"

            # Dhan has also returned explicit invalid-token failures as HTTP 400
            # with errorCode=DH-906 and errorMessage="Invalid Token". Treat only
            # that explicit signature as token rejection; other HTTP 400 errors
            # must remain ordinary Profile/API errors.
            if response.status_code == 400:
                compact_body = body.lower().replace(" ", "")
                if "dh-906" in compact_body and "invalidtoken" in compact_body:
                    return False, (
                        "HTTP 400 explicit invalid token (DH-906); "
                        f"body={body or '<empty>'}"
                    )

            if not response.ok:
                detail = (
                    f"Dhan Profile API returned HTTP {response.status_code}; "
                    f"body={body or '<empty>'}"
                )
                last_exc = RuntimeError(detail)
                retryable_status = (
                    response.status_code in (408, 425, 429, 500, 502, 503, 504)
                    or response.status_code >= 500
                )
                if retryable_status and attempt < TOKEN_PREFLIGHT_RETRIES:
                    STOP_EVENT.wait(2.0 * attempt)
                    continue
                raise last_exc

            try:
                payload = response.json()
            except ValueError as exc:
                raise RuntimeError(
                    f"Dhan Profile API returned HTTP {response.status_code} but invalid JSON; "
                    f"body={body or '<empty>'}"
                ) from exc

            if not isinstance(payload, dict):
                raise RuntimeError(
                    f"Dhan Profile API returned unexpected payload type: {type(payload).__name__}"
                )

            logger.info(
                "Dhan Profile OK: token accepted; dataPlan=%s dataValidity=%s activeSegment=%s",
                payload.get("dataPlan", "UNKNOWN"),
                payload.get("dataValidity", "UNKNOWN"),
                payload.get("activeSegment", "UNKNOWN"),
            )
            return True, payload

        except requests.RequestException as exc:
            last_exc = RuntimeError(f"Dhan Profile request transport error: {exc}")
            if attempt < TOKEN_PREFLIGHT_RETRIES:
                STOP_EVENT.wait(2.0 * attempt)

    raise RuntimeError(
        f"Dhan token validation unavailable after {TOKEN_PREFLIGHT_RETRIES} attempts: {last_exc}"
    )


def _is_explicit_data_plan_denial(payload_or_text):
    text = str(payload_or_text).lower()
    return (
        '"806"' in text
        or "data apis not subscribed" in text
        or "data api subscription expired" in text
        or "data plan inactive" in text
    )


def pause_or_disable_option_chain(
    reason, *, disable_for_session=False, pause_seconds=None
):
    """Circuit-break optional Option Chain REST polling after authorization errors."""
    global OPTION_CHAIN_DISABLED_FOR_SESSION
    global OPTION_CHAIN_DISABLED_REASON
    global OPTION_CHAIN_RETRY_NOT_BEFORE

    with OPTION_CHAIN_STATE_LOCK:
        if disable_for_session:
            already_disabled = OPTION_CHAIN_DISABLED_FOR_SESSION
            OPTION_CHAIN_DISABLED_FOR_SESSION = True
            OPTION_CHAIN_DISABLED_REASON = str(reason)[:500]
            OPTION_CHAIN_RETRY_NOT_BEFORE = float("inf")
        else:
            already_disabled = False
            seconds = int(pause_seconds or OPTION_CHAIN_AUTH_PAUSE_SECONDS)
            OPTION_CHAIN_RETRY_NOT_BEFORE = max(
                OPTION_CHAIN_RETRY_NOT_BEFORE,
                time.monotonic() + max(30, seconds),
            )

    if disable_for_session and not already_disabled:
        message = (
            "⚠️ NIFTY Option Chain paused for this session.\n\n"
            f"Reason: {reason}\n\n"
            "Futures, Spot/Index and 200-level Depth collection continue independently."
        )
        logger.error("Option Chain disabled for session: %s", reason)
        send_telegram(message, key='option-chain-disabled')
    elif not disable_for_session:
        logger.warning(
            "Option Chain paused for %.0f seconds after authorization error: %s",
            max(30, int(pause_seconds or OPTION_CHAIN_AUTH_PAUSE_SECONDS)),
            reason,
        )


def option_chain_pause_state():
    with OPTION_CHAIN_STATE_LOCK:
        return (
            OPTION_CHAIN_DISABLED_FOR_SESSION,
            OPTION_CHAIN_DISABLED_REASON,
            OPTION_CHAIN_RETRY_NOT_BEFORE,
        )


def rotate_access_token_for_recovery(reason):
    """Rotate the current token in-session without resetting collected counters."""
    global DHAN_ACCESS_TOKEN
    global TOKEN_EXPIRY
    global TOKEN_GENERATION
    global AUTHENTICATED_SESSION_DATE
    global LAST_TOKEN_RECOVERY_MONOTONIC

    with TOKEN_RECOVERY_LOCK:
        if globals().get('OPERATIONS') is not None:
            OPERATIONS.observe(str(now_ist().date()), 'auth', False, time.time(),
                               detail='Token rejected; recovery required', grace=0, persistence=0)
        now_mono = time.monotonic()
        if now_mono - LAST_TOKEN_RECOVERY_MONOTONIC < TOKEN_RECOVERY_COOLDOWN_SECONDS:
            logger.warning("Token recovery suppressed by cooldown; reason=%s", reason)
            return False

        logger.error("Starting Dhan token recovery: %s", reason)
        LAST_TOKEN_RECOVERY_MONOTONIC = now_mono

        # Stop feed creation/receives before rotating the token so no feed
        # continues using the old credential during recovery.
        was_active = SESSION_ACTIVE.is_set()
        publish_local("control", {"state": "RECOVERING", "feed": "authentication"}, now_ist())
        SESSION_ACTIVE.clear()
        close_active_feeds()
        AUTHENTICATED_SESSION_DATE = None

        try:
            token, expiry_time = generate_access_token()
            with TOKEN_LOCK:
                DHAN_ACCESS_TOKEN = token
                TOKEN_EXPIRY = expiry_time
                TOKEN_GENERATION += 1

            valid, details = validate_access_token(token)
            if not valid:
                raise RuntimeError(
                    f"New Dhan access token failed Profile validation: {details}"
                )

            AUTHENTICATED_SESSION_DATE = now_ist().date()
            if globals().get('OPERATIONS') is not None:
                OPERATIONS.authentication_validated(str(AUTHENTICATED_SESSION_DATE), time.time())

            logger.info(
                "Dhan token recovery validated successfully. Generation=%d",
                TOKEN_GENERATION,
            )
            send_telegram(
                "✅ Dhan token recovered and validated.\n"
                f"Reason: {reason}\n"
                f"Token expiry: {expiry_time}",
                routine=True,
            )

            if was_active and not STOP_EVENT.is_set():
                SESSION_ACTIVE.set()
            return True

        except Exception:
            if was_active and not STOP_EVENT.is_set():
                SESSION_ACTIVE.set()
            raise


def ensure_access_token_valid(context):
    """Validate the current token; rotate only on explicit token rejection; tolerate temporary Profile outages."""
    last_error = None
    for attempt in range(1, 4):
        try:
            valid, details = validate_access_token()
        except RuntimeError as exc:
            last_error = exc
            logger.warning(
                "Dhan token preflight unavailable for %s (attempt %d/3): %s",
                context,
                attempt,
                exc,
            )
            if attempt < 3:
                STOP_EVENT.wait(5.0 * attempt)
                continue
            raise RuntimeError(
                f"Dhan token preflight unavailable for {context}: {last_error}"
            ) from last_error

        if valid:
            if globals().get('OPERATIONS') is not None:
                OPERATIONS.authentication_validated(str(now_ist().date()), time.time())
            return True

        logger.error(
            "Dhan token preflight returned unauthorized for %s: %s", context, details
        )
        recovered = rotate_access_token_for_recovery(
            f"token preflight unauthorized for {context}: {details}"
        )
        if not recovered:
            raise RuntimeError(
                f"Dhan token remains unauthorized for {context}: {details}"
            )
        return True

    raise RuntimeError(f"Dhan token preflight failed for {context}")


def probe_token_after_feed_error(exc):
    """Probe Dhan Profile only for errors that can plausibly hide auth rejection."""
    message = str(exc).lower()
    auth_like = (
        "401" in message
        or "unauthorized" in message
        or "no close frame" in message
        or "policy violation" in message
    )
    if not auth_like:
        return False

    try:
        valid, details = validate_access_token()
    except RuntimeError as probe_exc:
        logger.warning(
            "Dhan token probe unavailable after feed error; using reconnect backoff: %s",
            probe_exc,
        )
        return False

    if valid:
        logger.info(
            "Dhan token still validates after feed error; treating it as transport/server-side and using reconnect backoff."
        )
        return False

    logger.error("Dhan token probe returned unauthorized after feed error: %s", details)
    try:
        return rotate_access_token_for_recovery(
            f"token invalid after feed error: {safe_error(exc)}"
        )
    except Exception as recovery_exc:
        logger.error("Dhan token recovery after feed error failed: %s", recovery_exc)
        return False


def note_feed_success(feed_key):
    if UNIFIED_ACTIVE:
        if UNIFIED_RETRY is not None:
            UNIFIED_RETRY.success(feed_key)
        return
    with FEED_BACKOFF_LOCK:
        FEED_BACKOFF_STATE[feed_key] = 0


def wait_feed_reconnect(feed_key, exc):
    publish_local("control", {"state": "RATE_LIMITED" if "429" in str(exc) else "RECONNECTING",
                              "feed": feed_key}, now_ist())
    if UNIFIED_ACTIVE:
        global UNIFIED_RETRY
        if UNIFIED_RETRY is None:
            UNIFIED_RETRY = RetryPolicy(FEED_RECONNECT_INITIAL_SECONDS, FEED_RECONNECT_MAX_SECONDS,
                                        FEED_429_BACKOFF_INITIAL_SECONDS, FEED_429_BACKOFF_MAX_SECONDS)
        delay = UNIFIED_RETRY.failure(feed_key, exc)
        logger.warning("Unified feed retry: feed=%s delay=%.1fs error=%s", feed_key, delay, safe_error(exc))
        SESSION_STOP_EVENT.wait(delay)
        return
    message = str(exc).lower()
    with FEED_BACKOFF_LOCK:
        attempt = FEED_BACKOFF_STATE.get(feed_key, 0) + 1
        FEED_BACKOFF_STATE[feed_key] = attempt

    if "429" in message or "too many requests" in message:
        delay = min(
            FEED_429_BACKOFF_INITIAL_SECONDS * (2 ** (attempt - 1)),
            FEED_429_BACKOFF_MAX_SECONDS,
        )
    else:
        delay = min(
            FEED_RECONNECT_INITIAL_SECONDS * (2 ** (attempt - 1)),
            FEED_RECONNECT_MAX_SECONDS,
        )

    logger.warning(
        "FEED BACKOFF | %s | attempt=%d delay=%.1fs | error=%s",
        feed_key,
        attempt,
        delay,
        exc,
    )
    STOP_EVENT.wait(delay)


def _wait_for_totp_window():
    remaining = 30.0 - (time.time() % 30.0)
    if remaining <= TOTP_ROLLOVER_SAFETY_SECONDS:
        time.sleep(max(0.25, remaining + 0.75))


def reset_session_state(session_date):
    global OPTION_CHAIN_DISABLED_FOR_SESSION
    global OPTION_CHAIN_DISABLED_REASON
    global OPTION_CHAIN_RETRY_NOT_BEFORE

    if STATE.get('_session_date') == session_date:
        return
    if OPERATIONS is not None:
        with OPERATIONS.lock:
            OPERATIONS.started = time.time()
            day = OPERATIONS.day(str(session_date))
            day['boots'] = day.get('boots', 0) + 1
            day['late_start'] = day.get('late_start', False) or now_ist().time() > MARKET_OPEN
            WRITER_ERRORS.update(day.get('writer_errors', {}))
            OPERATIONS.save()
    with OPTION_CHAIN_STATE_LOCK:
        OPTION_CHAIN_DISABLED_FOR_SESSION = False
        OPTION_CHAIN_DISABLED_REASON = None
        OPTION_CHAIN_RETRY_NOT_BEFORE = 0.0

    with OPTION_EXPIRY_CACHE_LOCK:
        OPTION_EXPIRY_CACHE.clear()

    with STATE_LOCK:
        STATE["_session_date"] = session_date

        for key in (
            "last_depth",
            "last_futures",
            "last_spot",
            "last_options",
        ):
            STATE[key] = None

        for key in (
            "depth_rows",
            "futures_rows",
            "spot_rows",
            "options_rows",
            "depth_snapshots",
            "option_requests",
        ):
            STATE[key] = 0

        STATE["last_health_report_date"] = None
        STATE["last_eod_report_date"] = None

        for market in MARKETS:
            market_state = MARKET_STATE[market]

            for key in (
                "last_depth",
                "last_futures",
                "last_spot",
                "last_options",
            ):
                market_state[key] = None

            for key in (
                "depth_rows",
                "futures_rows",
                "spot_rows",
                "options_rows",
                "depth_snapshots",
                "option_requests",
            ):
                market_state[key] = 0

            for key in (
                "reported_stale_depth",
                "reported_stale_futures",
                "reported_stale_spot",
                "reported_stale_options",
            ):
                market_state[key] = False

            market_state["depth_integrity_status"] = "NOT_CHECKED"
            market_state["depth_integrity_checked_at"] = None
            market_state["depth_integrity_packets"] = 0
            market_state["depth_integrity_bid_packets"] = 0
            market_state["depth_integrity_ask_packets"] = 0
            market_state["depth_integrity_bid_nonzero_packets"] = 0
            market_state["depth_integrity_ask_nonzero_packets"] = 0

    logger.info(
        "New NIFTY-only trading session state reset for %s.",
        session_date,
    )


def authenticate_for_trading_day(force=False):
    global DHAN_ACCESS_TOKEN
    global TOKEN_GENERATION
    global TOKEN_EXPIRY
    global AUTHENTICATED_SESSION_DATE

    session_date = now_ist().date()
    trading_day, reason = trading_day_status()

    if not trading_day:
        logger.info(
            "Dhan authentication skipped for %s: %s",
            session_date,
            reason,
        )
        return False

    with TOKEN_LOCK:
        if (
            not force
            and AUTHENTICATED_SESSION_DATE == session_date
            and DHAN_ACCESS_TOKEN
        ):
            return False

        attempts = max(1, AUTH_RETRY_ATTEMPTS)
        AUTHENTICATED_SESSION_DATE = None
        last_exc = None

        for attempt in range(1, attempts + 1):
            try:
                _wait_for_totp_window()

                token, expiry_time = generate_access_token()

                with TOKEN_LOCK:
                    DHAN_ACCESS_TOKEN = token
                    TOKEN_EXPIRY = expiry_time
                    TOKEN_GENERATION += 1
                    AUTHENTICATED_SESSION_DATE = None

                valid, details = validate_access_token(token)

                if not valid:
                    raise RuntimeError(
                        f"New token failed Dhan Profile validation: {details}"
                    )

                AUTHENTICATED_SESSION_DATE = session_date
                reset_session_state(session_date)
                if OPERATIONS is not None:
                    OPERATIONS.authentication_validated(str(session_date), time.time())

                logger.info(
                    "Daily Dhan authentication + Profile validation successful. "
                    "Session=%s Token expiry=%s Generation=%d",
                    session_date,
                    expiry_time,
                    TOKEN_GENERATION,
                )

                if isinstance(details, dict):
                    data_plan = details.get("dataPlan", "UNKNOWN")
                    data_validity = details.get("dataValidity", "UNKNOWN")
                    active_segment = details.get("activeSegment", "UNKNOWN")
                else:
                    data_plan = "UNKNOWN (Profile response unavailable)"
                    data_validity = "UNKNOWN"
                    active_segment = "UNKNOWN"

                send_telegram(
                    "✅ Dhan authentication + token validation successful.\n"
                    f"Session: {session_date}\n"
                    f"Token expiry: {expiry_time}\n"
                    f"Data API plan: {data_plan}\n"
                    f"Data API validity: {data_validity}\n"
                    f"Active segments: {active_segment}",
                    routine=True,
                )

                return True

            except Exception as exc:
                last_exc = exc
                logger.error(
                    "Dhan authentication attempt %d/%d failed: %s",
                    attempt,
                    attempts,
                    exc,
                )

                if attempt < attempts:
                    time.sleep(AUTH_RETRY_DELAY_SECONDS)

        raise last_exc


def _register_feed(feed_name, feed):
    with FEED_OBJECTS_LOCK:
        FEED_OBJECTS[feed_name] = feed


def _unregister_feed(feed_name, feed):
    with FEED_OBJECTS_LOCK:
        if FEED_OBJECTS.get(feed_name) is feed:
            FEED_OBJECTS.pop(feed_name, None)


def force_close_feed(feed_name, feed):
    """Best-effort non-blocking feed close.

    Do not wait for the WebSocket close handshake. A stale Dhan socket can
    leave ws.close() waiting on the asyncio keepalive/connection state. The
    transport close is immediate and is enough to wake a blocked recv(),
    allowing the collector thread to unwind and reconnect/exit cleanly.
    """
    if feed is None:
        return

    ws = getattr(feed, "ws", None)

    try:
        transport = getattr(ws, "transport", None)
        if transport is not None:
            try:
                loop = getattr(feed, "loop", None)
                if loop is not None and loop.is_running():
                    loop.call_soon_threadsafe(transport.close)
                else:
                    transport.close()
                logger.debug("Closed %s WebSocket transport.", feed_name)
            except Exception as exc:
                logger.debug(
                    "Transport close failed for %s feed: %s",
                    feed_name,
                    exc,
                )

        # Do not call ws.close() here. The close handshake can block on a
        # stale connection and was the source of shutdown hangs.
        try:
            feed.ws = None
        except Exception:
            pass

    except Exception as exc:
        logger.warning(
            "Force-close failed for %s feed: %s",
            feed_name,
            exc,
        )


def close_active_feeds():
    with FEED_OBJECTS_LOCK:
        active = list(FEED_OBJECTS.items())

    for feed_name, feed in active:
        try:
            force_close_feed(feed_name, feed)
            logger.info("Closed %s feed.", feed_name)
        except Exception as exc:
            logger.warning(
                "Error closing %s feed: %s",
                feed_name,
                exc,
            )


def wait_until_time(target_time):
    while not STOP_EVENT.is_set():
        current = now_ist()

        if current.time() >= target_time:
            return True

        STOP_EVENT.wait(
            timeout=min(
                30.0,
                max(
                    0.5,
                    (
                        current.replace(
                            hour=target_time.hour,
                            minute=target_time.minute,
                            second=target_time.second,
                            microsecond=0,
                        )
                        - current
                    ).total_seconds(),
                ),
            )
        )

    return False


def wait_until_next_daily_auth():
    global MARKET_OPEN, MARKET_CLOSE
    while not STOP_EVENT.is_set():
        current = now_ist()
        session = session_for(current, NSE_HOLIDAY_FILE)
        if session['status'] == 'UNKNOWN' and OPERATIONS is not None:
            OPERATIONS.once(session['date'], 'calendar', 'CRITICAL: calendar unavailable or year uncovered; session disabled')
        if session['status'] == 'TRADING':
            MARKET_OPEN, MARKET_CLOSE = session['open'].time(), session['close'].time()
            if session['auth'] <= current < session['close']:
                return True
        STOP_EVENT.wait(30.0)
    return False


def wait_for_authenticated_session():
    while not STOP_EVENT.is_set():
        current = now_ist()

        if not is_nse_trading_day(current):
            return False

        if AUTHENTICATED_SESSION_DATE == current.date() and DHAN_ACCESS_TOKEN:
            return True

        try:
            authenticate_for_trading_day(force=True)
            return True
        except Exception as exc:
            send_throttled_error(
                "dhan_daily_auth",
                f"Dhan authentication failed: {exc}",
            )
            STOP_EVENT.wait(30.0)

    return False


def _token_rotated(feed_generation):
    with TOKEN_LOCK:
        return feed_generation != TOKEN_GENERATION


def _wait_for_session_start():
    while not STOP_EVENT.is_set():
        current = now_ist()

        if not is_nse_trading_day(current):
            return False

        # Never start a market WebSocket after the trading session has already
        # ended. This matters when the systemd service is restarted during the
        # evening or overnight: the next connection must wait for the next
        # trading morning.
        if current.time() >= MARKET_CLOSE:
            logger.info(
                "Market session for %s is already closed; no feed connections will be started.",
                current.date(),
            )
            return False

        if current.time() >= MARKET_OPEN:
            return True

        STOP_EVENT.wait(
            min(
                30.0,
                max(
                    0.5,
                    (
                        current.replace(
                            hour=MARKET_OPEN.hour,
                            minute=MARKET_OPEN.minute,
                            second=MARKET_OPEN.second,
                            microsecond=0,
                        )
                        - current
                    ).total_seconds(),
                ),
            )
        )

    return False


# ============================================================
# DHAN 200-LEVEL DEPTH
# ============================================================


class SilentFullDepth(FullDepth):
    """
    Dhan's default FullDepth implementation can
    print formatted depth output.

    This class prevents journal/stdout spam and
    returns the structured packet instead.

    IMPORTANT:
    A single WebSocket message can contain multiple
    depth packets (for example Bid followed by Ask).
    Dhan's process_data() returns the unprocessed bytes
    in "remaining_data". We must retain those bytes and
    process them on the next get_data() call; otherwise
    all but the first packet in a WebSocket message are lost.
    """

    def combine_and_format_depth(
        self,
        bid_data,
        ask_data,
    ):
        return {
            "bid": bid_data,
            "ask": ask_data,
        }

    def get_data(self):
        """Return one parsed depth packet without dropping stacked packets."""
        if not hasattr(self, "_remaining_data"):
            self._remaining_data = None

        provenance = globals().get('DEPTH_PROVENANCE')
        context = getattr(self, '_depth_provenance_frame', None) if provenance is not None else None
        if self._remaining_data:
            data = self._remaining_data
        else:
            try:
                data = self.loop.run_until_complete(
                    asyncio.wait_for(
                        self.ws.recv(),
                        timeout=FEED_RECEIVE_TIMEOUT_SECONDS,
                    )
                )
            except Exception:
                if provenance is not None:
                    depth_provenance_call('stop', 'FEED_ERROR')
                raise
            if provenance is not None:
                if not hasattr(self, '_depth_provenance_owner'):
                    self._depth_provenance_owner = object()
                context = depth_provenance_call('received', data, self._depth_provenance_owner)
                self._depth_provenance_frame = context

        began = depth_provenance_call('decode_start', context, len(data)) if provenance is not None else None
        try:
            if UNIFIED_ACTIVE:
                # Preserve decoded source identity in primary storage; the
                # collector rejects mismatches before analytical publication.
                validate_depth_frame(data, check_identity=False)
            update = self.process_data(data)
        except Exception:
            if provenance is not None:
                depth_provenance_call('stop', 'DECODE_ERROR')
            raise

        if not update:
            self._remaining_data = None
            if provenance is not None:
                depth_provenance_call('stop', 'DECODE_ERROR')
            return None

        self._remaining_data = update.pop("remaining_data", None)
        if provenance is not None:
            self._depth_provenance_packet = depth_provenance_call(
                'decoded', context, len(data), update, len(self._remaining_data or b''), began)

        return update


class ResilientMarketFeed(MarketFeed):
    """MarketFeed with a bounded receive wait.

    Dhan's SDK normally waits directly on ws.recv(). If a socket becomes
    unhealthy without immediately raising, the collector can otherwise stay
    stuck for minutes. A bounded wait lets the outer collector reconnect.
    """

    def utc_time(self, epoch_time):
        # Exact SDK display format, using timezone-aware UTC without globally
        # suppressing deprecation warnings or changing any other errors.
        return datetime.fromtimestamp(epoch_time, timezone.utc).strftime('%H:%M:%S')

    def get_data(self):
        if UNIFIED_ACTIVE:
            pending = getattr(self, "_unified_pending", None)
            if pending:
                return pending.pop(0)
        response = self.loop.run_until_complete(
            asyncio.wait_for(
                self.ws.recv(),
                timeout=FEED_RECEIVE_TIMEOUT_SECONDS,
            )
        )
        if UNIFIED_ACTIVE:
            self._unified_pending = []
            for packet in split_packets(response):
                decoded = self.process_data(packet)
                if isinstance(decoded, dict):
                    decoded["_wire_packet"] = packet
                self._unified_pending.append(decoded)
            self.data = self._unified_pending.pop(0)
        else:
            self.data = self.process_data(response)
        return self.data


# ============================================================
# GENERIC HELPERS
# ============================================================


def safe_float(value):
    if value is None or value == "":
        return None

    try:
        return float(value)
    except (
        TypeError,
        ValueError,
    ):
        return None


def safe_int(value):
    if value is None or value == "":
        return None

    try:
        return int(value)
    except (
        TypeError,
        ValueError,
    ):
        return None


def json_safe(value):
    try:
        json.dumps(value)
        return value

    except TypeError:
        try:
            return json.loads(
                json.dumps(
                    value,
                    default=str,
                )
            )
        except Exception:
            return str(value)


def extract_dict(value):
    if isinstance(value, dict):
        return value

    if isinstance(value, list):
        for item in value:
            if isinstance(item, dict):
                return item

    return {}


def get_first(
    data,
    keys,
    default=None,
):
    if not isinstance(data, dict):
        return default

    for key in keys:
        if key in data:
            return data[key]

    return default


# ============================================================
# PARQUET
# ============================================================


def get_chunk_start(timestamp):
    timestamp = to_ist(timestamp)

    minute = (timestamp.minute // CHUNK_MINUTES) * CHUNK_MINUTES

    return timestamp.replace(
        minute=minute,
        second=0,
        microsecond=0,
    )


def write_parquet_atomic(
    rows,
    output_path,
):
    import os
    if not rows:
        return

    dataframe = pd.DataFrame(rows)

    if dataframe.empty:
        return

    if "ltt_raw_epoch" in dataframe.columns:
        # Keep this optional provenance column integer even in all-null parts.
        dataframe["ltt_raw_epoch"] = pd.array([row.get("ltt_raw_epoch") for row in rows], dtype="Int64")

    output_path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    temp_path = output_path.with_suffix(output_path.suffix + ".tmp")
    if output_path.exists() or temp_path.exists():
        raise FileExistsError('Refusing to overwrite existing Parquet evidence')

    dataframe.to_parquet(
        temp_path,
        index=False,
        engine="pyarrow",
        compression="snappy",
    )

    import pyarrow.parquet as pq
    if pq.ParquetFile(temp_path).metadata.num_rows != len(rows):
        raise IOError('Parquet row verification failed')
    with temp_path.open('rb+') as completed:
        os.fsync(completed.fileno())
    if output_path.exists():
        raise FileExistsError('Refusing to overwrite immutable Parquet part')
    temp_path.replace(output_path)
    if os.name != 'nt':
        fd = os.open(output_path.parent, os.O_RDONLY)
        try: os.fsync(fd)
        finally: os.close(fd)


def write_rows_to_chunk(
    rows,
    directory,
    prefix,
    receipt_spans=None,
):
    if not rows:
        return 0

    grouped = {}

    for row in rows:
        received_at = row.get("received_at")

        if received_at is None:
            received_at = now_ist()

        chunk_start = get_chunk_start(received_at)

        grouped.setdefault(
            chunk_start,
            [],
        ).append(row)

    total_written = 0

    for chunk_start, chunk_rows in grouped.items():
        day_directory = (
            directory
            / chunk_start.strftime("%Y")
            / chunk_start.strftime("%m")
            / chunk_start.strftime("%d")
        )

        day_directory.mkdir(
            parents=True,
            exist_ok=True,
        )

        base_name = f"{prefix}_{chunk_start.strftime('%Y%m%d_%H%M')}"

        existing_parts = list(day_directory.glob(f"{base_name}_part*.parquet"))

        part_number = max((int(p.stem.rsplit("part",1)[1]) for p in existing_parts), default=-1) + 1

        for offset in range(
            0,
            len(chunk_rows),
            MAX_ROWS_PER_PART,
        ):
            part_rows = chunk_rows[offset : offset + MAX_ROWS_PER_PART]

            output_path = day_directory / (f"{base_name}_part{part_number}.parquet")
            while output_path.exists() or output_path.with_suffix('.parquet.tmp').exists():
                part_number += 1
                output_path = day_directory / (f"{base_name}_part{part_number}.parquet")

            write_parquet_atomic(
                part_rows,
                output_path,
            )

            if receipt_spans is not None and globals().get('SOURCE_RECEIPT') is not None:
                # The normal writer supplies one already partitioned bucket.
                # Never guess row associations for another caller/layout.
                if len(grouped) != 1 or len(chunk_rows) != len(rows):
                    source_receipt_call('fail', 'MIXED_BUCKET_MAPPING')
                else:
                    source_receipt_call('part_commit', output_path, part_rows, receipt_spans, offset)

            total_written += len(part_rows)

            part_number += 1

    return total_written


# ============================================================
# DEPTH INTEGRITY
# ============================================================


def inspect_depth_packet(response):
    """Return (side, has_nonzero_depth) for one parsed Dhan depth packet."""
    if not isinstance(response, dict):
        return None, False

    side = str(response.get("type", "")).strip().lower()

    if side not in ("bid", "ask"):
        return None, False

    depth_data = response.get("depth", [])

    if not isinstance(depth_data, list):
        return side, False

    has_nonzero_depth = False

    for item in depth_data:
        if not isinstance(item, dict):
            continue

        price = safe_float(item.get("price"))
        quantity = safe_int(item.get("quantity"))

        if price is not None and price > 0 and quantity is not None and quantity > 0:
            has_nonzero_depth = True
            break

    return side, has_nonzero_depth


def update_depth_integrity(
    market,
    status,
    metrics,
):
    """Update per-market integrity state and alert only on status changes."""
    now = now_ist()

    with STATE_LOCK:
        market_state = MARKET_STATE[market]
        previous_status = market_state["depth_integrity_status"]

        market_state["depth_integrity_status"] = status
        market_state["depth_integrity_checked_at"] = now
        market_state["depth_integrity_packets"] = metrics["packets"]
        market_state["depth_integrity_bid_packets"] = metrics["bid_packets"]
        market_state["depth_integrity_ask_packets"] = metrics["ask_packets"]
        market_state["depth_integrity_bid_nonzero_packets"] = metrics[
            "bid_nonzero_packets"
        ]
        market_state["depth_integrity_ask_nonzero_packets"] = metrics[
            "ask_nonzero_packets"
        ]

    if status == previous_status:
        return

    if status == "HEALTHY":
        logger.info(
            "%s DEPTH INTEGRITY HEALTHY: packets=%s bid=%s ask=%s "
            "nonzero_bid=%s nonzero_ask=%s",
            market,
            metrics["packets"],
            metrics["bid_packets"],
            metrics["ask_packets"],
            metrics["bid_nonzero_packets"],
            metrics["ask_nonzero_packets"],
        )

        send_telegram(
            "✅ DEPTH INTEGRITY HEALTHY\n\n"
            f"Market: {market}\n"
            f"Packets: {metrics['packets']}\n"
            f"Bid packets: {metrics['bid_packets']}\n"
            f"Ask packets: {metrics['ask_packets']}\n"
            f"Non-zero Bid packets: {metrics['bid_nonzero_packets']}\n"
            f"Non-zero Ask packets: {metrics['ask_nonzero_packets']}",
            routine=True,
        )

    elif status == "FAILED":
        reason = []

        if metrics["bid_packets"] < DEPTH_INTEGRITY_MIN_SIDE_PACKETS:
            reason.append("missing/insufficient Bid packets")

        if metrics["ask_packets"] < DEPTH_INTEGRITY_MIN_SIDE_PACKETS:
            reason.append("missing/insufficient Ask packets")

        if metrics["bid_nonzero_packets"] == 0:
            reason.append("Bid depth is all zero")

        if metrics["ask_nonzero_packets"] == 0:
            reason.append("Ask depth is all zero")

        reason_text = "; ".join(reason)

        logger.error(
            "%s DEPTH INTEGRITY FAILED: packets=%s bid=%s ask=%s "
            "nonzero_bid=%s nonzero_ask=%s | %s",
            market,
            metrics["packets"],
            metrics["bid_packets"],
            metrics["ask_packets"],
            metrics["bid_nonzero_packets"],
            metrics["ask_nonzero_packets"],
            reason_text,
        )

        send_telegram(
            "🚨 DEPTH INTEGRITY FAILED\n\n"
            f"Market: {market}\n"
            f"Packets: {metrics['packets']}\n"
            f"Bid packets: {metrics['bid_packets']}\n"
            f"Ask packets: {metrics['ask_packets']}\n"
            f"Non-zero Bid packets: {metrics['bid_nonzero_packets']}\n"
            f"Non-zero Ask packets: {metrics['ask_nonzero_packets']}\n"
            f"Reason: {reason_text}\n\n"
            "Do not use this market's 200-level DOM data until the feed recovers.",
            key='depth-integrity-failed',
        )


def evaluate_depth_integrity(
    market,
    window_metrics,
):
    """Evaluate one rolling depth-integrity window."""
    if (
        window_metrics["packets"] < DEPTH_INTEGRITY_MIN_PACKETS
        or window_metrics["elapsed_seconds"] < DEPTH_INTEGRITY_WINDOW_SECONDS
    ):
        return False

    healthy = (
        window_metrics["bid_packets"] >= DEPTH_INTEGRITY_MIN_SIDE_PACKETS
        and window_metrics["ask_packets"] >= DEPTH_INTEGRITY_MIN_SIDE_PACKETS
        and window_metrics["bid_nonzero_packets"] > 0
        and window_metrics["ask_nonzero_packets"] > 0
    )

    update_depth_integrity(
        market,
        "HEALTHY" if healthy else "FAILED",
        window_metrics,
    )

    return True


# ============================================================
# DEPTH NORMALIZATION
# ============================================================


def normalize_depth_response(
    response,
    received_at,
    market,
):
    rows = []

    response_dict = extract_dict(response)

    if not response_dict:
        return rows

    security_id = get_first(
        response_dict,
        [
            "security_id",
            "securityId",
            "SecurityId",
        ],
        MARKETS[market]["futures_security_id"],
    )

    side = (
        str(
            get_first(
                response_dict,
                [
                    "type",
                ],
                "",
            )
        )
        .strip()
        .lower()
    )

    if side not in ("bid", "ask"):
        return rows

    depth_data = get_first(
        response_dict,
        [
            "depth",
        ],
        [],
    )

    if not isinstance(depth_data, list):
        return rows

    snapshot_id = next(SNAPSHOT_COUNTER)

    for level, item in enumerate(depth_data, start=1):
        if not isinstance(item, dict):
            continue

        price = safe_float(
            get_first(
                item,
                [
                    "price",
                ],
            )
        )

        quantity = safe_int(
            get_first(
                item,
                [
                    "quantity",
                ],
            )
        )

        orders = safe_int(
            get_first(
                item,
                [
                    "orders",
                ],
            )
        )

        if price is None:
            continue

        rows.append(
            {
                "market": market,
                "snapshot_id": snapshot_id,
                "received_at": received_at,
                "security_id": safe_int(security_id),
                "side": side.title(),
                "level": level,
                "price": price,
                "quantity": quantity,
                "orders": orders,
            }
        )

    return rows


# ============================================================
# MARKET FEED NORMALIZATION
# ============================================================


def normalize_market_response(
    response,
    received_at,
    market=None,
    required_packet_type=None,
):
    response_dict = extract_dict(response)

    if not response_dict:
        return None

    packet_type = get_first(
        response_dict,
        [
            "type",
            "packet_type",
            "packetType",
        ],
    )

    if required_packet_type is not None:
        normalized_required_type = str(required_packet_type).strip().lower()
        normalized_packet_type = (
            str(packet_type).strip().lower() if packet_type is not None else ""
        )
        if normalized_packet_type != normalized_required_type:
            return None

    security_id = get_first(
        response_dict,
        [
            "security_id",
            "securityId",
            "SecurityId",
        ],
    )

    exchange_segment = get_first(
        response_dict,
        [
            "exchange_segment",
            "exchangeSegment",
            "ExchangeSegment",
        ],
    )

    if market is None:
        market = market_from_security_id(
            security_id,
            FUTURES_ID_TO_MARKET,
        )

        if market is None:
            market = market_from_security_id(
                security_id,
                INDEX_ID_TO_MARKET,
            )

    depth_value = get_first(
        response_dict,
        [
            "depth",
            "depth_data",
        ],
    )

    if isinstance(depth_value, list) and depth_value:
        first_depth = depth_value[0] if isinstance(depth_value[0], dict) else {}
    else:
        first_depth = {}

    best_bid_price = safe_float(
        get_first(
            first_depth,
            [
                "bid_price",
                "best_bid_price",
            ],
        )
    )
    best_bid_qty = safe_int(
        get_first(
            first_depth,
            [
                "bid_quantity",
                "bid_qty",
                "best_bid_qty",
            ],
        )
    )
    best_bid_orders = safe_int(
        get_first(
            first_depth,
            [
                "bid_orders",
                "best_bid_orders",
            ],
        )
    )
    best_ask_price = safe_float(
        get_first(
            first_depth,
            [
                "ask_price",
                "best_ask_price",
            ],
        )
    )
    best_ask_qty = safe_int(
        get_first(
            first_depth,
            [
                "ask_quantity",
                "ask_qty",
                "best_ask_qty",
            ],
        )
    )
    best_ask_orders = safe_int(
        get_first(
            first_depth,
            [
                "ask_orders",
                "best_ask_orders",
            ],
        )
    )

    return {
        "market": market,
        "received_at": received_at,
        "packet_type": (str(packet_type) if packet_type is not None else None),
        "security_id": (str(security_id) if security_id is not None else None),
        "exchange_segment": exchange_segment,
        "ltp": safe_float(
            get_first(
                response_dict,
                [
                    "ltp",
                    "LTP",
                ],
            )
        ),
        "ltq": safe_int(
            get_first(
                response_dict,
                [
                    "ltq",
                    "LTQ",
                ],
            )
        ),
        "ltt": get_first(
            response_dict,
            [
                "ltt",
                "LTT",
            ],
        ),
        "avg_price": safe_float(
            get_first(
                response_dict,
                [
                    "avg_price",
                    "average_price",
                    "ATP",
                ],
            )
        ),
        "volume": safe_int(
            get_first(
                response_dict,
                [
                    "volume",
                    "Volume",
                ],
            )
        ),
        "total_buy_quantity": safe_int(
            get_first(
                response_dict,
                [
                    "total_buy_quantity",
                    "totalBuyQuantity",
                ],
            )
        ),
        "total_sell_quantity": safe_int(
            get_first(
                response_dict,
                [
                    "total_sell_quantity",
                    "totalSellQuantity",
                ],
            )
        ),
        "open_interest": safe_int(
            get_first(
                response_dict,
                [
                    "open_interest",
                    "OI",
                ],
            )
        ),
        "oi_day_high": safe_int(
            get_first(
                response_dict,
                [
                    "oi_day_high",
                    "OI_Day_High",
                ],
            )
        ),
        "oi_day_low": safe_int(
            get_first(
                response_dict,
                [
                    "oi_day_low",
                    "OI_Day_Low",
                ],
            )
        ),
        "open": safe_float(
            get_first(
                response_dict,
                [
                    "open",
                    "Open",
                ],
            )
        ),
        "high": safe_float(
            get_first(
                response_dict,
                [
                    "high",
                    "High",
                ],
            )
        ),
        "low": safe_float(
            get_first(
                response_dict,
                [
                    "low",
                    "Low",
                ],
            )
        ),
        "close": safe_float(
            get_first(
                response_dict,
                [
                    "close",
                    "Close",
                ],
            )
        ),
        "prev_close": safe_float(
            get_first(
                response_dict,
                [
                    "prev_close",
                    "previous_close",
                ],
            )
        ),
        "prev_oi": safe_int(
            get_first(
                response_dict,
                [
                    "prev_oi",
                    "previous_oi",
                ],
            )
        ),
        "depth": json_safe(
            get_first(
                response_dict,
                [
                    "depth",
                    "depth_data",
                ],
            )
        ),
        "best_bid_price": best_bid_price,
        "best_bid_qty": best_bid_qty,
        "best_bid_orders": best_bid_orders,
        "best_ask_price": best_ask_price,
        "best_ask_qty": best_ask_qty,
        "best_ask_orders": best_ask_orders,
        "raw_payload": json_safe(response),
    }


# ============================================================
# OPTION CHAIN
# ============================================================


def _option_api_wait():
    """Serialize Option Chain calls and enforce Dhan's documented spacing."""
    global OPTION_API_LAST_REQUEST_MONOTONIC

    with OPTION_API_LOCK:
        now = time.monotonic()
        wait_seconds = OPTION_CHAIN_MIN_INTERVAL_SECONDS - (
            now - OPTION_API_LAST_REQUEST_MONOTONIC
        )

        if wait_seconds > 0:
            STOP_EVENT.wait(wait_seconds)
            if STOP_EVENT.is_set():
                raise RuntimeError("Collector stopping during option API wait.")

        OPTION_API_LAST_REQUEST_MONOTONIC = time.monotonic()


def _option_request(url, payload):
    """POST to Dhan Option Chain API with auth validation and 429 backoff."""
    last_exc = None

    for attempt in range(1, OPTION_CHAIN_RETRY_ATTEMPTS + 1):
        try:
            with TOKEN_LOCK:
                token = DHAN_ACCESS_TOKEN

            headers = {
                "Content-Type": "application/json",
                "Accept": "application/json",
                "access-token": token,
                "client-id": CLIENT_ID,
            }

            _option_api_wait()

            response = requests.post(
                url,
                headers=headers,
                json=payload,
                timeout=OPTION_CHAIN_HTTP_TIMEOUT_SECONDS,
            )

            if response.status_code == 401:
                # Preserve the original endpoint response before probing Profile;
                # the probe itself may fail and must not hide the entitlement detail.
                response_text = (response.text or "").strip().replace("\n", " ")[:800]
                if _is_explicit_data_plan_denial(response_text):
                    pause_or_disable_option_chain(
                        f"Option Chain HTTP 401 entitlement denial: {response_text or '<empty response>'}",
                        disable_for_session=True,
                    )
                    raise RuntimeError(
                        "Option Chain HTTP 401 indicates Data API entitlement denial; "
                        f"response={response_text or '<empty>'}"
                    )

                try:
                    valid, details = validate_access_token(token)
                except Exception as probe_exc:
                    pause_or_disable_option_chain(
                        f"Option Chain HTTP 401; Profile probe failed: {probe_exc}",
                        pause_seconds=OPTION_CHAIN_AUTH_PAUSE_SECONDS,
                    )
                    raise RuntimeError(
                        "Option Chain HTTP 401; "
                        f"Option Chain response={response_text or '<empty>'}; "
                        f"Profile probe failed={probe_exc}; "
                        f"polling paused for {OPTION_CHAIN_AUTH_PAUSE_SECONDS}s"
                    ) from probe_exc

                if not valid:
                    try:
                        recovered = rotate_access_token_for_recovery(
                            f"Option Chain API 401 from {url}"
                        )
                    except Exception as recovery_exc:
                        pause_or_disable_option_chain(
                            f"Option Chain token recovery failed: {recovery_exc}",
                            pause_seconds=OPTION_CHAIN_AUTH_PAUSE_SECONDS,
                        )
                        raise RuntimeError(
                            "Option Chain authorization failed; "
                            f"response={response_text or '<empty>'}; "
                            f"token recovery failed={recovery_exc}"
                        ) from recovery_exc
                    if recovered and attempt < OPTION_CHAIN_RETRY_ATTEMPTS:
                        continue

                # A globally valid JWT may still have an inactive/expired Data API plan.
                plan = details.get("dataPlan") if isinstance(details, dict) else None
                validity = (
                    details.get("dataValidity") if isinstance(details, dict) else None
                )
                plan_inactive = isinstance(plan, str) and plan.strip().lower() in {
                    "inactive",
                    "deactive",
                    "expired",
                    "false",
                }
                validity_expired = False
                if validity:
                    try:
                        validity_ts = pd.to_datetime(validity, errors="coerce")
                        if pd.notna(validity_ts):
                            if validity_ts.tzinfo is None:
                                validity_ts = validity_ts.tz_localize(IST)
                            else:
                                validity_ts = validity_ts.tz_convert(IST)
                            validity_expired = validity_ts.to_pydatetime() <= now_ist()
                    except (TypeError, ValueError, AttributeError):
                        validity_expired = False
                if plan_inactive or validity_expired:
                    reason = (
                        f"Profile reports dataPlan={plan or 'UNKNOWN'}, "
                        f"dataValidity={validity or 'UNKNOWN'} "
                        f"(validity_expired={validity_expired}); "
                        f"Option Chain response={response_text or '<empty>'}"
                    )
                    pause_or_disable_option_chain(reason, disable_for_session=True)
                    raise RuntimeError(f"Option Chain rejected: {reason}")

                # Do not rotate a valid token because of an endpoint-only 401.
                pause_or_disable_option_chain(
                    f"Option Chain HTTP 401 with Profile token validation={'VALID' if valid else 'INVALID'}; "
                    f"dataPlan={plan or 'UNKNOWN'} dataValidity={validity or 'UNKNOWN'}; "
                    f"response={response_text or '<empty>'}",
                    pause_seconds=OPTION_CHAIN_AUTH_PAUSE_SECONDS,
                )
                raise RuntimeError(
                    "Option Chain API returned HTTP 401 while Dhan Profile token validation="
                    f"{('VALID' if valid else 'INVALID')}; dataPlan={plan or 'UNKNOWN'}; "
                    f"dataValidity={validity or 'UNKNOWN'}; response={response_text or '<empty>'}"
                )

            if response.status_code == 429:
                retry_after = response.headers.get("Retry-After")
                try:
                    retry_after_seconds = float(retry_after) if retry_after else 0.0
                except (TypeError, ValueError):
                    retry_after_seconds = 0.0

                backoff = max(
                    retry_after_seconds,
                    OPTION_CHAIN_BACKOFF_BASE_SECONDS * (2 ** (attempt - 1)),
                )
                backoff = min(backoff, OPTION_CHAIN_BACKOFF_MAX_SECONDS)

                logger.warning(
                    "Option API 429: attempt=%d/%d url=%s backoff=%.1fs",
                    attempt,
                    OPTION_CHAIN_RETRY_ATTEMPTS,
                    url,
                    backoff,
                )

                if attempt < OPTION_CHAIN_RETRY_ATTEMPTS:
                    STOP_EVENT.wait(backoff)
                    continue

            response.raise_for_status()
            return response.json()

        except Exception as exc:
            last_exc = exc

            if attempt >= OPTION_CHAIN_RETRY_ATTEMPTS:
                break

            message = str(exc).lower()
            retryable = (
                "429" in message
                or "too many requests" in message
                or "sslerror" in message
                or "unexpected_eof" in message
                or "max retries exceeded" in message
                or "connectionpool" in message
                or "connection reset" in message
                or "timed out" in message
                or "timeout" in message
                or "502" in message
                or "503" in message
                or "504" in message
            )

            if not retryable:
                raise

            backoff = min(
                OPTION_CHAIN_BACKOFF_BASE_SECONDS * (2 ** (attempt - 1)),
                OPTION_CHAIN_BACKOFF_MAX_SECONDS,
            )

            logger.warning(
                "Option API transport/server error: attempt=%d/%d error=%s backoff=%.1fs",
                attempt,
                OPTION_CHAIN_RETRY_ATTEMPTS,
                exc,
                backoff,
            )
            STOP_EVENT.wait(backoff)

    raise last_exc


def get_option_expiry(market, force_refresh=False):
    current_monotonic = time.monotonic()

    with OPTION_EXPIRY_CACHE_LOCK:
        cached = OPTION_EXPIRY_CACHE.get(market)
        if (
            cached
            and not force_refresh
            and current_monotonic - cached["fetched_at"] < OPTION_EXPIRY_CACHE_SECONDS
        ):
            return cached["expiry"]

    url = "https://api.dhan.co/v2/optionchain/expirylist"

    payload = {
        "UnderlyingScrip": MARKETS[market]["index_security_id"],
        "UnderlyingSeg": MARKETS[market]["index_segment"],
    }

    result = _option_request(url, payload)

    if not isinstance(result, dict):
        raise RuntimeError(f"Unexpected expiry response: {result}")

    expiry_dates = result.get("data")

    if not expiry_dates:
        raise RuntimeError(f"No expiry dates returned: {result}")

    expiry = expiry_dates[0]

    with OPTION_EXPIRY_CACHE_LOCK:
        OPTION_EXPIRY_CACHE[market] = {
            "expiry": expiry,
            "fetched_at": time.monotonic(),
        }

    logger.info(
        "%s option expiry cached: %s",
        market,
        expiry,
    )

    return expiry


def fetch_option_chain(market):
    expiry = get_option_expiry(market)

    url = "https://api.dhan.co/v2/optionchain"

    payload = {
        "UnderlyingScrip": MARKETS[market]["index_security_id"],
        "UnderlyingSeg": MARKETS[market]["index_segment"],
        "Expiry": expiry,
    }

    try:
        result = _option_request(url, payload)
    except requests.HTTPError as exc:
        # If the expiry changed unexpectedly, refresh it once and retry the
        # complete option-chain request. This does not create a retry loop.
        status_code = getattr(exc.response, "status_code", None)
        if status_code in (400, 404):
            expiry = get_option_expiry(market, force_refresh=True)
            payload["Expiry"] = expiry
            result = _option_request(url, payload)
        else:
            raise

    return result, expiry


def normalize_option_chain(
    payload,
    expiry,
    received_at,
    market,
):
    rows = []

    payload_dict = extract_dict(payload)

    data = payload_dict.get(
        "data",
        {},
    )

    if not isinstance(
        data,
        dict,
    ):
        return rows

    underlying_ltp = safe_float(
        get_first(
            data,
            [
                "last_price",
                "underlying_ltp",
                "LTP",
            ],
        )
    )

    option_chain = data.get(
        "oc",
        {},
    )

    if not isinstance(
        option_chain,
        dict,
    ):
        option_chain = data.get(
            "optionChain",
            {},
        )

    if not isinstance(
        option_chain,
        dict,
    ):
        return rows

    for strike_key, strike_data in option_chain.items():
        if not isinstance(
            strike_data,
            dict,
        ):
            continue

        strike = safe_float(strike_key)

        if strike is None:
            strike = safe_float(
                get_first(
                    strike_data,
                    [
                        "strike",
                        "strikePrice",
                    ],
                )
            )

        ce = strike_data.get(
            "ce",
            {},
        )

        pe = strike_data.get(
            "pe",
            {},
        )

        if not isinstance(
            ce,
            dict,
        ):
            ce = {}

        if not isinstance(
            pe,
            dict,
        ):
            pe = {}

        ce_greeks = ce.get(
            "greeks",
            {},
        )

        pe_greeks = pe.get(
            "greeks",
            {},
        )

        if not isinstance(
            ce_greeks,
            dict,
        ):
            ce_greeks = {}

        if not isinstance(
            pe_greeks,
            dict,
        ):
            pe_greeks = {}

        rows.append(
            {
                "market": market,
                "received_at": received_at,
                "expiry": expiry,
                "strike": strike,
                "underlying_ltp": underlying_ltp,
                "ce_security_id": get_first(
                    ce,
                    [
                        "security_id",
                        "securityId",
                    ],
                ),
                "ce_ltp": safe_float(
                    get_first(
                        ce,
                        [
                            "last_price",
                            "ltp",
                        ],
                    )
                ),
                "ce_avg_price": safe_float(
                    get_first(
                        ce,
                        [
                            "average_price",
                            "avg_price",
                        ],
                    )
                ),
                "ce_oi": safe_int(ce.get("oi")),
                "ce_prev_oi": safe_int(ce.get("previous_oi")),
                "ce_volume": safe_int(ce.get("volume")),
                "ce_prev_volume": safe_int(ce.get("previous_volume")),
                "ce_iv": safe_float(ce.get("implied_volatility")),
                "ce_delta": safe_float(ce_greeks.get("delta")),
                "ce_gamma": safe_float(ce_greeks.get("gamma")),
                "ce_theta": safe_float(ce_greeks.get("theta")),
                "ce_vega": safe_float(ce_greeks.get("vega")),
                "ce_bid_price": safe_float(ce.get("top_bid_price")),
                "ce_bid_qty": safe_int(ce.get("top_bid_quantity")),
                "ce_ask_price": safe_float(ce.get("top_ask_price")),
                "ce_ask_qty": safe_int(ce.get("top_ask_quantity")),
                "ce_prev_close": safe_float(
                    get_first(
                        ce,
                        [
                            "previous_close_price",
                            "previous_close",
                        ],
                    )
                ),
                "pe_security_id": get_first(
                    pe,
                    [
                        "security_id",
                        "securityId",
                    ],
                ),
                "pe_ltp": safe_float(
                    get_first(
                        pe,
                        [
                            "last_price",
                            "ltp",
                        ],
                    )
                ),
                "pe_avg_price": safe_float(
                    get_first(
                        pe,
                        [
                            "average_price",
                            "avg_price",
                        ],
                    )
                ),
                "pe_oi": safe_int(pe.get("oi")),
                "pe_prev_oi": safe_int(pe.get("previous_oi")),
                "pe_volume": safe_int(pe.get("volume")),
                "pe_prev_volume": safe_int(pe.get("previous_volume")),
                "pe_iv": safe_float(pe.get("implied_volatility")),
                "pe_delta": safe_float(pe_greeks.get("delta")),
                "pe_gamma": safe_float(pe_greeks.get("gamma")),
                "pe_theta": safe_float(pe_greeks.get("theta")),
                "pe_vega": safe_float(pe_greeks.get("vega")),
                "pe_bid_price": safe_float(pe.get("top_bid_price")),
                "pe_bid_qty": safe_int(pe.get("top_bid_quantity")),
                "pe_ask_price": safe_float(pe.get("top_ask_price")),
                "pe_ask_qty": safe_int(pe.get("top_ask_quantity")),
                "pe_prev_close": safe_float(
                    get_first(
                        pe,
                        [
                            "previous_close_price",
                            "previous_close",
                        ],
                    )
                ),
                "raw_payload": json_safe(strike_data),
            }
        )

    return rows


# ============================================================
# QUEUE HELPER
# ============================================================


def safe_queue_put(
    queue,
    item,
    queue_name,
):
    tracked = item
    if globals().get('SOURCE_RECEIPT') is not None:
        tracked = source_receipt_call('wrap', item, queue_name)
        if tracked is None: tracked = item
    try:
        if queue_name == 'depth_nifty' and globals().get('DEPTH_PROVENANCE') is not None:
            depth_provenance_call('queue_start', queue_name, item)
        queue.put(
            tracked,
            timeout=2,
        )
        if globals().get('SOURCE_RECEIPT') is not None:
            source_receipt_call('admitted', tracked)
        if queue_name == 'depth_nifty' and globals().get('DEPTH_PROVENANCE') is not None:
            depth_provenance_call('queue_outcome', queue_name, item, 'ACCEPTED')
        if globals().get('OPERATIONS') is not None:
            with STATE_LOCK:
                RECEIVED_ROWS[queue_name] = RECEIVED_ROWS.get(queue_name,0) + (len(item) if isinstance(item,list) else 1)

    except Full:
        if globals().get('SOURCE_RECEIPT') is not None:
            source_receipt_call('reject', tracked, 'acquisition_queue_full')
        if queue_name == 'depth_nifty' and globals().get('DEPTH_PROVENANCE') is not None:
            depth_provenance_call('queue_outcome', queue_name, item, 'FULL')
        send_throttled_error(
            f"{queue_name}_queue_full",
            f"{queue_name} queue is full. Data may be dropped.",
        )
    except Exception:
        if globals().get('SOURCE_RECEIPT') is not None:
            source_receipt_call('reject', tracked, 'acquisition_queue_error')
        if queue_name == 'depth_nifty' and globals().get('DEPTH_PROVENANCE') is not None:
            depth_provenance_call('queue_outcome', queue_name, item, 'ERROR')
        raise


# ============================================================
# 200-LEVEL DEPTH COLLECTOR
# ============================================================


def depth_collector(market):
    # Dhan's WebSocket subscription payload expects SecurityId as a string.
    # The resolver stores it as an integer for REST/API convenience, so cast
    # explicitly at the WebSocket boundary.
    security_id = str(MARKETS[market]["futures_security_id"])
    instruments = [
        (
            FUTURES_EXCHANGE_SEGMENT,
            security_id,
        )
    ]

    bid_packets = 0
    ask_packets = 0
    packet_count = 0
    normalized_count = 0
    first_packets_logged = 0
    last_diag = time.monotonic()
    integrity_window_started = None
    integrity_metrics = {
        "packets": 0,
        "bid_packets": 0,
        "ask_packets": 0,
        "bid_nonzero_packets": 0,
        "ask_nonzero_packets": 0,
        "elapsed_seconds": 0.0,
    }
    feed_key = f"depth_{market.lower()}"

    while not STOP_EVENT.is_set() and not SESSION_STOP_EVENT.is_set():
        if not SESSION_ACTIVE.wait(timeout=1.0):
            continue

        # Start a fresh integrity window for each trading session.
        integrity_window_started = None
        integrity_metrics = {
            "packets": 0,
            "bid_packets": 0,
            "ask_packets": 0,
            "bid_nonzero_packets": 0,
            "ask_nonzero_packets": 0,
            "elapsed_seconds": 0.0,
        }

        depth_feed = None

        try:
            logger.info(
                "Starting %s 200-level depth...",
                market,
            )

            ensure_access_token_valid(f"{market} 200-level depth startup")

            with TOKEN_LOCK:
                token = DHAN_ACCESS_TOKEN
                feed_token_generation = TOKEN_GENERATION

            dhan_context = DhanContext(
                CLIENT_ID,
                token,
            )

            depth_feed = SilentFullDepth(
                dhan_context,
                instruments,
                200,
            )

            logger.info("%s depth WebSocket instrument: %s", market, instruments)

            # An ordered existing-contract barrier precedes every new depth
            # generation, including token rotation (which bypasses retry handling).
            publish_local("control", {"state": "RECONNECTING", "feed": feed_key,
                                      "reason": "depth_generation_start"}, now_ist())
            if globals().get('SOURCE_RECEIPT') is not None:
                source_receipt_call('boundary', ('depth',), 'generation_start', now_ist(), generation=True)
            _register_feed(feed_key, depth_feed)

            with contextlib.redirect_stdout(io.StringIO()):
                depth_feed.run_forever()

            logger.info(
                "FEED CONNECTED | %s 200-level depth | reconnect complete",
                market,
            )

            while SESSION_ACTIVE.is_set() and not STOP_EVENT.is_set():
                if _token_rotated(feed_token_generation):
                    if globals().get('SOURCE_RECEIPT') is not None:
                        source_receipt_call('boundary', ('depth',), 'token_rotation', now_ist())
                    logger.info(
                        "%s 200-level depth token rotated; reconnecting.",
                        market,
                    )
                    force_close_feed(feed_key, depth_feed)
                    break

                response = depth_feed.get_data()
                if not UNIFIED_ACTIVE:
                    note_feed_success(feed_key)
                if response is None:
                    raise RuntimeError(
                        f"{market} depth feed returned no packet; likely server disconnect."
                    )
                packet_count += 1

                packet_side = (
                    str(response.get("type", "")).strip().lower()
                    if isinstance(response, dict)
                    else ""
                )

                if packet_side == "bid":
                    bid_packets += 1
                elif packet_side == "ask":
                    ask_packets += 1

                received_at = now_ist()

                if is_trading_session(received_at):
                    if integrity_window_started is None:
                        integrity_window_started = time.monotonic()

                    integrity_metrics["packets"] += 1

                    if packet_side == "bid":
                        integrity_metrics["bid_packets"] += 1
                    elif packet_side == "ask":
                        integrity_metrics["ask_packets"] += 1

                    _, has_nonzero_depth = inspect_depth_packet(response)

                    if packet_side == "bid" and has_nonzero_depth:
                        integrity_metrics["bid_nonzero_packets"] += 1
                    elif packet_side == "ask" and has_nonzero_depth:
                        integrity_metrics["ask_nonzero_packets"] += 1

                    integrity_metrics["elapsed_seconds"] = (
                        time.monotonic() - integrity_window_started
                    )

                    if evaluate_depth_integrity(
                        market,
                        integrity_metrics,
                    ):
                        integrity_window_started = time.monotonic()
                        integrity_metrics = {
                            "packets": 0,
                            "bid_packets": 0,
                            "ask_packets": 0,
                            "bid_nonzero_packets": 0,
                            "ask_nonzero_packets": 0,
                            "elapsed_seconds": 0.0,
                        }

                if first_packets_logged < 3:
                    logger.info(
                        "%s depth packet #%s: type=%s repr=%s",
                        market,
                        packet_count,
                        type(response).__name__,
                        str(response)[:1000],
                    )
                    first_packets_logged += 1

                if not is_trading_session(received_at):
                    continue

                if market == 'NIFTY' and globals().get('DEPTH_PROVENANCE') is not None:
                    depth_provenance_call('normalizing', getattr(depth_feed, '_depth_provenance_packet', None),
                                          received_at, market, MARKETS[market]['futures_security_id'])
                rows = normalize_depth_response(
                    response,
                    received_at,
                    market,
                )
                if globals().get('SOURCE_RECEIPT') is not None:
                    source_receipt_call('track', 'depth', rows, received_at,
                                        response.get('security_id'), response.get('exchange_segment'))
                if market == 'NIFTY' and globals().get('DEPTH_PROVENANCE') is not None:
                    depth_provenance_call('normalized', getattr(depth_feed, '_depth_provenance_packet', None), rows)

                identity_matches = (
                    str(response.get("security_id")) == security_id and
                    str(response.get("exchange_segment")) == str(FUTURES_EXCHANGE_SEGMENT)
                )
                if not identity_matches:
                    # Invalidate pending/committed analysis without discarding
                    # the original normalized side or substituting its identity.
                    publish_local("control", {"state": "RECONNECTING", "feed": feed_key,
                        "reason": "depth_identity_mismatch", "expected_security_id": security_id,
                        "expected_exchange_segment": FUTURES_EXCHANGE_SEGMENT,
                        "observed_security_id": response.get("security_id"),
                        "observed_exchange_segment": response.get("exchange_segment")}, received_at)

                if rows:
                    note_feed_success(feed_key)
                    normalized_count += 1

                    safe_queue_put(
                        depth_queue,
                        rows,
                        f"depth_{market.lower()}",
                    )
                    if identity_matches:
                        publish_local("depth", {"side": packet_side, "rows": [
                            {"price": r["price"], "quantity": r["quantity"], "orders": r["orders"]} for r in rows]},
                            received_at, response["security_id"], response["exchange_segment"])

                    with STATE_LOCK:
                        STATE["last_depth"] = received_at
                        STATE["depth_snapshots"] += 1
                        STATE["reported_stale_depth"] = False

                        market_state = MARKET_STATE[market]
                        market_state["last_depth"] = received_at
                        market_state["depth_snapshots"] += 1
                        market_state["reported_stale_depth"] = False

                if time.monotonic() - last_diag >= 30:
                    with STATE_LOCK:
                        integrity_status = MARKET_STATE[market][
                            "depth_integrity_status"
                        ]

                    logger.info(
                        "%s depth diagnostics: packets=%s bid=%s ask=%s "
                        "normalized=%s queue=%s integrity=%s",
                        market,
                        packet_count,
                        bid_packets,
                        ask_packets,
                        normalized_count,
                        depth_queue.qsize(),
                        integrity_status,
                    )
                    last_diag = time.monotonic()

        except Exception as exc:
            if SESSION_ACTIVE.is_set() and not STOP_EVENT.is_set():
                if globals().get('SOURCE_RECEIPT') is not None:
                    source_receipt_call('boundary', ('depth',), 'source_error', now_ist())
                logger.warning(
                    "FEED RECONNECT | %s depth | error=%s",
                    market,
                    safe_error(exc),
                )
                recovered = False
                if "429" not in str(exc).lower():
                    recovered = probe_token_after_feed_error(exc)

                if not recovered:
                    send_throttled_error(
                        feed_key,
                        f"{market} depth feed error: {safe_error(exc)}",
                    )
                wait_feed_reconnect(feed_key, exc)

        finally:
            force_close_feed(feed_key, depth_feed)
            _unregister_feed(feed_key, depth_feed)


# ============================================================
# COMBINED FUTURES + SPOT MARKET FEED
# ============================================================


def set_option_full_selection(chain_rows):
    """Chain thread requests a bounded shortlist; no socket work on that thread."""
    if not globals().get('MANUAL_OPTIONS_FULL_ENABLED', False): return
    selected = desired_option_ids(chain_rows, OPTION_CONTRACTS)
    global DESIRED_OPTION_FULL_IDS
    with OPTION_FULL_SELECTION_LOCK:
        DESIRED_OPTION_FULL_IDS = selected


def sync_option_full_subscriptions(feed, active_ids):
    """Only the existing combined-feed owner touches its own SDK subscription."""
    with OPTION_FULL_SELECTION_LOCK:
        desired = DESIRED_OPTION_FULL_IDS
    if desired == active_ids: return active_ids
    removed = sorted(set(active_ids) - set(desired), key=int)
    added = sorted(set(desired) - set(active_ids), key=int)
    if removed: feed.unsubscribe_symbols([(MarketFeed.NSE_FNO, sid, MarketFeed.Full) for sid in removed])
    if added: feed.subscribe_symbols([(MarketFeed.NSE_FNO, sid, MarketFeed.Full) for sid in added])
    return desired


def combined_market_collector():
    """One Live Market Feed WebSocket carrying both NIFTY futures and index."""
    option_full_enabled = globals().get('MANUAL_OPTIONS_FULL_ENABLED', False)
    instruments = [
        (
            MarketFeed.NSE_FNO,
            str(MARKETS["NIFTY"]["futures_security_id"]),
            MarketFeed.Full,
        ),
        (
            MarketFeed.IDX,
            str(MARKETS["NIFTY"]["index_security_id"]),
            MarketFeed.Ticker,
        ),
    ]

    if UNIFIED_EQUITIES:
        if EQUITY_QUOTES is None:
            raise RuntimeError("Daily equity instrument resolution must precede feed startup")
        instruments.extend((MarketFeed.NSE, sid, MarketFeed.Quote) for sid in EQUITY_QUOTES.mapping)

    packet_count = 0
    normalized_count = 0
    first_packets_logged = 0
    last_diag = time.monotonic()
    feed_key = "combined_market"

    while not STOP_EVENT.is_set() and not SESSION_STOP_EVENT.is_set():
        if not SESSION_ACTIVE.wait(timeout=1.0):
            continue

        market_feed = None
        active_option_ids = ()
        option_full_failed = False
        option_generation = next(OPTION_FULL_GENERATIONS) if option_full_enabled else None

        try:
            logger.info("Starting combined NIFTY futures + spot/index Market Feed...")

            ensure_access_token_valid("combined futures/spot startup")

            with TOKEN_LOCK:
                token = DHAN_ACCESS_TOKEN
                feed_token_generation = TOKEN_GENERATION

            dhan_context = DhanContext(CLIENT_ID, token)
            market_feed = ResilientMarketFeed(dhan_context, instruments, "v2")
            if option_full_enabled:
                # A distinct optional quote generation cannot bridge reconnects.
                publish_local('option_quote', {'market':'NIFTY','quality':'BOUNDARY',
                    'source_generation':option_generation}, now_ist(),
                    MARKETS['NIFTY']['futures_security_id'], 2)
            if globals().get('SOURCE_RECEIPT') is not None:
                source_receipt_call('boundary', ('futures', 'spot'), 'generation_start', now_ist(), generation=True)
            logger.info("Combined Market WebSocket instruments: %s", instruments)

            _register_feed(feed_key, market_feed)
            market_feed.run_forever()

            logger.info(
                "FEED CONNECTED | NIFTY futures + spot/index | single combined WebSocket"
            )

            while SESSION_ACTIVE.is_set() and not STOP_EVENT.is_set():
                if _token_rotated(feed_token_generation):
                    if globals().get('SOURCE_RECEIPT') is not None:
                        source_receipt_call('boundary', ('futures', 'spot'), 'token_rotation', now_ist())
                    logger.info("Combined market feed token rotated; reconnecting.")
                    force_close_feed(feed_key, market_feed)
                    break

                if option_full_enabled and not option_full_failed:
                    try:
                        previous_option_ids = active_option_ids
                        active_option_ids = sync_option_full_subscriptions(market_feed, active_option_ids)
                        for removed_id in set(previous_option_ids) - set(active_option_ids):
                            publish_local('option_quote', dict(market='NIFTY',quality='INVALID',
                                reason='UNSUBSCRIBED',security_id=removed_id,
                                source_generation=option_generation,
                                quote_time_kind='COLLECTOR_PACKET_RECEIVE',source_quote_ts_ms=None,
                                metadata_ref=OPTION_CONTRACTS[removed_id]['metadata_ref']),
                                now_ist(), removed_id, 2)
                    except Exception as exc:
                        option_full_failed = True
                        active_option_ids = ()
                        publish_local('option_quote', {'market':'NIFTY','quality':'BOUNDARY',
                            'source_generation':option_generation}, now_ist(),
                            MARKETS['NIFTY']['futures_security_id'], 2)
                        logger.warning('Optional option Full subscription unavailable: %s', safe_error(exc))

                response = market_feed.get_data()
                if not UNIFIED_ACTIVE:
                    note_feed_success(feed_key)
                if response is None:
                    raise RuntimeError(
                        "Combined futures/spot feed returned no packet; likely server disconnect."
                    )

                packet_count += 1
                received_at = now_ist()

                if not is_trading_session(received_at):
                    continue

                if first_packets_logged < 8:
                    logger.info(
                        "Combined market packet #%s: type=%s repr=%s",
                        packet_count,
                        type(response).__name__,
                        str(response)[:1000],
                    )
                    first_packets_logged += 1

                source_ts_ms = None
                ltt_raw_epoch = None
                if UNIFIED_ACTIVE:
                    if isinstance(response, dict) and "_wire_packet" in response:
                        source_ts_ms = source_timestamp(response["_wire_packet"])
                    option_sid = str(response.get('security_id') or '') if isinstance(response, dict) else ''
                    if (option_full_enabled and option_sid in OPTION_CONTRACTS and
                            str(response.get('exchange_segment')) == '2' and
                            response.get('type') == 'Full Data'):
                        with OPTION_FULL_SELECTION_LOCK:
                            desired_now = DESIRED_OPTION_FULL_IDS
                        if not option_full_failed and option_sid in active_option_ids and option_sid in desired_now:
                            quote = full_option_payload(response, int(received_at.timestamp()*1000),
                                                        OPTION_CONTRACTS[option_sid], option_generation)
                            # LTT is last-trade time; the IPC source timestamp is deliberately absent.
                            publish_local('option_quote', quote, received_at, option_sid, 2, None)
                        continue
                    route = market_route(response, MARKETS["NIFTY"]["futures_security_id"],
                                         MARKETS["NIFTY"]["index_security_id"], EQUITY_QUOTES.mapping if EQUITY_QUOTES else {})
                    if route == "equity_quote":
                        row = EQUITY_QUOTES.accept(response.pop("_wire_packet"), received_at)
                        if row is not None:
                            EQUITY_WRITER.put(row)
                            publish_local("equity_quote", row, received_at, row["security_id"], 1, source_ts_ms)
                        continue
                    if route is None:
                        if globals().get('SOURCE_RECEIPT') is not None:
                            decoded_type = response.get('type') if isinstance(response, dict) else None
                            if decoded_type in ('Full Data', 'Ticker Data'):
                                rejected_stream = 'futures' if decoded_type == 'Full Data' else 'spot'
                                source_receipt_call('track', rejected_stream, [], received_at,
                                                    response.get('security_id'), response.get('exchange_segment'),
                                                    rejection_reason='routing_rejected')
                            elif decoded_type not in ('Previous Close', 'Quote Data', 'Market Depth', 'OI Data'):
                                source_receipt_call('fail', 'UNCLASSIFIED_SOURCE_INPUT')
                        if EQUITY_QUOTES:
                            EQUITY_QUOTES.counters["unknown_packets"] += 1
                        continue
                    if route == "futures":
                        ltt_raw_epoch = futures_ltt_raw_epoch(
                            response.get("_wire_packet"), response.get("security_id"))
                    response.pop("_wire_packet", None)
                normalized = normalize_market_response(response, received_at)
                if normalized is None:
                    if globals().get('SOURCE_RECEIPT') is not None:
                        source_receipt_call('track', route, [], received_at,
                                            response.get('security_id'), response.get('exchange_segment'))
                    continue

                market = normalized.get("market")
                security_id = (
                    str(normalized.get("security_id"))
                    if normalized.get("security_id") is not None
                    else None
                )
                packet_type = str(normalized.get("packet_type") or "").strip().lower()

                if market != "NIFTY":
                    if globals().get('SOURCE_RECEIPT') is not None:
                        source_receipt_call('track', route, [], received_at,
                                            response.get('security_id'), response.get('exchange_segment'))
                    logger.warning(
                        "Ignoring combined market packet for unknown market: %s", market
                    )
                    continue

                if (route == "futures") if UNIFIED_ACTIVE else (security_id == str(MARKETS["NIFTY"]["futures_security_id"])):
                    if packet_type != "full data":
                        if globals().get('SOURCE_RECEIPT') is not None:
                            source_receipt_call('track', 'futures', [], received_at,
                                                response.get('security_id'), response.get('exchange_segment'))
                        continue
                    # Storage-only provenance: keep SDK payload/IPC and ltt intact.
                    normalized["ltt_raw_epoch"] = ltt_raw_epoch
                    if globals().get('SOURCE_RECEIPT') is not None:
                        source_receipt_call('track', 'futures', normalized, received_at,
                                            response.get('security_id'), response.get('exchange_segment'))
                    safe_queue_put(futures_queue, normalized, "futures")
                    note_feed_success(feed_key)
                    publish_local("futures", response, received_at, security_id, 2, source_ts_ms)
                    with STATE_LOCK:
                        STATE["last_futures"] = received_at
                        STATE["reported_stale_futures"] = False
                        MARKET_STATE[market]["last_futures"] = received_at
                        MARKET_STATE[market]["reported_stale_futures"] = False
                    normalized_count += 1

                elif (route == "spot") if UNIFIED_ACTIVE else (security_id == str(MARKETS["NIFTY"]["index_security_id"])):
                    # Official DhanHQ-py returns the type string "Ticker Data".
                    # The previous allow-list accepted only "ticker" and silently
                    # discarded every valid NIFTY index packet, leaving Spot=N/A.
                    if packet_type not in {"ticker data", "ticker", ""}:
                        if globals().get('SOURCE_RECEIPT') is not None:
                            source_receipt_call('track', 'spot', [], received_at,
                                                response.get('security_id'), response.get('exchange_segment'))
                        logger.warning(
                            "Ignoring NIFTY index packet with unexpected packet_type=%r; security_id=%s",
                            packet_type,
                            security_id,
                        )
                        continue
                    if globals().get('SOURCE_RECEIPT') is not None:
                        source_receipt_call('track', 'spot', normalized, received_at,
                                            response.get('security_id'), response.get('exchange_segment'))
                    safe_queue_put(spot_queue, normalized, "spot")
                    note_feed_success(feed_key)
                    publish_local("spot", response, received_at, security_id, 0, source_ts_ms)
                    with STATE_LOCK:
                        STATE["last_spot"] = received_at
                        STATE["reported_stale_spot"] = False
                        MARKET_STATE[market]["last_spot"] = received_at
                        MARKET_STATE[market]["reported_stale_spot"] = False
                    normalized_count += 1

                if time.monotonic() - last_diag >= 30:
                    logger.info(
                        "Combined market diagnostics: packets=%s normalized=%s futures_q=%s spot_q=%s",
                        packet_count,
                        normalized_count,
                        futures_queue.qsize(),
                        spot_queue.qsize(),
                    )
                    last_diag = time.monotonic()

        except Exception as exc:
            if SESSION_ACTIVE.is_set() and not STOP_EVENT.is_set():
                if globals().get('SOURCE_RECEIPT') is not None:
                    source_receipt_call('boundary', ('futures', 'spot'), 'source_error', now_ist())
                recovered = False
                if "429" not in str(exc).lower():
                    recovered = probe_token_after_feed_error(exc)

                if not recovered:
                    send_throttled_error(
                        feed_key,
                        f"Combined futures/spot market feed error: {safe_error(exc)}",
                    )
                wait_feed_reconnect(feed_key, exc)

        finally:
            force_close_feed(feed_key, market_feed)
            _unregister_feed(feed_key, market_feed)


# ============================================================
# OPTION CHAIN COLLECTOR
# ============================================================


def manual_option_chain_payload(rows, received_at):
    """Bounded metadata/chain transport, not an executable quote feed."""
    if not rows: return dict(market='NIFTY', rows=[], chain_ts_ms=int(received_at.timestamp()*1000))
    spot = rows[0].get('underlying_ltp')
    ordered = sorted(rows, key=lambda r: abs((r.get('strike') or 0)-(spot or 0)))[:8]
    packed = []
    for row in ordered:
        for side in ('ce','pe'):
            sid = str(row.get(f'{side}_security_id') or '')
            metadata = OPTION_CONTRACTS.get(sid, {})
            if metadata and (metadata['expiry'] != str(row.get('expiry'))[:10] or
                             metadata['strike'] != row.get('strike') or metadata['type'] != side.upper()):
                metadata = {}
            packed.append(dict(metadata, security_id=sid,
                expiry=str(row.get('expiry'))[:10], strike=row.get('strike'), type=side.upper(),
                bid=row.get(f'{side}_bid_price'), ask=row.get(f'{side}_ask_price'),
                bid_qty=row.get(f'{side}_bid_qty'), ask_qty=row.get(f'{side}_ask_qty'),
                delta=row.get(f'{side}_delta'), gamma=row.get(f'{side}_gamma'),
                theta=row.get(f'{side}_theta'), vega=row.get(f'{side}_vega'),
                iv=row.get(f'{side}_iv'), oi=row.get(f'{side}_oi'), volume=row.get(f'{side}_volume'),
                chain_ts_ms=int(received_at.timestamp()*1000), quote_ts_ms=None))
    return dict(market='NIFTY', rows=packed, chain_ts_ms=int(received_at.timestamp()*1000),
                source='DHAN_OPTION_CHAIN_HTTP_SNAPSHOT',
                provenance=INSTRUMENT_PROVENANCE,
                futures_contract=MANUAL_FUTURES_CONTRACT)


def option_collector():
    while not STOP_EVENT.is_set() and not SESSION_STOP_EVENT.is_set():
        if not SESSION_ACTIVE.wait(timeout=1.0):
            continue

        disabled, disabled_reason, retry_not_before = option_chain_pause_state()
        if disabled:
            STOP_EVENT.wait(30.0)
            continue
        remaining_pause = retry_not_before - time.monotonic()
        if remaining_pause > 0:
            STOP_EVENT.wait(min(30.0, remaining_pause))
            continue

        for market in MARKETS:
            if STOP_EVENT.is_set() or not SESSION_ACTIVE.is_set():
                break

            try:
                payload, expiry = fetch_option_chain(market)
                received_at = now_ist()

                rows = normalize_option_chain(
                    payload,
                    expiry,
                    received_at,
                    market,
                )

                if rows:
                    safe_queue_put(
                        options_queue,
                        rows,
                        f"options_{market.lower()}",
                    )
                    if market == 'NIFTY' and globals().get('MANUAL_OPTIONS_IPC_ENABLED', False):
                        # Explicitly opt-in; a chain HTTP response has no per-option
                        # exchange quote timestamp. Keep quote_ts_ms absent so the
                        # planner cannot present it as a fresh executable quote.
                        payload = manual_option_chain_payload(rows, received_at)
                        publish_local('option_chain', payload, received_at,
                                      MARKETS[market]['index_security_id'], 0)
                        if globals().get('MANUAL_OPTIONS_FULL_ENABLED', False):
                            set_option_full_selection(payload['rows'])

                    with STATE_LOCK:
                        STATE["last_options"] = received_at
                        STATE["option_requests"] += 1
                        STATE["reported_stale_options"] = False

                        market_state = MARKET_STATE[market]
                        market_state["last_options"] = received_at
                        market_state["option_requests"] += 1
                        market_state["reported_stale_options"] = False

            except Exception as exc:
                if SESSION_ACTIVE.is_set() and not STOP_EVENT.is_set():
                    disabled, _, retry_not_before = option_chain_pause_state()
                    if disabled:
                        # The explicit pause notification already contains the
                        # denial reason; avoid sending a duplicate Telegram alert.
                        logger.error("Option Chain disabled for this session: %s", exc)
                    else:
                        send_throttled_error(
                            f"option_collector_{market.lower()}",
                            f"{market} option chain error: {exc}",
                        )
                STOP_EVENT.wait(
                    min(
                        float(OPTION_CHAIN_BACKOFF_MAX_SECONDS),
                        float(OPTION_CHAIN_BACKOFF_BASE_SECONDS) * 2,
                    )
                )

        # Expiry is cached, so each polling cycle now performs one Option
        # Chain request per market instead of expiry-list + chain. The request
        # helper additionally enforces Dhan's 3-second spacing and backs off
        # on 429/transport failures.
        STOP_EVENT.wait(OPTION_CHAIN_INTERVAL)


# ============================================================
# WRITERS
# ============================================================


def should_force_flush():
    return FORCE_FLUSH_EVENT.is_set()


def _flush_multi_market_buffer(
    buffer,
    kind,
    base_name,
    state_key,
):
    if not buffer:
        return 0

    grouped = {}

    for row in buffer:
        if not isinstance(row, dict):
            continue

        market = row.get("market")
        if market not in MARKETS:
            continue

        grouped.setdefault(market, []).append(row)

    total_written = 0

    for market, rows in grouped.items():
        written = write_rows_to_chunk(
            rows,
            market_data_dir(market, kind),
            base_name,
        )

        total_written += written

        with STATE_LOCK:
            STATE[state_key] += written
            MARKET_STATE[market][state_key] += written

        logger.info(
            "Flushed %s %s rows to %s",
            market,
            written,
            market_data_dir(market, kind),
        )

    buffer.clear()
    return total_written


def _multi_market_writer(
    queue,
    kind,
    base_name,
    state_key,
    queue_name,
):
    """Write rows one completed 5-minute time bucket at a time.

    Rows stay buffered until a newer time bucket arrives. This prevents the
    writer's wall-clock timer from splitting a single 5-minute market bucket
    into tiny part files simply because the queue happened to be observed
    shortly after the bucket boundary.

    A bucket can still legitimately produce multiple part files when it
    exceeds MAX_ROWS_PER_PART. Explicit force-flush/session-close also writes
    the currently open bucket so shutdown does not leave data in memory.
    """
    buffers = {}
    receipt_buffers = {}
    latest_bucket = {}
    failed_buckets = set()

    def flush_bucket(market, chunk_start):
        bucket_key = (market, chunk_start)
        rows = buffers.get(bucket_key)

        if not rows:
            return 0

        if bucket_key in failed_buckets:
            raise IOError('Prior partial write requires reconciliation; refusing duplicate retry')
        try:
            extra = ({'receipt_spans': receipt_buffers.get(bucket_key, [])}
                     if globals().get('SOURCE_RECEIPT') is not None and kind in ('depth', 'futures', 'spot') else {})
            written = write_rows_to_chunk(rows, market_data_dir(market, kind), base_name, **extra)
        except Exception:
            if globals().get('SOURCE_RECEIPT') is not None:
                source_receipt_call('fail', 'PRIMARY_WRITER_FAILED')
            failed_buckets.add(bucket_key)
            raise
        del buffers[bucket_key]
        receipt_buffers.pop(bucket_key, None)

        with STATE_LOCK:
            STATE[state_key] += written
            MARKET_STATE[market][state_key] += written

        logger.info(
            "Flushed %s %s rows for %s bucket %s",
            market,
            written,
            kind,
            chunk_start.strftime("%Y-%m-%d %H:%M"),
        )

        return written

    def flush_completed_before(market, chunk_start):
        """Flush buckets strictly older than the newly observed bucket."""
        pending = sorted(
            bucket
            for (bucket_market, bucket) in buffers
            if bucket_market == market and bucket < chunk_start
        )

        total = 0
        for bucket in pending:
            total += flush_bucket(market, bucket)
        return total

    def flush_all():
        total = 0
        pending = sorted(
            list(buffers.keys()),
            key=lambda item: (item[0], item[1]),
        )

        for market, bucket in pending:
            total += flush_bucket(market, bucket)

        return total

    while True:
        if should_force_flush():
            try:
                flush_all()
            except Exception as exc:
                send_throttled_error(
                    f"{queue_name}_force_flush",
                    f"{queue_name} force-flush error: {exc}",
                )

        try:
            # A queue timeout is only a wake-up opportunity. It must never
            # determine Parquet file boundaries. Bucket transitions and
            # explicit force-flush/session-close do that.
            try:
                item = queue.get(timeout=1.0)
            except Empty:
                continue

            if item is None:
                break
            if globals().get('FlushBarrier') and isinstance(item, FlushBarrier):
                try:
                    flush_all()
                    item.ok = True
                finally:
                    item.done.set()
                continue

            token = None
            if isinstance(item, TrackedBatch):
                tracked = item
                # Primary payload survival cannot depend on receipt lifecycle
                # or accounting success (including queued prior-run batches).
                item = tracked.value
                if globals().get('SOURCE_RECEIPT') is not None:
                    unwrapped = source_receipt_call('unwrap', tracked)
                    if unwrapped is not None: token = unwrapped[1]
            items = item if isinstance(item, list) else [item]

            for input_offset, row in enumerate(items):
                if not isinstance(row, dict):
                    continue

                market = row.get("market")
                if market not in MARKETS:
                    continue

                received_at = row.get("received_at")
                if received_at is None:
                    received_at = now_ist()

                chunk_start = get_chunk_start(received_at)

                previous_bucket = latest_bucket.get(market)

                if previous_bucket is not None and chunk_start < previous_bucket:
                    # Normally impossible for the live queues, but keep late
                    # rows in their original bucket rather than corrupting the
                    # timestamp partition. They will be written on the next
                    # explicit flush.
                    logger.warning(
                        "%s writer received out-of-order row: %s < latest %s",
                        queue_name,
                        chunk_start,
                        previous_bucket,
                    )

                elif previous_bucket is not None and chunk_start > previous_bucket:
                    # The first row from a new bucket means the previous bucket
                    # is complete for this live stream. Flush it now, then
                    # continue accumulating the new bucket.
                    flush_completed_before(market, chunk_start)

                latest_bucket[market] = (
                    max(
                        chunk_start,
                        previous_bucket,
                    )
                    if previous_bucket is not None
                    else chunk_start
                )

                bucket_rows = buffers.setdefault(
                    (market, chunk_start),
                    [],
                )
                if token is not None:
                    source_receipt_call('append_span', receipt_buffers.setdefault((market, chunk_start), []),
                                        len(bucket_rows), token, input_offset)
                bucket_rows.append(row)

        except Exception as exc:
            send_throttled_error(
                queue_name,
                f"{queue_name} writer error: {exc}",
            )

    # Final explicit flush when the writer receives its sentinel.
    try:
        flush_all()
    except Exception as exc:
        send_throttled_error(
            f"{queue_name}_final",
            f"Final {queue_name} write error: {exc}",
        )


def depth_writer():
    _multi_market_writer(
        depth_queue,
        "depth",
        "depth200",
        "depth_rows",
        "depth_writer",
    )


def futures_writer():
    _multi_market_writer(
        futures_queue,
        "futures",
        "futures",
        "futures_rows",
        "futures_writer",
    )


def spot_writer():
    _multi_market_writer(
        spot_queue,
        "spot",
        "spot",
        "spot_rows",
        "spot_writer",
    )


def options_writer():
    _multi_market_writer(
        options_queue,
        "options",
        "options",
        "options_rows",
        "options_writer",
    )


# ============================================================
# HEALTH REPORT
# ============================================================


def format_timestamp(timestamp):
    if timestamp is None:
        return "N/A"

    return to_ist(timestamp).strftime("%H:%M:%S")


def calculate_age(
    current,
    timestamp,
):
    if timestamp is None:
        return None

    return (current - to_ist(timestamp)).total_seconds()


def send_health_report():
    return operational_report("opening")


# ============================================================
# STREAM HEARTBEAT
# ============================================================


def stream_heartbeat():
    """Log independent feed state every 30 seconds."""
    while not STOP_EVENT.is_set():
        if SESSION_ACTIVE.is_set():
            with STATE_LOCK:
                snapshots = {
                    market: {
                        "depth": MARKET_STATE[market]["last_depth"],
                        "futures": MARKET_STATE[market]["last_futures"],
                        "spot": MARKET_STATE[market]["last_spot"],
                        "depth_integrity_status": MARKET_STATE[market][
                            "depth_integrity_status"
                        ],
                    }
                    for market in MARKETS
                }
                queues = {
                    "depth": depth_queue.qsize(),
                    "futures": futures_queue.qsize(),
                    "spot": spot_queue.qsize(),
                    "options": options_queue.qsize(),
                }

            logger.info(
                "STREAM HEARTBEAT | markets=%s | queues=%s | depth_integrity=%s",
                snapshots,
                queues,
                {
                    market: snapshots[market].get("depth_integrity_status")
                    for market in MARKETS
                },
            )

        STOP_EVENT.wait(30.0)


# ============================================================
# DATA FRESHNESS / TRADE GATE
# ============================================================


def market_data_gate(market):
    """Return (is_fresh, reasons) for future strategy/trading consumers."""
    current = now_ist()

    with STATE_LOCK:
        snapshot = dict(MARKET_STATE[market])

    reasons = []

    feed_specs = (
        ("depth", "200-Level Depth", STALE_AFTER_SECONDS),
        ("futures", "Futures", STALE_AFTER_SECONDS),
        ("spot", "Spot/Index", STALE_AFTER_SECONDS),
    )

    for key, name, threshold in feed_specs:
        timestamp = snapshot[f"last_{key}"]
        age = calculate_age(current, timestamp)

        if age is None or age > threshold:
            reasons.append(
                f"{name} stale (age={age:.1f}s)"
                if age is not None
                else f"{name} has no data"
            )

    if snapshot["depth_integrity_status"] != "HEALTHY":
        reasons.append(
            f"200-Level Depth integrity={snapshot['depth_integrity_status']}"
        )

    # Option Chain is supplemental. It must not block the futures/DOM core
    # research gate when its separate REST endpoint is temporarily unavailable.
    return (not reasons), reasons


# ============================================================
# STALE FEED CHECK
# ============================================================


def session_feed_metrics(current):
    def connected(feed):
        ws = getattr(feed, 'ws', None)
        state = getattr(getattr(ws, 'state', None), 'name', None)
        return state == 'OPEN' if state is not None else getattr(ws, 'open', None)
    with STATE_LOCK:
        snapshot = dict(MARKET_STATE['NIFTY'])
    with FEED_OBJECTS_LOCK:
        connections = {key: connected(feed)
                       for key, feed in FEED_OBJECTS.items()}
    feeds = {}
    for kind in ('depth', 'futures', 'spot', 'options'):
        at = snapshot.get('last_'+kind)
        age = calculate_age(current, at)
        limit = OPTION_STALE_AFTER_SECONDS if kind == 'options' else STALE_AFTER_SECONDS
        valid = age is not None and 0 <= age <= limit
        if kind == 'depth':
            integrity_age = calculate_age(current, snapshot.get('depth_integrity_checked_at'))
            valid = (valid and snapshot['depth_integrity_status'] == 'HEALTHY'
                     and integrity_age is not None and 0 <= integrity_age <= STALE_AFTER_SECONDS)
        if kind != 'options':
            socket_key = 'depth_nifty' if kind == 'depth' else 'combined_market'
            valid = valid and connections.get(socket_key) is True
        feeds[kind] = dict(valid_fresh=bool(valid), age_seconds=age,
                           progress=at.timestamp() if at is not None else None,
                           sampled_at=current.isoformat())
    return feeds, snapshot, connections


def operational_report(kind, feeds=None, flush_ok=None):
    current = now_ist()
    session = session_for(current, NSE_HOLIDAY_FILE)
    if OPERATIONS is None or session['status'] != 'TRADING': return
    if kind in OPERATIONS.day(session['date'])['reports']: return
    checkpoint_received(session['date'])
    current_feeds, snapshot, connections = session_feed_metrics(current)
    feed_sample = 'PRE_STOP' if feeds is not None else 'CURRENT'
    feeds = feeds or current_feeds
    persistence = parquet_evidence({k: MARKET_DIRS['NIFTY'][k] for k in ('depth','futures','spot','options')}, session['date'])
    metrics = IPC_PUBLISHER.health() if IPC_PUBLISHER is not None else {}
    drops = {k: metrics.get(k) for k in ('publisher_drops','subscriber_drops','subscriber_drops_terminal')}
    import copy
    with OPERATIONS.lock:
        state = copy.deepcopy(OPERATIONS.day(session['date']))
    core = ('depth','futures','spot')
    core_flush = (all(flush_ok.get(k,False) for k in core) if isinstance(flush_ok,dict)
                  else (kind != 'eod' if flush_ok is None else flush_ok))
    core_errors = any(key.startswith(core) for key in WRITER_ERRORS)
    core_loss = any(key.startswith(core) for key in state.get('queue_loss',{}))
    writer_ok = core_flush and not core_errors and not core_loss
    status = report_status(feeds, persistence, writer_ok, drops)
    if status == 'PASS' and (WRITER_ERRORS or EQUITY_WRITER.errors or EQUITY_WRITER.drops or
            state.get('queue_loss') or (isinstance(flush_ok,dict) and not all(flush_ok.values()))):
        status = 'DEGRADED'
    if status == 'PASS' and (state.get('boots', 0) != 1 or state.get('late_start')):
        status = 'DEGRADED'
    interruptions = {k: round(v['seconds'] + (max(0,time.time()-v['opened_at']) if v['open'] else 0),1)
                     for k,v in state['incidents'].items()}
    report = dict(date=session['date'], outcome=status, websocket_connected=connections,
        feeds=feeds, feed_sample=feed_sample, depth_integrity=snapshot['depth_integrity_status'],
        collected_rows_checkpoint_lower_bound=state['received'], persisted=persistence,
        writer_errors=WRITER_ERRORS, flush_completed=flush_ok, drops=drops,
        equity_writer=dict(errors=EQUITY_WRITER.errors,drops=EQUITY_WRITER.drops),
        observed_interruption_seconds=interruptions, collection_totals='checkpoint lower bound; crash tail UNAVAILABLE')
    text=json.dumps(report,default=str)
    OPERATIONS.once(session['date'], kind, kind.upper()+' '+text.replace('null','"UNAVAILABLE"'))


def monitor_stale_feeds():
    while not STOP_EVENT.wait(5):
        current = now_ist()
        if globals().get('SOURCE_RECEIPT') is not None:
            source_receipt_call('checkpoint', downstream=IPC_PUBLISHER.health() if IPC_PUBLISHER is not None else {})
        if globals().get('report_source_receipt') is not None: report_source_receipt()
        session = session_for(current, NSE_HOLIDAY_FILE)
        if OPERATIONS is not None and session['status'] == 'TRADING':
            if session['report'] <= current < session['close']:
                operational_report('opening')
            if (current >= session['close'] and not SESSION_ACTIVE.is_set() and AUTHENTICATED_SESSION_DATE != current.date()
                    and 'eod' not in OPERATIONS.day(session['date'])['reports']):
                operational_report('eod', flush_ok=flush_session_writers())
        if not SESSION_ACTIVE.is_set() or not is_trading_session(current) or OPERATIONS is None:
            continue
        feeds, snapshot, _ = session_feed_metrics(current)
        for component, values in feeds.items():
            OPERATIONS.observe(str(current.date()), component, values['valid_fresh'], time.time(),
                progress=values['progress'], detail='freshness/integrity gate failed')
        for kind in feeds:
            OPERATIONS.observe(str(current.date()), 'writer:'+kind, not any(key.startswith(kind) for key in WRITER_ERRORS),
                time.time(), progress=snapshot.get(kind+'_rows'), detail='writer failure', grace=0)
        OPERATIONS.observe(str(current.date()), 'writer:equities', not EQUITY_WRITER.errors and not EQUITY_WRITER.drops,
            time.time(), progress=EQUITY_WRITER.parts, detail='constituent writer failure', grace=0)
        checkpoint_received(str(current.date()))


def checkpoint_received(date):
    with OPERATIONS.lock:
        day = OPERATIONS.day(date)
        with STATE_LOCK:
            for key, count in RECEIVED_ROWS.items():
                day['received'][key] = day['received'].get(key,0)+count
            RECEIVED_ROWS.clear()
        OPERATIONS.save()


def monitor_recovery():
    # Kept as a compatibility entry point; the single monitor owns both transitions.
    return


def flush_session_writers(timeout=60):
    with SESSION_FEED_THREADS_LOCK:
        producers_stopped = not any(thread.is_alive() for thread in SESSION_FEED_THREADS)
    barriers = {}
    deadline = time.monotonic()+timeout
    for kind, queue in zip(('depth','futures','spot','options'), (depth_queue, futures_queue, spot_queue, options_queue)):
        barrier = FlushBarrier()
        try: queue.put(barrier, timeout=max(.01,deadline-time.monotonic()))
        except Full: continue
        barriers[kind] = barrier
    results = {kind: kind in barriers and barriers[kind].done.wait(max(0,deadline-time.monotonic())) and barriers[kind].ok and producers_stopped
               for kind in ('depth','futures','spot','options')}
    if globals().get('SOURCE_RECEIPT') is not None:
        if not all(results[k] for k in ('depth', 'futures', 'spot')):
            source_receipt_call('fail', 'PRIMARY_DRAIN_INCOMPLETE')
        source_receipt_call('checkpoint', producers_stopped=producers_stopped, at=now_ist(),
                            downstream=IPC_PUBLISHER.health() if IPC_PUBLISHER is not None else {})
    if globals().get('report_source_receipt') is not None: report_source_receipt()
    return results


# ============================================================
# SCHEDULED REPORTS
# ============================================================
#
# Daily health/EOD timing is handled by session_supervisor().
# The standalone legacy scheduler is intentionally not started.
#

# ============================================================
# EOD REPORT
# ============================================================


def send_eod_report():
    return operational_report("eod")


# ============================================================
# SHUTDOWN
# ============================================================


def shutdown():
    logger.info("Shutdown requested.")

    STOP_EVENT.set()
    SESSION_STOP_EVENT.set()
    SESSION_ACTIVE.clear()
    stop_session_feeds()
    with SESSION_FEED_THREADS_LOCK:
        producer_unfinished=[thread.name for thread in SESSION_FEED_THREADS if thread.is_alive()]
    FORCE_FLUSH_EVENT.set()
    EQUITY_WRITER_STOP.set()
    if EQUITY_THREAD is not None:
        EQUITY_THREAD.join(timeout=30)
        logger.info("Equity writer shutdown: pending=%s drops=%s errors=%s alive=%s",
                    EQUITY_WRITER.queue.qsize(), EQUITY_WRITER.drops, EQUITY_WRITER.errors,
                    EQUITY_THREAD.is_alive())
    if IPC_PUBLISHER is not None:
        IPC_PUBLISHER.stop()

    logger.info("Shutdown feed-close phase completed.")

    for queue in (
        depth_queue,
        futures_queue,
        spot_queue,
        options_queue,
    ):
        try:
            queue.put(
                None,
                timeout=2,
            )
        except Exception:
            pass
    # Sentinels flush pending current buckets. Daemon threads must finish while
    # the process still owns its singleton lock; otherwise those rows vanish.
    deadline=time.monotonic()+20
    for thread in PARQUET_WRITER_THREADS:
        thread.join(timeout=max(0,deadline-time.monotonic()))
    unfinished=producer_unfinished+[thread.name for thread in PARQUET_WRITER_THREADS if thread.is_alive()]
    if EQUITY_THREAD is not None and EQUITY_THREAD.is_alive(): unfinished.append(EQUITY_THREAD.name)
    if globals().get('SOURCE_RECEIPT') is not None:
        if unfinished or globals().get('WRITER_ERRORS'):
            source_receipt_call('fail', 'SHUTDOWN_DRAIN_INCOMPLETE')
        source_receipt_call('checkpoint', producers_stopped=not producer_unfinished, at=now_ist())
    if globals().get('report_source_receipt') is not None: report_source_receipt()
    if unfinished or globals().get('WRITER_ERRORS'):
        raise RuntimeError('Parquet shutdown drain incomplete: '+','.join(unfinished))
    logger.info('All core Parquet writers drained before singleton lock release')


# ============================================================
# STARTUP SELF-TEST
# ============================================================


def run_reliability_self_test():
    if UNIFIED_ACTIVE:
        verify_sdk_artifact(MarketFeed)
    if FEED_RECEIVE_TIMEOUT_SECONDS >= 40:
        raise RuntimeError(
            "FEED_RECEIVE_TIMEOUT_SECONDS must remain below Dhan's 40-second keepalive cutoff."
        )

    if (
        FEED_RECONNECT_INITIAL_SECONDS <= 0
        or FEED_RECONNECT_MAX_SECONDS < FEED_RECONNECT_INITIAL_SECONDS
    ):
        raise RuntimeError("Invalid feed reconnect backoff configuration.")

    if (
        FEED_429_BACKOFF_INITIAL_SECONDS <= 0
        or FEED_429_BACKOFF_MAX_SECONDS < FEED_429_BACKOFF_INITIAL_SECONDS
    ):
        raise RuntimeError("Invalid HTTP 429 backoff configuration.")

    if TOKEN_PREFLIGHT_RETRIES < 1:
        raise RuntimeError("TOKEN_PREFLIGHT_RETRIES must be >= 1.")

    # NIFTY-only core must remain at two live market WebSockets: one combined
    # futures+index feed and one 200-level depth feed. This keeps headroom
    # below Dhan's five-connection-per-user limit for other infrastructure.
    if len(MARKETS) != 1:
        raise RuntimeError("This collector is intentionally NIFTY-only.")

    if OPTION_CHAIN_MIN_INTERVAL_SECONDS < 3.0:
        raise RuntimeError(
            "OPTION_CHAIN_MIN_INTERVAL_SECONDS must be at least 3 seconds."
        )

    if OPTION_CHAIN_RETRY_ATTEMPTS < 1:
        raise RuntimeError("OPTION_CHAIN_RETRY_ATTEMPTS must be >= 1.")

    logger.info("Reliability configuration self-test: PASSED.")
    logger.info("Single-instance protection: OS-level advisory lock enabled.")
    logger.info(
        "Writer policy: bucket-aware 5-minute Parquet writes; queue timeouts do not flush; completed buckets flush on bucket transition; current bucket flushes only on force-flush/session-close."
    )


def run_depth_integrity_self_test():
    """Verify integrity detection logic without connecting to Dhan."""
    healthy_bid = {
        "type": "Bid",
        "depth": [
            {"price": 100.0, "quantity": 10, "orders": 1},
        ],
    }
    healthy_ask = {
        "type": "Ask",
        "depth": [
            {"price": 100.5, "quantity": 12, "orders": 1},
        ],
    }
    zero_ask = {
        "type": "Ask",
        "depth": [
            {"price": 0.0, "quantity": 0, "orders": 0},
        ],
    }

    if inspect_depth_packet(healthy_bid) != ("bid", True):
        raise RuntimeError("Depth integrity self-test failed for healthy Bid.")

    if inspect_depth_packet(healthy_ask) != ("ask", True):
        raise RuntimeError("Depth integrity self-test failed for healthy Ask.")

    if inspect_depth_packet(zero_ask) != ("ask", False):
        raise RuntimeError("Depth integrity self-test failed for zero Ask.")

    logger.info("Depth integrity parser self-test: PASSED.")


# ============================================================
# STARTUP
# ============================================================


def log_startup_status():
    current = now_ist()
    trading_day, reason = trading_day_status()

    logger.info(
        "Current IST time: %s",
        current.strftime("%Y-%m-%d %H:%M:%S"),
    )

    logger.info(
        "Trading day: %s (%s)",
        trading_day,
        reason,
    )

    logger.info(
        "Session window: %s - %s IST",
        MARKET_OPEN,
        MARKET_CLOSE,
    )

    logger.info(
        "Depth integrity check: every %.1fs window, min packets=%d, min side packets=%d",
        DEPTH_INTEGRITY_WINDOW_SECONDS,
        DEPTH_INTEGRITY_MIN_PACKETS,
        DEPTH_INTEGRITY_MIN_SIDE_PACKETS,
    )

    logger.info(
        "Reliability: websocket receive timeout=%.1fs reconnect backoff=%.1fs option min interval=%.1fs option retry attempts=%d",
        FEED_RECEIVE_TIMEOUT_SECONDS,
        FEED_RECONNECT_INITIAL_SECONDS,
        OPTION_CHAIN_MIN_INTERVAL_SECONDS,
        OPTION_CHAIN_RETRY_ATTEMPTS,
    )

    logger.info(
        "Daily authentication: %02d:%02d IST",
        DAILY_AUTH_HOUR,
        DAILY_AUTH_MINUTE,
    )

    logger.info(
        "Collection scope: NIFTY only. BANKNIFTY feeds are disabled.",
    )

    logger.info(
        "WebSocket architecture: 1 combined futures+spot Live Market Feed + 1 Full Market Depth socket = 2 sockets total.",
    )
    logger.info(
        "Pre-session token validation: Dhan /v2/profile before 09:15 feed startup.",
    )

    logger.info(
        "Instrument master: %s",
        INSTRUMENT_MASTER_URL,
    )

    for market, config in MARKETS.items():
        logger.info(
            "%s index Security ID: %s",
            market,
            config["index_security_id"],
        )
        logger.info(
            "%s futures Security ID: %s",
            market,
            config.get("futures_security_id_override"),
        )
        logger.info(
            "%s data root: %s",
            market,
            MARKET_DIRS[market]["root"],
        )


def start_background_threads():
    global PARQUET_WRITER_THREADS
    global IPC_PUBLISHER, EQUITY_THREAD
    if os.getenv("UNIFIED_IPC_ENABLED", "0") == "1":
        try:
            IPC_PUBLISHER = Publisher(os.getenv("NIFTYFLOW_IPC_PATH", "/run/niftyflow-feed/market.sock"))
            IPC_PUBLISHER.start()
        except Exception:
            IPC_PUBLISHER = None
            logger.exception("Local IPC unavailable; acquisition and Parquet remain independent")
            send_throttled_error("ipc-startup", "Local IPC failed to start; inspect socket ownership/path")
    writer_threads = [
        threading.Thread(
            target=depth_writer,
            name="depth-writer",
            daemon=True,
        ),
        threading.Thread(
            target=futures_writer,
            name="futures-writer",
            daemon=True,
        ),
        threading.Thread(
            target=spot_writer,
            name="spot-writer",
            daemon=True,
        ),
        threading.Thread(
            target=options_writer,
            name="options-writer",
            daemon=True,
        ),
        threading.Thread(
            target=monitor_stale_feeds,
            name="stale-monitor",
            daemon=True,
        ),
        threading.Thread(
            target=stream_heartbeat,
            name="stream-heartbeat",
            daemon=True,
        ),
    ]

    if UNIFIED_EQUITIES:
        EQUITY_THREAD = threading.Thread(target=EQUITY_WRITER.run, args=(EQUITY_WRITER_STOP,),
                                         name="equity-writer", daemon=True)
        writer_threads.append(EQUITY_THREAD)
    if IPC_PUBLISHER is not None:
        writer_threads.append(threading.Thread(target=ipc_monitor, name="ipc-monitor", daemon=True))
    PARQUET_WRITER_THREADS=writer_threads[:4]
    for thread in writer_threads:
        thread.start()

    return writer_threads


def start_session_feed_threads():
    """Start exactly one set of collector threads for the active session."""
    global SESSION_FEED_THREADS

    with SESSION_FEED_THREADS_LOCK:
        alive_threads = [thread for thread in SESSION_FEED_THREADS if thread.is_alive()]

        if alive_threads:
            raise RuntimeError("Previous session workers remain alive; refusing stale subscriptions")

        SESSION_FEED_THREADS = []
        SESSION_STOP_EVENT.clear()

        collector_threads = []

        for market in MARKETS:
            collector_threads.append(
                threading.Thread(
                    target=depth_collector,
                    args=(market,),
                    name=f"depth-{market.lower()}",
                    daemon=True,
                )
            )

        collector_threads.extend(
            [
                threading.Thread(
                    target=combined_market_collector,
                    name="combined-market-collector",
                    daemon=True,
                ),
                threading.Thread(
                    target=option_collector,
                    name="option-collector",
                    daemon=True,
                ),
            ]
        )

        SESSION_FEED_THREADS = collector_threads

        for thread in collector_threads:
            thread.start()

        logger.info(
            "Started %d session feed threads: %s",
            len(collector_threads),
            [thread.name for thread in collector_threads],
        )

        return list(collector_threads)


def stop_session_feeds():
    """Stop all session feed connections and wait for their threads to exit."""
    global SESSION_FEED_THREADS

    logger.info(
        "Stopping NIFTY-only market feeds at session close (%s IST).",
        MARKET_CLOSE.strftime("%H:%M:%S"),
    )

    # First prevent collectors from creating/reconnecting any new WebSocket.
    SESSION_ACTIVE.clear()
    SESSION_STOP_EVENT.set()

    # Then force-close every currently registered feed. The transport close is
    # intentionally non-blocking and wakes receive() so collector threads can
    # reach their finally blocks.
    close_active_feeds()

    with SESSION_FEED_THREADS_LOCK:
        session_threads = list(SESSION_FEED_THREADS)

    # Wait for every session collector to unwind, with one shared deadline.
    # This is important: we do not want a previous day's depth thread/socket
    # still alive when the next morning creates a new one.
    join_deadline = time.monotonic() + FEED_RECEIVE_TIMEOUT_SECONDS + 5.0
    for thread in session_threads:
        remaining = max(0.0, join_deadline - time.monotonic())
        if remaining <= 0.0:
            break
        thread.join(timeout=remaining)

    for thread in session_threads:
        if thread.is_alive():
            logger.warning(
                "Session feed thread did not exit within shutdown deadline: %s",
                thread.name,
            )

    # One final close handles any feed that was registered during the race
    # between the initial snapshot and thread teardown.
    close_active_feeds()

    with FEED_OBJECTS_LOCK:
        remaining_feeds = list(FEED_OBJECTS.keys())

    if remaining_feeds:
        logger.warning(
            "Feed objects still registered after session shutdown: %s",
            remaining_feeds,
        )

    with SESSION_FEED_THREADS_LOCK:
        SESSION_FEED_THREADS = [
            thread for thread in SESSION_FEED_THREADS if thread.is_alive()
        ]

    logger.info(
        "NIFTY-only market feeds stopped for the session. Active feed objects=%s",
        remaining_feeds or "none",
    )


def run_one_trading_session():
    session_date = now_ist().date()
    session = session_for(now_ist(), NSE_HOLIDAY_FILE)
    if session["status"] != "TRADING": return

    if not wait_for_authenticated_session():
        logger.warning(
            "Skipping trading session for %s because authentication is not ready.",
            session_date,
        )
        return

    if not _wait_for_session_start():
        return

    reset_session_state(session_date)

    # A successful generateAccessToken response is not enough for a data
    # session: validate the token through Dhan's Profile API immediately
    # before opening market WebSockets. This catches account/session token
    # invalidation before it becomes a feed storm at 09:15.
    ensure_access_token_valid("pre-session 09:15 startup")

    if globals().get('start_source_receipt') is not None:
        start_source_receipt()

    SESSION_ACTIVE.set()
    if OPERATIONS is not None:
        OPERATIONS.started = time.time()

    start_session_feed_threads()

    send_telegram(
        "🚀 NIFTY-only trading session started.\n\n"
        "Feeds:\n"
        "• NIFTY Futures 200-Level Depth\n"
        "• NIFTY Futures Full Feed + Spot/Index (combined WebSocket)\n"
        "• NIFTY Option Chain\n\n"
        "Collection: 09:15–15:40 IST\n"
        "Market WebSockets: 2 total (1 combined futures+spot + 1 depth)\n"
        "Core data gate: futures + spot + 200-level depth must be fresh; Option Chain is supplemental.\n"
        "Daily authentication: 08:50 IST",
        routine=True,
    )

    health_target = session['report']

    while not STOP_EVENT.is_set() and SESSION_ACTIVE.is_set():
        current = now_ist()

        if current >= health_target:
            with STATE_LOCK:
                health_already_sent = STATE["last_health_report_date"] == (
                    session_date,
                    "health",
                )

            if not health_already_sent:
                send_health_report()

                with STATE_LOCK:
                    STATE["last_health_report_date"] = (
                        session_date,
                        "health",
                    )

            health_target = current + timedelta(days=1)

        if current.time() >= MARKET_CLOSE:
            break

        STOP_EVENT.wait(1.0)

    closing_feeds, _, _ = session_feed_metrics(now_ist())
    stop_session_feeds()

    logger.info(
        "MARKET CLOSE | All session WebSocket feeds closed. "
        "No new market-feed connections will be started until the next trading session.",
    )

    send_telegram(
        "🛑 MARKET CLOSE - SESSION FEEDS CLOSED\n\n"
        f"Date: {session_date}\n"
        f"All market WebSocket feeds closed at {MARKET_CLOSE.strftime('%H:%M:%S')} IST.\n"
        "No new market-feed connections will be started until the next trading session.",
        routine=True,
    )

    flushed = flush_session_writers()
    if not STOP_EVENT.is_set() and now_ist() >= session['close']:
        operational_report('eod', feeds=closing_feeds, flush_ok=flushed)

    logger.info(
        "Trading session completed for %s.",
        session_date,
    )


def main():
    global OPERATIONS
    if MANUAL_OPTIONS_FULL_ENABLED and not (MANUAL_OPTIONS_IPC_ENABLED and os.getenv('UNIFIED_IPC_ENABLED', '0') == '1'):
        raise RuntimeError('Optional option Full requires the existing unified IPC and chain transport')
    if not acquire_single_instance_lock():
        return 1

    OPERATIONS = Operations(DATA_ROOT / "_operations" / "notifications.json", _deliver_telegram)
    log_startup_status()
    run_reliability_self_test()
    run_depth_integrity_self_test()

    start_background_threads()

    send_telegram(
        f"🟢 NIFTY-only collector service online ({COLLECTOR_VERSION}).\n"
        "The process will remain running overnight.\n\n"
        f"Daily authentication: {DAILY_AUTH_HOUR:02d}:{DAILY_AUTH_MINUTE:02d} IST\n"
        f"Market collection: {MARKET_OPEN.strftime('%H:%M')}–"
        f"{MARKET_CLOSE.strftime('%H:%M')} IST",
        routine=True,
    )

    try:
        while not STOP_EVENT.is_set():
            if not wait_until_next_daily_auth():
                break

            current_date = now_ist().date()

            # Resolve the public instrument master before generating a token.
            # This prevents a bad/changed master schema from consuming Dhan's
            # token-generation slot and then triggering the 2-minute rate limit.
            resolve_instruments_until_ready(current_date)

            if STOP_EVENT.is_set():
                break

            # Authenticate once before the session. If the process was
            # started after 08:50 on a trading day, authentication happens
            # immediately rather than waiting for the next day.
            while (
                not STOP_EVENT.is_set() and AUTHENTICATED_SESSION_DATE != current_date
                and now_ist().date() == current_date and now_ist().time() < MARKET_CLOSE
            ):
                try:
                    authenticate_for_trading_day(force=True)
                except Exception as exc:
                    send_throttled_error(
                        "dhan_daily_auth",
                        f"Dhan authentication failed for {current_date}: {exc}",
                    )
                    STOP_EVENT.wait(30.0)

            if STOP_EVENT.is_set():
                break

            completed_date = now_ist().date()
            run_one_trading_session()

            # Stay idle until the next calendar day.  Without this guard,
            # the supervisor would see that today's 08:50 authentication
            # is already valid and could immediately start a second session.
            while not STOP_EVENT.is_set() and now_ist().date() == completed_date:
                STOP_EVENT.wait(30.0)

    except KeyboardInterrupt:
        logger.info("Keyboard interrupt received.")

    except Exception as exc:
        send_telegram_error(f"Main session supervisor error: {exc}")
        raise

    finally:
        shutdown()
        release_single_instance_lock()


if __name__ == "__main__":
    sys.exit(main())
