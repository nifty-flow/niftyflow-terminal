"""Causal futures-only AMT recovery at a local feed observation boundary.

Reuses existing recovery/normalization rules. Never feeds historical packets to
Trade/Event/Setup/Signal engines and never reads DOM data.
"""
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo
from .amt_context_engine import AMTContextEngineV1
from .amt_session_recovery import restore_current_session
from .replay_engine import ReplayConfig
from .replay_timeline import _seed_previous_session_amt

IST = ZoneInfo('Asia/Kolkata')


def recover_local_amt(config, futures_root, cutoff_ms, previous_engine=None, *, allow_archive=True):
    clock = datetime.fromtimestamp(cutoff_ms/1000, IST)
    day = clock.date().isoformat()
    directory = Path(futures_root)/clock.strftime('%Y/%m/%d')
    engine = AMTContextEngineV1(config)
    prior = None
    if previous_engine is not None:
        last = previous_engine.chart_bars().get('last_input_ts_ms')
        if last is None:
            prior = previous_engine.context(cutoff_ms).get('previous_session')
        if last is not None and last <= cutoff_ms:
            context = previous_engine.context(last)
            old_day = context.get('session_date')
            if old_day and old_day < day:
                close = datetime.fromisoformat(old_day+'T'+config.session_close).replace(tzinfo=IST)
                prior = previous_engine.finalize_session(int(close.timestamp()*1000))
            elif old_day == day:
                prior = context.get('previous_session')
                # Preserve already-observed same-day context across a transport
                # reset. The next live trade records any real timestamp gap;
                # do not manufacture missing flow or rescan archives per gap.
                previous_engine.mark_volume_unknown('UNRECONCILED_TRANSPORT_RESET')
                return previous_engine, {'cutoff_ms':cutoff_ms,
                    'prior':{'status':'PRESERVED' if prior else 'UNAVAILABLE',
                             'session_date':prior.get('session_date') if prior else None},
                    'current':{'status':'PRESERVED_OBSERVATIONS', 'last_input_ts_ms':last}}
    if prior and prior.get('session_date', day) < day:
        engine.seed_previous_session(prior)
        seeded = {'status':'PRESERVED', 'session_date':prior['session_date']}
    elif allow_archive:
        seeded = _seed_previous_session_amt(ReplayConfig(date=day, futures_dir=directory,
                                           depth_dir=directory.parent/'unused-depth'), amt_engine=engine)
    else:
        seeded = {'status':'UNAVAILABLE','reason':'ARCHIVE_DISABLED_IN_CALLBACK'}
    # Strictly before the live observation: the boundary packet is ingested once.
    current = (restore_current_session(engine, directory, day, cutoff_ms=cutoff_ms-1) if allow_archive else
               {'status':'NOT_RESTORED','reason':'ARCHIVE_DISABLED_IN_CALLBACK'})
    return engine, {'cutoff_ms':cutoff_ms, 'prior':seeded, 'current':current}
