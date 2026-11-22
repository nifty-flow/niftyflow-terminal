"""Opt-in, paper-only terminal journal and Telegram outbox.

Market callbacks enqueue bounded observations. SQLite, option conversion and
network delivery run on the worker. No broker order API is imported here.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import queue
import sqlite3
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path

from .amt_absorption_strategy import option_plan
from .replay_trade_quality import EntryScreen, evaluate_entry

IST = timezone(timedelta(hours=5, minutes=30))
LABEL = 'LIVE_PAPER_RESEARCH / APPROXIMATE_PROFILE / UNVERIFIED_EDGE'
ENV_LABEL = os.getenv('NIFTYFLOW_PAPER_ENV_LABEL', 'PAPER')[:40]
END_MS = 15 * 60 + 15


def _now():
    return int(time.time() * 1000)


def _json(value):
    return json.dumps(value, separators=(',', ':'), sort_keys=True, allow_nan=False)


def _day(ts):
    return datetime.fromtimestamp(ts / 1000, IST).date().isoformat()


def _deadline(day):
    return int(datetime.fromisoformat(day + 'T15:15:00').replace(tzinfo=IST).timestamp() * 1000)


def opportunity_key(plan, contract):
    refs = plan.get('auction_references') or {}
    defended = refs.get('defended') or {}
    name, price = next(iter(defended.items()), ('UNKNOWN', None))
    # Five points is an experimental identity tolerance, never a trade filter.
    bucket = round(float(price) / 5) if price is not None else 'UNKNOWN'
    episode = refs.get('accepted_at_ms') if plan['setup_type'] == 'BREAKOUT_ACCEPTANCE_RETEST' else refs.get('breach_bar_end_ms') if plan['setup_type'] == 'FAILED_AUCTION' else None
    raw = (plan['session_date'], str(contract['security_id']), plan['direction'],
           plan['setup_type'], name, bucket, episode)
    return hashlib.sha256(_json(raw).encode()).hexdigest()[:24]


def validate_breakout_acceptance(plan, accepted, completed_bars, proximity=8.0):
    if plan.get('setup_type') != 'BREAKOUT_ACCEPTANCE_RETEST':
        return {'status':'NOT_APPLICABLE','reason':None}
    refs = plan.get('auction_references') or {}
    at = refs.get('accepted_at_ms')
    defended = refs.get('defended') or {}
    defended_name, defended_price = next(iter(defended.items()), (None,None))
    sign = 1 if plan['direction']=='LONG' else -1
    anchors = [(name, row) for (side,name), row in accepted.items()
               if side==sign and row.get('at')==at]
    if not isinstance(at,int) or not anchors or at>=plan['timestamp_ms']:
        return {'status':'REJECTED','reason':'ACCEPTANCE_SNAPSHOT_UNAVAILABLE'}
    if any(side==sign and row.get('at',0)>at for (side,_),row in accepted.items()):
        return {'status':'REJECTED','reason':'NEWER_ACCEPTANCE_EPISODE_SUPERSEDES'}
    anchor = next(((name,row) for name,row in anchors if name==defended_name), anchors[0])
    name, row = anchor
    level = row.get('level')
    if (not isinstance(level,(int,float)) or defended_price is None or
            (defended_name!='LIQUIDITY_ZONE' and (name!=defended_name or abs(level-defended_price)>1e-6)) or
            (defended_name=='LIQUIDITY_ZONE' and abs(defended_price-level)>proximity)):
        return {'status':'REJECTED','reason':'DEFENDED_LEVEL_NOT_ACCEPTED_BOUNDARY'}
    relevant = sorted((bar for bar in completed_bars
                       if isinstance(bar.get('end_ts_ms'), int) and
                       at < bar['end_ts_ms'] <= plan['timestamp_ms']),
                      key=lambda bar: bar['end_ts_ms'])
    if (not relevant or relevant[0]['end_ts_ms'] != at + 60_000 or
            relevant[-1]['end_ts_ms'] < plan['timestamp_ms'] - 60_000 or
            any(b['end_ts_ms'] - a['end_ts_ms'] != 60_000
                for a, b in zip(relevant, relevant[1:]))):
        return {'status':'BLOCKED_DATA','reason':'ACCEPTANCE_BAR_CONTINUITY_UNAVAILABLE'}
    wrong = 0
    for bar in relevant:
        end, close = bar.get('end_ts_ms'), bar.get('close')
        if not isinstance(end,int) or not at<end<=plan['timestamp_ms'] or not isinstance(close,(int,float)):
            continue
        wrong = wrong+1 if sign*(close-level)<0 else 0
        if wrong>=2:
            return {'status':'REJECTED','reason':'ACCEPTANCE_STRUCTURALLY_INVALIDATED',
                    'boundary_name':name,'boundary_price':level,'accepted_at_ms':at}
    return {'status':'PASS','reason':None,'boundary_name':name,
            'boundary_price':level,'accepted_at_ms':at}


class PaperJournal:
    def __init__(self, path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self.connect() as db:
            db.executescript('''
            CREATE TABLE IF NOT EXISTS opportunities(
              opportunity_id TEXT PRIMARY KEY, identity_key TEXT NOT NULL,
              session_date TEXT NOT NULL, state TEXT NOT NULL,
              first_plan_id TEXT NOT NULL, stop REAL NOT NULL, tp1 REAL NOT NULL,
              direction TEXT NOT NULL, last_quote_ms INTEGER, path_uncertain INTEGER NOT NULL DEFAULT 0);
            CREATE INDEX IF NOT EXISTS opportunity_identity ON opportunities(identity_key,session_date);
            CREATE TABLE IF NOT EXISTS plans(
              plan_id TEXT PRIMARY KEY, opportunity_id TEXT NOT NULL, session_date TEXT NOT NULL,
              plan_json TEXT NOT NULL, contract_json TEXT NOT NULL, gate_json TEXT,
              option_json TEXT, state TEXT NOT NULL, created_ms INTEGER NOT NULL,
              updated_ms INTEGER NOT NULL);
            CREATE TABLE IF NOT EXISTS outbox(
              intent_id TEXT PRIMARY KEY, plan_id TEXT, session_date TEXT NOT NULL,
              kind TEXT NOT NULL, body TEXT NOT NULL, state TEXT NOT NULL,
              attempts INTEGER NOT NULL DEFAULT 0, last_error TEXT, updated_ms INTEGER NOT NULL);
            CREATE TABLE IF NOT EXISTS manual_trades(
              plan_id TEXT PRIMARY KEY, state TEXT NOT NULL, entry_ms INTEGER,
              option_security_id TEXT, entry_premium REAL, quantity INTEGER,
              exit_ms INTEGER, exit_premium REAL, exit_reason TEXT, notes TEXT);
            CREATE TABLE IF NOT EXISTS shadow_candidates(
              shadow_id TEXT PRIMARY KEY, session_date TEXT NOT NULL,
              event_id TEXT NOT NULL, observed_ms INTEGER NOT NULL,
              evidence_json TEXT NOT NULL, status TEXT NOT NULL);
            ''')

    def recover_runtime(self):
        # A crash while Telegram was in flight has unknown delivery status.
        with self.connect() as db:
            db.execute("UPDATE outbox SET state='UNCERTAIN',last_error='RESTART_DURING_SEND' WHERE state='SENDING'")
            db.execute("UPDATE opportunities SET path_uncertain=1 WHERE state='ACTIVE'")

    @contextmanager
    def connect(self):
        db = sqlite3.connect(self.path, timeout=3)
        try:
            db.row_factory = sqlite3.Row
            db.execute('PRAGMA journal_mode=WAL')
            db.execute('PRAGMA synchronous=FULL')
            db.execute('PRAGMA busy_timeout=3000')
            yield db
            db.commit()
        except Exception:
            db.rollback()
            raise
        finally:
            db.close()

    def add_plan(self, plan, contract):
        if (plan.get('evaluation_mode') != 'LIVE_PAPER_RESEARCH' or
                plan.get('status') != 'RESEARCH_ONLY' or
                _day(plan['timestamp_ms']) != plan['session_date']):
            raise ValueError('NOT_CAUSAL_LIVE_PAPER_RESEARCH_PLAN')
        key = opportunity_key(plan, contract)
        now = _now()
        with self.connect() as db:
            if db.execute('SELECT 1 FROM plans WHERE plan_id=?', (plan['plan_id'],)).fetchone():
                return None
            old = db.execute("SELECT * FROM opportunities WHERE identity_key=? AND session_date=? ORDER BY rowid DESC LIMIT 1",
                             (key, plan['session_date'])).fetchone()
            fresh = old is None or old['state'] in ('INVALIDATED', 'COMPLETED', 'EXPIRED')
            if fresh:
                cycle = 1 if old is None else int(old['opportunity_id'].rsplit(':', 1)[-1]) + 1
                oid = f"PAPER:{plan['session_date']}:{key}:{cycle}"
                db.execute('INSERT INTO opportunities VALUES(?,?,?,?,?,?,?,?,?,?)',
                           (oid, key, plan['session_date'], 'ACTIVE', plan['plan_id'],
                            plan['stop_loss'], plan['target_1'], plan['direction'],
                            plan['timestamp_ms'], 0))
            else:
                oid = old['opportunity_id']
            db.execute('INSERT INTO plans VALUES(?,?,?,?,?,?,?,?,?,?)',
                       (plan['plan_id'], oid, plan['session_date'], _json(plan), _json(contract),
                        None, None, 'PAPER_CANDIDATE' if fresh else 'REPEATED_OPPORTUNITY',
                        now, now))
            return oid, fresh

    def add_shadow(self, evidence):
        if evidence.get('evaluation_mode')!='LIVE_PAPER_RESEARCH' or _day(evidence['observed_ms'])!=evidence['session_date']:
            raise ValueError('INVALID_SHADOW_CHRONOLOGY')
        with self.connect() as db:
            db.execute('INSERT OR IGNORE INTO shadow_candidates VALUES(?,?,?,?,?,?)',
                       (evidence['shadow_id'], evidence['session_date'], str(evidence['event_id']),
                        evidence['observed_ms'], _json(evidence), 'UNCONFIRMED_SHADOW_ONLY'))

    def plan(self, plan_id):
        with self.connect() as db:
            row = db.execute('SELECT * FROM plans WHERE plan_id=?', (plan_id,)).fetchone()
            return dict(row) if row else None

    def opportunity(self, opportunity_id):
        with self.connect() as db:
            row = db.execute('SELECT * FROM opportunities WHERE opportunity_id=?', (opportunity_id,)).fetchone()
            return dict(row) if row else None

    def active_plans(self):
        with self.connect() as db:
            return [dict(r) for r in db.execute("SELECT * FROM plans WHERE state IN ('PAPER_CANDIDATE','ENTRY_QUALITY_PASS','BLOCKED_ENTRY','BLOCKED_DATA')")]

    def update(self, plan_id, *, state=None, gate=None, option=None, intent=None):
        with self.connect() as db:
            row = db.execute('SELECT * FROM plans WHERE plan_id=?', (plan_id,)).fetchone()
            if row is None: raise ValueError('PLAN_NOT_FOUND')
            db.execute('UPDATE plans SET state=?,gate_json=?,option_json=?,updated_ms=? WHERE plan_id=?',
                       (state or row['state'], _json(gate) if gate is not None else row['gate_json'],
                        _json(option) if option is not None else row['option_json'], _now(), plan_id))
            if intent:
                iid, kind, body = intent
                db.execute('INSERT OR IGNORE INTO outbox(intent_id,plan_id,session_date,kind,body,state,updated_ms) VALUES(?,?,?,?,?,?,?)',
                           (iid, plan_id, row['session_date'], kind, body, 'PENDING', _now()))

    def observe(self, quote):
        ts, px = quote.get('ts'), quote.get('ltp')
        if not isinstance(ts, int) or not isinstance(px, (int, float)): return
        with self.connect() as db:
            for row in db.execute("SELECT * FROM opportunities WHERE state='ACTIVE'"):
                first = db.execute('SELECT contract_json,plan_json FROM plans WHERE plan_id=?',
                                   (row['first_plan_id'],)).fetchone()
                contract = json.loads(first['contract_json'])
                plan = json.loads(first['plan_json'])
                source = quote.get('source_ref') or {}
                if (str(quote.get('security_id')) != contract['security_id'] or
                        quote.get('exchange_segment') != contract['exchange_segment'] or
                        not isinstance(source, dict) or
                        source.get('epoch') != (plan.get('futures_source_ref') or {}).get('epoch') or
                        not isinstance(source.get('sequence'), int) or
                        source['sequence'] <= (plan.get('futures_source_ref') or {}).get('sequence', -1)):
                    continue
                if ts <= (row['last_quote_ms'] or 0): continue
                if ts - (row['last_quote_ms'] or ts) > 2_500:
                    db.execute('UPDATE opportunities SET path_uncertain=1,last_quote_ms=? WHERE opportunity_id=?', (ts, row['opportunity_id']))
                    continue
                if row['path_uncertain']: continue
                side = 1 if row['direction'] == 'LONG' else -1
                state = 'INVALIDATED' if side * (px - row['stop']) <= 0 else 'COMPLETED' if side * (px - row['tp1']) >= 0 else None
                if state:
                    db.execute('UPDATE opportunities SET state=?,last_quote_ms=? WHERE opportunity_id=?', (state, ts, row['opportunity_id']))
                    db.execute("UPDATE plans SET state=? WHERE opportunity_id=? AND state NOT IN ('PAPER_EXIT_RECORDED','SKIPPED')", (state, row['opportunity_id']))
                else:
                    db.execute('UPDATE opportunities SET last_quote_ms=? WHERE opportunity_id=?', (ts, row['opportunity_id']))

    def enqueue_summary(self, day):
        summary = self.summary(day)
        body = (f"🧪 NIFTYFLOW PAPER EOD — {day}\n"
                f"Opportunities: {summary['opportunities']} · Alerts: {summary['alerts']} · "
                f"Options ready: {summary['options_ready']} · Blocked: {summary['options_blocked']}\n"
                f"Manual entries: {summary['manual_entries']} · Closed: {summary['manual_exits']} · "
                f"Skipped: {summary['skipped']} · Cancelled: {summary['cancelled']} · Unknown/open: {summary['open_unknown']}\n"
                f"Declared gross paper P&L (manual premiums; costs unavailable): {summary['declared_pnl'] if summary['declared_pnl'] is not None else 'unavailable'}\n"
                "PAPER ONLY — NO BROKER ORDER PLACED")
        with self.connect() as db:
            db.execute('INSERT OR IGNORE INTO outbox(intent_id,plan_id,session_date,kind,body,state,updated_ms) VALUES(?,?,?,?,?,?,?)',
                       (f'EOD:{day}', None, day, 'EOD', body, 'PENDING', _now()))
        return summary

    def enqueue_notice(self, day, kind, body, *, intent_id=None):
        with self.connect() as db:
            db.execute('INSERT OR IGNORE INTO outbox(intent_id,plan_id,session_date,kind,body,state,updated_ms) VALUES(?,?,?,?,?,?,?)',
                       (intent_id or f'{kind}:{day}', None, day, kind, body, 'PENDING', _now()))

    def summary(self, day):
        with self.connect() as db:
            plans = [dict(r) for r in db.execute('SELECT * FROM plans WHERE session_date=?', (day,))]
            first_ids = {r[0] for r in db.execute('SELECT first_plan_id FROM opportunities WHERE session_date=?', (day,))}
            manual = [dict(r) for r in db.execute('SELECT m.* FROM manual_trades m JOIN plans p USING(plan_id) WHERE p.session_date=?', (day,))]
            delivered = db.execute("SELECT count(*) FROM outbox WHERE session_date=? AND kind='FUTURES' AND state='DELIVERED'", (day,)).fetchone()[0]
        first = [p for p in plans if p['plan_id'] in first_ids]
        options = [json.loads(p['option_json']) for p in first if p['option_json']]
        closed = [m for m in manual if m['state']=='PAPER_EXIT_RECORDED']
        return dict(day=day, opportunities=len({p['opportunity_id'] for p in plans}),
                    alerts=delivered, options_ready=sum(o['status']=='PAPER_PLAN_READY' for o in options),
                    options_blocked=sum(o['status']!='PAPER_PLAN_READY' for o in options),
                    manual_entries=sum(m['entry_ms'] is not None for m in manual), manual_exits=len(closed),
                    skipped=sum(m['state']=='SKIPPED' for m in manual),
                    cancelled=sum(m['state']=='CANCELLED' for m in manual),
                    open_unknown=sum(m['state'] in ('PAPER_ENTRY_RECORDED','UNKNOWN_OUTCOME') for m in manual),
                    declared_pnl=round(sum((m['exit_premium']-m['entry_premium'])*m['quantity'] for m in closed), 2) if closed else None)

    def manual(self, plan_id, action, *, at_ms=None, premium=None, quantity=None, reason=None, notes=''):
        at_ms = at_ms or _now()
        with self.connect() as db:
            plan = db.execute('SELECT * FROM plans WHERE plan_id=?', (plan_id,)).fetchone()
            if plan is None: raise ValueError('PLAN_NOT_FOUND')
            existing = db.execute('SELECT * FROM manual_trades WHERE plan_id=?', (plan_id,)).fetchone()
            if action == 'skip':
                if existing: raise ValueError('ALREADY_RECORDED')
                db.execute('INSERT INTO manual_trades(plan_id,state,notes) VALUES(?,?,?)', (plan_id, 'SKIPPED', notes))
            elif action == 'cancel':
                if existing: raise ValueError('ALREADY_RECORDED')
                db.execute('INSERT INTO manual_trades(plan_id,state,notes) VALUES(?,?,?)', (plan_id, 'CANCELLED', notes))
            elif action == 'unknown':
                if not existing or existing['state'] != 'PAPER_ENTRY_RECORDED':
                    raise ValueError('NO_OPEN_MANUAL_PAPER_ENTRY')
                db.execute('UPDATE manual_trades SET state=?,notes=? WHERE plan_id=?',
                           ('UNKNOWN_OUTCOME', notes, plan_id))
            elif action == 'entry':
                option = json.loads(plan['option_json'] or '{}')
                if existing or option.get('status') != 'PAPER_PLAN_READY': raise ValueError('OPTION_PLAN_NOT_READY_OR_ALREADY_ENTERED')
                original = json.loads(plan['plan_json'])
                if not premium or premium <= 0 or quantity != option['quantity'] or at_ms < original['timestamp_ms']:
                    raise ValueError('INVALID_MANUAL_ENTRY')
                db.execute('INSERT INTO manual_trades(plan_id,state,entry_ms,option_security_id,entry_premium,quantity,notes) VALUES(?,?,?,?,?,?,?)',
                           (plan_id, 'PAPER_ENTRY_RECORDED', at_ms, option['security_id'], premium, quantity, notes))
            elif action == 'exit':
                if not existing or existing['state'] not in ('PAPER_ENTRY_RECORDED','UNKNOWN_OUTCOME') or not premium or premium <= 0 or at_ms <= existing['entry_ms'] or reason not in ('SL','TP1','TP2','TIME','MANUAL','INVALIDATED'):
                    raise ValueError('INVALID_MANUAL_EXIT')
                db.execute('UPDATE manual_trades SET state=?,exit_ms=?,exit_premium=?,exit_reason=?,notes=? WHERE plan_id=?',
                           ('PAPER_EXIT_RECORDED', at_ms, premium, reason, notes, plan_id))
            else: raise ValueError('UNKNOWN_MANUAL_ACTION')
        return self.summary(plan['session_date'])

    def export(self, day, path):
        with self.connect() as db:
            rows = [dict(r) for r in db.execute('SELECT p.plan_id,p.opportunity_id,p.state,p.plan_json,p.gate_json,p.option_json,m.state AS manual_state,m.entry_ms,m.entry_premium,m.quantity,m.exit_ms,m.exit_premium,m.exit_reason,m.notes FROM plans p LEFT JOIN manual_trades m USING(plan_id) WHERE p.session_date=? ORDER BY p.created_ms', (day,))]
        with Path(path).open('w', newline='', encoding='utf-8-sig') as handle:
            writer = csv.DictWriter(handle, fieldnames=list(rows[0]) if rows else ['plan_id'])
            writer.writeheader(); writer.writerows(rows)
        return len(rows)


def format_plan(plan, gate, option, oid, contract=None, *, notification_kind='FUTURES'):
    contract = contract or {}
    refs = plan.get('auction_references') or {}
    defended = refs.get('defended') or {}
    level = ', '.join(f'{k} {v}' for k, v in defended.items()) or 'unavailable'
    side = 'CALL' if plan['direction']=='LONG' else 'PUT'
    option_text = (f"{side} {option.get('contract')} {option.get('expiry')} strike {option.get('strike')} · "
                   f"lot {option.get('lot_size')} qty {option.get('quantity')} · "
                   f"bid/ask {option.get('observed_bid')}/{option.get('observed_ask')} · "
                   f"entry premium {option.get('planned_entry_premium')} · full exposure ₹{option.get('capital_required')} · quote age {option.get('quote_age_ms')} ms") if option.get('status')=='PAPER_PLAN_READY' else f"{side} OPTION_CONVERSION_BLOCKED/PENDING: {', '.join(option.get('reasons') or ['quote evidence pending'])}"
    if option.get('premium_estimate_status') == 'OPTION_PLAN_READY_WITH_ESTIMATES':
        primary = option['premium_scenarios']['primary']['levels']
        sl, tp1, tp2 = primary['sl'], primary['tp1'], primary.get('tp2')
        premium_text = (f"\nMODELED OPTION PREMIUMS ({option['primary_horizon_minutes']} min): "
                        f"SL ₹{sl['base_premium']} [{sl['stressed_low']}–{sl['stressed_high']}], "
                        f"TP1 ₹{tp1['base_premium']} [{tp1['stressed_low']}–{tp1['stressed_high']}], "
                        f"TP2 ₹{tp2['base_premium']} [{tp2['stressed_low']}–{tp2['stressed_high']}]" if tp2 else
                        f"\nMODELED OPTION PREMIUMS ({option['primary_horizon_minutes']} min): "
                        f"SL ₹{sl['base_premium']} [{sl['stressed_low']}–{sl['stressed_high']}], "
                        f"TP1 ₹{tp1['base_premium']} [{tp1['stressed_low']}–{tp1['stressed_high']}], TP2 not defined")
        premium_text += (f"\nModeled stop loss ₹{option['modeled_stop_path_gross_loss_rupees']}/lot; "
                         f"conservative TP1 reward ₹{option['modeled_tp1_gross_reward_rupees']}/lot; "
                         f"TP1 R:R {option['modeled_tp1_gross_rr'] if option['modeled_tp1_gross_rr'] is not None else 'UNAVAILABLE'}; "
                         f"IV {option['pricing_inputs']['iv_decimal']}; basis constant ±{option['pricing_inputs']['basis_stress_points']} pts. "
                         f"{option['cost_policy_status']}. Model estimates, not guaranteed fills. "
                         "TP2 is informational; one lot exits fully at TP1")
        if option.get('initial_option_plan'):
            original = option['initial_option_plan']
            premium_text += (f"\nLater estimate; original option entry quote ₹{original.get('planned_entry_premium')} "
                             f"at {original.get('quote_ts_ms')} remains in journal")
    elif option.get('status') == 'PAPER_PLAN_READY':
        premium_text = ("\nMODELED OPTION PREMIUMS: UNAVAILABLE — " +
                        ', '.join(option.get('premium_estimate_reasons') or ['SCENARIO_EVIDENCE_UNAVAILABLE']))
    else:
        premium_text = ''
    heading = ('NIFTYFLOW OPTIONS_READY UPDATE — NOT ENTERED' if notification_kind=='OPTIONS_READY' else
               'NIFTYFLOW PAPER PLAN — NOT ENTERED' if gate.get('status')=='PASS' and option.get('status')=='PAPER_PLAN_READY'
               else 'FUTURES PAPER SETUP DETECTED — OPTIONS NOT READY')
    when=datetime.fromtimestamp(plan['timestamp_ms']/1000,IST).strftime('%Y-%m-%d %H:%M:%S IST')
    body = (f"🧪 {heading} — {plan['direction']}\nEnvironment: {ENV_LABEL}\n{LABEL}\n"
            f"Time: {when} · Opportunity: {oid}\nSetup: {plan['setup_type']} · regime {plan['auction_regime']}\n"
            f"FUTURES: {contract.get('symbol') or 'dated contract unavailable'} / {contract.get('expiry') or 'expiry unavailable'} "
            f"ID {contract.get('security_id') or 'unavailable'} · entry reference {plan['entry_reference_price']} · SL {plan['stop_loss']} · "
            f"TP1 {plan['target_1']} · TP2 {plan.get('target_2') or 'none'} · "
            f"risk {plan['initial_risk_points']} pts · original R:R {plan['gross_reward_risk_1']}\n"
            f"ENTRY QUALITY: {gate.get('status')} · candidate {gate.get('candidate_entry') or 'unavailable'} · "
            f"spread {gate.get('spread') if gate.get('spread') is not None else 'unavailable'} · "
            f"revised R:R {gate.get('modeled_revised_rr') if gate.get('modeled_revised_rr') is not None else 'unavailable'}\n"
            f"ABSORPTION/AMT: {plan.get('absorption_evidence',{}).get('direction','unknown')} aggression · defended {level}\n"
            f"OPTIONS: {option_text}{premium_text}\nExit: futures SL/TP and 15:15 IST deadline\n"
            f"Plan ID: {plan['plan_id']}\nPAPER ONLY — NO BROKER ORDER PLACED; edge unverified")
    if len(body) > 4096:
        body = body[:3500] + (f"\nFurther evidence in durable journal.\nPlan ID: {plan['plan_id']}\n"
                              "PAPER ONLY — NO BROKER ORDER PLACED; model estimates are not fills")
    return body


def telegram_sender(token, chat_id):
    def send(body):
        payload = urllib.parse.urlencode({'chat_id':chat_id,'text':body}).encode()
        request = urllib.request.Request(f'https://api.telegram.org/bot{token}/sendMessage', data=payload)
        with urllib.request.urlopen(request, timeout=4) as response:
            result = json.load(response)
        if result.get('ok') is not True: raise RuntimeError('TELEGRAM_NOT_ACKNOWLEDGED')
    return send


class PaperCoordinator:
    def __init__(self, journal, market_provider, contract_resolver, *, sender=None,
                 alerts_enabled=False, live_clock_guard=False, allowed_types=None):
        self.journal, self.market_provider, self.contract_resolver = journal, market_provider, contract_resolver
        self.sender, self.alerts_enabled = sender, alerts_enabled
        self.live_clock_guard = live_clock_guard
        self.allowed_types = frozenset(allowed_types or
            ('READINESS','FUTURES','OPTIONS_READY','FEED_OUTAGE','FEED_RECOVERY','EOD','TEST'))
        self.queue = queue.Queue(maxsize=4096)
        self.thread = None
        self.running = False
        self.pending = {}
        self.eod_day = None
        self.readiness_day = None
        self.feed_outage_day = None
        self.stats = {'queue_drops':0,'worker_errors':0,'last_worker_error':None}
        self.handled_queue_drops = 0

    def start(self):
        if self.running: return
        self.journal.recover_runtime()
        for row in self.journal.active_plans():
            if row['state']=='PAPER_CANDIDATE':
                if self.live_clock_guard and (row['session_date'] != _day(_now()) or
                                              _now() >= _deadline(row['session_date'])):
                    self.journal.update(row['plan_id'], state='EXPIRED')
                    continue
                self.pending[row['plan_id']] = (json.loads(row['plan_json']), row['opportunity_id'],
                                                json.loads(row['contract_json']))
        self.running = True
        self.thread = threading.Thread(target=self._loop, name='nifty-paper-research', daemon=True)
        self.thread.start()

    def stop(self):
        self.running = False
        if self.thread: self.thread.join(timeout=5)

    def submit(self, kind, payload):
        try: self.queue.put_nowait((kind, payload)); return True
        except queue.Full:
            self.stats['queue_drops'] += 1
            return False

    def process_plan(self, plan):
        if self.live_clock_guard and (plan.get('session_date') != _day(_now()) or
                                      plan.get('timestamp_ms', 0) > _now() + 1_000):
            raise ValueError('NOT_CURRENT_LIVE_OBSERVATION')
        market = self.market_provider()
        contract, reason = self.contract_resolver(market, plan)
        if contract is None:
            contract = {'security_id':'UNKNOWN','exchange_segment':2,'tick':None}
        row = self.journal.add_plan(plan, contract)
        if row is None: return None
        oid, fresh = row
        if not fresh: return oid
        acceptance = plan.get('acceptance_validation') or {}
        if self.stats['queue_drops'] or self.stats['worker_errors']:
            gate = {'status':'BLOCKED_DATA','reasons':[
                'MARKET_CALLBACK_QUEUE_LOSS' if self.stats['queue_drops'] else 'PAPER_WORKER_ERROR']}
            self._finalize(plan, oid, gate, {'status':'OPTION_CONVERSION_BLOCKED','reasons':gate['reasons']})
        elif acceptance.get('status') in ('REJECTED','BLOCKED_DATA'):
            gate = {'status':acceptance['status'],'reasons':[acceptance.get('reason') or 'ACCEPTANCE_INVALID']}
            self._finalize(plan, oid, gate, {'status':'OPTION_CONVERSION_BLOCKED','reasons':gate['reasons']},
                           'BLOCKED_DATA' if gate['status']=='BLOCKED_DATA' else 'BLOCKED_ENTRY')
        elif plan['timestamp_ms'] >= _deadline(plan['session_date']):
            gate = {'status':'REJECTED','reasons':['ENTRY_AFTER_SESSION_DEADLINE']}
            self._finalize(plan, oid, gate, {'status':'OPTION_CONVERSION_BLOCKED','reasons':['ENTRY_AFTER_SESSION_DEADLINE']}, 'EXPIRED')
        elif reason:
            gate = {'status':'BLOCKED_DATA','reasons':[reason]}
            option = {'status':'OPTION_CONVERSION_BLOCKED','reasons':[reason]}
            self._finalize(plan, oid, gate, option)
        else:
            self.pending[plan['plan_id']] = (plan, oid, contract)
        return oid

    def process_quote(self, quote):
        if not isinstance(quote.get('ts'), int):
            return
        if self.feed_outage_day == _day(quote['ts']):
            source = quote.get('source_ref') or {}
            bid, ask = quote.get('bid'), quote.get('ask')
            if (isinstance(source, dict) and source.get('epoch') and
                    isinstance(source.get('sequence'), int) and
                    isinstance(bid,(int,float)) and isinstance(ask,(int,float)) and
                    0 < bid < ask and str(quote.get('security_id') or '').isdigit() and
                    (not self.live_clock_guard or abs(_now()-quote['ts']) <= 2_500)):
                self.journal.enqueue_notice(self.feed_outage_day, 'FEED_RECOVERY',
                    f'NIFTYFLOW PAPER FEED RECOVERY {self.feed_outage_day}: fresh futures quote observed; AMT/option readiness must still be checked. {LABEL}.')
                self.feed_outage_day = None
        self.journal.observe(quote)
        for pid, (plan, oid, contract) in list(self.pending.items()):
            if quote.get('ts',0) <= plan['timestamp_ms']: continue
            opportunity = self.journal.opportunity(oid)
            source = quote.get('source_ref') or {}
            if quote['ts'] >= _deadline(plan['session_date']):
                gate = {'status':'REJECTED','reasons':['ENTRY_AFTER_SESSION_DEADLINE']}
            elif (not isinstance(source, dict) or not source.get('epoch') or
                    not isinstance(source.get('sequence'), int)):
                gate = {'status':'BLOCKED_DATA','reasons':['FUTURES_SOURCE_LINEAGE_UNAVAILABLE']}
            elif (source['epoch'] != (plan.get('futures_source_ref') or {}).get('epoch') or
                  source['sequence'] <= (plan.get('futures_source_ref') or {}).get('sequence', -1)):
                gate = {'status':'BLOCKED_DATA','reasons':['FUTURES_SOURCE_LINEAGE_MISMATCH']}
            elif opportunity and opportunity['state'] in ('INVALIDATED','COMPLETED'):
                gate = {'status':'REJECTED','reasons':['TARGET_OR_INVALIDATION_ALREADY_REACHED']}
            elif opportunity and opportunity['path_uncertain']:
                gate = {'status':'BLOCKED_DATA','reasons':['FUTURES_PRICE_PATH_UNCERTAIN']}
            else:
                gate = evaluate_entry(plan, quote, contract, screen=EntryScreen(),
                                      pre_entry_prices=[quote.get('ltp')],
                                      replay_only=False, paper_research=True)
            state = ('ENTRY_QUALITY_PASS' if gate['status']=='PASS' else
                     'BLOCKED_DATA' if gate['status']=='BLOCKED_DATA' else 'BLOCKED_ENTRY')
            if 'ENTRY_AFTER_SESSION_DEADLINE' in gate.get('reasons',[]):
                state = 'EXPIRED'
            if quote['ts'] > plan['timestamp_ms']+2_500:
                gate = {'status':'BLOCKED_DATA','reasons':['QUOTE_EVIDENCE_UNAVAILABLE']}
                state = 'BLOCKED_DATA'
            option = self._convert(plan, contract, quote['ts']) if state=='ENTRY_QUALITY_PASS' else {'status':'OPTION_CONVERSION_BLOCKED','reasons':['ENTRY_QUALITY_NOT_PASSED']}
            if opportunity and opportunity['state']=='INVALIDATED': state='INVALIDATED'
            self._finalize(plan, oid, gate, option, state)
            del self.pending[pid]

    def _convert(self, plan, contract, ts):
        market = self.market_provider()
        observed_future = market.get('futures') or {}
        if (str(observed_future.get('security_id')) != str(contract['security_id']) or
                not isinstance(observed_future.get('ts_ms'), int) or
                not 0 <= ts-observed_future['ts_ms'] <= 2_500):
            return {'status':'OPTION_CONVERSION_BLOCKED','reasons':['FUTURES_QUOTE_STALE_OR_IDENTITY_MISMATCH']}
        if observed_future.get('ipc_epoch') is not None and observed_future['ipc_epoch'] != (plan.get('futures_source_ref') or {}).get('epoch'):
            return {'status':'OPTION_CONVERSION_BLOCKED','reasons':['FUTURES_SOURCE_LINEAGE_MISMATCH']}
        actual, reason = self.contract_resolver(market, plan)
        if reason or actual is None or actual['security_id'] != contract['security_id']:
            return {'status':'OPTION_CONVERSION_BLOCKED','reasons':[reason or 'FUTURES_CONTRACT_ROLLOVER']}
        raw = option_plan(plan, market, ts, pricing_policy=getattr(self, 'pricing_policy', None),
                          futures_expiry=contract['expiry'])
        if raw['status']!='PAPER_PLAN_READY':
            raw['status']='OPTION_CONVERSION_BLOCKED'
            return raw
        if raw['expiry'] > contract['expiry']:
            return {'status':'OPTION_CONVERSION_BLOCKED','reasons':['OPTION_EXPIRY_AFTER_FUTURES_EXPIRY']}
        selected = next((r for r in market.get('options') or []
                         if str(r.get('security_id'))==raw['security_id']), None)
        if selected is None or (selected.get('source_ref') or {}).get('epoch') != (plan.get('futures_source_ref') or {}).get('epoch'):
            return {'status':'OPTION_CONVERSION_BLOCKED','reasons':['OPTION_FUTURES_GENERATION_MISMATCH']}
        spot = market.get('spot') or {}
        if (not isinstance(observed_future.get('source_generation'), int) or
                spot.get('source_generation') != observed_future['source_generation'] or
                observed_future.get('ipc_epoch') is not None and
                spot.get('ipc_epoch') != observed_future['ipc_epoch']):
            return {'status':'OPTION_CONVERSION_BLOCKED','reasons':['SPOT_FUTURES_LINEAGE_MISMATCH']}
        provenance = market.get('provenance') or {}
        expected_option_ref = (f"{provenance.get('master_path')}#security_id={raw['security_id']}"
                               if provenance.get('master_path') else None)
        if provenance and selected.get('metadata_ref') != expected_option_ref:
            return {'status':'OPTION_CONVERSION_BLOCKED','reasons':['OPTION_METADATA_PROVENANCE_MISMATCH']}
        tick = selected.get('tick_size')
        if (not isinstance(tick, (int,float)) or tick<=0 or
                any(abs(float(selected[k])/tick-round(float(selected[k])/tick))>1e-5 for k in ('bid','ask'))):
            return {'status':'OPTION_CONVERSION_BLOCKED','reasons':['OPTION_QUOTE_OFF_DATED_TICK']}
        return raw

    def _finalize(self, plan, oid, gate, option, state=None):
        state = state or ('ENTRY_QUALITY_PASS' if gate['status']=='PASS' else 'BLOCKED_DATA')
        stored=self.journal.plan(plan['plan_id'])
        body = format_plan(plan, gate, option, oid, json.loads(stored['contract_json']))
        self.journal.update(plan['plan_id'], state=state, gate=gate, option=option,
                            intent=(f'{oid}:FUTURES', 'FUTURES', body))

    def poll(self, now_ms=None):
        now_ms = now_ms or _now()
        for pid, (plan, oid, _) in list(self.pending.items()):
            if now_ms > min(plan['timestamp_ms']+2_500, _deadline(plan['session_date'])):
                self._finalize(plan, oid, {'status':'BLOCKED_DATA','reasons':['QUOTE_EVIDENCE_UNAVAILABLE']},
                               {'status':'OPTION_CONVERSION_BLOCKED','reasons':['ENTRY_QUALITY_NOT_PASSED']})
                del self.pending[pid]
        for row in self.journal.active_plans():
            if row['state']!='ENTRY_QUALITY_PASS': continue
            plan = json.loads(row['plan_json'])
            opportunity = self.journal.opportunity(row['opportunity_id'])
            if opportunity is None or opportunity['state'] != 'ACTIVE' or opportunity['path_uncertain']:
                self.journal.update(plan['plan_id'], state='INVALIDATED' if opportunity and opportunity['state']=='INVALIDATED' else 'BLOCKED_DATA')
                continue
            if now_ms >= _deadline(plan['session_date']):
                self.journal.update(plan['plan_id'], state='EXPIRED')
                continue
            option = json.loads(row['option_json'] or '{}')
            if (option.get('status')=='PAPER_PLAN_READY' and
                    option.get('premium_estimate_status') != 'OPTION_PLAN_READY_ESTIMATES_UNAVAILABLE'):
                continue
            contract = json.loads(row['contract_json'])
            fresh = self._convert(plan, contract, now_ms)
            if (option.get('status') == 'PAPER_PLAN_READY' and
                    fresh.get('status') == 'PAPER_PLAN_READY' and
                    fresh.get('security_id') != option.get('security_id')):
                continue  # The first dated option contract is never silently replaced.
            if (option.get('status') != 'PAPER_PLAN_READY' and
                    fresh.get('status') == 'PAPER_PLAN_READY' and
                    fresh.get('premium_estimate_status') == 'OPTION_PLAN_READY_ESTIMATES_UNAVAILABLE'):
                self.journal.update(plan['plan_id'], option=fresh)
                continue
            if (fresh['status']=='PAPER_PLAN_READY' and
                    fresh.get('premium_estimate_status')=='OPTION_PLAN_READY_WITH_ESTIMATES'):
                if option.get('status') == 'PAPER_PLAN_READY':
                    fresh['initial_option_plan'] = option
                body = format_plan(plan, json.loads(row['gate_json']), fresh, row['opportunity_id'],
                                   contract, notification_kind='OPTIONS_READY')
                self.journal.update(plan['plan_id'], option=fresh,
                    intent=(f"{row['opportunity_id']}:OPTIONS_READY", 'OPTIONS_READY', body))
        day = _day(now_ms)
        minute = datetime.fromtimestamp(now_ms/1000, IST).hour*60 + datetime.fromtimestamp(now_ms/1000, IST).minute
        if 9*60+20 <= minute < 15*60+25 and self.readiness_day != day:
            market = self.market_provider()
            future, spot = market.get('futures') or {}, market.get('spot') or {}
            chain = len(market.get('options') or [])
            quote_rows = sum(isinstance(r.get('quote_ts_ms'), int) and 0 <= now_ms-r['quote_ts_ms'] <= 2_500
                             for r in market.get('options') or [])
            healthy = (isinstance(future.get('ts_ms'), int) and 0 <= now_ms-future['ts_ms'] <= 2_500 and
                       isinstance(spot.get('ts_ms'), int) and 0 <= now_ms-spot['ts_ms'] <= 5_000)
            status = ('NO_GO_DATA_NOT_READY' if not healthy else
                      'FUTURES_PRESENT_OPTIONS_BLOCKED' if not chain or not quote_rows else
                      'DATA_PRESENT_STRATEGY_PENDING')
            self.journal.enqueue_notice(day,'READINESS',
                f'🧪 NIFTYFLOW PAPER READINESS {day}: {status}; option chain rows {chain}; fresh option quotes {quote_rows}. {LABEL}. PAPER ONLY.')
            self.readiness_day = day
        if minute >= 15*60+30 and self.eod_day != day:
            if self.readiness_day == day or self.journal.summary(day)['opportunities']:
                self.journal.enqueue_summary(day)
            self.eod_day = day
        self.send_pending()

    def reset(self, reason):
        self.journal.recover_runtime()
        for pid, (plan, oid, _) in list(self.pending.items()):
            self._finalize(plan, oid, {'status':'BLOCKED_DATA','reasons':['FEED_RESET:'+str(reason)]},
                           {'status':'OPTION_CONVERSION_BLOCKED','reasons':['FEED_RESET']}, 'BLOCKED_DATA')
            del self.pending[pid]
        now_ms = _now()
        minute = datetime.fromtimestamp(now_ms/1000, IST).hour*60 + datetime.fromtimestamp(now_ms/1000, IST).minute
        if 9*60+15 <= minute < 15*60+15:
            self.feed_outage_day = _day(now_ms)
            self.journal.enqueue_notice(self.feed_outage_day, 'FEED_OUTAGE',
                f'NIFTYFLOW PAPER FEED OUTAGE {self.feed_outage_day}: pending paper entries blocked; inspect local health for cause. {LABEL}.')

    def send_pending(self, only_intent=None):
        if not self.alerts_enabled or self.sender is None: return
        with self.journal.connect() as db:
            pending = [dict(r) for r in db.execute(
                "SELECT * FROM outbox WHERE state='PENDING' AND attempts<3 AND (? IS NULL OR intent_id=?) ORDER BY updated_ms LIMIT 8",
                (only_intent, only_intent))]
        for row in pending:
            if row['kind'] not in self.allowed_types:
                with self.journal.connect() as db:
                    db.execute("UPDATE outbox SET state='SUPPRESSED',last_error='EVENT_TYPE_DISABLED' WHERE intent_id=? AND state='PENDING'",
                               (row['intent_id'],))
                continue
            if (self.live_clock_guard and row['kind'] in ('FUTURES','OPTIONS_READY') and
                    (row['session_date'] != _day(_now()) or
                     _now() >= _deadline(row['session_date']))):
                with self.journal.connect() as db:
                    db.execute("UPDATE outbox SET state='EXPIRED',last_error='HISTORICAL_OR_EXPIRED_ALERT' WHERE intent_id=? AND state='PENDING'",
                               (row['intent_id'],))
                continue
            with self.journal.connect() as db:
                db.execute("UPDATE outbox SET state='SENDING',attempts=attempts+1,updated_ms=? WHERE intent_id=? AND state='PENDING'", (_now(),row['intent_id']))
            try:
                self.sender(row['body'])
            except urllib.error.HTTPError as exc:
                new_state = 'PENDING' if exc.code == 429 and row['attempts'] < 2 else 'FAILED'
                error = f'HTTP_{exc.code}'
            except (TimeoutError, OSError):
                new_state, error = 'UNCERTAIN', 'NETWORK_OUTCOME_UNCERTAIN'
            except Exception as exc:
                new_state, error = 'FAILED', type(exc).__name__
            else:
                new_state, error = 'DELIVERED', None
            with self.journal.connect() as db:
                db.execute('UPDATE outbox SET state=?,last_error=?,updated_ms=? WHERE intent_id=?',
                           (new_state,error,_now(),row['intent_id']))

    def _loop(self):
        while self.running:
            try:
                try: kind,payload = self.queue.get(timeout=.2)
                except queue.Empty: kind,payload = None,None
                if self.stats['queue_drops'] > self.handled_queue_drops:
                    self.reset('QUEUE_DROP')
                    self.handled_queue_drops = self.stats['queue_drops']
                if kind=='plan': self.process_plan(payload)
                elif kind=='quote': self.process_quote(payload)
                elif kind=='reset': self.reset(payload)
                elif kind=='shadow': self.journal.add_shadow(payload)
                self.poll()
            except Exception as exc:
                self.stats['worker_errors'] += 1
                self.stats['last_worker_error'] = type(exc).__name__
                try:
                    self.reset('WORKER_ERROR')
                except Exception:
                    pass


def main():
    parser = argparse.ArgumentParser(description='Local manual paper journal; no broker orders')
    parser.add_argument('--db', type=Path, default=Path(os.getenv('NIFTY_DATA_ROOT', 'data/nifty'))/'telegram_paper'/'paper.sqlite3')
    sub = parser.add_subparsers(dest='action', required=True)
    for name in ('summary','export','entry','exit','skip','cancel','unknown','readiness','test-notification'):
        p = sub.add_parser(name)
        if name in ('summary','export'): p.add_argument('day')
        if name in ('entry','exit','skip','cancel','unknown'): p.add_argument('plan_id')
        if name in ('entry','exit','skip','cancel','unknown'): p.add_argument('--notes',default='')
        if name in ('entry','exit'):
            p.add_argument('--premium',type=float,required=True)
        if name=='entry': p.add_argument('--quantity',type=int,required=True)
        if name=='exit': p.add_argument('--reason',choices=['SL','TP1','TP2','TIME','MANUAL','INVALIDATED'],required=True)
        if name in ('entry','exit','skip','cancel','unknown'): p.add_argument('--at-ms',type=int)
        if name=='export': p.add_argument('--output',type=Path,required=True)
        if name=='test-notification': p.add_argument('--send',action='store_true')
    args = parser.parse_args()
    journal = PaperJournal(args.db)
    if args.action=='readiness':
        print(_json({'journal':'WRITABLE','db':str(args.db),'paper_mode_enabled':os.getenv('NIFTYFLOW_LIVE_PAPER_RESEARCH')=='1',
                     'alerts_enabled':os.getenv('NIFTYFLOW_PAPER_ALERTS_ENABLED')=='1',
                     'telegram_configured':bool(os.getenv('NIFTYFLOW_PAPER_BOT_TOKEN') and os.getenv('NIFTYFLOW_PAPER_CHAT_ID'))}))
    elif args.action=='summary': print(_json(journal.summary(args.day)))
    elif args.action=='export': print(_json({'rows':journal.export(args.day,args.output),'path':str(args.output)}))
    elif args.action=='test-notification':
        day=_day(_now())
        body=f'🧪 NIFTYFLOW TEST/PAPER — {day}. Notification path check only. NO TRADE. NO BROKER ORDER.'
        if not args.send:
            print(_json({'status':'DRY_RUN','message':body,'network_used':False}))
        else:
            token,chat=os.getenv('NIFTYFLOW_PAPER_BOT_TOKEN'),os.getenv('NIFTYFLOW_PAPER_CHAT_ID')
            if not token or not chat: raise SystemExit('NO_GO_NOTIFICATION_NOT_READY')
            journal.enqueue_notice(day,'TEST',body)
            worker=PaperCoordinator(journal,lambda:{},lambda _m,_p:(None,'TEST_ONLY'),
                                    sender=telegram_sender(token,chat),alerts_enabled=True)
            worker.send_pending(f'TEST:{day}')
            with journal.connect() as db:
                row=db.execute('SELECT state,last_error FROM outbox WHERE intent_id=?',(f'TEST:{day}',)).fetchone()
            print(_json({'status':row['state'],'reason':row['last_error'],'intent_id':f'TEST:{day}'}))
    else:
        print(_json(journal.manual(args.plan_id,args.action,at_ms=args.at_ms,
                                   premium=getattr(args,'premium',None),quantity=getattr(args,'quantity',None),
                                   reason=getattr(args,'reason',None),notes=getattr(args,'notes',''))))


if __name__=='__main__': main()
