"""Detached displayed-liquidity research, never MarketState/Setup qualification.

Caller supplies independently reviewed source/mask evidence for every observation.
PASS is a trust input, not inferred from adjacency or receipt MAPPED. No archive
reader, flow ingestion, execution model, study controls or production integration.
"""
from collections import Counter
from copy import deepcopy
from datetime import datetime
import math

from backend.engine import OrderBookEngine, IST
from backend.liquidity_zone_engine import LiquidityZoneEngineV1
from backend.execution_context_engine import ExecutionContextEngineV1
from .absorption_reclaim import first_close_decision

SPEC = 'DISPLAYED_LIQUIDITY_REJECTION_V1'
SPEC_SHA256 = '69ff01528c72dda5e41dfb5d7759591d52d8263cfdc5b090191546b19c2a5452'
HORIZONS = (30, 120, 300)
CHECKS = ('identity', 'original_order', 'source_admission_loss', 'depth_integrity',
          'freshness', 'gap_recovery', 'state_lineage', 'delivery_continuity')


class DisplayedLiquidityLedger:
    """One bounded session; original orders are (receive_ns, local ordinal).

    evidence requires status PASS, reference, start_ns/end_ns, identity [ID,2],
    source_generation, delivery_generation, explicit PASS for every CHECKS key,
    and state_origin_known=True at init. Masks must be evaluated by the caller
    using unchanged Issue5/34 policy; an aggregate PASS alone is insufficient.
    end_ns is an inclusive reviewed watermark, not future outcome knowledge.
    Mask FAIL is REJECTED; missing proof is UNKNOWN. Reinitialization after any
    interruption is explicit. Output is detached and cannot certify its inputs.
    """
    def __init__(self, identity, *, tick_size=.05, max_observations=100_000, max_attempts=10_000):
        if (not isinstance(identity, (tuple, list)) or len(identity) != 2 or
                not str(identity[0]).isdigit() or identity[1] != 2 or
                not math.isfinite(tick_size) or tick_size <= 0):
            raise ValueError('Known futures identity and tick size required')
        self.identity = [str(identity[0]), 2]
        self.tick_size = tick_size
        self.limit = max_observations
        self.attempt_limit = max_attempts
        self.orders = None
        self.epoch = 0
        self.active = False
        self.attempts = []
        self.evidence = []
        self.observations = 0
        self.finalized = False
        self.blocked_until_ns = 0
        self.pending_bid_ns = None

    def _initialize(self, ns, e):
        self.epoch += 1
        self.origin = ns
        self.generation = (e['source_generation'], e['delivery_generation'])
        self.day = datetime.fromtimestamp(ns/1e9, IST).date()
        self.book = OrderBookEngine(int(self.identity[0]))
        # Config is local to the research instance; production defaults untouched.
        from backend.liquidity_zone_engine import LiquidityZoneEngineConfig
        self.zones = LiquidityZoneEngineV1(LiquidityZoneEngineConfig(tick_size=self.tick_size))
        self.bars = ExecutionContextEngineV1()
        self.seen = set()
        self.last = {}
        self.last_bar = None
        self.active = True

    @staticmethod
    def _live(a):
        return a['decision'] in ('WARMING_UP', 'TESTING', 'PENDING')

    def _interrupt(self, ns, reason, status='UNKNOWN', begin=None):
        begin = ns if begin is None else begin
        # The book engine clears its pending side on invalid counterparts. Keep
        # our original evidence boundary until the whole pair validates instead.
        if self.pending_bid_ns is not None:
            begin = min(begin, self.pending_bid_ns)
        for a in self.attempts:
            ongoing = self._live(a) or (a['decision'] == 'CONFIRMED' and
                (a['reference'] is None or any(r['status']=='OBSERVED' for r in a['responses'].values())))
            if a['end_ns'] < begin and not ongoing:
                continue
            if self._live(a):
                a.update(decision='CANCELLED', qualification=status)
                a['reasons'].append(reason)
            for r in a['responses'].values():
                if r['status'] == 'OBSERVED':
                    r.update(status='UNKNOWN', reason=reason)
                elif r.get('observed_ns', -1) >= begin:
                    r.update(status='UNKNOWN', reason=reason, signed_change=None, mfe=None, mae=None)
            if a['confirmation_ns'] is not None and a['confirmation_ns'] >= begin:
                a['qualification'] = status
                a['reasons'].append(reason)
        self.active = False
        self.pending_bid_ns = None
        self.evidence.append(dict(at_ns=ns, start_ns=begin, status=status, reason=reason))

    def _check_freshness(self, ns):
        for stream, threshold in (('book', 1_500_000_000), ('price', 2_500_000_000)):
            prior = self.last.get(stream, self.origin)
            if ns-prior > threshold:
                if ns-prior > 5_000_000_000:
                    self.blocked_until_ns = ns+30_000_000_000
                self._interrupt(ns, 'FRESHNESS:'+stream,
                                begin=prior-30_000_000_000 if ns-prior > 5_000_000_000 else prior+threshold)
                return True
        return False

    def observe(self, order, kind, payload, evidence=None, *, initialize=False,
                exclusion_start_ns=None):
        """Accept native side rows or futures {'price': finite positive number}.

        Unknown extra payload fields (including LTQ/AMT) are never consumed.
        Caller must not reuse delivery generations across lost terminal messages.
        A crossed immutable mask is applied before this observation and before
        streaming drainage. Its original boundary may precede this timestamp.
        """
        if self.finalized:
            raise ValueError('Ledger is finalized')
        # Charge every call, including malformed and rejected-order input. One
        # terminal overflow record is allowed; subsequent calls cannot append.
        self.observations += 1
        if self.observations > self.limit:
            self._interrupt(self.orders[0] if self.orders else 0, 'RESOURCE_LIMIT')
            self.finalized = True
            return
        if (not isinstance(order, (tuple, list)) or len(order) != 2 or
                any(type(x) is not int for x in order) or order[0] <= 0):
            raise ValueError('Integer original (ns, ordinal) required')
        order = tuple(order)
        ns = order[0]
        if kind not in ('bid', 'ask', 'price'):
            raise ValueError('Only native depth sides and price observations accepted')
        if self.orders is not None and order <= self.orders:
            self._interrupt(max(ns, self.orders[0]), 'SOURCE_ORDER', 'REJECTED')
            return
        self.orders = order
        if exclusion_start_ns is not None:
            if type(exclusion_start_ns) is not int or not 0 < exclusion_start_ns <= ns:
                raise ValueError('Original exclusion boundary required')
            # Do not let a mask reset hide the existing gap backdating/quarantine.
            if self.active:
                self._check_freshness(ns)
            self._interrupt(ns, 'ORIGINAL_MASK', 'REJECTED', begin=exclusion_start_ns)
        e = evidence if isinstance(evidence, dict) else {}
        checks = e.get('checks') if isinstance(e.get('checks'), dict) else {}
        valid = (e.get('status') == 'PASS' and isinstance(e.get('reference'), str) and
                 bool(e['reference'].strip()) and e.get('identity') == self.identity and
                 type(e.get('start_ns')) is int and type(e.get('end_ns')) is int and
                 e['start_ns'] <= (self.origin if self.active else ns) and e['end_ns'] >= ns and
                 all(checks.get(k) == 'PASS' for k in CHECKS) and
                 all(isinstance(e.get(k), str) and e[k].strip() for k in
                     ('source_generation', 'delivery_generation')))
        if not valid:
            failed = e.get('status') == 'FAIL' or 'FAIL' in checks.values()
            self._interrupt(ns, 'SOURCE_EVIDENCE', 'REJECTED' if failed else 'UNKNOWN')
            return
        if self.active and (self.generation != (e['source_generation'], e['delivery_generation']) or
                            datetime.fromtimestamp(ns/1e9, IST).date() != self.day):
            self._interrupt(ns, 'GENERATION_OR_SESSION')
            return
        if not self.active:
            if ns < self.blocked_until_ns:
                self.evidence.append(dict(at_ns=ns, status='UNKNOWN', reason='GAP_QUARANTINE'))
                return
            if not initialize or e.get('state_origin_known') is not True:
                self.evidence.append(dict(at_ns=ns, status='UNKNOWN', reason='INITIALIZATION_UNKNOWN'))
                return
            self._initialize(ns, e)
        if self._check_freshness(ns):
            return
        self.evidence.append(dict(at_ns=ns, status='QUALIFIED', reference=e['reference'],
                                  epoch=self.epoch, generations=list(self.generation)))
        try:
            if kind in ('bid', 'ask'):
                rows = payload
                if len(rows) != 200:
                    raise ValueError('Full 200-row side required')
                positive = [float(r['price']) for r in rows if float(r['price']) > 0]
                if positive != sorted(positive, reverse=kind == 'bid'):
                    raise ValueError('SIDE_ORDER')
                self.book.apply_side(kind, rows, ns/1e6)
                if kind == 'bid':
                    self.pending_bid_ns = ns
                if kind == 'ask':
                    book = self.book.normalized_book()
                    if not book or book['best_bid'] >= book['best_ask']:
                        raise ValueError('LOCKED_OR_CROSSED')
                    self.pending_bid_ns = None
                    self.last['book'] = ns
                    self.zones.on_book(book, replay_order=(ns, 0, order[1]))
                    self._zones(ns)
            else:
                price = payload.get('price')
                if isinstance(price, bool) or not isinstance(price, (int, float)) or not math.isfinite(price) or price <= 0:
                    raise ValueError('PRICE_INVALID')
                self.last['price'] = ns
                # Publication occurs on this callback, BEFORE this price can
                # supply a new visit or become a post-confirmation reference.
                context = self.bars.on_market_state({'timestamp_ms': ns//1_000_000, 'futures': price},
                                                     replay_order=(ns, 0, order[1]))
                bar = context.get('last_completed_bar')
                if bar and bar['start_ts_ms'] != self.last_bar:
                    self.last_bar = bar['start_ts_ms']
                    self._close(order, bar)
                self.zones.on_price({'timestamp_ms': ns/1e6, 'ltp': price})
                self._zones(ns)
                self._prices(order, price)
        except (ValueError, TypeError, KeyError, OverflowError) as exc:
            self._interrupt(ns, 'INVALID_OBSERVATION:'+str(exc), 'REJECTED')

    def _zones(self, ns):
        for z in sorted(self.zones.zones.values(), key=lambda z: (z.side, z.price, z.zone_id)):
            key = (self.epoch, z.zone_id)
            if key not in self.seen:
                if len(self.attempts) >= self.attempt_limit:
                    self._interrupt(ns, 'ATTEMPT_LIMIT')
                    self.finalized = True
                    return
                self.seen.add(key)
                self.attempts.append(dict(id=f'{self.epoch}:{z.zone_id}', zone_id=z.zone_id,
                    epoch=self.epoch, identity=list(self.identity), generations=list(self.generation),
                    start_ns=self.origin, birth_ns=int(z.first_seen_ts_ms*1e6), end_ns=ns,
                    side=z.side, sign=1 if z.side == 'BID' else -1,
                    direction='LONG' if z.side == 'BID' else 'SHORT', boundary=z.price,
                    decision='WARMING_UP', qualification='OBSERVED', reasons=[], tests=[], inside=False,
                    persistence_ms=0, books=0, score=0, eligible=False, second_order=None, confirmation_ns=None,
                    confirmation_order=None, reference=None, responses={}, path_min=0, path_max=0))
            a = next((a for a in reversed(self.attempts) if a['id'] == f'{self.epoch}:{z.zone_id}'), None)
            if a is None and getattr(self, '_streaming_retention', False):
                continue  # Durable tombstone; this engine-visible ID cannot be reborn.
            if a is None:
                raise RuntimeError('Missing lifecycle record')
            if not self._live(a):
                continue
            a.update(end_ns=ns, persistence_ms=z.persistence_ms, books=z.observed_books, score=z.score)
            a['eligible'] = z.state == 'STRONG' and z.persistence_ms >= 30000 and z.observed_books >= 20
            if z.state in ('REMOVED', 'CROSSED'):
                a.update(decision='INVALIDATED', qualification='REJECTED')
                a['reasons'].append('ZONE_'+z.state)
            elif a['decision'] == 'WARMING_UP' and a['eligible']:
                a['decision'] = 'TESTING'

    def _close(self, order, bar):
        ns = order[0]
        for a in self.attempts:
            if a['epoch'] != self.epoch or a['decision'] != 'PENDING':
                continue
            expected = (a['second_order'][0]//60_000_000_000)*60000
            if bar['start_ts_ms'] != expected or bar['start_ts_ms']*1_000_000 < self.origin:
                a.update(decision='CANCELLED', qualification='UNKNOWN')
                a['reasons'].append('FIRST_BAR_INCOMPLETE_OR_MISSING')
                continue
            result = first_close_decision(a['sign'], a['boundary'], bar['close'],
                                          a['second_order'], bar['end_ts_ms']*1_000_000)
            a.update(decision='CONFIRMED' if result else 'FAILED', qualification='QUALIFIED',
                     confirmation_ns=ns, confirmation_order=list(order), end_ns=ns, bar=deepcopy(bar))
            if result:
                a['responses'] = {str(h): dict(status='OBSERVED', signed_change=None, mfe=None, mae=None) for h in HORIZONS}

    def _prices(self, order, price):
        ns = order[0]
        for a in self.attempts:
            if a['epoch'] != self.epoch:
                continue
            if self._live(a):
                a['end_ns'] = ns
            if a['decision'] in ('TESTING', 'PENDING'):
                inside = abs(price-a['boundary']) <= 1.5*self.tick_size + 1e-10
                if inside and not a['inside'] and a['decision'] == 'TESTING' and a['eligible']:
                    a['tests'].append(list(order))
                    if len(a['tests']) == 2:
                        a.update(decision='PENDING', second_order=list(order))
                a['inside'] = inside
            if a['decision'] == 'PENDING' and ns-a['second_order'][0] > 600_000_000_000:
                a.update(decision='EXPIRED', qualification='REJECTED')
                a['reasons'].append('CONFIRMATION_EXPIRED')
            if a['decision'] != 'CONFIRMED':
                continue
            if a['reference'] is None:
                if tuple(order) <= tuple(a['confirmation_order']):
                    continue
                a['reference'] = dict(order=list(order), price=price, execution='UNKNOWN')
                a['responses'] = {str(h): dict(status='OBSERVED', signed_change=None, mfe=None, mae=None) for h in HORIZONS}
            elapsed = ns-a['reference']['order'][0]
            change = a['sign']*(price-a['reference']['price'])
            a['path_min'] = min(a['path_min'], change)
            a['path_max'] = max(a['path_max'], change)
            if any(r['status'] == 'OBSERVED' for r in a['responses'].values()):
                a['end_ns'] = ns
            for h in HORIZONS:
                r = a['responses'][str(h)]
                if r['status'] != 'OBSERVED' or elapsed < h*1_000_000_000:
                    continue
                if elapsed > (h+10)*1_000_000_000:
                    r.update(status='UNKNOWN', reason='ENDPOINT_MISSING')
                else:
                    r.update(status='QUALIFIED', observed_ns=ns, signed_change=change,
                             mfe=a['path_max'], mae=a['path_min'])

    def finish(self):
        if self.active and self.book._pending_bid is not None:
            self._interrupt(self.orders[0], 'MISSING_ASK')
        for a in self.attempts:
            if self._live(a):
                a.update(decision='INCOMPLETE', qualification='UNKNOWN')
                a['reasons'].append('END_OF_INPUT')
            if a['decision'] == 'CONFIRMED' and a['reference'] is None:
                a['reasons'].append('REFERENCE_MISSING')
            for r in a['responses'].values():
                if r['status'] == 'OBSERVED':
                    r.update(status='UNKNOWN', reason='END_OF_INPUT')
        self.finalized = True
        return self.snapshot()

    def snapshot(self):
        rows = deepcopy(self.attempts)
        # Merge overlap by full required evidence origin, never by outcomes.
        end, cluster = -1, 0
        for a in sorted(rows, key=lambda a: (a['start_ns'], a['id'])):
            if a['start_ns'] > end:
                cluster += 1
            end = max(end, a['end_ns'])
            a['dependence_cluster'] = cluster
            a.pop('path_min')
            a.pop('path_max')
        return dict(spec=SPEC, spec_sha256=SPEC_SHA256, scope='DETACHED_DEPTH_PRICE_ONLY',
                    attempts=rows, evidence=deepcopy(self.evidence),
                    summary=dict(attempt_count=len(rows), decisions=dict(Counter(a['decision'] for a in rows)),
                        qualifications=dict(Counter(a['qualification'] for a in rows)),
                        response_availability={str(h): dict(Counter(a['responses'][str(h)]['status'] for a in rows
                            if str(h) in a['responses'])) for h in HORIZONS},
                        exclusions=dict(Counter(r for a in rows for r in a['reasons'])),
                        evidence_exclusions=dict(Counter(e['reason'] for e in self.evidence if 'reason' in e)),
                        qualified_evidence_windows=[dict(id=a['id'], start_ns=a['start_ns'],
                            end_ns=a['confirmation_ns']) for a in rows if a['qualification']=='QUALIFIED'
                            and a['confirmation_ns'] is not None]))
