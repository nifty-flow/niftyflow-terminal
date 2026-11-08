"""Detached row-evidence adapter; no production integration or source certification.

The receipt reviewer supplies mapping, not identity/tick authority or mask PASS.
Caller pins immutable masks and independently verified contract evidence. Public
output omits all prices, signed responses and excursions. No controls/matching.
"""
from collections import Counter
from copy import deepcopy
from backend.engine import OrderBookEngine
from .displayed_liquidity_rejection import DisplayedLiquidityLedger, CHECKS


class SourceQualificationAdapter:
    def __init__(self, identity, *, mask_intervals, mask_reference,
                 contract_reference=None, tick_size=.05, retention_profile=None, census_directory=None):
        self.identity = [str(identity[0]), identity[1]]
        self.masks = tuple(mask_intervals)
        self.mask_reference = mask_reference
        self.contract_reference = contract_reference
        if retention_profile is None:
            self.ledger = DisplayedLiquidityLedger(self.identity, tick_size=tick_size)
        else:
            from .streaming_census import PROFILE, StreamingDisplayedLiquidityLedger
            if retention_profile != PROFILE or census_directory is None:
                raise ValueError('Explicit census profile and directory required')
            self.ledger = StreamingDisplayedLiquidityLedger(self.identity, tick_size=tick_size, directory=census_directory)
        self.book = OrderBookEngine(int(identity[0]))
        self.generation = None
        self.origin = None
        self.previous_ns = -1
        self.sequence = 0
        self.records = []
        self.counts = Counter()

    def observe(self, event, *, ordering_known=True):
        """Event: ns,kind,payload,identity,generation,mapped,reference,ordinal.

        reference must point to immutable row/receipt spans, not arbitrary caller
        optimism. contract_reference is an independently reviewed sidecar hash;
        absent authority makes identity UNKNOWN even with receipt MAPPED.
        """
        if self.ledger.finalized:
            raise ValueError('Adapter terminated at the ledger resource bound')
        ns, kind = event['ns'], event['kind']
        self.sequence += 1
        checks = {k:'PASS' for k in CHECKS}
        reasons = []
        if not self.contract_reference:
            checks['identity'] = 'UNKNOWN'; reasons.append('CONTRACT_PROVENANCE_UNKNOWN')
        if event['identity'] != self.identity:
            checks['identity'] = 'FAIL'; reasons.append('IDENTITY_MISMATCH')
        if not event.get('mapped') or not event.get('reference') or not event.get('generation'):
            checks['source_admission_loss'] = 'UNKNOWN'; reasons.append('ROW_MAPPING_UNKNOWN')
        if not ordering_known or ns < self.previous_ns:
            checks['original_order'] = 'UNKNOWN'; reasons.append('ORDER_UNKNOWN')
        # Account for every crossed half-open mask, even with no row inside it.
        # A first observation has no earlier analytical history to invalidate.
        exclusion_start = min((a for a,b in self.masks if a < b and
            ((self.previous_ns >= 0 and self.previous_ns < a <= ns) or
             (self.previous_ns < 0 and a <= ns < b))), default=None)
        self.previous_ns = max(ns, self.previous_ns)
        if any(a <= ns < b for a,b in self.masks):
            checks['gap_recovery'] = 'FAIL'; reasons.append('ORIGINAL_MASK')
        if exclusion_start is not None:
            self.book = OrderBookEngine(int(self.identity[0]))
        active = self.ledger.active and exclusion_start is None
        gen = event.get('generation')
        if self.generation != gen:
            if self.ledger.active:
                checks['state_lineage']='UNKNOWN'; reasons.append('GENERATION_BOUNDARY')
            self.book = OrderBookEngine(int(self.identity[0]))
            self.generation = gen
        if not active and (kind!='bid' or not self.contract_reference):
            checks['state_lineage']='UNKNOWN'; reasons.append('AWAIT_FRESH_BID_ORIGIN')
        try:
            if kind in ('bid','ask'):
                rows = event['payload']
                if len(rows) != 200 or [r.get('level') for r in rows] != list(range(1,201)):
                    raise ValueError('NATIVE_ROW_STRUCTURE')
                prices = [r['price'] for r in rows if r['price']>0]
                if prices != sorted(prices, reverse=kind=='bid'):
                    raise ValueError('SIDE_ORDER')
                self.book.apply_side(kind, rows, ns/1e6)
                if kind=='ask' and (self.book.best_bid is None or self.book.best_ask is None or
                                   self.book.best_bid >= self.book.best_ask):
                    raise ValueError('LOCKED_OR_CROSSED')
        except (ValueError, TypeError, KeyError):
            checks['depth_integrity']='FAIL'; reasons.append('INVALID_NATIVE_PAIR_OR_ROW')
        status = 'FAIL' if 'FAIL' in checks.values() else 'UNKNOWN' if 'UNKNOWN' in checks.values() else 'PASS'
        initialize = status=='PASS' and not active and kind=='bid'
        if initialize:
            self.origin = ns
        evidence = dict(status=status, reference=event.get('reference',''),
            identity=event['identity'], source_generation=gen,
            delivery_generation='offline:'+str(gen), start_ns=self.origin or ns,
            end_ns=ns, checks=checks, state_origin_known=initialize)
        self.ledger.observe((ns,self.sequence),kind,event['payload'],evidence,
                            initialize=initialize, exclusion_start_ns=exclusion_start)
        # The ledger additionally enforces native pairing, freshness, generations,
        # bar lineage and retroactive pending-BID taint. Its outcome is authoritative.
        self.records.append(dict(ns=ns,kind=kind,ordinal=event['ordinal'],
            reference=event.get('reference'),source_generation=gen,checks=checks,
            admission=status,reasons=reasons,backing=dict(row=event.get('reference'),
                masks=self.mask_reference,contract=self.contract_reference),
                locations=deepcopy(event.get('locations',[]))))
        self.counts[status]+=1
        if getattr(self.ledger, '_streaming_retention', False):
            try:
                self.ledger.census.append('source', self.records)
                self.records.clear()
            except Exception:
                self.ledger.failure='SOURCE_CENSUS_FAILURE'
                self.ledger.finalized=True
                if not self.ledger.census.closed:
                    self.ledger.census.finish(False,self.ledger.failure)
                raise

    def finish(self):
        result = self.ledger.finish()
        if getattr(self.ledger, '_streaming_retention', False):
            return result
        # Never serialize ledger price/bar/return fields, even in diagnostics.
        attempts=[]
        for a in result['attempts']:
            attempts.append({k:deepcopy(a[k]) for k in ('id','epoch','identity','generations',
                'start_ns','birth_ns','end_ns','side','direction','decision','qualification',
                'reasons','tests','second_order','confirmation_ns','confirmation_order',
                'dependence_cluster')})
            attempts[-1]['responses']={h:{k:r[k] for k in ('status','reason','observed_ns') if k in r}
                                      for h,r in a['responses'].items()}
        qualified=[a for a in attempts if a['qualification']=='QUALIFIED' and
                   a['decision']=='CONFIRMED' and a['responses'].get('120',{}).get('status')=='QUALIFIED']
        return dict(result='QUALIFIED_ATTEMPT_FOUND' if qualified else
            'INSUFFICIENT_SOURCE_EVIDENCE' if self.counts['UNKNOWN'] else 'NO_QUALIFIED_ATTEMPT',
            earliest=min(qualified,key=lambda a:(a['confirmation_ns'],a['id'])) if qualified else None,
            attempts=attempts,source_records=self.records,ledger_evidence=result['evidence'],
            summary=result['summary'],admission_counts=dict(self.counts),response_magnitudes='SEALED_NOT_SERIALIZED')
