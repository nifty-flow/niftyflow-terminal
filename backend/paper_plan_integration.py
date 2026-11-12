"""Optional decision-time planning. Explicit reviewed inputs; no feed discovery."""
from collections import OrderedDict
from collections.abc import Mapping
from copy import deepcopy
from datetime import date
import hashlib
import json
import threading
from pathlib import Path

from .paper_contract import BINDING_SCHEMA, validate_paper_contract
from .paper_plan import calculate_paper_plan
from .paper_plan import SCHEMA as PLAN_SCHEMA, COST_SCHEMA

BUNDLE_SCHEMA = 'NIFTYFlow-ReviewedPaperEvidence-V1'
OBSERVATION_SCHEMA = 'NIFTYFlow-PaperObservation-V1'
PLANNING_POLICY = 'PaperPlan-V1-StructuralTargets-Costs-V1-TwoTranches-1-1'


class PaperPlanIntegration:
    """Load once before callbacks; retain at most 256 detached signal results.

    The operator supplies independently reviewed references, not self-attestation.
    No runtime file writes, reloads, network requests or Signal Engine mutation.
    """
    def __init__(self, evidence_path=None):
        self._bundle = None
        self.bundle_sha256 = None
        self.input_error = 'REVIEWED_EVIDENCE_UNAVAILABLE'
        self._results = OrderedDict()
        self._observations = OrderedDict()
        self._lock = threading.RLock()
        if evidence_path is not None:
            try:
                raw = Path(evidence_path).read_bytes()
                bundle = json.loads(raw)
                if (not isinstance(bundle, dict) or bundle.get('schema_version') != BUNDLE_SCHEMA or
                    not isinstance(bundle.get('contracts'), list) or
                    not all(isinstance(row, dict) for row in bundle['contracts']) or
                    not isinstance(bundle.get('authoritative_records'), list)):
                    raise ValueError('bundle schema')
                self._bundle = bundle
                self.bundle_sha256 = hashlib.sha256(raw).hexdigest()
                self.input_error = None
            except (OSError, ValueError, TypeError):
                # Never expose paths, raw evidence or exception contents.
                self.input_error = 'REVIEWED_EVIDENCE_INVALID'

    def observations(self):
        """In-memory observations only; not a replay delivery/as-of API."""
        with self._lock:
            return deepcopy(list(self._results.values()))

    def compatibility(self):
        cost = (self._bundle or {}).get('reviewed_cost_policy')
        return dict(observation_schema=OBSERVATION_SCHEMA, plan_schema=PLAN_SCHEMA,
            planning_policy=PLANNING_POLICY, cost_schema=COST_SCHEMA,
            reviewed_cost_policy_id=cost.get('policy_id') if isinstance(cost, Mapping) else None,
            reviewed_evidence_sha256=self.bundle_sha256, input_error=self.input_error)

    def fork(self):
        """Pin loaded evidence for a new replay without sharing observations."""
        other = PaperPlanIntegration()
        other._bundle = deepcopy(self._bundle)
        other.bundle_sha256, other.input_error = self.bundle_sha256, self.input_error
        return other

    def signal_observations(self, as_of_ms):
        """Detached retained observations available by the caller's clock."""
        with self._lock:
            return deepcopy([o for o in self._observations.values()
                             if o['timestamp_ms'] <= int(as_of_ms)])

    def restore_observations(self, rows):
        """Retain journaled signal-time envelopes without recalculating plans."""
        with self._lock:
            for row in rows:
                sid = row['signal_id']
                if sid in self._observations:
                    continue
                self._observations[sid] = deepcopy(row)
                self._results[sid] = deepcopy(row['paper_plan'])
                if len(self._results) > 256:
                    self._results.popitem(last=False)
                    self._observations.popitem(last=False)

    def discard_unpersisted(self, signal_id):
        """Hide a live observation when its journal write did not commit."""
        with self._lock:
            self._observations.pop(signal_id, None)
            self._results.pop(signal_id, None)

    def on_signal(self, signal, snapshot, observed):
        with self._lock:
            return self._on_signal(signal, snapshot, observed)

    def _on_signal(self, signal, snapshot, observed):
        if signal.get('status') != 'PAPER_SIGNAL':
            return
        sid = signal.get('signal_id')
        if sid in self._results:
            return
        validation = None
        reason = self.input_error
        try:
            if reason is None:
                if (not isinstance(observed, Mapping) or
                    type(observed.get('exchange_segment')) is not int or
                    observed.get('exchange_segment') != 2 or
                    type(observed.get('security_id')) not in (str, int) or
                    not str(observed.get('security_id')).isascii() or
                    not str(observed.get('security_id')).isdigit() or
                    str(observed.get('security_id')).startswith('0')):
                    reason = 'OBSERVED_FUTURES_IDENTITY_INVALID'
                else:
                    day = date.fromisoformat(signal['session_date'])
                    matches = []
                    for record in self._bundle['contracts']:
                        if (str(record.get('security_id')) == str(observed['security_id']) and
                            record.get('exchange_segment') == observed['exchange_segment'] and
                            date.fromisoformat(record['effective_from']) <= day <= date.fromisoformat(record['effective_to'])):
                            matches.append(record)
                    if len(matches) != 1:
                        reason = 'REVIEWED_CONTRACT_MISSING' if not matches else 'REVIEWED_CONTRACT_AMBIGUOUS'
                    else:
                        metadata = matches[0]
                        binding = dict(schema_version=BINDING_SCHEMA, signal_id=sid,
                            observed_at_ms=signal['timestamp_ms'], session_date=signal['session_date'],
                            security_id=observed['security_id'], exchange_segment=observed['exchange_segment'],
                            **{k:metadata.get(k) for k in ('underlying', 'instrument_type', 'expiry')})
                        validation = validate_paper_contract(metadata, signal_context=signal,
                            observed_instrument=binding, authoritative_records=self._bundle['authoritative_records'])
            result = calculate_paper_plan(validation, signal, snapshot,
                reviewed_cost_policy=(self._bundle or {}).get('reviewed_cost_policy'))
            if reason:
                result['reasons'] = [reason]
            elif validation['status'] != 'VERIFIED':
                result['reasons'] = validation['reasons']
        except Exception:
            # An optional plan must never suppress an original paper observation
            # or its journal. Keep diagnostics explicit without leaking inputs.
            result = calculate_paper_plan(None, signal, snapshot)
            result['reasons'] = ['PAPER_PLAN_INTEGRATION_ERROR']
        result['reviewed_evidence_sha256'] = self.bundle_sha256
        self._results[sid] = deepcopy(result)
        observation = dict(type='paper_observation', schema_version=OBSERVATION_SCHEMA,
            signal_id=sid, timestamp_ms=signal['timestamp_ms'],
            signal_context=deepcopy(signal), paper_plan=deepcopy(result))
        self._observations[sid] = observation
        if len(self._results) > 256:
            self._results.popitem(last=False)
            self._observations.popitem(last=False)
        return deepcopy(observation)


def evaluate_signal(signal_engine, snapshot, observed, plans, *, on_observation=None):
    """One Signal call, then optional calculation on the identical snapshot."""
    signal = signal_engine.on_market_state(snapshot)
    observation = plans.on_signal(signal, snapshot, observed)
    if observation is not None and on_observation is not None:
        on_observation(observation)
    return signal
