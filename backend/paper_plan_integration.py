"""Optional decision-time planning. Explicit reviewed inputs; no feed discovery."""
from collections import OrderedDict
from collections.abc import Mapping
from copy import deepcopy
from datetime import date
import hashlib
import json
from pathlib import Path

from .paper_contract import BINDING_SCHEMA, validate_paper_contract
from .paper_plan import calculate_paper_plan

BUNDLE_SCHEMA = 'NIFTYFlow-ReviewedPaperEvidence-V1'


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
        return deepcopy(list(self._results.values()))

    def on_signal(self, signal, snapshot, observed):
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
        if len(self._results) > 256:
            self._results.popitem(last=False)


def evaluate_signal(signal_engine, snapshot, observed, plans):
    """One Signal call, then optional calculation on the identical snapshot."""
    signal = signal_engine.on_market_state(snapshot)
    plans.on_signal(signal, snapshot, observed)
    return signal
