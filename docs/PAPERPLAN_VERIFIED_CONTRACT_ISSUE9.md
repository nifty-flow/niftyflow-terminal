# Issue #9: explicit verified futures-contract prerequisite

This is an offline input/validation boundary only. It does not calculate a trade
plan, modify Signal V1/MarketState, acquire metadata, or wire collector/IPC data.
The versioned pure function is `backend.paper_contract.validate_paper_contract`.

## Three explicit inputs and a trust boundary

1. `metadata`: candidate specifications with schema
   `NIFTYFlow-FuturesContract-V1`:
   - `security_id`: positive canonical decimal ID (string or integer).
   - `exchange_segment`: integer **2**, the existing Dhan NSE F&O transport code.
   - `underlying`: `NIFTY`; `instrument_type`: `FUTIDX`.
   - `expiry`, `effective_from`, `effective_to`: canonical YYYY-MM-DD dates.
   - `exchange_tick_size`: positive finite decimal, preferably a decimal string;
     `lot_size`: positive integer, with no default or float coercion.
   - `source_name`: `NSE` or `DHAN_INSTRUMENT_MASTER`; `source_date`.
   - `provenance`: source `reference`, lowercase 64-character `sha256`, and
     positive integer `available_at_ms` evidenced for that source.
2. `signal_context`: the unchanged original Signal V1 PAPER_SIGNAL envelope.
3. `observed_instrument`: `NIFTYFlow-SignalInstrument-V1`, containing the actual
   observed security ID/segment, underlying/type/expiry and the exact signal ID,
   observation timestamp and session date. This explicit binding is necessary
   because Signal V1 itself does not carry contract identity.

The keyword `authoritative_records` supplies separately reviewed normalized
reference records using the same contract schema. Its default is empty, which
rejects verification. A matching source name, source date and complete provenance
must identify exactly one reference; every normalized specification must match.
Invalid or ambiguous supplied references fail closed. A candidate's `verified`
flag is ignored. A syntactically valid hash alone establishes no authority.

**Trust is supplied by the caller, not discovered by this function.** The caller
must independently review the dated source and checksum, the extracted tick/lot
and expiry, and its link to the observed Dhan security ID. NSE specifications do
not by themselves prove a broker-specific ID. Where separate identity and
specification sources are needed, the reviewed reference should identify/hash
the retained evidence bundle. Do not put the candidate itself into the trusted
reference list merely to get VERIFIED. The function performs no document fetching,
PDF extraction, signature verification, or automatic authenticity claim. No actual
reference records, market archives, credentials or external source files are added.
All test references are fictional synthetic fixtures, not usable contract specs.

## Date, precision and rejection semantics

Validation derives the IST session from the original signal observation time;
it must equal the envelope and binding session. It never uses wall-clock today.
The effective range is inclusive and cannot run past contract expiry. A session
after expiry is rejected. Expiry day is valid for metadata verification itself;
PaperPlan's proposed expiry-day trading exclusion remains a separate future rule.
This validator does not establish exchange-session/calendar eligibility.

Source availability must not precede its stated source date or occur after the
signal observation. Thus a same-day document published after the signal cannot
silently enter historical evidence. `available_at_ms` is evidenced source
availability, not the date a researcher happened to review an older document.
If the time is unknown, do not invent it; verification must remain unavailable.

Exchange ticks are parsed exactly as decimals, compared without context rounding,
and emitted as canonical decimal strings. This input never reads or changes
analytical engine tick settings. A verified exchange tick of 0.10 does not alter
an engine's existing 0.05 configuration, distances or classifications.

The result is `NIFTYFlow-ContractValidation-V1`, with `status`, ordered unique
`reasons`, `signal_id`, `session_date`, and `contract`. Rejection always returns
`contract=null`. Valid data returns a detached normalized contract copy.
Examples of explicit reasons include `METADATA_MISSING`, `LOT_SIZE_INVALID`,
`EXCHANGE_TICK_SIZE_INVALID`, `EFFECTIVE_DATES_INVALID`, `CONTRACT_EXPIRED`,
`METADATA_NOT_EFFECTIVE_FOR_SESSION`, `SOURCE_NOT_AVAILABLE_AT_SIGNAL`,
`SIGNAL_INSTRUMENT_BINDING_INVALID`, field-specific identity/reference mismatches,
`UNVERIFIED_PROVENANCE` and `AMBIGUOUS_AUTHORITATIVE_REFERENCE`.
Structural input errors return immediately; independent identity/date/reference
checks accumulate reasons once a complete candidate can be parsed. No raw source
contents or unrecognized extra fields are copied to output.

## Later integration, deliberately not implemented

The smallest integration point is a PaperPlan caller **after** the existing
`SignalEngineV1.on_market_state` returns PAPER_SIGNAL. Supply the independently
captured signal-bound instrument identity and dated reviewed reference, validate,
then pass only a VERIFIED contract to a separately approved calculation function.
An offline caller can do this explicitly today; no live runtime invokes it yet.

Live supply will need the already-checked depth/futures IPC identity captured at
the same observation boundary and a reviewed identity-to-expiry/spec mapping.
Historical supply needs the recorded stream identity plus metadata valid for
that historical date. Current masters, environment tick settings and inferred lot
sizes are not substitutes. Neither wiring is added here. No Signal retry,
cooldown, journal event type, cache policy or replay output changes are made.

## Verification

Focused command:

```text
.venv-unified/Scripts/python.exe -m pytest -q tests/paper_contract_test.py tests/phase8_signal_engine_test.py tests/phase7_setup_engine_test.py tests/event_availability_test.py tests/replay_receive_order_test.py
```

Result: **140 passed in 4.18 s**. Coverage includes valid NSE/Dhan reference inputs,
wrong IDs/segments/underlying/type/expiry, missing/invalid lot and tick, exact
decimal precision, inclusive/invalid/expired effective ranges, stale and future
metadata, same-day publication after signal, missing/self-attested/ambiguous
provenance, borrowed signal bindings, deterministic detached output and unchanged
Signal history/journal deduplication. Existing Signal/Setup, causal event and
receive-order regressions pass.

`python -m compileall -q backend`: PASS. All eight existing JavaScript suites:
PASS. Tests use temporary journal paths only. No production or historical files
were accessed/changed. This does not verify any real contract, live integration,
trade plan, fill or research profitability. Keep the PR Draft; no merge/deployment.
