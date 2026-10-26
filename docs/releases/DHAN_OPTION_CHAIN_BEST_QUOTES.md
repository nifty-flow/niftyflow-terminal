# Dhan option-chain best-quote normalization — 26 October 2026

Source-only fix: `normalize_option_chain` now reads the documented flat
`top_bid_price`, `top_bid_quantity`, `top_ask_price`, and `top_ask_quantity`
from each `ce`/`pe` leg. The previous nested `top` lookups silently produced
null derived quotes for Dhan's documented response shape.

Reference: [Dhan v2 option-chain response and field definitions](https://dhanhq.co/docs/v2/option-chain/).
The checked-in fixture uses synthetic values in that structure, not captured
market data. Existing `safe_float`/`safe_int` conversions remain: missing, null,
empty and invalid fields yield `None`; explicit zeros remain zeros. There is no
fallback to nested quotes, LTP, the other leg, or another observation.

## Compatibility and boundaries

The eight existing output column names/order and the remaining row contract are
unchanged. There is no API, declared schema, writer, timestamp, depth/futures,
cadence, thread or strategy change. `raw_payload` still receives
`json_safe(strike_data)` without dropping or renaming fields. The unchanged
baseline Parquet golden remains the schema/value regression for missing quotes.

The existing writer infers physical Arrow types through pandas, rather than
enforcing a fixed schema. An all-null quote column can therefore be Arrow `null`
in old parts and numeric in newly populated parts. Mixed numeric/null quantity
columns follow existing pandas promotion to double. This is a consequence of
recording the corrected values, not a new schema policy. Consumers combining
parts must reconcile those inferred types; no historical migration is performed.
Arrow also unifies nested raw struct keys within a part, representing missing
keys as null. Explicit null versus absent-key provenance may not survive that
existing storage behavior, but no quote value should be manufactured.

## Historical recovery feasibility (inspection only)

Source inspection shows the collector already retains the whole strike-level
dictionary in `raw_payload`, including the flat CE/PE fields that the erroneous
normalizer ignored. The writer persists these JSON-compatible dictionaries as
Arrow structs. A temporary synthetic legacy-style Parquet test verifies that
all eight flat values survive even when the eight derived columns are null.

A separately authorized derived-data recovery is therefore technically feasible
**where retained raw fields are populated**: extract the corresponding flat
field from each recorded leg using the same conversions, retaining that row's
market, expiry, strike and receive time. It need not fetch new data or infer
historical quotes. A separate output should retain source-file/row provenance
and distinguish original derived values from recovered values. Reconcile
null/numeric physical schemas explicitly when reading multiple parts.

No real archives were opened, so historical coverage, actual stored raw types,
and recoverable counts remain unverified. Missing/null raw values cannot be
recovered from these rows. The row payload contains the strike dictionary,
not the entire HTTP envelope. No recovery command, dataset rewrite, deployment
or production access was executed.

## Verification

On Windows, use the existing `.venv-unified` environment with the pinned SDK.
The system Python run failed the pre-existing SDK artifact guard (88 passed,
1 failed); the guard was preserved. The option-chain AST fingerprint was updated
for this intentional fix; depth/market fingerprints remain unchanged.

Commands and final results are recorded in the Draft PR. No benchmark or strategy
performance claim is made. The current checkpoint's claims that PRs #32/#33 are
Draft and #38 is unmerged are stale: GitHub inspection for this fix found all
three merged, a clean `main` at `e6503c7`, and no open PRs before this branch.
No architecture or phase-scope change is implied.
