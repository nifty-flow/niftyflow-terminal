# Detached source-qualification adapter — November3 engineering proof

`tools/research/source_qualification_adapter.py` translates immutable row mapping
and frozen mask evidence into the existing displayed-liquidity ledger interface.
It is offline-only; no production imports call it, and no collector, engine,
IPC, primary schema, strategy rule or frozen study is changed.

Events retain original ns/ordinal, native rows, observed identity and receipt
generation, content-addressed row references and file locations. A caller must
first reconcile actual parts with `collectors.source_receipt.review_receipt` and
independently pin the source/mask/contract sidecars. A boolean `mapped` or arbitrary
contract-reference string is **not** independent certification: the library is a
trust interface, and the caller's immutable artifacts/review are essential.
Missing contract reference remains UNKNOWN. The one real-data driver deliberately
does not invent it from the receipt's configured IDs or the resolver journal.

The adapter reuses OrderBookEngine for native row/pair checks, overlays original
half-open mask intervals, and passes generation/order failures through to the
corrected ledger. Exact cross-stream ties must be explicitly marked unresolved
unless source evidence orders them; no timestamp sorting may conceal reversals.
Only the ledger's restricted final qualification is authoritative; source-record
checks/admission are prefix evidence, not full window/response certification.
Every crossed mask start is applied before processing the next observation or
draining streaming records, including intervals containing no observations.
The earliest crossed boundary interrupts the old state; an unresolved BID may
backdate it further. Existing freshness backdating and recovery quarantine still
apply. Half-open mask ends permit fresh BID initialization, never inherited zone
state. Completed independent responses before the interruption remain unchanged.
Masks must be pinned before ingestion; late contradictory evidence fails closed
if it would revise already-finalized streaming records.
The output retains all row references and ledger rejections, but strips bar,
boundary/reference prices, signed response and excursion values. Source kind
`price` and aggregate price-observation counts are metadata, not response values.

No matching, control observer, cohort runner, volume/AMT features or fill model.
Original source masks, ledger caps, initialization and retroactive BID rules remain.
After the cap terminates the ledger, the adapter refuses further events.

## Recorded one-pass proof

Owner authorization recorded before implementation/pass:
`reports/generated/nov03-offline-qualification-proof-20261104/AUTHORIZATION.md`,
also recorded on Issue35. November3 is development-only and excluded from future
independent validation; no other date is released and the old block still FAILS.

Synthetic adapter/ledger tests pass. A single authorized chronological09:15–10:30
pass over receipt38f00420bb0a4889872975ca324d527b reconciled104 committed parts and
processed18,187 BID,18,187 ASK and5,402 price observations. No cross-stream exact
timestamp tie groups occurred. Native row spans crossing files are grouped by
original packet identity, with location hashes retained. Files and receipt match
before/after; no primary data was modified. The local driver reuses the existing
Parquet reader and receipt reviewer and the exact original exclusion ledger.

Result: **INSUFFICIENT_SOURCE_EVIDENCE**.1,261 observations were rejected under
mask/native constraints;40,515 were UNKNOWN. Missing independently reviewed
day-specific contract/tick provenance prevents qualified initialization throughout
the window. No attempt state was initialized; zero qualified attempts is **not**
an exhaustive count of market patterns. Observable attempt census is unavailable;
the entire unobservable interval and all41,776 input records are retained.

The result does not replace November3's87.096414s frozen-block exclusions, certify
its terminal IPC path, or turn receipt MAPPED into PASS. It demonstrates the
evidence gate, not a qualified market setup or predictive value. Supplying missing
evidence does not authorize another pass; any further real-data run needs separate
approval because this one-pass authorization has been consumed.

## Reproduction and limits

Run `python -B -m pytest -q tests/source_qualification_adapter_test.py` for synthetic
fixtures only. Existing ledger and receipt regression tests remain separate.
The local real-data driver/output/pins are retained under the report directory;
they are ignored and never contain primary archives in Git. `PASS_STARTED.json`
prevents accidental repeat execution. No real-data runner or path is activated by
importing this module or running CI. Review pinned evidence before using the API
for any other date; it is not a general archive-quality certifier.
