# Absorption Reclaim V1 — fixed September 29 pilot

Measured 24 October 2026; refs #8 and source-quality dependency #5.
[Frozen observer rules and earlier attempts](ABSORPTION_RECLAIM_OFFLINE_V1.md).

## Result

**69 observed absorption emissions → one admitted LONG episode → zero excursions
→ zero confirmations.** The sole episode was cancelled for book safety and
retrospectively source-excluded. Fully qualified confirmed opportunities: **0**.
Historical Entry/SL/TP geometry rows: **0**. This is PARTIAL_DESCRIPTIVE_ONLY,
not evidence of edge, fills or profitability.

| Funnel / measurement | Actual result |
|---|---:|
| Observed absorption emissions over replay | 69 |
| Inside admission (BUY / SELL inferred flow) | 56 (13 / 43) |
| Outside admission | 13 |
| Rejected emissions inside admission | 55 |
| Located and admitted episodes (LONG / SHORT) | 1 (1 / 0) |
| Linked same-side members | 0 |
| Excursions / confirmations | 0 / 0 |
| Cancelled / failed first-close / expired episodes | 1 / 0 / 0 |
| Locally source-qualified / excluded episodes | 0 / 1 |
| Fully qualified confirmed opportunities | 0 |
| Historical geometry / post-confirmation outcome rows | 0 / 0 |
| End-of-stream cleanup emissions omitted from observer | 0 |

Admission rejection reasons overlap: **53 QUOTE_QUALITY** and **44
LOCATION_UNKNOWN_OR_OUTSIDE_5_POINTS**, across 55 rejected emissions.

The sole episode became available at **09:59:59.692459 IST**, with frozen VAL
**22618.125**, and was cancelled at **10:00:01.728809** for
`BOOK_LOCKED_CROSSED_OR_MISSING`, before any qualifying excursion/confirmation.
Retrospective quality masks mark its lookback-through-termination interval EXCLUDED.
The unchanged production statuses were NO_SETUP / NO_TRADE at availability and
WATCH / NO_TRADE at cancellation. Confirmation-stage production agreement and
later gates are **unassessed**, because no episode reached confirmation.

## Research-only Entry / SL / TP

**Unavailable for this historical pilot.** Geometry is computed only at a
successful confirmation C. The frozen rule uses LONG ask / SHORT bid at C,
completed-bar structural extreme buffered outward by 0.10 analytical points for
SL, and the nearest two causal opposing objectives for TP references. No
confirmation means no entry reference, stop, targets, risk or R:R values. No
synthetic example is presented as a historical opportunity.

No exchange tick assumption was supplied; no default tick, lot, verified contract
or costs were invented. Cumulative AMT certification remains UNKNOWN and
prior-session AMT was not seeded. Qualified observation hours/frequency remain
unavailable. MFE/MAE, touches, incremental edge and cost-adjusted performance are
unassessed. This bounded zero-confirmation result is not a full-session verdict.

## Runtime and reproduction

Both repository environments now execute **CPython 3.14.8** and import NumPy
**2.5.3**, pandas **2.3.3**, PyArrow **22.0.0**, pytest **9.1.1**. No environment,
dependency or ACL changes were needed. The historical run used the active
`.venv/Scripts/python.exe`; the pinned acquisition SDK is present separately in
`.venv-unified` (see validation).

```powershell
python -m tools.research.absorption_reclaim --data-root <existing-nifty-root> --quality-report reports/generated/issue8-exhaustion-census-20261023/census-final/2026-09-29/quality-policy.json --quality-manifest reports/generated/issue8-exhaustion-census-20261023/census-final/2026-09-29/manifest.json --output-dir reports/generated/absorption-reclaim-v1-20260929-retry1
```

Exit **0**, **152.720s** on Windows, Intel Core i7-14650HX. Single-run elapsed
time, not a comparative benchmark. Fixed replay 09:15–10:04 IST; admission
[09:20,10:00), confirmations through 10:02, quotes through 10:04. No alternative
date/window was selected. **57,370 records** processed: 24,450 depth, 3,535
futures and 29,385 spot inputs. Reader counters also include partition decoding
outside the bounded replay; they are not processed-record counts.

The 94 selected source files matched the retained quality manifest before replay;
sizes/mtimes were checked unchanged after replay (`source_inventory_unchanged:
true`). This is inventory verification, not a content-hash audit. Historical
archives, retained quality reports, original partial attempt, backup and original
patch were preserved. Private ignored retry outputs: `manifest.json`,
`summary.json`, `events.jsonl`, `episodes.jsonl`, and empty `outcomes.jsonl`.
They are excluded from the PR; reproduction requires the retained local inputs.
Use another fresh output directory for any separately authorized rerun.

Executed observer SHA-256:
`ab24495c332f1112939fd1acc25c3b2c86fd63220b5ef43410668601af2a2e75`.
Observer, tests and original patch matched their independent preserved backup
hashes. The report was updated; the observer and its thresholds were unchanged.

## Validation and compatibility

Actual commands and results from this continuation:

```powershell
python -m pytest -q -p no:cacheprovider --basetemp=tmp/absorption-py314-20261024 tests/absorption_reclaim_test.py tests/event_availability_test.py tests/phase5_execution_context_test.py tests/phase7_setup_engine_test.py tests/phase8_signal_engine_test.py tests/paper_plan_test.py tests/exhaustion_reversal_test.py tests/replay_receive_order_test.py tests/replay_depth_reader_test.py tests/replay_engine_v1_test.py
# 224 passed, 2 subtests passed in 3.02s

python -m pytest -q -p no:cacheprovider --basetemp=tmp/absorption-full-py314-20261024
# 2 failed, 906 passed, 6 skipped, 2 subtests passed in 50.24s

.\.venv-unified\Scripts\python.exe -m pytest -q -p no:cacheprovider --basetemp=tmp/absorption-unified-py314-20261024
# 908 passed, 6 skipped, 2 subtests passed in 47.27s

python -m compileall -q backend
python -m py_compile tools/research/absorption_reclaim.py
# Both exit 0, no output

Get-ChildItem tests/*test.js | ForEach-Object { node $_.FullName; if ($LASTEXITCODE -ne 0) { throw "JavaScript suite failed: $($_.Name)" } }
# All 11 suites report PASS; exit 0
```

The two initial full-suite failures were
`unified_reliability_test.py::test_existing_normalizer_contracts_are_unchanged`
(MarketFeed artifact hash) and
`unified_sdk_test.py::test_production_artifact_and_signatures`
(installed `dhanhq 2.3.0` versus manifest `2.2.0`). These files and acquisition
code are unchanged from main. The existing `.venv-unified` contains the pinned
2.2.0 SDK and passes both checks and the full suite, including all 26 preserved
observer tests. No dependency repair was made. The offline historical replay
uses recorded inputs; it does not invoke SDK acquisition or production services.

Production engines, APIs, schemas,
caches, services and configuration are unchanged. No migration is required.
This standalone tool consumes existing ReplayEngine internals; its adapter and
causal boundary tests cover the current source baseline. No deployment or merge
was performed. Further research or integration requires separate scope.
