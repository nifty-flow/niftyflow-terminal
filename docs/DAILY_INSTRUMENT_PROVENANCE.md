# Daily Dhan futures instrument provenance — Issues #34 / #5

The singleton unified collector retains the **exact HTTP response body already
downloaded** for normal daily resolution. No extra source request, subscription,
service, callback I/O, IPC field or primary Parquet field is introduced.

After resolving instruments, before authentication/session acquisition starts,
`prepare_instrument_provenance` validates the selected NIFTY NSE/D FUTIDX row
against those bytes. Research identity readiness requires unambiguous security
ID, underlying, symbol, unexpired expiry and a positive finite tick. A configured
ID override is insufficient if it cannot be authenticated from the download.

Artifacts beneath the existing `MARKET_DIRS['NIFTY']['root']`:

```
_instrument_provenance/YYYY-MM-DD/<response-sha256>.csv
_instrument_provenance/YYYY-MM-DD/<metadata-sha256>.json
```

The metadata retains session date, aware retrieval timestamp (response completion
before parsing), exact public source URL, response byte length/hash, selected
CSV data-row ordinal, source column strings, contract ID/segment/instrument/
underlying/symbol/expiry, raw tick/units, normalized INR tick and unit authority.
It does not infer expiry-time timezone or identify unique executed trades.

Publication follows the existing collector durability order: write a temporary
file, flush/fsync, atomically publish without replacement, fsync directories.
The master is committed before the metadata, and both are read back before a
VERIFIED reference is saved to the existing Operations session record. Restart
with identical evidence is idempotent; a fresh retrieval has separate metadata.
Earlier files are preserved. Interrupted publication can leave an orphan master
or temporary file, never an assumed successful identity record. A pre-existing
different-content file, symlink or incomplete artifact fails closed.

The existing receipt START record and Operations receipt plan contain the exact
companion reference (paths + metadata SHA-256). Startup revalidates its date,
selected ID and bytes; it cannot reuse yesterday's proof. The three existing
receipt references and their meanings remain unchanged. The separate receipt
implementation fingerprint also covers the provenance helper bytes. The reviewed
manual plan comparison still checks the existing plan requirements before adding the
collector-owned companion reference. No receipt resume or daily replacement is
introduced.

`review_provenance(root, reference, session, security_id)` independently hashes
both retained files and recomputes row selection and normalization from the CSV.
`review_receipt` reports its result separately as
`futures_instrument_provenance`. Legacy receipts remain readable and can remain
MAPPED, with identity provenance UNKNOWN. Missing/invalid/truncated/contradictory
companions likewise produce UNKNOWN, never a fallback to resolver assertions.
MAPPED still means row reconciliation, **not source qualification**. VERIFIED
here means agreement with collector-observed HTTPS bytes, not a vendor digital
signature, a complete source/AMT lineage, lossless IPC or a qualified strategy.

If provenance persistence/validation/Operations saving fails, the current
provenance status is UNKNOWN and normal primary acquisition and receipt row
accounting continue. Failure logs contain only exception type. There is no
special retry, automatic historical substitution or collector restart. Download
and instrument-resolution failures retain their existing startup retry behavior.

## Tick units and compatibility

[Dhan's authoritative tick-size FAQ](https://dhan.co/support/platforms/dhanhq-api/how-should-i-interpret-the-tick-size-value-from-the-scrip-master/)
specifies paisa. The verified conversion is **raw decimal / 100 = INR**: raw
`10.0000` is INR `0.1000`; raw `5` is INR `0.05`. Source column definitions are
documented in [Dhan instruments](https://dhanhq.co/docs/v2/instruments/).
The unit policy is versioned `DHAN_NIFTY_MASTER_V1`; no guessed currency units or
runtime documentation fetch is used.

The existing displayed-liquidity ledger and LiquidityZoneEngineConfig both
default to INR **0.05**. Thus a verified raw tick of `10.0000` differs from those
defaults by a factor of two. The synthetic regression explicitly records this
discrepancy. The previously retained older 61471 master row also contained raw
`10.0000`, but lacks contemporaneous November 3 provenance. It cannot authenticate
that session. No engine defaults, research thresholds, frozen hypothesis or
historical qualifications are changed. A future study must compare its actual
retained contract tick against its explicitly pinned research configuration;
compatibility is a separate approval requirement, not an automatic adjustment.

## Deployment impact and limits

Source-only change: normal deployment approval is still required. No production
access, configuration change, restart or deployment is part of implementation.
The collector needs write access to this additional child of its existing NIFTY
root. Archive/download procedures must retain this directory together with
Operations and receipts. Budget approximately one detailed master response per
daily retrieval (at most 128 MiB admitted to provenance), plus metadata at most
64 KiB per retrieval; repeat identical bytes are deduplicated within the day.
This bound affects provenance only; it does not reject primary market packets.
No retention/deletion automation is added. CSV validation and filesystem I/O run
only during initialization or explicit offline review, never packet callbacks.

Focused tests use synthetic public CSV bytes and actual collector definitions
with mocked network/Operations. Existing primary golden/schema, receipt writer,
generation and atomic-pair tests verify compatibility. Prospective validation
must still check actual download/selected identity, ownership/readability,
session + receipt hash binding and recovery after an interrupted initialization.
Neither this code nor the tests retrospectively qualify November 3 or unblock
Phase 3.

## Offline verification (4 November 2026)

Python 3.14.8 with `requirements-unified-dev.txt`; thread-count environment
variables `OPENBLAS_NUM_THREADS`, `OMP_NUM_THREADS`, `MKL_NUM_THREADS` set to `1`.
No real archive, credentials or production service was used.

| Command | Local result |
| --- | --- |
| `python -B -m pytest -p no:cacheprovider -q tests/instrument_provenance_test.py tests/source_receipt_test.py tests/unified_instrument_master_test.py tests/unified_golden_test.py tests/atomic_depth_validation_test.py` | 190 passed |
| `python -B -m pytest -p no:cacheprovider -q` | 1,444 passed, 7 skipped, 2 subtests passed |
| `python -m pip check` | No broken requirements |
| `python -B -m tests.smoke_test` | PASS |
| `python -m compileall -q backend collectors tools` | PASS |
| `node` for each of the nine `tests/*test.js` files | All PASS |
| `git diff --check` | PASS |

Windows skips are not Linux acceptance. Exact-commit Linux acceptance and the
full pinned Linux suite are recorded separately in the Draft PR's Actions checks.
The 36 provenance cases include actual download/resolution/Operations/receipt/
primary-writer integration, explicit units/hash tampering, missing fields, wrong
identities, failed writes/fsync/publication, old-day evidence, restart idempotency,
artifact limits and legacy receipt behavior. Synthetic metadata hash references
are reproducible without any market-data replay.
