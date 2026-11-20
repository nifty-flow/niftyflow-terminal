# Constituents LTT investigation — 26 October 2026

**BLOCKED_BY_SOURCE_SEMANTICS.** The historical converted-LTT anomaly is
reproducible. Its original wire encoding is not independently established.
Neither equity parser is changed. In particular, this investigation does not
subtract 19,800 seconds from incoming epochs or choose an interpretation by
proximity to receive time. Correct conventional Unix epochs remain unchanged.

## Source contracts and existing evidence

- [Dhan v2 live-market-feed documentation](https://dhanhq.co/docs/v2/live-market-feed/)
  identifies Quote bytes 15–18 (zero-based offset 14) as a little-endian integer
  LTT epoch. The reviewed page does not explicitly define whether an IST wall
  clock is encoded as if UTC. It supplies no known integer/instant pair.
- The installed `dhanhq==2.2.0` MarketFeed artifact matches the repository's
  production manifest: SHA-256
  `ffa0b8d131b9912e2e620e17902153ffd184d57a84dd1bba95a7d520d5fb46b7`.
  `process_quote` decodes the integer and passes it to `utc_time`, whose docstring
  says it converts epoch to UTC. It returns an undated UTC clock string.
  [Upstream reference](https://github.com/dhan-oss/DhanHQ-py/blob/v2.2.0/src/dhanhq/marketfeed.py).
  The installed artifact/hash, rather than current upstream main, was inspected.
- `ResilientMarketFeed.utc_time` preserves that display behavior with an aware
  UTC conversion. A UTC display string and an IST ISO string can legitimately
  differ by 5:30 while representing the same instant. Matching the SDK's clock
  characters is therefore not sufficient justification to relabel them as IST.
- `EquityQuotes.parse` and legacy `Collector.on_message` both convert positive
  packet integers with `datetime.fromtimestamp(..., IST)` and store an ISO
  string; zero yields null. Neither stored constituent row contains an original
  integer epoch or a raw packet. Receive ISO and receive epoch milliseconds are
  both generated from the same collector clock, so their agreement is not an
  independent UTC synchronization check.
- Earlier repository protocol/audit documents explicitly preserved the legacy
  epoch-derived ISO contract. Existing private Issue #5 evidence leaves undated
  futures LTT unresolved; it does not establish an equity wire convention. The
  located older research-validity reports do not supply original equity packets.

## Bounded original-observation check

Only timestamp columns were decoded from local existing constituent Parquet
parts under the known local `truedata/data/dhan/nifty/constituents/2026/10` root.
No prices, symbols, account data, credentials or full rows were exported. The
sample used sessions October 9, 12 and 16; October 19–23 reserve contents were
not opened. This is a diagnostic sample, not full-session validation.

For each session, sort filenames and select indices
`0, n//4, n//2, 3*n//4, n-1`; read at most the first 256 rows per part. The
initial timestamp-only probe was followed by the retained hash-checked audit.
The final audit covered 15 parts and 1,472 rows:

| Session | Sample rows | Recorded LTT later than receipt | Hypothetical minus-19,800 LTT later than receipt |
|---|---:|---:|---:|
| 2026-10-09 | 248 | 247 | 0 |
| 2026-10-12 | 533 | 483 | 0 |
| 2026-10-16 | 691 | 691 | 0 |

All 1,414 rows received within the descriptive 09:15–15:30 IST interval had
future recorded LTT. Active-period per-part median leads were approximately
19,798–19,799 seconds. Recorded LTT was outside that interval in every sampled
row. Under the alternative hypothesis, 1,415 LTT values fall inside it. These
counts describe clock plausibility, not an exchange calendar or exclusion rule.
The sample also includes stale previous-session and after-hours observations;
nearest-receive and regular-hours heuristics cannot determine their encoding.

There were zero receive ISO/epoch-ms mismatches, receive/session-date mismatches,
invalid timestamps, missing LTTs or within-sampled-part receive backsteps. This
does not establish complete cross-file ordering or clock accuracy. All 15 files
retained identical SHA-256, size and modification time during the final read.

Private, ignored evidence:
`reports/generated/constituent-ltt-semantics-20261026/timestamp-audit.json`.
It records exact paths, selection indices, hashes, counts, projected/schema
columns and per-part gap summaries, without original rows or market values.
It is a local artifact, not assumed to exist in a fresh clone.

Reproduce any selected part using the committed bounded reader:

```powershell
.\.venv-unified\Scripts\python.exe -m tools.research.constituent_ltt_audit --max-rows 256 PATH_FROM_PRIVATE_REPORT
```

The tool requires explicit files (maximum 32), performs no discovery or writes,
and labels its minus-19,800 calculation as hypothetical. It always reports the
source-semantics blocker because this projection cannot certify raw encoding.

## Why no parser correction or provenance column yet

The evidence strongly supports an IST-wall-clock-as-epoch hypothesis for these
recorded samples, but the archives contain only the result of a conversion.
Inverting that ISO value reconstructs an integer **conditional on the recorded
parser being the deployed, unmodified producer**; it is not an independently
retained packet timestamp. Exact producer revision and clock provenance for
each sampled partition are not established here. There is no original known
NSE_EQ packet timestamp against which to verify the inversion. The same
integer can also be a valid conventional epoch for a different instant.

A blanket offset would corrupt conventional epochs. A receive-time heuristic
could silently misclassify stale, after-hours, future-clock or delayed data.
The next decisive evidence is an existing original Quote packet or independently
retained source integer with its receive timestamp, segment and producer/clock
provenance, or an authoritative Dhan integer/instant example for this feed.
Any new live evidence collection needs separate approval; none was initiated.

No field was added: `ltt` remains an ISO string/null and the existing row order,
column names, writer and Parquet inference remain intact. A future raw integer
field could provide useful provenance once separately scoped, but would add an
Arrow integer/null field absent from old parts. Readers would need explicit
missing-column/type handling; it is not necessary to preserve originals during
this blocked investigation and cannot recover previously discarded bytes.

The synthetic regression writes a legacy populated-string part alongside an
active unified null-LTT part, checks column order, reads both separately and
through pandas with the populated part first, and verifies original bytes.
The existing equity golden checks active/legacy value and Arrow-schema parity.
As before, inferred all-null versus string fields are not a universal
directory-schema reconciliation guarantee. No new compatibility issue is
introduced because production code/schema is unchanged.

Repository consumers inspected: `EquityWriter` persists rows;
`Subscriber` receives equity events, while `LocalAdapter.on_event` dispatches
depth/futures/spot only. Replay's generic per-file reader can preserve the row,
but the replay configuration has no constituents input. No strategy or replay
decision rule is changed. IPC `source_ts_ms` already derives from packet bytes;
no original retained equity IPC observation was available in this review, and
its interpretation is deliberately outside this patch.

## Historical scope and proposed validation/recovery

October 9, 12 and 16 have confirmed anomalous converted-LTT samples. Counts for
whole sessions and other dates are unknown. Both producer paths contain the
same conversion, so other sessions produced with them are candidates for a
separate audit, not automatically defective. Current installation state and
the session-by-session source version remain unverified.

After source semantics are established, freeze a manifest of explicitly
authorized dates/files and producer revisions. Preserve the reserve and existing
source-integrity exclusions. Project only original source integer (if present),
recorded LTT, receive ISO/ms and session identity; compare source/receive order,
regular and special-session bounds, stale/pre-open/after-hours observations and
both encoding hypotheses. Preserve unknowns and separate confidence per
producer/session; do not infer missing timestamps or shift receive time.

Only a separately authorized recovery should produce a new derived artifact
with original-file/hash/row provenance, original LTT, established interpretation
and corrected derived time. Never overwrite source Parquet, rewrite historical
decisions, replace original strings or silently change research eligibility.
No recovery was executed, and Issue #35 gates/exclusions remain intact.

## Tests

New tests cover conventional epochs at midnight and both session boundaries,
zero/missing binary timestamps, delayed/previous-session/future-relative source
times, immutable receive fields, both active and legacy paths, pinned SDK versus
wrapper UTC display, ambiguous integer interpretation, Parquet persistence and
bounded read-only diagnostic behavior. These are contract tests, **not** proof
that the real feed uses either candidate encoding. Exact final commands/results
are recorded in the Draft PR.
