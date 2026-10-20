# Issue #5: replay receive-time and packet-order fidelity

Related: [Issue #5](https://github.com/hashimm10/niftyflow-terminal/issues/5), Draft PR #15.
Evidence date: 2026-10-20. Implemented within the approved replay-only scope.
No production access, deployment, historical-data edits, full-day replay, cache rebuild or eligibility-policy relaxation.

## Confirmed defects and correction

Depth rounded timestamps to milliseconds, sorted ASK before BID at ties, then suppressed books unless their millisecond timestamp advanced. Futures/spot truncated timestamps and the merge used milliseconds plus feed priority. This could both lose intermediate books and expose later-received depth to an earlier quote.

The existing readers now retain recorded receive precision in optional `ReplayRecord.source_timestamp_ns`. Contiguous depth packet runs retain original row/file order, including a packet split across files. Recorded snapshot IDs distinguish same-time same-side packets. The existing heap merge uses source time, feed priority and stream sequence; outward timestamps consistently truncate to integer milliseconds. No artificial clock offsets are introduced. Opaque reconstructed snapshot IDs now use source-side times plus reconstruction sequence, so distinct books do not share an identity merely because their public milliseconds match.

Pairing retains the 1,500 ms tolerance, evaluated at recorded precision. Exact repeated depth side packets do not emit duplicate books; distinct snapshots are retained. Futures and spot readers preserve every valid recorded row in original order, including same-timestamp `100 -> 101 -> 100` and consecutive identical rows within and across files. Row-value equality does not establish duplicate acquisition identity, so quote readers do not deduplicate by values or timestamps. Original-order timestamp reversals fail explicitly instead of being silently sorted away. Undated LTT/time-only strings cannot acquire a date from the workstation clock.

## Explicit replay engine gates

Only explicitly supplied keyword-only `replay_order=(source_ns, feed_priority, stream_sequence)` enables the new gate behavior:

- Execution Context accepts a distinct later observation at the same public millisecond, rejecting repeated/stale order identities.
- Liquidity Zone Engine counts a missing-level observation following a distinct same-millisecond book, preserving removal/lifecycle thresholds.
- Event Engine separates pre-anchor/exact-anchor books from subsequent same-millisecond response observations and suppresses replay duplicates/stale updates. A source-later latest book cannot anchor an earlier replay flow.

The replay orchestrator supplies this metadata only for records with source-order metadata. Engines do not extract it from broker/live payloads. Legacy calls retain their existing millisecond gates. Public clocks, elapsed durations, expiry/availability rules, analytical thresholds and signal logic remain unchanged. Metadata is private and excluded from public event/zone output. Optional dataclass fields are keyword-only to preserve positional constructors.

## Bounded October 6 comparison

Read only the same three 09:15 depth files (300,000 rows / 1,500 side packets), plus the first futures and spot files filtered by original receive time to **09:15:07.375332-09:18:07.435190 IST**. No whole-session replay was run. Baseline reader/orchestrator source came from committed revision `68a10add52a4149b8f474bffcc8e0df5983ed308`; engines without replay metadata retain legacy behavior.

| Measure | Original | Corrected |
| --- | ---: | ---: |
| Reconstructed books | 1,490 | 1,498 |
| Merged observations | 3,492 | 3,500 |
| Source-time reversals in merged order | 15 | 0 |
| Quotes exposed to later-received depth | 1 | 0 |
| Futures / spot observations | 201 / 1,801 | 201 / 1,801 |
| Zone creations / lifecycle transitions | 5,146 / 13,507 | 5,161 / 13,550 |
| Emitted events | 66 | 66 |
| Event classifications: no-clear / absorption candidate | 61 / 5 | 61 / 5 |

Eight same-millisecond depth steps are recovered. All five source SHA-256 hashes match before/after. Of 66 paired event payloads, **36 change**: first-reduction/disappearance/replenishment/reach/lock/cross timings and two book-observation/held-book/UI payload counts. Equal event counts do not imply identical analytical output. Execution Context still processes all 201 futures observations and closes three bars in this sample. Synthetic tests independently exercise same-ms futures observations missing from this bounded historical example.

Final comparison took **25.345 s**, peak process working set **418.812 MiB**, on the local Windows Intel Family 6 Model 183 workstation, Python 3.14.8 (alongside offline tests; not an isolated throughput benchmark). Private details, hashes and per-engine counters remain in `reports/generated/issue5-20261006/corrected-reader-comparison/comparison.json`; raw data is not committed.

## Cache compatibility

Historical analytical output changes, so replay UI cache identity is versioned with suffix `ReceiveOrderV2`. Existing preparation IDs already include this version; existing discovery rejects mismatched metadata. Regression coverage proves old cache bytes remain unchanged and discovery does not rebuild them. No historical cache was deleted, opened for migration or rebuilt by this work. Preparing a corrected historical cache remains an explicit existing preparation operation.

## Verification

- At revision `0828c906`, `python -m pytest -q`: **581 passed, 5 skipped**, 43.80 s. The four original failing reproductions and all three engine-gate regressions passed. The bounded comparison above also records that revision; it was not rerun for the focused quote-retention correction.
- `python -m compileall -q backend`: passed.
- All seven existing `tests/*test.js` suites: passed with Node.
- `git diff --check`: passed.

Focused coverage includes cross-stream source order, no future-depth exposure, same-ms observations, replay duplicates/stale inputs, pre/exact/post-anchor books, the exact 2,000 ms event expiry boundary, zone lifecycle/removal, legacy gates, exact 1,500 ms pairing and a just-outside packet, file-spanning packets, same-time distinct snapshot IDs, deterministic reconstruction/merged replay, precise timestamp normalization, and old-cache preservation.

### Focused quote-retention acceptance correction

The 24 new cases failed on `0828c906`, confirming that row-value deduplication lost both return-to-price observations and consecutive identical rows. Removing that deduplication makes every case pass, with original timestamps and consecutive stream sequence values intact. Cases cover futures and spot, integer-ms and microsecond receive timestamps, one file, and splits after the first or second source row. The existing cross-stream causal integration test now also requires the repeated futures row to reach Execution Context (three observations rather than two).

```bash
python -m pytest -q tests/replay_receive_order_test.py tests/replay_depth_reader_test.py tests/replay_engine_v1_test.py tests/phase1_event_engine_test.py tests/phase2_liquidity_zone_test.py tests/phase5_execution_context_test.py tests/phase10_4_1_test.py tests/phase10_4_replay_test.py
python -m compileall -q backend
```

Result: **83 passed in 5.53 s**; backend compilation passed. Only the quote iterator, its existing regression-test module and this report change in the acceptance correction. Engine implementations, thresholds, cache policy, collector and deployment remain unchanged. No historical audit/replay or cache rebuild was performed for this correction.

## Remaining limits and research status

- Original receive times establish recorded arrival order, not exchange-native matching/execution order. Exactly equal source times across feeds have no recorded global acquisition ordinal; the existing deterministic feed-priority tie-break remains explicit. Coarse source timestamps cannot yield missing precision, and floating source epochs cannot regain precision already lost before recording.
- Public timestamps and elapsed durations remain integer milliseconds; distinct causal observations may share a timestamp and a sub-millisecond response may have elapsed duration zero. UI cache sampling remains intentionally coarse.
- Feature Engine price history replaces the prior same-millisecond price with the latest value (`backend/feature_engine.py`, `on_price`). Directional evidence sufficiency counts distinct milliseconds, not individual packets (`snapshot`). These existing behaviors are unchanged: preserving source observations does not preserve every intermediate price in feature history or make each packet a separate evidence timestamp.
- Setup and Signal Engines keep their existing millisecond evaluation/deduplication gates. This change does not certify sub-millisecond setup/signal decisions or extend their contracts.
- Corrected replay ordering does **not** establish microsecond-complete Feature, Setup or Signal semantics. Their precision limitations remain in force independently of reader retention and receive-time ordering.
- Price-keyed reconstruction still collapses repeated positive prices, and trailing-zero padding remains limited observed depth. Crossed/locked, duplicate-price and other original Issue #5 exclusions remain applicable. No sorting, interpolation or silent repair grants eligibility.
- Full AMT/zone/signal certification and stateful-history requirements remain pending. The sample's changed analytical outputs are correctness evidence, not performance or profitability evidence.

Keep PR #15 Draft for review; do not merge or deploy automatically.
