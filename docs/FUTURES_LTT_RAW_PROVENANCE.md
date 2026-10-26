# Futures raw LTT provenance — 26 October 2026

This source-only change preserves an available original futures LTT integer in
`ltt_raw_epoch`. It is provenance, **not a verified exchange instant**. Existing
`ltt`, receive fields, SDK display behavior and analytical timestamp selection
are unchanged. No timezone interpretation is established or corrected here.

## Verified source path

The unified installation generator runs `collectors/dhan_depth_collector.py`
and forces `UNIFIED_EQUITIES_ENABLED=1` and `UNIFIED_IPC_ENABLED=1`
(`tools/ops/unified_release.py` and `unified_deploy_remote.py`). Either flag
enables `UNIFIED_ACTIVE`. This is the configured deployment path from source;
the VPS installed revision, flags and services were not inspected or changed.
The dated `CURRENT_STATUS.md` is not a fresh installation verification.

The existing path is:

1. `ResilientMarketFeed.get_data` receives a WebSocket message, uses the existing
   validated `split_packets`, decodes each packet with the pinned SDK, and
   attaches the exact individual packet bytes as `_wire_packet`.
2. `combined_market_collector` routes NSE_FNO Full Data for the configured NIFTY
   futures ID. It already computes IPC `source_ts_ms` from the packet. Previously
   it discarded `_wire_packet` before normalization, so Parquet retained only
   the SDK's undated LTT string in `ltt` and `raw_payload.LTT`.
3. The new helper extracts the integer before that existing discard. After the
   unchanged market normalizer, only the futures storage row gains the field.
   The SDK response, `raw_payload`, IPC payload and IPC source time do not gain
   or change fields. Other streams are unaffected.
4. The existing futures queue/chunk/atomic writer persists the optional field
   with pandas nullable `Int64`, hence nullable Arrow `int64`, including mixed
   numeric/null and all-null parts. Immutable-part handling stays intact.

No subscriptions, SDK decoder, packet splitting, acquisition ownership,
threads, collector cadence or raw-packet tape were added or changed.

## Packet contract and unavailable values

[Dhan v2 Full packet documentation](https://dhanhq.co/docs/v2/live-market-feed/)
places LTT in bytes 15–18 (zero-based offset 14), little endian, response code 8.
The pinned `dhanhq==2.2.0` decoder uses unsigned `I` at that offset in
`<BHBIfHIfIIIIIIffff100s`; the full packet is 162 bytes. The documentation's
generic `int32` label does not override the inspected SDK's unsigned decoding.
The inspected MarketFeed artifact matches the production manifest SHA-256:
`ffa0b8d131b9912e2e620e17902153ffd184d57a84dd1bba95a7d520d5fb46b7`.

`futures_ltt_raw_epoch` requires that exact packet length, matching declared
length, code 8, segment 2, and the routed positive security ID. It reads `<I`
directly, without datetime conversion, arithmetic or a session/receipt heuristic.
All positive uint32 values, including those above signed-int32 range, retain
their exact integer value in signed-int64 storage.

Missing bytes, wrong type/shape/header/segment/identity, and the zero unavailable
sentinel produce null provenance. Zero handling follows the existing
`source_timestamp` availability convention; the existing SDK `ltt` string is
still preserved even for zero. Structurally invalid upstream frames continue
to be rejected by the existing framing/SDK path, not repaired by this helper.
An unexpected future packet format yields unavailable provenance until reviewed.
Decoded-only/legacy responses cannot independently supply the integer and get
null; neither the SDK display string nor receipt time is used as a fallback.

## Actual consumers and compatibility

The old columns retain their values, order and physical types. The new column
is appended only to futures storage rows. Existing baseline golden fixtures
and all three normalizer AST fingerprints remain unchanged. New binary-to-file
tests compare every old field/schema entry and raw payload against the baseline.
No historical file is updated to add the column.

| Existing consumer/path | Verified mixed old/new behavior |
|---|---|
| `replay_engine.dataframe_records` -> `normalize_futures_packet` -> `iter_futures_packets` | Reads files independently; absent provenance remains absent and new nullable integer values survive. Receive-time order, retained observations and existing LTT normalization are unchanged. The new field is not a timestamp fallback. |
| `merge_records` / `ReplayEngineV1.run` | Synthetic old-first and new-first parts yield the same ordered futures observations and replay statistics as old-schema equivalents. |
| `amt_session_recovery.restore_current_session` | Required one compatibility correction described below; old/new duplicates now have the same identity and distinct same-receive-time prices survive. AMT outcome matches baseline. |
| `replay_timeline._seed_previous_session_amt` | Mixed parts load with identical prior-session seed result and context; existing PARTIAL status remains PARTIAL. |
| `absorption_reversal.project_quotes` | Uses `iter_futures_packets`; synthetic quote/flow/AMT/execution projections are identical. |
| Phase 9 validation, exhaustion and absorption-reclaim research | Use shared `merge_records` / replay engines; that read path is exercised with synthetic parts. No historical study was executed. |
| `phase9_inventory` and `session_operations.parquet_evidence` | Per-file footer/schema inspection succeeds with missing/new fields and correct row counts. |
| Deployment readability predicate | Per-file `ParquetFile` row-count check; no cross-file schema merge. No deployment code was run. |

**Reproduced reader defect:** current-session AMT recovery used every payload
field in its duplicate key. An old row and an otherwise identical new row with
provenance were therefore treated as distinct: the synthetic recovery returned
4 packets instead of the old baseline's 3, in both file orders. The sole reader
correction excludes `ltt_raw_epoch` from that existing equality comparison.
No comparison of trade content, timestamp ordering, cutoff, coverage or AMT
rules changes. A regression also verifies that genuinely different prices at
the same receive timestamp remain distinct.

**External-reader limitation:** with pandas 2.3.3 / PyArrow 22.0.0, a direct
`pd.read_parquet(directory)` can infer the old first file's schema and silently
omit the new field. New-first inference in the synthetic test preserves it and
fills old rows with null. Existing repository consumers do not use directory
reads for futures. External provenance analyses should read parts independently
and explicitly include the optional nullable integer field, or supply an
appropriate schema. No general schema framework or migration was introduced.

The futures-only metadata field is not used to change engine chronology, AMT,
execution, setup, signal, replay seek, caches, or source-quality gates. Existing
Issues #5, #34 and #35 constraints remain in force. No claim of source clock
accuracy, exchange synchronization, sequence completeness or validated research
eligibility follows from preserving the integer.

## Historical limits and verification

Archives lacking original packets/integers cannot be claimed to contain
independently verified source epochs. The undated `ltt`/`raw_payload.LTT` values
cannot establish the lost source date or encoding. This change applies only to
future writes after a separately approved deployment. No reconstruction,
historical audit, migration, in-place correction, deployment, restart or live
capture was performed. Production and historical archives were not accessed.

All new fixtures are synthetic. Tests execute the actual SDK and collector
method bodies without importing collector configuration or creating a network
connection. They cover stacked packets, source/receive distinction, zero,
missing and malformed provenance, ID/type/segment boundaries, uint32 extremes,
integer/null Parquet types, unchanged raw payload and IPC, immutable parts,
mixed old/new readers, and AMT duplicate compatibility. Exact final test commands
and results are recorded in the Draft PR.
