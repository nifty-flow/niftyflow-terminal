# Bounded offline census V1

`StreamingDisplayedLiquidityLedger` is opt-in. The original
`DisplayedLiquidityLedger` retains its 10,000 **cumulative** attempts and 100,000
observation defaults. No production integration, zone-engine changes or market
replay is part of this change. Independent review is required before real data.

PR #60's detached adapter is included without merging that PR. Select
`retention_profile='DISPLAYED_LIQUIDITY_CENSUS_V1'` and a new `census_directory`;
otherwise adapter behavior remains unchanged. Supply verified contract/tick
evidence explicitly. This API is not source qualification by itself.

The streaming contract is separately versioned: at most 10,000 resident attempt
records, 100,000 calls, 64 MiB of recursively measured Python attempt/seen/evidence
objects, 256 MiB final census output including a 64 KiB manifest reserve. Checks
on resident bytes occur after each bounded observation, before publication;
temporary callback allocations and engine-owned memory are additional. This is
not an OS/RSS limit. A saturated live population fails rather than being pruned.
Record payloads are limited to 8 KiB; transactions to 1 MiB. SQLite cache is 4 MiB
with disk-backed sorting, and output creation requires 1 GiB free. No guarantee
is made that every arbitrary full session fits these finite limits.

Terminal records are drained only when their entire evidence ends strictly before
`min(last_book_or_origin,last_price_or_origin)-30 seconds`, further constrained
by the original pending-BID boundary. The frontier is held while inactive.
Live records, missing references and pending horizons stay resident. Equality is
not finalized. A contradiction of published finality fails INCOMPLETE. Inputs
and masks must be immutable; the format does not retroactively revise evidence.
All end-of-input rules run before final draining. No horizon magnitudes, bar
prices, references, MFE/MAE or returns are written to disk.

Engine-visible drained IDs remain as compact tombstones; absent IDs are retired
only because engine IDs cannot recur within an epoch. Reset namespaces remain.
No lifecycle is deemed irrelevant because it is short-lived. Milestone flags,
decisions, all reasons and sealed horizon states remain in the census.

The sink uses Python's built-in SQLite as an **append-only logical record store**,
not a replay cache or new service. This is the concrete durability mechanism in
place of a custom chunk journal: INSERT-only census rows, unique lifecycle IDs,
FULL synchronous transactions, eviction only after commit, and a hash-bound
atomic final manifest. Indexes and the final cluster sidecar are derived metadata.
The database is mutable until SEAL and must never be interpreted as a final
certificate without its manifest. A crash before SEAL is INCOMPLETE; no automatic
resume, replay or retry is supported. On I/O failure even writing INCOMPLETE may
fail; absence of a valid SEAL still fails closed.

Each retained record has a creation ordinal. Final clusters use complete
`(start_ns, string id, end_ns)` metadata in the legacy sort/overlap algorithm,
independent of draining order. `Census.read(directory)` verifies hash/counts and
returns sealed attempts with final clusters in creation order. Its iterator is
bounded; callers who convert it to a list incur their own full-output memory.
Source/evidence rows remain in the SQLite `records` table with their sequences
and immutable row references. `clusters` contains the final ID mapping. No old
JSON files or caches are migrated. Streaming `snapshot()` is a progress summary,
and `finish()` returns a manifest, not the legacy in-memory list contract.

Disk errors, duplicate IDs, schema violations or any budget exhaustion poison
the run. Only committed prefixes survive, labelled INCOMPLETE. Checksums establish
integrity of local artifacts, not authenticity of arbitrary caller evidence.

Synthetic verification covers legacy parity, terminal draining, original-BID
taint, gaps, reset namespaces, failures, complete responses, disappearance,
crossing, overlapping clusters, resource bounds and export failures. The measured
memory fixtures are engineering evidence only; they do not authorize another
November 5 pass or open Phase 3.
