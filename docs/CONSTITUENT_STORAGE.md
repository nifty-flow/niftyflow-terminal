# Constituent storage and historical compatibility

The unified and standalone **reference** writers use:

```text
<COLLECTOR_DATA_ROOT>/nifty/constituents/YYYY/MM/DD/part-*.parquet
<COLLECTOR_DATA_ROOT>/nifty/constituents/_metadata/instrument_mapping-YYYY-MM-DD.csv
<COLLECTOR_DATA_ROOT>/nifty/constituents/_metadata/instrument_mapping.csv
```

`COLLECTOR_DATA_ROOT` retains its existing collector default (script-relative
`data`) and configuration semantics. `CONSTITUENTS_DATA_DIR` is an explicit root
override, honored unchanged; files below any override still use `YYYY/MM/DD`.
Mapping CSV columns/content and latest/daily resolver behavior are preserved;
the latest alias is not historical membership evidence. Normal quote rows,
receive timestamps, session dates, Snappy compression, pyarrow/index=False and
unique part names remain unchanged. Unified writes still stage/rename final
parts; the standalone reference retains its existing direct-write semantics,
but separates mixed-date buffered rows into their actual session partitions.
No feed subscription, constituent universe, SDK/IPC contract or service owner
changes. Do not activate the standalone reference alongside unified acquisition.

## Reader audit and discovery

No production Parquet constituent reader was found in this repository: terminal
constituents arrive through existing IPC. Phase 9 replay/inventory tools read
depth/futures/spot and do not consume constituent files or mapping CSVs; those
interfaces are unchanged. The writer-path assertion in `unified_market_test`
was updated. Existing frozen reports/scripts remain historical evidence, not
rewritten consumers. External notebooks/scripts require their own review.

Use shared discovery rather than an unfiltered recursive Parquet dataset scan:

```python
from collectors.constituent_storage import discover_parts, discover_mapping
parts = discover_parts(canonical_root, "2026-10-15", legacy_roots=(old_root,))
mapping = discover_mapping(canonical_root, "2026-10-15", legacy_roots=(old_root,))
```

Canonical `YYYY/MM/DD` and old `date=YYYY-MM-DD` parts are supported, in one root
or explicitly supplied old roots. Canonical wins for identical same-day,
same-filename mirrors; SHA-256 differences raise a collision. Different part
names keep their multiplicity even if byte-identical: no generic row/content
deduplication or historical repair. Dated mappings support new `_metadata`, old
root-level and old `YYYY/MM` locations. Conflicting dated bytes fail; an undated
latest mapping is never silently substituted for a historical date. A generic
recursive scan across both preserved roots would double-count copies and is not
a validated consumer.

## Migration: plan, approve, copy, verify; preserve sources

This tool is **copy-only**, not retention/pruning. It does not alter a source,
partition payload, schema, timestamp or production configuration. A second
approved source-retirement task would be needed after all consumers are checked;
this tool intentionally has no source-delete option.

Run only against explicitly approved constituent roots. The example date is
illustrative, not authorization to inspect or migrate those production files:

```text
python -m tools.ops.migrate_constituents plan --source-root /approved/old/constituents --destination-root /approved/data/nifty/constituents --before-date 2026-10-29 --output reviewed-manifest.json
```

`plan` is the dry-run: no destination files/directories are created. It writes an
exclusive-create exact manifest and prints its SHA-256, selected/skipped counts
and PLANNED/BLOCKED status. Review **every** source/destination, row count,
schema, date and fingerprint. Sources need not use the same root as destinations;
same-root partition migration is supported, nested unequal roots are rejected.
Source root must exist; directory symlinks/part aliases are refused.

- Only finalized `part-*.parquet` and recognized mapping CSVs are selected.
  `.tmp`/in-progress files are never selected. Current/future session partitions
  and dated mappings are skipped; cutoff is exclusive and cannot be in the
  future. Files younger than **300 seconds** are skipped.
- Each selected Parquet part is fully readable; actual `session_date` and
  aware `received_at` converted to IST must agree with its one partition date.
  Mixed-date, mispartitioned, empty, unreadable or unrelated-schema files block
  the manifest. They are never split, sorted, repaired or rewritten automatically.
- Dated mappings copy to `_metadata/instrument_mapping-<date>.csv`. Undated
  `instrument_mapping.csv` copies to `_metadata/legacy/<sha256>-instrument_mapping.csv`;
  its date is UNKNOWN, never inferred from mtime or promoted to a current alias.
  CSV row counts/required columns are validated; no universe selection is changed.
- Full checksums, device/inode/size/mtime/ownership/mode, readable row counts and
  schemas are recorded. Existing exact destinations are verified/skipped;
  differing bytes or competing planned destinations block before any copy.
- Copy capacity is checked before execution and per file, preserving a fixed
  **1 GiB free-space reserve**. Insufficient headroom blocks/stops the copy;
  migration is not allowed to consume the reserve for normal acquisition.

After explicit approval of the manifest checksum:

```text
python -m tools.ops.migrate_constituents apply --manifest reviewed-manifest.json --sha256 EXACT_APPROVED_SHA256 --report migration-verification.jsonl
```

The command verifies its checksum and every entry before the first copy, repeats
checks per file, and holds a read-only source lease. Windows denies write/delete
sharing. Linux checks existing open writer descriptors through `/proc` and holds
an advisory read lock; incomplete process visibility fails closed. Linux normally
needs sufficient privilege for complete descriptor inspection; no bypass flag
exists. Use an offline/read-only source copy or separately approved quiet
operational window. Do not restart services or migrate an active current session
to make prechecks pass. Fingerprints/checksums before/after copy detect changed
sources; producers' immutable final-name contract remains required on Linux
because advisory locks do not prevent a noncooperating future writer.

Each copy is written/fsynced to a private staging file in its destination
directory, then checksum/full-read/row-count/schema verified. Atomic **exclusive
hard-link publication** prevents overwriting a destination even if it appears
concurrently; the tool removes only its own exact temporary staging name.
Filesystems must support hard links; unsupported publication fails safely. Linux
destination directories are fsynced. No source is renamed or deleted.
New POSIX directories retain the source root's owner/group/mode and files retain
their source owner/group/mode, so privileged migration does not strand an
unprivileged collector behind root-owned private directories. Existing
destination ownership/mode differences block instead of being changed silently.
Afterward, all source fingerprints/content and destinations are reverified and shared
consumer discovery must resolve exactly one matching copy per selected part.

The exclusive-create JSONL report is flushed/fsynced as operations complete;
it records COPIED/ALREADY_PRESENT and the final VERIFIED selected row counts.
Skipped recent/current paths remain listed in the manifest. Any error stops the
remaining copy and preserves the ledger; already verified destinations and all
sources remain. Do not claim the entire migration succeeded from a partial ledger.
Reapplying the same unchanged manifest is idempotent: exact copies are verified,
not overwritten or counted again. A changed source requires a new reviewed plan,
not adopting new bytes under the prior approval.

## Production path and rollback contract

This source patch and configuration examples do **not** change the installed
layout, `.env`, deployment controller, baseline paths/hashes or rollback receipts.
An existing explicit old `CONSTITUENTS_DATA_DIR` keeps that root; new files there
use the standardized subpartitions. A move to the canonical sibling root needs a
separately approved copy/consumer/configuration plan. Preserve all source data and
rollback paths, and use existing controller verification. **Never rewrite an
archived baseline to bypass a protected-path check.** If the current controller
contract cannot admit the requested root transition, stop for a separately scoped
retention/configuration reconciliation; this patch adds no deployment mode or
controller exception. Old releases may still write the legacy format on rollback;
mixed-layout discovery is retained for that reason.

Tests and the synthetic migration verification report establish local behavior,
not production path readiness. No production migration, restart or deployment is
authorized by these commands/examples.
