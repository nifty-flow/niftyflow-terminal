# Issue #34: bounded depth provenance diagnostics

25 October 2026. Source and synthetic offline verification only. Related:
[#34](https://github.com/hashimm10/niftyflow-terminal/issues/34),
[#5](https://github.com/hashimm10/niftyflow-terminal/issues/5).

The observer is **disabled by default**. No startup call, environment switch,
subscription, authenticated SDK construction or acquisition owner is added.
`arm_depth_provenance(..., enabled=False)` is inert; an explicit, separately
authorized call with a new private directory and configured instrument would be
needed to arm it once in the existing collector process. This change does not
authorize that call, deployment, restart, configuration activation or live capture.

## Evidence boundaries and affected files

| File | Change |
|---|---|
| `collectors/dhan_depth_collector.py` | Passive hooks after application WebSocket return, around existing SDK decode and normalization, and around the existing primary queue operation. |
| `collectors/depth_provenance.py` | Allowlisted immutable snapshots, one-shot bounds and isolated diagnostic writer thread. |
| `tools/research/depth_provenance_compare.py` | Read-only byte/SDK/normalizer/closed-Parquet comparison. |
| `tools/research/depth_provenance_benchmark.py` | Reproducible synthetic disabled/enabled benchmark using the real pinned SDK parser and extracted collector definitions. |
| `tests/depth_provenance_test.py` | Synthetic fixtures and failure isolation tests; never imports collector configuration. |
| `docs/CURRENT_STATUS.md` | #34 active; #35, #36 and #37 dependent future milestones. |

The boundary is **application WebSocket bytes**, after library/TLS processing,
not exchange wire or NIC arrival. The timestamp is actual `ws.recv()` return
observation. A run UUID, opaque socket owner, message ordinal and byte offset
link stacked sides and retained suffixes without another receive. Actual decode,
normalization and queue timestamps are additional fields; existing `received_at`
remains assigned after each decoded side as before. No exchange sequence or
exchange-native timestamp is invented. Reconnect/feed/decode errors stop capture.

Each side retains SDK identity and ordered price/quantity/order vectors, the
configured identity, normalized snapshot identity/vector, and queue outcome.
Duplicates, zero/invalid prices, zero quantities, skipped rows and nonfinite
double bit patterns are preserved for comparison. No sorting, price-keyed map,
deduplication or replacement timestamp is introduced. Original normalizer
functions, writer/schema, subscriptions, singleton locking and IPC are unchanged.

Only complete code 41/51, segment 2 packets for the explicitly configured NIFTY
instrument are captured. Unknown/non-market/wrong-instrument payloads stop the
observer without retaining bytes. Numeric/identity fields are allowlisted;
arbitrary SDK metadata, exception text, credentials, URLs, headers and account
context are excluded. Startup records local source/SDK hashes and versions;
per-message hashing is worker-only. Private directory/file permissions are
0700/0600 on Linux; Windows ACL inheritance still requires operator review.

## Bounds and failure behavior

All limits may be reduced, never increased above these ceilings:

| Resource | Hard ceiling |
|---|---:|
| Capture admissions | 600 monotonic seconds |
| Decoded sides | 6,000 |
| Diagnostic records, including header/footer | 20,000 |
| Output | 128 MiB |
| Held records, including pending and encoding/writing | 32 |
| Reserved payload capacity | 4 MiB (128 KiB per held record) |
| Application message / encoded record | 64 KiB / 128 KiB |
| Side packets in one application message | 32 |
| Rows in a side | 200 |
| Per-hook watchdog | 2 ms, measured after the hook returns |

Producer boundaries and the worker enforce the monotonic deadline. OS scheduling
or blocked filesystem calls cannot be preempted by this Python thread; admission
stops at the next producer boundary even if the worker stalls. File drainage can
finish later. There is no synchronous diagnostic file I/O, hashing, JSON encoding
or network operation in a hook. Hooks copy bounded numeric vectors in memory.
The worker waits for a 2 ms producer quiet interval before encoding; a continuously
busy stream can exhaust the fixed queue and stop diagnostics. Acquisition never
waits for diagnostic queue capacity, worker completion or diagnostic file flush.
Short in-memory locks and Python GIL contention remain measurable overhead.

Cap, contention, identity, oversize, hook/worker failure and reconnect disarm only
the observer. Failure reasons are fixed codes, not exception text. There is no
automatic rearming. Previously admitted records drain within the byte bound;
missing footer, in-flight side loss or incomplete offsets cannot claim complete
evidence. The comparator reconciles declared packet offsets and record counts.
Even a complete bundle does not certify a session or relax a source-quality mask.

The 4 MiB bound covers reserved payloads, not total process RSS. The proposed
8 MiB extra-RSS acceptance target is **unverified**, including allocator/thread
and JSON workspace overhead. Diagnostic failure tests establish bounded held
payload/output and primary-path continuity, not a real-time scheduling guarantee.

## Offline comparison and attribution

Run from the repository root using Python 3.14 and pinned development dependencies.
Only explicitly supplied, naturally closed Parquet parts are read. Supply split
parts in original writer order; do not request a collector flush or alter archives.
For a separately obtained bundle, the read-only command shape is:

```text
python -m tools.research.depth_provenance_compare --capture <bundle>/capture.jsonl --parquet-file <closed-part-1.parquet> --parquet-file <closed-part-2.parquet> --output <new-report.json>
```

The exact normalizer AST digest must match reviewed source (optionally supplied
by `--collector-source`); only those extracted functions execute, never collector
startup. AST serialization follows the repository's Python 3.14 test contract.
The comparator independently decodes captured bytes, checks message digests,
side/offset/length/identity, reproduces approved normalization and compares full
ordered vectors with matching snapshot/receipt/identity fields. It verifies that
each selected file's size/mtime remains unchanged during reading.

An accepted queue row absent from supplied parts is `PENDING_OR_UNRESOLVED`.
`--normal-flush-established` records separately established operator evidence;
it does not perform a flush, and only changes absence to
`MISSING_AFTER_REPORTED_FLUSH`. A mismatch brackets queue/mutation/writer/storage;
there is no pre-write snapshot to attribute it specifically to Parquet encoding.
Restart counter reuse requires run, receipt and instrument identity, not snapshot
counter alone. Missing provenance remains unresolved.

| Observed evidence | Permitted attribution |
|---|---|
| Intrinsic defect in bytes, faithful later stages | First observable at application WebSocket return; upstream vs exchange origin unresolved. |
| Independent bytes differ from SDK vector | SDK/parser or wrapper boundary candidate, requiring a focused reproduction. |
| SDK matches bytes but approved normalization differs | Collector transformation candidate. |
| Queue accepted, selected flushed rows differ | Queue/mutation/writer/persistence boundary candidate. |
| Queue Full/error | Recorded delivery failure at the primary queue boundary. |
| Sound individual sides, latest-side cross/lock removed by subsequent updates | Observable asynchronous composite, with message membership and receipt/decode skew; atomic exchange simultaneity remains UNKNOWN. |
| Partial capture, missing parts, no anomalous examples | Unresolved for missing evidence; clean observations cannot certify other windows. |

Intrinsic row defects and latest-side BBO/skew/recovery are descriptive diagnostics.
The existing 1,500 ms pairing convention is reported, not changed. These diagnostic
recovery intervals are not replacement Issue #5 quarantine masks. Every comparison
reports `source_qualification=NOT_GRANTED`; all 116 PR #33 exclusions remain binding.

## Verification and measured overhead

All input packets, Parquet outputs and diagnostic bundles are newly
generated synthetic fixtures under ignored temporary/report paths. No historical
market archives or October 19-23 reserve sessions are read.

Windows, Python 3.14.8, pinned dhanhq 2.2.0:

```text
.venv-unified/Scripts/python.exe -m pytest -q -p no:cacheprovider --basetemp=tmp/issue34-win-pinned-final
916 passed, 6 skipped in 115.01s
.venv-unified/Scripts/python.exe -m compileall -q backend collectors tools
exit 0
foreach tests/*test.js: node <file>
9 suites passed
.venv-unified/Scripts/python.exe -m tests.smoke_test
PASS
.venv-unified/Scripts/python.exe -m pip check
No broken requirements found.
```

Native WSL Ubuntu, isolated CPython 3.14.8 and pinned dhanhq 2.2.0, with only
tracked/specified source copied to a private Linux filesystem and a local fixture
Git commit (no credentials, captures or archives copied):

```text
python -m pytest -q -p no:cacheprovider --basetemp=/tmp/nf34-native-final
922 passed in 54.29s
python tools/ops/unified_linux_verify.py
PASS; broker_imports=0, broker_connections=0, terminal_drops=0, transport_gaps=0
python -m tests.smoke_test
PASS
python -m compileall -q backend collectors tools
exit 0
```

The Linux gate uses private synthetic local sockets and verifies unit syntax with
synthetic paths; it performs no service actions. Its deliberately induced slow
observer drop/disconnect is attributed, with terminal continuity preserved.

The full suite includes 34 new provenance test cases: buffered/stacked messages,
default-off and one-shot arming, immutable primary rows/Parquet, split row parts,
duplicate/invalid/nonfinite rows, redaction, queue Full/error, worker start/write
failure, hard caps, idle timer, reconnect, hook exception/watchdog and stage-specific
mutations. Correctness fixtures use a deterministic budget clock to avoid turning
OS preemption into random assertions; benchmark hooks use actual monotonic time.

Environment diagnostics are retained, not hidden: an initial Windows run used
the general `.venv` with SDK 2.3.0 and correctly failed the two existing pinned-SDK
artifact checks. It was not changed; final checks use `.venv-unified` 2.2.0.
WSL tests on the Windows mount correctly rejected its Unix IPC permissions;
the native Linux source copy required Git metadata for an existing offline
orchestration fixture. These were test-environment corrections, not relaxed
assertions or production changes.

### Final-source benchmark

Intel Core i7-14650HX, 16 cores / 24 logical processors; Windows 11 build 26200
and native-filesystem WSL2 Ubuntu / Linux 6.6.87.2 / glibc 2.39 on the same host.
Both use Python 3.14.8, dhanhq 2.2.0. Windows and Linux runs were sequential,
after the test suites; neither is a dedicated real-time host or Oracle hardware.

```text
python -m tools.research.depth_provenance_benchmark --output-dir <new-private-synthetic-output> --samples 1000 --pause-s .01
```

Exactly 1,000 side iterations per mode, 200 levels per side, 500 stacked BID/ASK
messages; 10 ms requested pause per side, same bytes/IDs/receipt times in each
mode. Time includes actual SDK/parser, normalizer, hooks and synthetic primary
queue; primary Parquet writes are outside timing. Disabled runs precede enabled
runs. Added time is the difference at matching input indices, not randomized
causal isolation of CPU cost. Enabled distributions include only samples active
at entry, including the sample that triggers disarm; all 1,000 primary iterations
continue. Tail estimates from these small, truncated samples are descriptive.

| Runtime/mode | Active samples | Median / p99 / p99.9 / max (ms) |
|---|---:|---|
| Windows disabled | 1,000 | 1.749 / 3.646 / 9.251 / 109.479 |
| Windows enabled | 567 | 2.606 / 4.947 / 8.713 / 9.323 |
| Windows added at matching indices | 567 | 0.978 / 3.172 / 7.173 / 8.323 |
| Linux disabled | 1,000 | 0.660 / 1.368 / 5.123 / 54.259 |
| Linux enabled | 231 | 0.772 / 1.314 / 4.201 / 4.465 |
| Linux added at matching indices | 231 | 0.115 / 0.795 / 3.552 / 3.920 |

**Neither run meets the proposed added p99 <=0.5 ms / p99.9 <=2 ms acceptance.**
Both stop `INFLIGHT_HOOK_BUDGET` with one incomplete side, no worker exception,
and `capture_complete=false`. Windows retains 566 matching sides, Linux 230;
every retained byte-to-SDK-to-normalizer-to-disk comparison matches. Full-capture
`all_transformations_match=false` deliberately remains false because 1,000 sides
were not captured. Watchdog wall time includes OS/GIL preemption; these results
do not prove CPU-only hook cost or safe live acquisition latency.

In each mode and on both platforms, primary output is **200,000 rows**, 500 actual
WebSocket receives, two byte-identical Parquet parts and zero synthetic sink
drops. Part SHA-256 values are:

```text
e3e4549920703c131ac54e0481eadc94ada710753e63ded375ac31925002768d
b1152599c628e038a9067e10ed4d87361311563cc1193d5dca9817f72dd4c1aa
```

Each diagnostic high-water is two slots / 262,144 reserved bytes. Output is
6,033,148 bytes on Windows and 2,452,612 bytes on Linux. The primary sink is
deliberately non-congested; zero drops is not live queue/IPC/freshness acceptance.
Whole-process extra RSS is not measured. Benchmark source SHA-256:
`b7d0234ea2068e390c6e8223b8dd2decfb06330c7ddbc291fd6868801e2c1465`.

Machine-readable final outputs are ignored local artifacts under
`reports/generated/issue34-provenance-benchmark-20261025/windows-final/` and the
native Linux source copy's `reports/generated/issue34-final-benchmark/`.
Earlier development runs (1,000 sides at 1/10 ms and 200 at 50 ms) also stopped
on the watchdog; their partial results are retained locally and are not passing
evidence. No watchdog, strategy or quality-policy threshold was increased to
obtain a complete capture. The final measurements supersede those source
checkpoints, rather than retrying an unchanged benchmark until green.

## Retention, rollback and decision

No automatic deletion, rotation or background rearm is added. A prospective bundle
would be at most 128 MiB, retained privately and reviewed within seven days;
archival or deletion requires separate operator authorization. Raw diagnostic data must never enter
Git or public issue attachments. This patch does not collect such a bundle.

Rollback during a future authorized run is diagnostic disarm only: no socket
reconnect, primary flush, service action or history rewrite. Leave the partial
bundle intact. Code rollback would revert this focused patch through the normal
separately approved release workflow; no primary migration is required.

**GO for Draft source review; BLOCKED for prospective activation.** Approval here
covers implementation/local tests only. Performance acceptance, RSS, installed
collector/SDK hashes and fresh sole-owner verification remain activation gates.
The single next action is review this default-off Draft and its measured limits;
no collection or strategy qualification follows automatically.
