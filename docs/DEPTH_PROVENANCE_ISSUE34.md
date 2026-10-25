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

The 4 MiB bound covers reserved payloads, not total process RSS. At initial PR
publication the proposed 8 MiB extra-RSS acceptance target was unverified; the
first focused review below exceeded it. The final approved memory correction
below passes the memory gate but fails latency. Measurement includes allocator/thread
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

### Initial PR #38 benchmark (47d8e91)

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
checkpoints, rather than retrying an unchanged benchmark until green. The focused
review below supplies a better comparison design without erasing these failures.

## Focused overhead review, 25 October 2026

**One runtime correction only:** remove the redundant Python finite-value scan
from the diagnostic writer's `_write`. JSON's existing `allow_nan=False` detects
nonfinite doubles; on that exception the same bit-preserving conversion and
encoding runs. Finite and nonfinite serialized bytes, caps and error isolation
remain identical. No callback snapshot, metadata check, timestamp, lock, receive,
queue or watchdog behavior is removed or relaxed. The benchmark/tests/report
support this one correction, not another collector design.

An alternating 2,000-iteration encoder microbenchmark using the complete old/new
write functions and the same 200-level vectors found:

| Runtime | Old median / p99 (us) | New median / p99 (us) | Redundant scan median (us) |
|---|---|---|---:|
| Linux | 194.286 / 291.717 | 142.094 / 188.076 | 55.657 |
| Windows | 268.100 / 375.837 | 185.300 / 262.965 | 84.900 |

These isolate encoding into a memory stream, not filesystem/acquisition latency.
All finite and three nonfinite fixtures were byte-identical. Linux thread CPU
medians were 197.205 -> 143.672 us. Windows thread CPU increments were quantized
at 15.625 ms, so per-hook CPU readings there are not interpretable. The supported
benefit is less writer CPU/GIL work, not a demonstrated elimination of all tails.

### Measured costs and interpretation

The unmodified observer's separate intrusive Linux profile captured 2,000 sides
without watchdog disarm. Times below include profiling wrappers; nested costs
must not be added as independent latency contributions.

| Operation | Median / p99 wall time (us) |
|---|---|
| SDK vector copy | 38.185 / 78.011 |
| Normalized vector copy | 45.239 / 88.213 |
| Full decoded hook, including SDK copy/reservation | 57.091 / 112.674 |
| Full normalized hook, including metadata validation/copy | 85.350 / 152.519 |
| Receive hook, once per two-side message | 23.103 / 58.976 |
| Decode-start bookkeeping | 5.400 / 16.387 |
| Normalizing bookkeeping | 5.815 / 11.824 |
| Queue-start bookkeeping | 3.232 / 7.060 |
| Queue outcome/insertion | 10.263 / 33.235 |
| Lock acquisition, 10,001 measured acquisitions | 1.229 / 5.135 |
| Writer message | 72.918 / 289.789 |
| Writer side, before correction | 255.266 / 446.352 |

A separate direct scan of normalized identity fields took 22.226 us median on
Linux. Those validations and immutable vector copies preserve provenance; no
evidence justifies deleting them. The lock measurements do not show dominant
contention in this paced fixture and do not certify a congested live process.
The final intrusive profile recorded writer-side median/p99 199.415/372.000 us
(thread CPU median 198.525 us), consistent with the isolated encoder improvement.
Linux wall/CPU profiles were close; they do not demonstrate a large off-CPU/GIL
wait in these runs. OS preemption versus GIL waiting cannot be distinguished
from wall-minus-thread-CPU alone. The initial disarms have no contemporaneous
per-hook CPU/GC trace, so their exact individual cause cannot be recovered.

The old benchmark's retained primary dictionaries are a demonstrated artifact.
An otherwise matched 2,000-pair old-observer profile retaining both primary
streams grew RSS by 293,306,368 bytes (~280 MiB). The three longest disabled
calls were 50.071 / 71.367 / 94.768 ms, with thread CPU 48.807 / 70.915 / 94.375 ms
and generation-2 GC overlap 49.712 / 71.055 / 94.392 ms. These pauses were
synchronous allocation/GC work, not simply scheduling delay. Their alignment
with one arm also shows why fixed or strictly alternating order alone cannot
isolate the observer. This experiment does not prove GC caused each original
watchdog shutdown; no such retrospective attribution is made.

### Revised comparison protocol

Benchmark JSON is now schema 2 (offline tool only). Before/after runs use the
same benchmark, SDK 2.2.0, Python 3.14.8 and i7-14650HX host, sequentially after
regression checks. Parameters were fixed before final comparisons: 2,000 pairs,
200 rows/side, 10 ms requested pause/pair, 32-side warmup in both arms outside
capture, balanced DE/ED four-pair blocks with seed 340038. Receipt times are
identical within a pair and generated outside timing. Both arms retain only
the current rows, a 400-row writer audit and bounded timing/mock history.

Every primary row/update is compared before release. Both arms' SDK receives
are counted, and the existing writer verifies byte-identical 400-row Parquet
audits after timing. This replaces retaining hundreds of thousands of rows;
it does not claim full-stream Parquet comparison in this benchmark. Existing
full writer/golden regressions and the initial full-stream benchmark remain
separate evidence.

Only matched pairs with an active observer at entry enter both latency
distributions, including a triggering pair. After disarm, both arms continue
primary processing but neither suffix enters that comparison. Requested/active/
retained counts and unreconciled offsets expose loss; no rearm or retry is used.
Profile mode is explicitly intrusive and excluded from acceptance measurements.
Wall and thread CPU clocks bracket the same callback. RSS samples occur outside
callback timing; cached Windows ctypes bindings avoid repeated sampler setup.
Manual stop means `capture_complete=false` even if all requested sides match:
this is a bounded synthetic experiment, not source/session certification.

```text
python -m tools.research.depth_provenance_benchmark --output-dir <new-directory> --samples 2000 --pause-s .01
python -m tools.research.depth_provenance_benchmark --output-dir <new-profile-directory> --samples 2000 --pause-s .01 --profile
python -m tools.research.depth_provenance_benchmark --output-dir <new-memory-directory> --memory-pressure
```

The memory command is a separate fresh-process fixture. It admits 32 distinct
64,240-byte application messages while a diagnostic header write is gated for
at most two seconds, then drains/stops explicitly. Zero SDK sides are decoded;
this is intentionally incomplete memory evidence, not a latency/capture pass.
Current and process high-water RSS include the writer/encoder. Warmed paired RSS
alone cannot certify startup/full-queue memory. RSS is process-wide and includes
allocator and benchmark state; it is not an exact live collector delta.

### Final balanced results

All four runs retained all 2,000 sides with every message offset reconciled,
matching SDK/normalization, 400,000 identical primary rows/arm, 1,000 WebSocket
receives/arm, matching updates and byte-identical 400-row Parquet audits. No
worker error or watchdog disarm occurred. Manual stop leaves the bundle explicitly
non-certifying. Old/new means the encoder at `47d8e91` versus the single correction;
both use the same schema-2 benchmark (`a8e87b4684bd5be3c67a7eed6a3bd6750b5b8d8961f0991976d927571d8cfb19`).

| Runtime / encoder / arm | Median / p99 / p99.9 / max (ms), n=2,000 |
|---|---|
| Linux old disabled | 0.261 / 0.549 / 0.702 / 0.760 |
| Linux old enabled | 0.412 / 0.808 / 1.027 / 1.360 |
| Linux new disabled | 0.256 / 0.455 / 0.599 / 1.232 |
| Linux new enabled | 0.413 / 0.686 / 0.930 / 1.453 |
| Windows old disabled | 0.381 / 0.715 / 0.874 / 1.092 |
| Windows old enabled | 0.590 / 1.118 / 1.351 / 1.581 |
| Windows new disabled | 0.381 / 0.761 / 1.012 / 1.501 |
| Windows new enabled | 0.588 / 1.100 / 1.325 / 1.679 |

| Paired enabled minus disabled | Median / p99 / p99.9 / max (ms) | Existing latency gate |
|---|---|---|
| Linux old | 0.155445 / 0.351472 / 0.503189 / 1.012060 | PASS in this fixture |
| Linux new | 0.152281 / 0.317121 / 0.575995 / 1.069639 | PASS in this fixture |
| Windows old | 0.218750 / 0.552145 / 0.805211 / 1.100000 | FAIL p99 |
| Windows new | 0.220600 / **0.501827** / 0.992217 / 1.141900 | **FAIL p99**, even though close |

Targets remain added p99 <=0.5 ms, p99.9 <=2 ms and per-hook watchdog 2 ms.
No unchanged run was repeated to obtain passing tails. Version comparisons are
sequential single runs; CPU frequency, scheduler/GIL effects and allocator state
are not experimentally isolated across versions. Only the encoding microbenchmark
demonstrates the localized speedup; the pipeline tail difference is not conclusive.
Two thousand observations also provide weak p99.9 estimation and no burst/live
IPC/freshness certification. These better measurements do not invalidate original
failures or lift any source exclusions.

Warmed final paired RSS increased by 692,224 sampled bytes / 73,728 process-peak
bytes on Windows and 208,896 / 229,376 on Linux. The separate fresh-process
pressure fixture is the relevant warning against treating those small deltas
as a total memory bound:

| Final memory-pressure fixture | Windows | Linux |
|---|---:|---:|
| Baseline process RSS (bytes) | 109,707,264 | 132,984,832 |
| Maximum observed worker RSS (bytes) | 117,805,056 | 142,053,376 |
| Process peak RSS after capture (bytes) | 124,579,840 | 146,747,392 |
| Peak increase over fresh baseline | **14.184 MiB** | **13.125 MiB** |
| Largest sampled current-RSS increase | 7.723 MiB | 8.648 MiB |
| Held-record high water / final held | 32 / 0 | 32 / 0 |
| Stop reason | DIAGNOSTIC_QUEUE_FULL | DIAGNOSTIC_QUEUE_FULL |
| Diagnostic file bytes | 2,748,811 | 2,748,683 |

No payload/output cap was exceeded. Actual RSS fails the proposed <=8 MiB
additional-memory target; four-MiB reserved payload capacity is not a total-RSS
claim. The isolated `normalizer_digest` probe (fresh process, SDK already imported,
source text loaded before baseline, no writer thread) raised peak RSS by
12,976,128 bytes on Windows and 11,599,872 on Linux, taking 26.756 / 29.777 ms.
It constructs the whole collector AST to fingerprint selected functions. This is
startup work, not synchronous callback work, and independently explains a large
memory contribution. No second change to fingerprint construction is made.

Reproducibility: final JSON/raw pairs/GC records are in ignored
`reports/generated/issue34-overhead-review-20261025/windows-balanced-after/`,
the private Windows `47d8e91` worktree's `reports/generated/issue34-balanced-before/`,
and native Linux source copies' `reports/generated/issue34-overhead/{balanced-before,balanced-after}/`.
Pressure results are in `windows-memory-after/` and `linux-memory-after/` alongside
those roots. Original artifacts remain intact. These are synthetic data only.
Windows checkout line endings change the old helper's raw file digest relative
to Linux; the commit and normalizer contract are the same. Each JSON records its
actual helper and benchmark digests; neither certifies an installed VPS artifact.

Regression after the encoder correction: Windows **921 passed, 6 skipped**;
Linux **927 passed**, Linux offline acceptance PASS, smoke/compileall PASS,
and nine JavaScript suites PASS. New cases verify no finite prescan, exact
nonfinite-bit/byte equivalence, immutable records and balanced benchmark/primary
audit semantics. Existing cap/failure/default-off/SDK/writer/IPC tests remain.
The final PR checks verify the publication revision; benchmark commands use real
clocks, while the benchmark's small correctness fixture uses a fake watchdog
clock to avoid scheduler-dependent assertions.

Final full-suite commands (pinned environments, Python 3.14.8 / SDK 2.2.0):

```text
.venv-unified/Scripts/python.exe -m pytest -q -p no:cacheprovider --basetemp=tmp/issue34-overhead-final-win
921 passed, 6 skipped in 53.12s
python -m pytest -q -p no:cacheprovider --basetemp=/tmp/nf34-overhead-final-all
927 passed in 48.87s
python tools/ops/unified_linux_verify.py
PASS; broker_connections=0, terminal_drops=0, transport_gaps=0
python -m tests.smoke_test
PASS on Windows and Linux
python -m compileall -q backend collectors tools
exit 0 on Windows and Linux
foreach tests/*test.js: node <file>
9 suites passed
```

## Final approved startup-memory correction and decision

**BLOCKED.** The single approved memory optimization passes the local cold-RSS
tests, but the frozen callback runs fail the unchanged latency requirements.
Stop this implementation scope; no further optimization or retry is authorized.

Only runtime fingerprint preparation changes. `runtime_normalizer_digest` streams
tokens and AST-parses the six required, unconditional, undecorated top-level
definitions in source order. It never executes source. The original
`normalizer_tree` / `normalizer_digest` still parse the complete module and remain
the independent offline reference used by the comparator. Current source yields
the identical digest in both implementations:
`68835c94ec3c714f70e29faab07e2e6f83de857a6bfe6730a27d8627b0ef9349`.
Full collector/helper/SDK file hashes, instrument identity, decoder order, primary
normalization, callback work and capture schema are preserved.

Preparation fails closed on missing/duplicate/nested/conditional/async/decorated
required definitions, unsupported module-level normalizer references/bindings,
malformed selected definitions and tokenization errors. Resource guards limit
collector source reads to 512 KiB (+one overflow byte), captured token text to
16,384 characters and selected tokens to 4,096. These are startup-verification
bounds, not strategy/source-quality changes. Preparation completes before arming;
ordinary startup still never calls the arm API. No expensive check is deferred
into a market-data callback or hidden ahead of the measurement baseline.

### Frozen verification

`reports/generated/issue34-final-memory-20261025/protocol.json` was frozen before
acceptance measurements. On the same i7-14650HX host, Python 3.14.8 / SDK 2.2.0:
one fresh-process memory run per case/platform, then one 2,000-pair callback run
per platform, sequentially after all regression processes completed. Callback
warmup (32 sides/arm), balanced DE/ED seed 340038 and 10 ms requested pause are
unchanged. No acceptance run was repeated, profiled, selected away or retuned.
Source hashes matched the frozen protocol before and after measurements.

Cold RSS baseline follows only ordinary SDK/pandas/Arrow dependency loading and
precedes **first diagnostic source import/compilation**, extraction, metadata,
thread, queue and encoder work. No AST-derived test harness runs before this
baseline. Diagnostic source is explicitly compiled to include a bytecode-cache
miss. Process high-water counters are never reset or trimmed. Acceptance uses
the conservative final peak minus initial **current RSS**; all six runs had zero
prior high-water margin, so no earlier peak was subtracted or hidden.

| Cold memory fixture | Windows extra peak MiB | Linux extra peak MiB | <=8 MiB |
|---|---:|---:|---|
| 32 distinct 64,240-byte application messages | 4.035156 | 3.750000 | PASS |
| Messages + 16 SDK/normalized 200-level side vectors | 4.210938 | 4.312500 | PASS |
| Same side vectors with nonfinite encoder fallback | 3.210938 | 4.500000 | PASS |

Side inputs use independently unpacked SDK-width quantities/orders at uint32
maxima; they do not share one integer object across every row. Fixtures are
verified against the pinned SDK. The diagnostic header writer is gated for at
most two seconds to fill capacity, then released. Every case reaches **32 held
slots**, stops `DIAGNOSTIC_QUEUE_FULL`, drains to **zero held**, reports no worker
error and stays within output/record bounds. These intentional cap-stop bundles
are incomplete evidence. Actual RSS includes allocator/encoder work, rather than
equating the four-MiB reservation with total process memory. Old/new peak deltas
are not subtracted to manufacture a precise component saving; the new baseline
is stricter and includes first diagnostic import/source compilation.

### Callback failures

Both modes process all 2,000 inputs, producing identical **400,000 primary rows
per arm**, matching decoded updates, 1,000 WebSocket receives/arm and identical
400-row Parquet audits. All retained WebSocket-to-SDK-to-normalizer records match.

| Runtime | Matched active pairs / retained sides | Disabled median / p99 ms | Enabled median / p99 ms | Added p99 / p99.9 ms |
|---|---|---|---|---|
| Windows | 495 / 494 | 1.371700 / 3.151558 | 2.384900 / 3.799072 | **2.065246 / 2.467208** |
| Linux | 2,000 / 2,000 | 0.666903 / 1.152276 | 1.090487 / 1.691890 | **0.865866 / 1.235675** |

Limits remain added **p99 <=0.5 ms, p99.9 <=2 ms**, and the **2 ms per-hook
watchdog**. Windows exceeds both percentile targets and stops
`INFLIGHT_HOOK_BUDGET` on the 495th active pair: one active side is lost in-flight
and 1,505 subsequent pairs run with diagnostics disarmed. Total requested sides
not retained: **1,506**. Unreconciled message offsets and `capture_complete=false`
are explicit. Both arms' full primary processing continues unchanged. The
495-pair distribution includes the triggering pair and is censored by disarm;
it does not certify a full 2,000-side enabled run.

Linux retains all 2,000 sides with all offsets reconciled and no watchdog stop,
but exceeds the p99 target. Manual closure still means `capture_complete=false`;
it is not session/source certification. Added maxima: Windows 2.517300 ms, Linux
1.461669 ms. Windows added median is 0.882000 ms; Linux 0.383460 ms.

These measurements are worse than the earlier paced runs in both primary and
enabled arms. Host/scheduling/allocator contributions were not isolated in this
frozen run, and Windows thread-CPU readings remain coarse. No causal performance
claim, noise exemption or revised target is justified. Both measured failures
stand; no additional profile, benchmark retry or code adjustment follows.

### Correctness and regression evidence

Focused suite: **73 passed in 6.84s**, including independent full-AST conformance,
CRLF/tabs/multiline/inline/nested formatting, body mutations, source order,
decorators, duplicates including balanced duplicate/missing names, unsupported
bindings, malformed/oversized source, bounded reads, no whole-module AST call in
runtime, hash preservation and inert startup failure. The existing full-AST
reference was not replaced with the extractor under test.

```text
.venv-unified/Scripts/python.exe -m pytest -q -p no:cacheprovider --basetemp=tmp/issue34-final-memory-win-tests
948 passed, 6 skipped in 115.21s
python -m pytest -q -p no:cacheprovider --basetemp=/tmp/nf34-final-memory-tests
954 passed in 54.32s
python tools/ops/unified_linux_verify.py
PASS; broker_connections=0, terminal_drops=0, transport_gaps=0
python -m tests.smoke_test
PASS on Windows and Linux
python -m compileall -q backend collectors tools
exit 0 on Windows and Linux
foreach tests/*test.js: node <file>
9 suites passed
```

Acceptance commands (once for each of Windows and native-filesystem WSL Linux):

```text
python -m tools.research.depth_provenance_benchmark --output-dir <new-case-directory> --memory-pressure --memory-payload <messages|sides|nonfinite>
python -m tools.research.depth_provenance_benchmark --output-dir <new-callback-directory> --samples 2000 --pause-s .01
```

Machine-readable results and `decision.json` are preserved under the ignored
`reports/generated/issue34-final-memory-20261025/` root; Linux originals remain in
the private native source copy. Diagnostic source SHA-256:
`604e3fe1b1fb5fcf3c4d9a5ef09138740d503503c11252926b55a8fa91c02a14`;
benchmark SHA-256:
`c96d59ae3e93df94e4b9ef8cc53ae75106d628ae6f6fa419bc1f9f1de1966ea7`.
No historical session or October 15 audit was rerun. Existing source exclusions,
reserved data, collector ownership, SDK and production configuration are unchanged.

## Retention, rollback and decision

No automatic deletion, rotation or background rearm is added. A prospective bundle
would be at most 128 MiB, retained privately and reviewed within seven days;
archival or deletion requires separate operator authorization. Raw diagnostic data must never enter
Git or public issue attachments. This patch does not collect such a bundle.

Rollback during a future authorized run is diagnostic disarm only: no socket
reconnect, primary flush, service action or history rewrite. Leave the partial
bundle intact. Code rollback would revert this focused patch through the normal
separately approved release workflow; no primary migration is required.

**Final decision: BLOCKED. No further code changes under this scope.** The approved
startup-memory correction passes the measured RSS gate; latency and full Windows
capture requirements fail. Preserve this Draft with diagnostics disabled. Source
rollback would revert only this approved startup path to `b917692`; no data/schema
migration is needed. Installed collector/SDK hashes and sole-owner state remain
unverified. No merge, deployment, restart, live activation or historical
qualification is authorized or performed.
