# Depth callback stalls — 21 October 2026

## Finding and scope

Confirmed application defect: `backend/app.py::handle_engine_outputs` forced a
complete rolling Feature snapshot **for every finalized event in one callback**.
An expiry batch repeated the same rolling-window scans, serialization and UI
publication N times. The patch moves the aggregate publication after the loop.
Every event still reaches `feature_engine.on_event`, the existing bounded event
history and its individual UI broadcast, in the original order. The final Feature
state and event payloads are unchanged. Aggregate UI/history samples now represent
the completed batch instead of each intermediate event insertion; this is not a
loss of source market observations. Separate callbacks still force publication.

This is a measured callback/backpressure defect, **not conclusive attribution of
all October 21 stalls**. No production profiler was installed or attached, and the
retained journal does not identify the engine stage or expired-event batch size.
The stress fixture uses the existing 2,000-candidate cap; that rate has not been
established in production. Do not declare the live incident resolved from this PR.

## Retained production evidence (read-only inspection)

The terminal journal for 09:14–09:30 IST and retained localhost health/disconnect
records were inspected over SSH. No services or production files were modified.

| Observation | Exact evidence | Interpretation |
|---|---|---|
| 09:15:20 rejection | sequence 150532, depth age 2778 ms; age at read 2775.349 ms; processing residence 0.118 ms | Already late before callback dispatch; not caused by waiting in the terminal processing queue for this event. |
| First connection closure | `peer_closed`, 09:15:20.366; high-water 16; max age at send 2775.558 ms | Distinct from a queue-full drop. Per-connection maxima cannot locate the precise upstream delay. |
| 09:15:52.762 rejection | sequence 152409, `callback_budget`, age 7878 ms; age at read 4.316 ms; residence 0.062 ms | Arrived fresh, then stalled in callback execution/scheduling. Event age is not itself a stage-duration measurement. |
| First queue-full | 09:15:47.050; last enqueued sequence 152568; enqueued 1667, sent 1537; pending/high-water 128 | Same connection; closure occurred during the approximately 09:15:44.888–09:15:52.762 callback interval. Temporal linkage confirmed; which thread stalled and why remains unproven. |
| Second queue-full | 09:22:19.453; last enqueued sequence 182362; enqueued 28685, sent 28556; pending/high-water 128 | No matching retained callback rejection in that interval. Causal attribution unresolved. |

Later cumulative health reported five terminal drops, 21 reconnects, four slow
callbacks, maximum callback 12925 ms and maximum JSON decode 7862.845 ms. Those
maxima have no per-occurrence timestamps and must not be assigned to the morning
incidents. A small JSON frame can also suffer scheduler/page-fault/GC delays.
The later host snapshot had 975064 KiB RAM; terminal RSS 78976 KiB and swap
206740 KiB. Unit CPU and memory limits were unlimited. These support investigating
host pressure but do **not** prove swapping caused a particular stall.

The collector's healthy acquisition and flushed Parquet are operator-provided
live evidence; this investigation did not rewrite or certify historical files.

## Code path and loss behavior

`Publisher.publish` -> bounded distributor -> per-consumer sender/socket ->
`Subscriber._read_ahead` -> bounded ordered processing queue -> `consume` /
`_deliver` -> `LocalAdapter.on_event` -> `app.on_depth` -> paired OrderBook ->
Liquidity + Major Liquidity -> Feature book/liquidity -> Event `on_book/flush` ->
`handle_engine_outputs` -> aggregate Feature snapshot/UI.

The socket reader is already separate from callbacks. CPU/GIL contention or a
process-wide pause can affect both; a callback delay is not automatically proof
of socket-reader backpressure. The controlled Linux comparison below demonstrates
that this particular repeated-work workload can cause a publisher queue-full.

No queue sizes, 2500 ms freshness/callback budget, 1500 ms pairing tolerance,
transport ordering, acquisition ownership, signal thresholds or engines changed.
Existing stale/gap/overflow handling still resets continuity-dependent state.
Production must classify the rejected/disconnected intervals PARTIAL: the first
queue-full reconnect was at 09:16:01.515, the second at 09:22:22.105. These are
connection boundaries, **not verified recovery boundaries**; eligibility resumes
only after the existing fresh paired-book/core-feed bootstrap and analytical
warm-up. Exact first-missing and first-ready sequences are not retained here.
Do not bridge those gaps or reinterpret the session as continuous.

## Reproduction and measurements

`tests/depth_callback_test.py` compiles the actual app callback functions into
isolated real engines without importing app startup, reading credentials or
loading market archives. Its comparison oracle retains the exact old handler.
Synthetic 200-level sides and 2,000 valid flow anchors produce one expiry batch.
Tests compare every UI event, all Feature ingestion counts, the unchanged
100-event history tail and the final Feature state against baseline.

Local Windows Python 3.14.8, Intel64 Family 6 Model 183 Stepping 1 (24 logical processors), same workspace/interpreter, bounded synthetic input:

| Measurement | Baseline | Corrected |
|---|---:|---:|
| Unprofiled expiry callback | 1813.113 ms | 56.109 ms |
| Full aggregate snapshots for batch | 2000 | 1 |
| Ordered event outputs / Feature inputs | 2000 / 2000 | 2000 / 2000 |
| cProfile callback (separate diagnostic run) | 5043 ms | 137 ms |

Profiler overhead is substantial; do not compare profiled and unprofiled times.
In the baseline profile, 4867 ms was in Feature snapshots; Event finalization was
74 ms. Normal depth processing without expirations did not reproduce an 8-second
stall. Timings are single-run measurements on this workstation, not Oracle SLAs.

Local WSL2 Linux 6.6.87.2, Python 3.12.3: the same baseline/corrected callback was
inserted into the existing sustained load test (20 Hz 200-level sides,
futures/spot, 250-quote bursts over 50 equities, stalled disposable observer,
500 ms terminal pause, forced reconnect and cold AMT recovery).

- Baseline: rejected, 1889 ms max callback, one terminal queue-full (high-water
  128), 536 queued market observations discarded during mandatory reset. This
  demonstrates loss even below the callback budget; no threshold was relaxed.
- Corrected comparison: PASS, 509 ms max callback (includes deliberate 500 ms
  pause), zero terminal drops/gaps, processing high-water 548/1024, all 50 equities.
  The intentionally stalled observer still dropped once, independently.
- The forced disconnect is intentionally PARTIAL in both variants; delivered
  totals must not be confused with continuous acquisition totals. No missing
  observations are silently replayed, coalesced or repaired.

Reproduce without market data:

```bash
python -m tests.depth_callback_test          # unprofiled before/after
python -m tests.depth_callback_test --ipc    # Linux real sockets, strict corrected acceptance
python -m pytest -q -s tests/depth_callback_test.py
```

## Verification

- Windows `.venv-unified/Scripts/python.exe -m pytest -q`: **664 passed, 6 skipped**, 61.57 s. Unix-specific cases are exercised separately below.
- Focused callback/IPC: **10 passed, 2 skipped** on Windows.
- `tests/phase1_event_engine_test.py tests/event_availability_test.py tests/feature_engine_v1_test.py`: **30 passed**.
- Linux callback, burst, and real Parquet writer integration: **5 passed**; existing synthetic historical fixture bytes preserved and exact written row totals checked.
- Linux `tools/ops/unified_linux_verify.py`: **all 10 checks PASS**, including observer isolation, writer-independent acquisition, process cleanup and synthetic systemd syntax validation.
- Compileall (`backend collectors tools tests`), offline smoke and all seven JavaScript suites: **PASS**.

Only `backend/app.py`, the focused test and this report are changed. No deploy,
restart, broker access, cache rebuild, historical-data edit or strategy change.
Review this focused mitigation independently of production approval. Full live
attribution still needs incident-time per-stage CPU/wall latency and host-pressure
evidence if pauses recur; unrelated transport/host delays are not fixed here.

Final Linux focused run: **3 passed in 10.65 s**; callback maximum 506 ms, terminal publisher queue high-water **120/128**, processing queue high-water **548/1024**, **zero** stale/invalid rejections, slow callbacks, processing overflows, terminal drops or sequence gaps. The one observer drop and forced reconnect remain explicit.

## PR #18 CI follow-up: fixture construction versus live callback work

The merged Linux Actions run [39616865152](https://github.com/hashimm10/niftyflow-terminal/actions/runs/39616865152)
failed with 669 passed / one failed. The earlier branch run
[39616252273](https://github.com/hashimm10/niftyflow-terminal/actions/runs/39616252273)
also failed, while [39616292599](https://github.com/hashimm10/niftyflow-terminal/actions/runs/39616292599)
passed. These are Linux reproductions of the intermittent failure, not an
assertion that the original fixture failed on every host.

The quoted 554 ms callback / 79.76 ms send / 0.435 ms decode metrics belong to
39616252273. Its terminal connected at epoch ms 1792592570653 and queue-full
closed at 1792592571044: **391 ms after connection**, with 403 enqueued, 265
sent, pending/high-water 128. The merged-main run closed **462 ms** after
connection (556 ms maximum callback, 87.90 ms max send, 0.468 ms max decode).
The deliberate 500 ms sleep is only triggered after 700 ms from test start.
The connection-relative timing points to early setup rather than that pause,
but CI did not retain pause-start or transport-start phase timestamps; exact
overlap cannot be established from maxima alone. Local phase measurements place
fixture construction before the pause. The cumulative callback maximum includes
later processing/reconnection; it is not a timestamped profile of the failed
connection. The producer's 250-equity bursts and their overlap with the deliberate
pause remain in the test; neither has been declared unrealistic or removed.

`callback_load.actual_depth` was constructing all 2,000 historical candidates
and their Feature flow history **after the publisher and socket reader started**.
That construction is test setup, not production depth-callback behavior. It
competed for CPU/GIL scheduling with publisher, sender and reader threads in the
same test process. Send wall time includes scheduling delays; the retained
metrics alone cannot partition kernel socket wait from Python scheduling.
There is no evidence here requiring a production socket/queue change.

On local WSL Python 3.12.3 with affinity restricted to two CPUs, three unchanged
runs passed, but fixture construction cost **345, 347 and 363 ms inside the first
callback**, with terminal publisher queue high-water **72, 93, 80**. After moving
that construction before transport startup, three identical runs passed with
high-water **48, 104, 64** and maximum callbacks **503, 504, 507 ms**, including
the unchanged 500 ms pause. All had zero terminal drops, gaps, stale/invalid
rejections and processing overflows; processing high-water remained 548/1024.
Local runs did not reproduce the drop; the failed Actions runs provide that
Linux evidence. Do not present the local successful A/B as a deterministic
throughput threshold or proof of Oracle scheduling behavior.

The correction changes only the test fixture, this report, and repeated coverage
in the existing Actions workflow. Initial hello/session resets select the prepared
fixture; every reset after its first consumption discards it and creates fresh
engines. The actual first depth callback still finalizes all 2,000 events.
Traffic, queue capacities, pause duration, forced disconnect, observer isolation,
original packet timestamps and all strict acceptance predicates are unchanged.
The workflow requires three additional focused runs to **all** pass; it never
retries a failure until green.

A focused regression requires fixture preparation before the transport-start
boundary. The original callback defect is independently checked by the unchanged
batch-output test: substituting `backend/app.py` from pre-PR #18 commit `3a74b96`
produces the expected failure (2,000 aggregate snapshots instead of one), while
preserving its comparisons of ordered events and final Feature state. Thus the
negative regression no longer relies on an opportunistic socket disconnect.
The earlier real-socket before/after numbers in this report included fixture
construction inside the callback and were confounded by that extra work; the
isolated callback profile and exact snapshot-count regression remain valid.

Focused local validation: **20 passed, 2 Windows Unix-socket skips** for
`tests/depth_callback_test.py tests/ipc_load_acceptance_test.py`. The full local
Windows suite passed **665 tests, 6 Unix/platform skips in 51.17 s**.
No production files, services, IPC implementation, deployment path or historical
data were changed during this follow-up.

Corrected fixture commit `3b32d500736cb88224de47f6745be94dd0396fa3` passed both
[push run 39635435051](https://github.com/hashimm10/niftyflow-terminal/actions/runs/39635435051)
and independent [PR run 39635514478](https://github.com/hashimm10/niftyflow-terminal/actions/runs/39635514478):
**671 passed** in each full Linux suite (40.65/40.72 s), followed by **three
additional 4-test passes per workflow**, Linux acceptance, smoke, compileall and
all seven JavaScript suites. There were no failed attempts in these two workflows.

Across the six additional focused runs, callback maximum was **503 ms** including
the deliberate pause; terminal queue high-water was **93, 102, 100, 86, 62, 72**
out of 128 and processing high-water was 548/1024. Every run reported **zero**
terminal drops, sequence gaps, stale/invalid rejections, processing overflows and
slow callbacks; the intentionally disconnected observer and forced reconnect
remained explicit. The test also ran once inside each full suite, for eight
successful GitHub-hosted executions of the repaired stress test. These are finite
repeatability measurements, not a guarantee against arbitrary host starvation.
