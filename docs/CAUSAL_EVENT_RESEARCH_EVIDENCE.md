# Causal order-flow event research evidence V1

## Audit and scope

Existing storage was insufficient for the requested contextual research:

- `backend/app.py:handle_engine_outputs` retains full event objects in the existing
  `EVENT_HISTORY_SIZE` ring (default 100), but `/api/events` returns compact UI
  events. Neither previously froze AMT, major liquidity, execution or rolling flow.
- `backend/replay_engine.py:_record_events` / `JsonlWriter` retain event payloads
  in `events.jsonl`, independently of frame sampling, but lacked that context.
- Feature snapshots are current/as-of outputs, not a durable per-event context
  journal. Sampled replay frames cannot recover unsampled event context later.
- `PaperSignalJournal` stores paper signals only. `AnalystLevelTrail` samples AMT
  display levels; neither contains the required event evidence.
- Phase 9 outputs sample Setup/Signal observations. The retained Issue #8 study
  found only two absorption major-region witnesses and full original execution
  quality for 213/2,021 absorption observations. Later snapshots cannot fill these.

The implementation adds **optional fields to existing event outputs**, not a new
journal, database, acquisition owner, service, queue or decision rule. Event,
Feature, Setup, Signal and PaperPlan classifications/thresholds remain unchanged.

## Opt-in use, existing outputs

Default is disabled, with no capture snapshot, context serialization or I/O.
For a future approved installation, the terminal's existing environment may set
`NIFTYFLOW_EVENT_RESEARCH_CAPTURE=1`. This document does not authorize activation,
restart or deployment; the normal deployment command remains `bash deploy.sh`.

Export the existing live endpoint:

```text
GET /api/events?research=true&limit=200
```

It returns `event_research_history`, `events`, `capture` counters and `retention`.
The default `/api/events` response and compact websocket payloads are unchanged.
Exported records can be saved privately as JSON/JSONL and deduplicated by session,
engine event ID, anchor and availability. No credentials or raw packets are added.

For a separately approved offline replay, use the existing Python interface:

```python
replay = ReplayEngineV1(capture_event_research=True)
summary = replay.run(records, output_dir=new_private_output_directory,
                     source_manifest=manifest)
```

`records` and `manifest` come from the existing `merge_records(config, stats)`;
normal source qualification and opening-state/warmup requirements still apply.
Use a NEW output directory: the existing writer opens `events.jsonl` for writing.
No replay or historical cache is rebuilt automatically. The timeline/cache path
remains capture-disabled; this additive research payload changes no cache policy.

## Causal record

`research_evidence` uses `NIFTYFlow-EventResearch-V1`, for the three finalized
candidate classifications only. It preserves event identity, direction, quantity
confidence/evidence class, price, complete-window flag, anchor, logical completion
and **actual finalized availability**. Replay also retains the current original
receive-order tuple; live does not fabricate a microsecond/order key.

Capture occurs at emission, after Feature ingests the event, before subsequent
callback context refresh. A snapshot is explicitly evaluated at availability,
never logical expiry. Same-time events in one callback share one context snapshot.
AMT, major liquidity, execution, rolling classified flow, quotes and source-quality
metadata are detached from mutable engine state. No later refresh fills blanks.

For example, anchor+2s logical completion emitted at anchor+5s captures at +5s.
Execution may still be the previously published quote-driven context; its original
source timestamp and age remain visible. This phase is recorded explicitly as
`AT_EMISSION_BEFORE_POST_CALLBACK_REFRESH`. It is not a claim all engines have
processed the triggering packet. Cross-stream microsecond precision remains
limited by existing live timestamp contracts; no timestamps are manufactured.

Context entries expose status, source timestamp, age and payload. Future-dated
context payloads are rejected. Missing data is `MISSING`; stale data retains its
original payload and is labeled `STALE`. Research age limits are the existing V1
defaults: AMT 15s, major 2.5s, execution 5s. Original source quality/status remains
in the snapshot; these labels neither change analytical eligibility nor certify
custom deployment freshness settings. `CAPTURED` means a record was built, not
that its market evidence was healthy, complete or contract-verified.

## Bounds, gaps and durability

- At most 1,000 capture attempts per observed IST day; bounded ID deduplication.
  Budget renews only on a later day; older-day observations are counted/skipped.
- At most 16 research records per emission callback, preventing a mass-finalization
  burst from scaling capture work with all 2,000 pending events. Every market/event
  observation still follows its original ingestion and broadcast path.
- Maximum compact serialized record 32 KiB. Nested collections cap at 64 members,
  nesting at eight, strings at 512 characters. `PARTIAL` and `omitted_paths`
  disclose truncation; `SIZE_LIMIT` omits context explicitly. An incomplete major
  list NEVER establishes absence of qualifying regions.
- `capture_errors`, `invalid_event_identity_or_time`, `duplicates`, `batch_skipped`,
  `capacity_skipped`, `earlier_day_skipped`, `size_limited`, count and timing metrics
  are exposed. Capture errors do not interrupt market ingestion or leak exception
  text; affected valid events receive `CAPTURE_ERROR` evidence.
- Live uses the **existing bounded event ring**. Its default serialized evidence
  bound is 100 x 32 KiB plus existing event objects and Python object overhead.
  A one-day replay adds at most 1,000 x 32 KiB of evidence to its existing output.
- Live is **not restart-durable and not an automatic full-session journal**.
  Export before eviction; a restart/reset loses unexported ring entries. Counters
  describe this process, not durable cross-restart completeness. Event IDs alone
  are not globally unique. Completeness cannot be inferred from captured records
  when any skip/truncation/export gap exists. This deliberately avoids synchronous
  filesystem writes/fsync in the market callback or another background worker.

Historical research must preserve its existing source-quality masks, cumulative
state and contract-provenance limitations. A missing record/context is not a clean
negative control. This does not backfill the five previously studied sessions.

## Validation (Windows, 2026-10-24)

Focused tests cover actual availability, all three candidate families, immutable
context, missing/stale/future context, deduplication, disabled capture, daily/byte/
batch bounds, capture failures, existing live export, JSONL replay and unchanged
Feature outputs. A 2,000-event synthetic callback retains all original UI events
and Feature ingestions while capturing 16 and reporting 1,984 research skips.

Synthetic overhead benchmark: five fresh callback harnesses x 500 single-event
callbacks per mode, 30 major regions x three members, existing 100-event ring.
Windows 11 build 26200, Intel64 Family 6 Model 183, Python 3.14.8:

| Mode | Callback median | p95 | maximum | Maximum evidence bytes |
|---|---:|---:|---:|---:|
| Disabled | 0.249 ms | 0.310 ms | 27.108 ms | 0 |
| Enabled | 1.301 ms | 1.540 ms | 57.921 ms | 9,635 |

Enabled capture has measurable overhead (~1.05 ms median in this fixture).
Scheduling outliers and actual market/IPC load are NOT certified by this isolated
benchmark. This is not production verification or proof of zero future drops.
The default remains disabled. Benchmark artifacts are private/ignored, not raw
market data committed to Git. Existing strict IPC integrity checks remain intact.

Test commands/results and Draft PR CI status are reported in the PR. Production
services, collector locks, historical data and acquisition code were untouched.

Local verification commands and results:

```text
.venv-unified/Scripts/python.exe -m pytest -q
817 passed, 6 skipped in 53.28s (Windows; platform/optional skips retained)
.venv-unified/Scripts/python.exe -m tests.smoke_test
PASS
.venv-unified/Scripts/python.exe -m compileall -q backend
exit 0
node tests/<each existing *_test.js>
9 suites passed
```

The existing WSL Python environment lacks pytest (`No module named pytest`), so
focused Linux pytest was not executed locally. No packages were installed to
change that environment. Linux CI results must be checked on the Draft PR.

Additional credential-free Linux acceptance:

```text
wsl -d Ubuntu -- /mnt/d/Projects/Trading/niftyflow-terminal/.venv-unified-linux/bin/python tools/ops/unified_linux_verify.py
PASS (Linux 6.6.87.2 / Python 3.12.3)
```

The existing sustained 200-level / 50-equity traffic test reported zero terminal
drops, zero transport gaps, one intentional disconnect and one slow-observer drop;
broker imports/connections were both zero. This exercises the default disabled
capture path. Enabled capture has synthetic callback/burst coverage above, not
production or enabled-capture live IPC certification. Skipped focused Linux pytest
remains distinct from this successful stdlib-only Linux acceptance.
