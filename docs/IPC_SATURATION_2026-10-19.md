# Terminal subscriber saturation, 19 October 2026

Production baseline: `bb602936c1c71ea9365ecc4c397b15b0598dc19e`.
Investigation used read-only localhost health requests and filtered journal
history over SSH. No production files, units, releases or services were changed.

## Evidence and attribution

The inspection found 12 terminal queue-full drops and 15 reconnects, later than
the initial operator snapshot of five drops/seven reconnects. Acquisition had no
publisher losses, all 50 constituents remained fresh and equity writing reported
zero errors/drops. Over a four-second sample the publisher advanced 307 frames;
that modest average does not measure instantaneous bursts.

At 09:25:08 IST, terminal sequence 82687 (equity security 3499) was rejected at
2590 ms since **collector receipt**, not an exchange quote timestamp. The publisher
recorded `peer_closed` about 32 ms later, with 109 messages pending and queue
high-water 128. A peer close is not itself counted as a publisher queue-full drop.
The sequence/pending evidence establishes a congested connection, but the old
metrics cannot partition its delay between publisher scheduling, socket transfer,
terminal scheduling and processing. An empty later backlog does not contradict it.

There is also an independently confirmed depth callback overrun at 09:36:13:
3190 ms, rejected under the existing 2500 ms budget. Its precise internal engine
hotspot is not retained in the journal. This patch neither declares it harmless
nor raises its budget. Collector ingestion/writers are separate from callbacks.

## Reproduced defect and focused correction

`Publisher._distribute` encoded JSON while holding the global client lock and
could enqueue a whole burst before sender threads ran. `Publisher._send` acquired
that lock after every individual socket write. Immediate `Queue.Full` treated
temporary scheduling starvation as sustained receiver failure.

A private real-socket reproducer sent twenty 250-quote bursts, every 50 ms, to a
continuously draining consumer. Baseline disconnected at 128 enqueued frames,
with only hello sent and no market frames delivered. This proves a publisher
scheduling failure independent of terminal engines or large depth frames. It
does not prove that every historical disconnect had that single cause.

The correction keeps the 128-slot queue and 2500 ms freshness budget:

- Encode outside the shared client lock; commit sequence/registration boundary
  atomically so a new subscriber still starts at the exact hello boundary.
- Send up to 32 already queued frames per write, with a 256 KiB batching target
  (a single legal frame may exceed it). Framing, FIFO order and timestamps remain
  unchanged. There is no new pending queue or coalescing of market observations.
- Keep sender metrics off the distributor lock; yield scheduling every eight
  fan-out frames. On an instantaneous full queue, allow one lock-free `put`
  handoff of at most 5 ms. If still full, count and disconnect exactly as before.
  No socket write or unbounded consumer wait occurs on the acquisition path:
  `publish` remains `put_nowait` into its original bounded central queue.
- Record per-consumer bytes, send calls, queue residence, socket-write duration
  and age at send; record read bytes/frame size, decoding cost, age at read and
  processing-queue residence. Rejection metadata includes that event's dispatch
  timing. No raw market payload, credential or authenticated URL is logged.

The 5 ms handoff is a bounded scheduling opportunity, not a freshness extension.
A permanently stalled consumer is still disconnected; any central loss,
subscriber loss, callback overrun, stale event or processing overflow remains a
strict integrity failure. Existing disconnect/reset clears continuity-dependent
engines and rebuilds paired fresh depth/futures/spot; forced missing intervals
remain explicitly partial, even after `ready=true` returns.

## Regression and installation

`tests/ipc_burst_test.py` checks all 5000 events, contiguous sequences, unchanged
payload order and zero drops using the production queue capacity. The full Linux
engine/writer integration now uses 250-quote bursts alongside 20 Hz 200-level bid
and ask books, futures and spot, a 500 ms terminal callback, a stalled observer,
forced reconnect and cold AMT recovery. Core, options and constituent Parquet
writers must complete with exact readable row totals and preserved old fixture
bytes. The AMT fixture accepts both existing causal outcomes: archive-disabled
recovery and preservation of already observed in-memory values; no engine changed.

Run the full Python/deployment suite, seven JavaScript suites, smoke, compileall,
dependency/Phase 9 checks, Linux acceptance and both Linux burst/integration tests.
Final results: 469 Python tests passed (three real Unix-socket tests skipped on
Windows), all seven JavaScript suites passed, smoke/compileall/dependency checks
passed, five Phase 9 checks passed, all ten Linux acceptance checks passed, and
the two dedicated Linux burst/Parquet integration tests passed. The Linux load
acquired 238 depth sides, 119 futures, 119 spot and 6000 equity events, with zero
terminal drops/gaps and one isolated disposable observer drop. The forced
disconnect's missing interval was explicitly classified partial.
Synthetic success is not production live validation. The old session's stale
event and callback fault remain in evidence and counters.

After hours, from the clean committed fix checkout, use only:

```bash
bash deploy.sh
```

Enter the fresh displayed `cutover:<full-revision> <nonce>` approval after staging
validation. Existing market-hours freeze, ownership/lock checks, immutable roles,
data paths, journals and rollback protections are unchanged. Success is
`DEPLOYED_AWAITING_LIVE_VALIDATION` with `HANDSHAKE_PASS`; the next session must
independently confirm fresh valid market data, all 50 quotes, zero real-consumer
loss/invalid/callback faults and new completed readable Parquet parts.
