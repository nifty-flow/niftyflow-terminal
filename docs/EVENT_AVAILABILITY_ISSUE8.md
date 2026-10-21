# Issue #8: causal event availability

The Event Engine previously emitted an expired candidate at the current callback
time but stamped it with `anchor + direct_window_ms`. An anchor at T, logical
expiry at T+2s, and first subsequent callback at T+5s therefore appeared in a
Feature Engine as-of snapshot at T+3s. Replay event-cache queries used the same
backdated timestamp. This was an availability defect, not classification evidence.

## Focused correction

- `finalized_timestamp_ms` now records the clock of the call that emits the
  result. UI `ts` uses that same value. Existing Feature, Setup, Signal and replay
  cache consumers already use this field as causal availability.
- New additive `logical_completion_timestamp_ms` records the previous logical
  completion value in full and UI payloads. For normal expiry it is anchor plus
  the direct window; forced partial completion retains its shorter window.
- Evidence calculations, `direct_window_elapsed_ms`, `causal_window_complete`,
  classifications, expiry boundary inclusion and thresholds are unchanged.
- Capacity and end-of-stream finalization also supply their emission clock.
  Replay uses its observation clock, not wall-clock execution duration;
  `finalize_all(available_ts_ms=...)` accepts the final replay clock, including
  trailing spot observations, without extending the evidence window. Its legacy
  no-argument behavior retains the latest Event Engine input time (live shutdown
  uses this only for diagnostics and does not broadcast those results). A
  `flush()` without an explicit time uses wall time, as before. No future
  timestamps are invented.

This corrects the meaning of the existing finalization timestamp: downstream
code needing the logical evidence-window end should use the new field.
Feature Engine still accepts legacy full/UI payloads with the original fallback;
old payloads alone cannot reveal a missing actual-emission timestamp. Feature
event age is consequently measured from actual finalization, using the same
existing age limits. No candidate retry or Signal policy changes are included.

The replay cache version adds `EventAvailabilityV1`: old caches cannot safely
supply corrected event availability. Existing discovery rejects incompatible
caches and preparation identifiers change. This change does not delete or
automatically rebuild historical caches. Previously captured frames are not
mutated. Integer-millisecond consumer precision remains unchanged; this fix does
not establish microsecond-complete Feature/Setup/Signal semantics.

## Verification

`tests/event_availability_test.py` reproduces T+2s expiry / T+5s emission through
flush, book, price and flow callbacks, for full and UI payloads. All eight
visibility cases failed before the fix: a T+3s snapshot exposed the event with
availability T+2s. Corrected tests require absence through T+4999ms and presence
at T+5s, unchanged captured snapshots, identical evidence despite delayed
emission, deterministic repeated results, wall-clock flush and partial manual /
capacity completion. A separate failing reproduction found trailing spot data
at T+5s caused end-of-stream emission stamped T+100ms; passing the final replay
clock corrects availability while preserving its partial evidence window.

A small synthetic replay-cache integration runs twice and checks backward
event queries, preserved pre-emission frames, post-emission visibility and
deterministic events. The cache regression also verifies preservation and
non-reuse of the immediately preceding ReceiveOrderV2 cache version.

Focused command (120 passed):

```text
.venv-unified/Scripts/python.exe -m pytest -q tests/event_availability_test.py tests/phase1_event_engine_test.py tests/feature_engine_v1_test.py tests/replay_receive_order_test.py tests/replay_engine_v1_test.py tests/replay_ui_cache_test.py tests/replay_ui_integration_test.py tests/phase10_backend_test.py tests/phase10_4_replay_test.py tests/phase7_setup_engine_test.py tests/phase8_signal_engine_test.py
```

Full regression command `.venv-unified/Scripts/python.exe -m pytest -q`:
**620 passed, 5 skipped in 45.80s**. Backend compileall and all seven existing
JavaScript suites passed. These are
synthetic/local checks; no full-session replay, production verification or
deployment was performed.
