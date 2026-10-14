# NIFTYFlow Terminal v0.7.0 — Replay Engine V1

> File paths and commands reflect the repository reorganization. Release-time scope and results are unchanged.

## Purpose

v0.7.0 adds a deterministic, file-backed research replay path that runs the same core engines used in live mode over recorded Parquet data.

## Added

- `backend/replay_engine.py` — deterministic replay orchestrator and Parquet readers
- `tools/replay/replay_engine_v1.py` — CLI entrypoint
- `run_replay.sh` — convenient VM launcher
- `requirements-replay.txt` — optional Pandas/PyArrow dependencies for Parquet replay
- `tests/replay_engine_v1_test.py` — pure-engine replay tests

## Replay pipeline

```text
Recorded Parquet
      ↓
Depth snapshot reconstruction
      +
Futures packet normalization
      +
Spot ticker normalization (optional)
      ↓
Deterministic timestamp merge
      ↓
TradeEngine
      ↓
Liquidity Zone Engine V1
      ↓
Event Engine V1
      ↓
Research artifacts
```

## Determinism guarantees

- No `time.time()` is used to advance replay event timestamps.
- `TradeEngine` accepts a private `__replay_timestamp_ms` field only for replay; live behavior remains unchanged.
- Same-timestamp stream ordering is `depth -> futures -> spot`.
- Futures processing mirrors the live application: TradeEngine -> LTP -> directional flow.
- A future DOM book cannot become causal context for a prior flow.
- End-of-stream event finalization never fabricates observations beyond the last recorded timestamp.

## Warm-up

Replay defaults to 5 minutes of warm-up before the requested evaluation start. Warm-up primes cumulative volume, active liquidity zones, and causal engine state. Events anchored before the evaluation window are discarded from the evaluation outputs, but their engine state effects remain.

## Outputs

```text
replay_summary.json
source_reader_stats.json
events.jsonl
events.csv
zone_updates.jsonl
zones.csv
result_manifest.json
```

The replay intentionally does **not** simulate orders, P&L, slippage, brokerage, MFE/MAE or target hits. Those belong to the future Signal/Backtest layer after microstructure validity is established.

## Options chain

The recorded NIFTY options-chain Parquet files are not consumed in v0.7.0. They remain available for the future option-aware context and signal layers.
