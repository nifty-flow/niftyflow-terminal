# NIFTYFlow Phase 10.4.1 — Replay Profiling & Optimization

> File paths and commands reflect the repository reorganization. Release-time scope and results are unchanged.

- Retains **Phase 10.4 cache version and file names**, so READY caches remain reusable.
- Computes liquidity size percentiles from a single sorted side quantity list using exact tie-preserving binary ranks; identical semantics to the previous per-level sort.
- Removes the second, redundant zone-history scan that followed `EventEngine.on_book()` **in replay only**.
- Adds optional replay stage timers with breakdowns for Parquet iteration, depth zone/event/feature processing, futures and spot, frame creation, JSON compression, and SQLite inserts.
- Stores profile in newly prepared caches under `meta.build_profile.stage_timings`, which can be inspected with `tools/benchmarks/phase10_4_1_profile.py`.
- Adds an isolated benchmark utility and six focused correctness/profiling tests.
- No changes to Event Engine, Setup Engine, Signal Engine, historical AMT rules, live visualization, the 250-ms frame capture interval, broker execution or paper-signal journaling.
- **Do not assume a production speedup until your Oct 13 benchmark finishes.** Synthetic performance is not representative of the full system.
