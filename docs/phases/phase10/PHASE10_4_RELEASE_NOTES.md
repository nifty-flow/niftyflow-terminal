# NIFTYFlow Phase 10.4 — Replay Performance & Persistent Cache

- Single queued background replay worker; same preparation request shares its job even when user refreshes or chooses a different display frame rate.
- Durable per-job JSON progress in `replay_cache/jobs`; browser auto-reconnects to jobs or ready caches, restores session inputs and last viewed timestamp.
- Explicit interrupted-on-server-restart state (no false partial-cache resume).
- One canonical 250 ms visual capture rate; actual playback speed remains independent. High-frequency causal engine inputs are not decimated.
- Reuse a validated longer prepared cache for a smaller view, using view-local frame IDs and strict time filtering for events, candles and AMT trails.
- SQLite disposable-build WAL disabled with atomic ready publication and integrity verification; no more accumulating hundreds of MB of `.tmp-wal` files for new jobs.
- Optional conservative time-partition filename filtering with generous boundary margins; unknown names disable pruning.
- Reduced duplicate historical zone-update archival only in interactive UI replay; underlying zone lifecycle engine and research replay unchanged.
- Cache readiness checks include data-source fingerprint and prior-session futures identity; changes require rebuild.
- Source-read/previous-seed/replay/write stages and timestamps/records/frames exposed via API. Cache report utility included.

**Not included:** safe mid-engine checkpoint/resume after the entire server stops, automatic deletion of legacy `.tmp` files, or promised wall-clock acceleration before testing on actual Dhan Parquet data. No broker order placement.
