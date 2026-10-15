# NIFTYFlow Phase 4.0.1 — bounded AMT recovery patch

> File paths and commands reflect the repository reorganization. Release-time scope and results are unchanged.

Apply only on top of the **Phase 4 v0.10.0** overlay already deployed. This archive contains `backend/app.py`, `backend/amt_context_engine.py`, `backend/amt_session_recovery.py`, and `tests/phase4_0_1_recovery_test.py`, and the updated AMT unit test (one old sparse-session expectation now requires conservative PARTIAL labeling).

## Behavior

* Before live Dhan subscription, scans only `futures_full/YYYY/MM/DD/futures_*.parquet` for the current IST date, normalizes packets using replay's existing futures normalizer, sorts globally and reconstructs AMT through an isolated `TradeEngine` (including cumulative-volume deltas). Does not touch DOM, Event Engine, Liquidity Engine, or replay caches.
* Replaces, rather than appends to, the persisted current-session checkpoint. Historical timestamps cannot enter the live stream; subsequent incoming packets older than the restored last timestamp are ignored by AMT.
* Exposes `session_coverage`, `first_trade_lag_ms`, `ib_window_elapsed`, and `ib_available`. `ib_complete` only true if the opening and IB data are observed and maximum observed gap <=120 seconds.
* Invalid/incomplete current sessions force auction state to `DEVELOPING` rather than giving a tradable context classification. Previous-session summaries marked `PARTIAL` remain visible as diagnostics, but top-level prior VAH/VAL/VPOC/high/low/close are null and `previous_session_usable=false`.
* Does NOT claim exact transaction-level volume-at-price; the futures cumulative-volume allocation remains an approximation.

## Deploy

1. Back up files first, ideally outside the project:

```bash
cd ~/trading-bot/dhan-pipeline/niftyflow-terminal
mkdir -p ~/niftyflow-phase401-backup/backend
cp backend/app.py backend/amt_context_engine.py ~/niftyflow-phase401-backup/backend/
sudo systemctl stop niftyflow
unzip -o ~/NIFTYFlow_Phase4_0_1_Overlay.zip
python -m compileall -q backend
python -m tests.phase4_0_1_recovery_test
python -m tests.amt_context_engine_v1_test
python -m tests.phase4_replay_amt_seed_test
python -m tests.feature_engine_v1_test
python -m tests.replay_ui_integration_test
sudo systemctl start niftyflow
sudo systemctl status niftyflow --no-pager -l
```

2. Confirm log line `AMT current-session recovery:` and verify data:

```bash
sudo journalctl -u niftyflow -n 80 --no-pager | grep -E 'AMT current-session recovery|ERROR|Traceback'
curl -fsS http://127.0.0.1:8090/api/amt-context | python -m json.tool
curl -fsS http://127.0.0.1:8090/health | python -m json.tool
```

Look for `status: RESTORED` in the recovery log, nonzero `completed_bar_count` if the archive covers completed intervals, plus `session_coverage`, `ib_window_elapsed`, `ib_available`, `previous_session_usable`, and quality flags. If the raw archive starts mid-session, `session_coverage=PARTIAL` and IB remains unavailable. This is **correct**; the patch cannot invent missing early data.

**Important:** ensure the day's Parquet collector has flushed available files before restart. If files are missing, the logger reports `NO_ARCHIVE` or `NO_VALID_PACKETS`; AMT will build from fresh live packets and remain PARTIAL after a mid-session restart. Do not repeatedly restart to chase a complete profile. The backfill must be checked against the market timestamp; already-running processes may have unflushed data.

## Known limitations

* A single 120-second maximum-gap rule is only a coarse coverage signal and must not replace frozen research validity windows. The first trade must be within 120s of 09:15 for open anchoring.
* Duplicate input rows with exactly matching timestamp and full normalized payload are skipped; same-millisecond different packets are retained. Equal-timestamp handover can still have one ambiguous overlap; do not treat results as tick-perfect.
* Existing `AMT_STATE_PATH` is retained; no `.env` changes required. If your files use a different archive layout, set `AMT_HISTORICAL_FUTURES_ROOT` to the parent `futures_full` directory.
* No heavy DOM audit or replay rebuild is required for this update.
