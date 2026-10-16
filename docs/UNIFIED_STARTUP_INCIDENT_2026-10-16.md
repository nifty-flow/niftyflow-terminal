# Unified collector startup failure — 16 October 2026

Deployed baseline: `04e93fa5bad883118c1e39d7e2ac52138aa2b1d8`.
This fix changes acquisition identity validation and startup retries only. No
production host, service, credential, authenticated endpoint or market archive
was accessed. Live market data remains unverified.

## Root cause and evidence

`main` calls `resolve_market_instruments` before authentication and feed workers.
It downloads the public detailed CSV using pandas, then calls `resolve_equities`.
That resolver searched trading-symbol, symbol-name and display-name columns, but
omitted `UNDERLYING_SYMBOL`. The current detailed master has no trading-symbol
column. For cash equities its symbol-name field can contain the company name.
This matches the [Dhan column definitions](https://dhanhq.co/docs/v2/instruments/),
which distinguish underlying, symbol and display identities.

Read-only download of the public master reproduced the reported **210226 rows,
33 columns**. RELIANCE's eligible row contains:

| Field | Value |
| --- | --- |
| EXCH_ID / SEGMENT | NSE / E |
| SECURITY_ID | 2885 |
| INSTRUMENT / INSTRUMENT_TYPE | EQUITY / ES |
| UNDERLYING_SYMBOL | RELIANCE |
| SYMBOL_NAME | RELIANCE INDUSTRIES LTD |
| SERIES / SM_EXPIRY_DATE | EQ / empty |

Executing the deployed resolver definition alone against that snapshot reproduced
`Expected unique NSE cash mapping for RELIANCE: 0 matches`. No configured collector
module was imported: importing it could load credentials and create directories.
The snapshot is local ignored scratch, not a committed fixture or replay dataset.

Because this failure occurs before feed startup, active systemd services and IPC
control heartbeats do not imply market-data acquisition. The original retry loop
downloaded the full master again every 30 seconds; Telegram throttling allowed
the same failure to alert again every five minutes.

## Correction and compatibility

`collectors/unified_market.py` now includes exact normalized `UNDERLYING_SYMBOL`
matching, after NSE/cash filtering. Existing compact/trading-symbol aliases remain
supported. When supplied, instrument, exchange instrument type and expiry fields
must identify an EQUITY / ES record with no expiry. Existing EQ-or-empty series
policy remains unchanged. Case, whitespace and column BOM normalization remain
supported. No prefix matching, guessed ID, first-row choice or ambiguous mapping
is accepted; duplicate IDs for different constituents still fail.

`collectors/dhan_depth_collector.py` now rejects multiple distinct IDs at the
nearest futures expiry rather than sorting by ID and silently choosing one.
Startup retries wait 300, 600, 1200, then 1800 seconds, with existing bounded
0–20% jitter; stop remains interruptible. Each distinct sanitized failure alerts
once per resolution cycle, with the existing global alert cooldown retained.
Local diagnostics include eligible cash-row count, searched columns, constraints
and next attempt delay. Download exceptions redact URLs. Every retry validates a
fresh public master; there is no stale-success fallback or validation bypass.

The fixed resolver independently resolved **all 50 configured constituents** with
unique positive IDs from the downloaded master. NIFTY has one NSE/I/INDEX mapping,
ID **13**. With the date fixed at 2026-10-16, the actual futures resolver selects
NSE/D/FUTIDX ID **48704**, expiry **2026-10-27**, ahead of November and December.
These are snapshot findings, not IDs hardcoded by the fix or proof of current
index membership. Future sessions must resolve their current public master.

No API, IPC, Parquet schema, data-path, authentication, option-request, analytical
engine or signal-threshold change; no migration. Singleton locking, original lock
inode checks, legacy environments/rollback and all deployment approvals are
unchanged. A previously ambiguous futures master now deliberately blocks startup.

## Verification

Windows installed `.venv-unified` Python; tests use synthetic records, mocked
broker transport and temporary output directories, never existing market data.

- `.venv-unified/Scripts/python.exe -m pytest -q`: **282 passed, 1 skipped in
  20.91s** before adding the final option-poll integration test. The skip is the
  Windows Unix-socket integration. Includes Python, SDK/subscriptions, IPC,
  deployment, rollback and golden Parquet regression suites.
- `.venv-unified/Scripts/python.exe -m pytest -q tests/unified_instrument_master_test.py`:
  **12 passed in 1.10s**, including the final option-poll test. Tests cover all 50
  detailed-schema mappings, normalization, exchange/segment/instrument/type/series/
  expiry decoys, exact matching, ambiguous/invalid IDs, futures expiry selection,
  bounded retries, alert deduplication and URL redaction.
- `.venv-unified/Scripts/python.exe -m compileall -q backend collectors tools tests`:
  exit 0, no output.
- `.venv-unified/Scripts/python.exe -m tests.smoke_test`: PASS, event engine,
  feed reliability and packet normalization.
- `.venv-unified/Scripts/python.exe -m pip check`: `No broken requirements found.`
- `Get-ChildItem tests/*test.js | ForEach-Object { node $_.FullName; if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE } }`:
  all seven suites PASS.
- `.venv-unified/Scripts/python.exe -m tests.phase9_tests`: five tests, OK.
- `wsl -d Ubuntu --exec python3 -B /mnt/d/Projects/Trading/niftyflow-terminal/tools/ops/unified_linux_verify.py`:
  PASS on Linux 6.6.87.2 / Python 3.12.3, uid 1000; real socket permissions,
  independent restarts/resync, active-socket protection, slow-consumer isolation,
  synthetic systemd syntax; **zero broker imports/connections**.

Existing tests verify mixed Full/Ticker/50 Quote subscriptions, depth framing and
pair boundaries, spot/futures routing, IPC freshness/resync and real temporary
Parquet writes for depth/futures/spot/options/constituents. The new polling test
executes actual option worker/fetch definitions with mocked REST and verifies
index 13 / IDX_I, expiry and queue/state updates. Dhan server acceptance, real
option responses, actual service-user permissions and live Parquet continuity
still require approved operational observation.

## After-hours operator steps

1. Review this committed branch. From its clean checkout run `bash deploy.sh
   --dry-run`: this tests and stages committed collector/terminal artifacts
   locally only; require `STAGED_OFFLINE` and `vps_modified=false`.
2. Retain the original legacy rollback baseline, all data, environments and lock
   identity. Follow the current [deployment guide](ONE_COMMAND_DEPLOYMENT.md)
   and [acceptance gates](UNIFIED_HARDENING_ACCEPTANCE.md). Older statements in
   the hardening report about the dispatcher predate the current one-command
   deployment implementation; current code and deployment guide govern commands.
3. Obtain **explicit approval for this exact 40-character revision** and a
   maintenance window after 15:40 IST. No service transition during market
   collection hours. `bash deploy.sh --preflight` is the existing read-only
   preflight; run `bash deploy.sh` only when the cutover is separately authorized.
   Preserve the exact `cutover:<revision>` approval, after-hours check, Linux
   acceptance, path/lock, health/deadline and rollback requirements. Do not rerun
   bootstrap or change its approvals as part of this fix.
4. After authorized cutover, verify public-master resolution completes before
   authentication. Market-closed readiness cannot certify live collection.
   During the next separately approved live observation, require increasing
   depth/futures/spot counters, all 50 fresh constituent quotes, option responses,
   paired nonzero depth and fresh IPC/terminal data. Observe newly appended
   Parquet files and error/drop/backlog counters without altering historical data.
   An active unit or a control-only IPC stream is insufficient.
5. If acceptance fails, use the existing approved rollback workflow and its exact
   `rollback:<revision>` token; retain all historical data and legacy baseline.

## Phase 9 boundary

Read-only inspection confirms inventory and descriptive single-day replay exist;
feature, AMT, execution, setup, signal and paper-journal engines are implemented
and covered by existing tests. Minimal next research step remains one candidate
session's coverage/order/timestamp/book-pairing/contract certification, then the
existing replay. Session certification is incomplete; realistic executable fills,
costs, MFE/MAE/P&L and session-held-out evaluation remain planned research.
The parent `dhan-pipeline` runtime's external paths, legacy collectors, SDK,
holiday/config and data dependencies should be pinned through code revisions,
dependency locks and sanitized manifests; never version secrets or market data.
This incident fix does not reopen frozen Phase 2.1.3 or rebuild analytical engines.
