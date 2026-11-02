> Unified One-Command Deployment V1: use [ONE_COMMAND_DEPLOYMENT.md](ONE_COMMAND_DEPLOYMENT.md). The unified deploy.sh dispatcher replaces the earlier refusal/manual entry points; all live-validation acceptance gates remain in force.

> Current hardening acceptance: [UNIFIED_HARDENING_ACCEPTANCE.md](UNIFIED_HARDENING_ACCEPTANCE.md). Its regression matrix, isolated workflow, rollback and NO-GO gates supersede conflicting statements below. Earlier test counts and AMT/Linux limitations below describe the pre-hardening candidate, not current verification.

# Unified market data deployment candidate

**Do not deploy automatically.** Client-side SDK contracts and offline tests are
verified; actual Dhan mixed-mode server acceptance and VPS Unix-socket behavior
are not. Explicit operator approval is required for cutover and a live smoke test.
Keep the currently successful `dhan-collector.service` untouched until then.

## Review and offline preparation

Review commits on `feature/unified-dhan-market-data`, the verification report,
protocol and rollback guide. Use a new isolated candidate environment, not the
running collector's interpreter. Production manifest is Python 3.14.7, SDK 2.2.0;
local verification uses Python 3.14.8. The main deployment lock still specifies
SDK 2.3.0 for existing terminal deployments; do not install it over the candidate
lock. All three supplied SDK source hashes match PyPI 2.2.0. Unified acquisition
also checks the MarketFeed source hash at startup and refuses another artifact.

On a development Linux host, from a reviewed checkout:

```bash
python3.14 -m venv .venv-unified
.venv-unified/bin/python -m pip install -r requirements-unified-dev.txt
.venv-unified/bin/python -m pip check
.venv-unified/bin/python -m pytest -q
.venv-unified/bin/python -m tests.smoke_test
.venv-unified/bin/python -m compileall -q backend collectors tools/research
for file in tests/*test.js; do node "$file" || exit 1; done
.venv-unified/bin/python -m tools.research.unified_ipc_benchmark --events 5000
```

These checks must never start either collector. Tests use synthetic packets and
temporary files. The real Unix-socket integration test must pass without a skip
on Linux before approval. Run the same checks on the target CPU architecture in
an isolated checkout without credentials. Verify ARM64 wheels if using Oracle
Ampere; workstation Windows wheels do not establish Linux/ARM compatibility.

## Path and dependency inventory (operator, before cutover)

Record the existing Git revision/source checksums, service enabled/active states,
Python executable, unit paths, script path, working directory, singleton lock,
holiday file and **resolved** data destinations. Do not print environment values,
tokens or credentials. Preserve existing protected configuration in place; record
its location/permissions, not its contents in a report or repository. Save a
sanitized copy of unit definitions and nonsecret configuration separately for
rollback. Take existing filesystem snapshots/backups through normal operations;
never rewrite/move datasets or delete parts as migration.

The candidate supports `COLLECTOR_DATA_ROOT`, `CONSTITUENTS_DATA_DIR`,
`NSE_HOLIDAY_FILE`, `COLLECTOR_LOCK_FILE`, and `COLLECTOR_ENV_FILE` overrides.
Defaults retain script-relative baseline behavior. **Set absolute original paths**
when running from a new checkout. `COLLECTOR_DATA_ROOT` is the parent containing
`nifty/depth_200`, `nifty/futures_full`, `nifty/spot`, `nifty/options_chain`.
Constituents now use `YYYY/MM/DD/part-*.parquet` beneath
`$COLLECTOR_DATA_ROOT/nifty/constituents` by default. An explicit
`CONSTITUENTS_DATA_DIR` is still honored. Dated mapping CSVs and the latest alias
live under `_metadata/`. Existing protected layouts/rollback paths are not
rewritten by this source change; see [storage and copy-only migration](CONSTITUENT_STORAGE.md).
The original collector's exact lock file must be shared with the candidate; a
new checkout's default lock does not protect the original process.

Validate all 50 current symbols against the public instrument master. The
resolver rejects missing/ambiguous/colliding IDs before daily authentication.
It writes current and date-stamped mapping CSVs. Current membership is not a
historical constituent series. Keep holiday calendars and public mapping metadata
external or version a sanitized manifest; do not commit market datasets.

## Configuration and templates

- `collectors/.env.example`: collector-only placeholders, PIN/TOTP and Telegram
  remain centralized here. Store actual config outside Git, mode 0600.
- `deploy/unified/terminal.env.example`: local terminal with **no broker secrets**.
- `deploy/unified/dhan-unified-collector.service.example`: candidate acquisition.
- `deploy/unified/niftyflow-local.service.example`: single-worker local terminal.

Replace every `/REPLACE...` path. Create a dedicated shared `niftyflow-feed` group
and verify service user/group membership and directory traversal permissions.
Runtime directory 0750 and socket 0660 permit only authorized local consumers.
Configure the same socket path in both environments. The collector unit owns the
runtime directory; terminal has no Requires/PartOf/BindsTo relationship that can
restart acquisition. Validate substituted units with `systemd-analyze verify`
on Linux. This has not been executed on Windows.

Set both `UNIFIED_EQUITIES_ENABLED=1` and `UNIFIED_IPC_ENABLED=1` only for the
approved candidate. Defaults are off. Terminal `NIFTYFLOW_FEED_SOURCE=local` is
explicit; there is no direct-Dhan fallback. Local mode skips terminal dotenv,
historical AMT recovery and persistent AMT loading. It starts with partial context
and must warm up after reconnect. Direct `dhan` mode remains available solely for
the reviewed rollback/development arrangement; never enable it alongside unified
acquisition on the same production account.

## Approved after-market cutover sequence

The following are operator steps for a separately approved window, not actions
performed by Codex. Record the exact reviewed commit and backup revision first.

1. Confirm markets are closed, capture final file/row counters, and agree on an
   abort window with rollback owner. Confirm no manually started duplicate feeds.
2. Stop the terminal's direct feeds and the independent constituents collector
   before starting any candidate. Preserve their previous enabled/active states.
3. Only with explicit approval, stop the original collector gracefully. Confirm
   its PID exited, original lock released and final Parquet queues/parts flushed.
   Keep its source, interpreter, unit and protected configuration intact.
4. Install the reviewed candidate unit/config paths and verify systemd syntax,
   service group, permissions and output paths. Do not use the generic `deploy.sh`
   to overwrite the running release: this infrastructure cutover is separate.
5. Start candidate acquisition once. Its original lock path prevents overlap.
   Start the local terminal independently. Outside trading hours, a disconnected
   or stale market state is expected; do not demand fresh market observations.
6. Confirm terminal process environment selects `local`, its health identifies
   that source, and it has zero broker market-data sockets. Inspect connection
   metadata without dumping process environments or token-bearing URLs.
7. Restart the terminal alone as an approved test; candidate PID, upstream socket
   count and Parquet counters must remain unaffected. If the publisher crashed
   and left a socket, verify no owner/listener exists before removing only that
   exact runtime socket. Never remove an active publisher endpoint.

## Explicitly approved live smoke test and full-session acceptance

After-market checks cannot prove subscription acceptance. Obtain separate live
smoke-test authorization. Permit only the candidate to own Dhan acquisition.
Confirm one futures-200-depth socket plus one combined market socket; option REST
must retain existing cadence. Compare expected subscription requests 21/15/17
with 1/1/50 instruments; no tokens or account identifiers in reports.

Require valid bid/ask integrity, recent futures and spot observations, all-50
equity updates/ages, previous-close handling, correct active futures contract,
unaltered Parquet schemas/partitions, option-chain behavior and UI timestamps.
Use `/health` for `feed_source`, `local_feed.ready`, transport gaps/reconnects/lag,
collector queue/drop metrics, equity ages/coverage and writer errors. Existing
collector heartbeats/Telegram remain active; IPC health uses throttled alerts.
Connection established without valid fresh packets is a failure.

Run a full next trading session before declaring stability. Record coverage,
latency percentiles, frame sizes, peak memory/CPU, queue high-water behavior and
writer throughput versus the original on equivalent hardware/window. Current
microbenchmark is not this comparison. Do not use these data for profitability
claims. On missing streams, persistent 429s, gaps, writer errors or schema/path
drift, abort and execute the reviewed rollback. No orders are enabled by this work.
