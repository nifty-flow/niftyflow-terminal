# Unified infrastructure hardening acceptance

Status: **NO-GO for production pending the gates below**. This report supersedes
the earlier e734806 offline results. No production host, credentials, market
archives, broker socket, running service or deployment was accessed by this work.
Analytical engines, historical Parquet contracts, replay rules and paper-signal
thresholds remain unchanged.

## Original audit regression matrix

All tests below are in `tests/unified_hardening_test.py` and passed locally.

| Finding | Regression evidence |
| --- | --- |
| P1 session workers retain old subscriptions | `test_p1_two_days_rebuild_workers_changed_futures_and_equities`; `test_two_calendar_days_actual_market_loop_changed_contract_and_all_equity_ids`: actual market-loop functions, mocked SDK, two dates, changed futures ID and all 50 equity IDs; surviving workers prevent a new session |
| P1 unhealthy feed still ingests | `test_p1_unhealthy_control_blocks_all_engine_ingestion` (seven states); `test_p1_missing_heartbeat_and_slow_callback_fail_closed`: fresh healthy heartbeat and bootstrap required before callback ingestion |
| P1 bad equity packet interrupts shared feed | `test_p1_equity_fault_isolation_and_p2_complete_tuple_dispatch`: invalid Quote isolated while Full/Ticker continue |
| P1 prior AMT destroyed on recovery | `test_p1_prior_amt_preservation_and_causal_reconstruction`: prior session preserved, cold reconstruction excludes future rows, current reconstruction stops before boundary packet, partial nearer session stays partial |
| P1 browser broadcast unbounded | `test_p1_bounded_browser_work_and_slow_client_resync`; `test_p1_real_broadcast_timeout_closes_stalled_browser`: bounded backlog and explicit resync/close |
| P2 segment/ID routing collision | `test_p1_equity_fault_isolation_and_p2_complete_tuple_dispatch`: final routing uses complete segment/type/ID contract, including equal IDs |

These establish client behavior with synthetic data, not Dhan server acceptance.
The 2,500 ms gate remains enforced. Slow synchronous engine callbacks cause a
reset rather than allowing stale data through. Same-day AMT recovery retains
causal observations; cold archive reconstruction can exceed the freshness budget
and needs an Oracle peak-load measurement. A failed recovery must remain gated.

## Recorded offline results

Windows workstation: Python 3.14.8, pandas 2.3.3, Intel64 Family 6 Model 183
Stepping 1, Windows 11 build 26200.

* `.venv-unified/Scripts/python.exe -m pytest -q`: **211 passed, 1 skipped**, 18.71 s. The Windows Unix-socket skip is covered separately by real Linux execution.
* `.venv-unified/Scripts/python.exe -m compileall -q backend collectors tools/ops tools/research`: exit 0.
* `.venv-unified/Scripts/python.exe -m pip check`: `No broken requirements found.`
* `.venv-unified/Scripts/python.exe -m tests.smoke_test`: PASS (mock feed reliability and normalization).
* All seven `tests/*test.js` files executed with Node: PASS.
* `python3 -B tools/ops/unified_linux_verify.py` on WSL Ubuntu, Linux 6.6.87.2 x86_64, Python 3.12.3, uid 1000: **PASS**, broker imports/connections **0**. Real socket ownership/mode, active-socket refusal, independent subscriber/publisher restart, slow-consumer isolation and systemd syntax with synthetic paths passed.

Linux evidence does not establish Oracle ARM64 wheels, Python 3.14 runtime,
actual service-user group access, actual paths or real systemd lifecycle. The
offline CI workflow is provided but has not been run remotely.

Mapping benchmark (`python -m tools.research.unified_mapping_benchmark`): synthetic
5,550-row master, original e734806 resolver 6.134063 s versus new resolver
0.013703 s, identical 50 mappings. New resolver on 205,050 rows: 0.159324 s.
The regression also forbids row iteration over a 100,050-row master. Timings are
single workstation measurements, not VPS throughput guarantees. Benchmark uses
the trusted baseline Git function and requires a development checkout.

## Isolated workflow and operator gates

`deploy.sh` now refuses a committed unified infrastructure revision before
packaging or network activity, including dry-run. Its old active-service safety
checks have not been relaxed. Use only `tools/ops/unified_release.py` for this
candidate. Its service transitions require Linux root, an explicit action plus
40-character revision approval, reviewed layout, passing Linux report, an
after-market flag and an actual outside-market-hours check.

1. **Inventory, read-only.** Record stable revision, service active/enabled states,
   original interpreter and all five resolved runtime paths. The current original
   terminal may intentionally be inactive. Do not print Environment/EnvironmentFile
   contents. Record the original lock device/inode; do not replace its file.
2. **Package reviewed clean source locally.** Run
   `python -m tools.ops.unified_release package --repo . --output /NEW/artifacts`.
   Expected: separate collector/terminal tarballs, manifests and SHA256 values.
   Stop on dirty checkout, missing files or hash mismatch.
3. **Stage independently, without services.** For each role run
   `python -m tools.ops.unified_release stage --archive ROLE_ARCHIVE --manifest ROLE_MANIFEST --destination /NEW/ROLE_RELEASE`.
   Expected: new directory, exact verified source and RELEASE.json. Existing
   destinations, links, traversal and unexpected files are rejected.
4. **Prepare distinct environments.** Run
   `python -m tools.ops.unified_release prepare-env --release /NEW/ROLE_RELEASE --python /ABS/python3.14`
   for each role. Expected: `.venv-collector` / `.venv-terminal`, both using the
   production-matched unified lock (Dhan 2.2.0), successful pip check. Preserve all
   original environments, including legacy lock Dhan 2.3.0. Stop on missing
   architecture wheels or any dependency mismatch.
5. **Review layout.** Copy `deploy/unified/layout.json.example` outside Git. Replace
   every placeholder using inventory, including service names. `paths` must match
   `baseline_paths` exactly for COLLECTOR_DATA_ROOT, CONSTITUENTS_DATA_DIR,
   COLLECTOR_ENV_FILE, NSE_HOLIDAY_FILE and COLLECTOR_LOCK_FILE. Record the lock's
   original device/inode. The only confirmed parent layout is
   `/home/ubuntu/trading-bot/dhan-pipeline`; do not infer child paths from examples.
   A dedicated environment file does not authorize changing the original dotenv
   path to `/dev/null`. No data copy/migration is required.
6. **Offline target acceptance.** Run the full suite, compilation, pip check, JS
   tests and Linux verifier on the intended Oracle architecture with no broker
   access or credentials. Save the verifier JSON at `linux_report`. Run
   `render --plan PLAN --collector-env PROTECTED_COLLECTOR_ENV --terminal-env PROTECTED_TERMINAL_ENV --output /NEW/units`
   through the same module. Inspect generated paths, User/Group, runtime directory,
   lock identity and environment isolation. Verify the generated units with
   systemd-analyze. Installing units and daemon-reload are separate operator actions;
   none are performed by packaging/rendering. No dependency may restart the collector
   when the terminal restarts.
7. **Approve cutover explicitly after market hours.** Only after all preceding
   gates pass, an operator may run
   `sudo python3 -m tools.ops.unified_release cutover --plan PLAN --journal PRIVATE_JOURNAL --approve cutover:REVIEWED_SHA`.
   The workflow records original active states, stops old consumers, confirms they
   are inactive, starts candidates and requires `feed_source=local`. The journal
   says `started_acceptance_pending`, never production-ready. Start/health failure
   restores the original arrangement. Never run this during development.
8. **Approved live smoke, separate gate.** Observe exactly two upstream market-data
   sockets (one 200-level depth and one combined Full/Ticker/50 Quote); existing
   option-chain REST remains separate. Require all 50 mapped equities, continuing
   futures Full and spot Ticker, fresh heartbeat, acceptable gaps, independent
   Parquet file progression and no duplicate writers/locks. Validate actual packet
   modes against production SDK hashes. Restart only the terminal under explicit
   approval: collector PID/start timestamp and Parquet progress must continue.
   Exercise reconnect, slow terminal, midnight and 09:15 across a changed contract
   and mapping. Compare causal prior AMT and coverage flags. Measure cold recovery,
   sustained peak load and subscriber callback duration under 2,500 ms. Do not
   weaken the gate to obtain display output.

## Exact read-only Linux checks

Replace uppercase placeholders from the reviewed plan. These inspect metadata or
public local health only; do not dump process environments or credential files.

```bash
git -C /REVIEWED/CHECKOUT rev-parse HEAD
systemctl is-active dhan-collector.service niftyflow.service dhan-unified-collector.service niftyflow-local.service
systemctl is-enabled dhan-collector.service niftyflow.service dhan-unified-collector.service niftyflow-local.service
systemctl show dhan-collector.service dhan-unified-collector.service niftyflow-local.service -p MainPID -p ActiveState -p SubState -p ExecMainStartTimestamp -p User -p Group -p PartOf -p BindsTo -p Requires
stat -Lc '%n device=%d inode=%i owner=%U group=%G mode=%a' ORIGINAL_LOCK ORIGINAL_DATA ORIGINAL_CONSTITUENTS ORIGINAL_ENV ORIGINAL_HOLIDAYS
namei -l /run/niftyflow-feed/market.sock
stat -Lc '%n owner=%U group=%G mode=%a' /run/niftyflow-feed /run/niftyflow-feed/market.sock
systemd-analyze verify /RENDERED/dhan-unified-collector.service /RENDERED/niftyflow-local.service
sudo ss -xap
sudo ss -ntp
curl --fail --silent http://127.0.0.1:8090/health
find ORIGINAL_DATA ORIGINAL_CONSTITUENTS -type f -name '*.parquet' -printf '%T@ %s %p\n'
/CANDIDATE/collector/.venv-collector/bin/python -m pip check
/CANDIDATE/terminal/.venv-terminal/bin/python -m pip check
```

Expected: collector continuity; local health reports local source and fresh
RECEIVING state during valid feed; socket access limited to intended identities;
two established upstream market sockets owned only by the candidate collector,
zero owned by local terminal; increasing expected Parquet files. `ss` alone does
not classify option REST versus market sockets: correlate destination, process
and SDK feed logs without exposing tokens. Inspect service settings to confirm
there is no PartOf/BindsTo/Requires restart coupling to the terminal. Errors,
ambiguous socket ownership or missing coverage are stop conditions, not waivers.

## Rollback and go/no-go

An operator may invoke
`sudo python3 -m tools.ops.unified_release rollback --plan PLAN --journal PRIVATE_JOURNAL --approve rollback:REVIEWED_SHA`
after market hours. Candidate units must be inactive before original consumers
restart. Restore the journal's exact original active states: a previously stopped
`niftyflow.service` stays stopped. Original code, venvs, environment, lock and data
remain in place. Do not delete candidate output or rewrite historical data.
Verify original PID/health/Parquet progress and absence of candidate sockets.
Mocked transition tests cover failure restoration and originally inactive terminal;
actual Oracle rollback remains an approved operational rehearsal requirement.

Immediate rollback triggers: duplicate upstream feed, missing/wrong schema output,
incorrect contract or equity mapping, unhealthy data reaching engines, freshness
or recovery failure, historical context leakage, permission failure, or loss of
collector continuity. If candidate stop cannot be verified, do not start another
collector. Escalate to operator investigation while preventing duplicate writers.

GO requires every matrix test passing plus target Linux permissions/dependencies,
reviewed original paths/lock, approved live mixed-mode smoke, rollover/token-refresh
evidence, peak-load/freshness evidence and rollback rehearsal. Any missing evidence
is NO-GO. Token refresh/auth/Telegram paths are preserved; offline mocks do not
prove real PIN/TOTP refresh or live monitoring. No live validation was performed.

## Cleanup inventory, never deletion

Run read-only:
`python3 tools/ops/cleanup_inventory.py --root /home/ubuntu/trading-bot/dhan-pipeline`.
Use `--protected-path PATH` for every active or rollback reference and only use
`--inactive-path PATH` after operator confirmation. Reports include category sizes,
conditional logical/allocated recoverable bytes and incomplete-scan warnings.
No file contents are read; symlinks/mounts are not traversed. Market data,
environments, backups, rollback assets and protected paths remain retained.

Fill `deploy/unified/cleanup-review.json.example` separately using that inventory,
individual candidates and verified off-VPS backup plus restore-test evidence.
Production recoverable bytes are **unknown: no VPS inventory was executed**.
Synthetic inventory regression estimates 550 conditional bytes and zero authorized
deletion bytes. Logical estimates do not promise physical disk recovery (hardlinks,
sparse files and snapshots matter). There is no automatic deletion command; all
deletion requires a later, explicit operator review after backups are verified.
