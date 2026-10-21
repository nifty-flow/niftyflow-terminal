# Session-aware operational notifications — Issue #14

Implementation baseline: `45719a19f53b0cefbd075b96aed8d57aa58ad829`.
Local implementation/testing plus a bounded read-only Oracle inspection. No
production restart, deployment, Telegram send, credential inspection or
historical-file modification was performed.

## Evidence and attribution

[Issue #14](https://github.com/hashimm10/niftyflow-terminal/issues/14) records
STALE/RECOVERED and connection errors on 20 October 2026, plus startup alerts on
19 October. [NSE's calendar](https://www.nseindia.com/resources/exchange-communication-holidays)
identifies 20 October as Dussehra. The source audit found:

| Baseline function | Confirmed defect |
| --- | --- |
| `load_nse_holidays`, `get_nse_holiday_name`, `is_nse_trading_day` | The installed calendar is year -> MM-DD -> name, but the collector queried a flat YYYY-MM-DD key. Any readable dictionary replaced the built-in calendar without schema validation. Holidays/unknown years silently became trading days. The file was loaded only at import. No special-session hours existed. |
| `send_throttled_error`, `ipc_monitor` | Cooldown-based repeat notifications, including cumulative error/drop totals, rather than a durable incident lifecycle. |
| `monitor_recovery`, `check_stale_feed` | Recovery treated a missing initial packet as a prior stale state. Separate monitors and packet callbacks owned/reset overlapping stale flags. |
| `reset_session_state`, `run_one_trading_session` | Report flags and totals were process-local; session/auth startup could reset them. EOD waited three seconds, without writer acknowledgement. |
| `authenticate_for_trading_day` | A temporary Profile-validation exception was converted to `valid=True`, allowing an unjustified success notification. |
| `_multi_market_writer`, `write_rows_to_chunk` | Failed buckets were removed before successful writing; counting existing files could reuse a sparse part number. |

Read-only Oracle evidence confirmed the configured calendar at
`/home/ubuntu/trading-bot/dhan-pipeline/nse_holidays.json` contains
`{"2026": {"10-20": "..."}}`, with other MM-DD holiday keys. Its modification
time is 2026-09-12T09:53:12Z, before the incident. Both services were active on
revision `50638d642accf764390f00c38a7036aa8ff8279e` at inspection. The running
collector source contains the built-in October 20 closure **and** the incompatible
flat `NSE_HOLIDAYS.get(date_key)` lookup. Thus the valid nested file bypassed the
built-in closure; no holiday-file edits are needed with the corrected parser.
The October 20 journal contains 77 unified-health and 68 combined-feed error
messages, and one session completion. Successful Telegram sends were not logged;
their STALE/RECOVERED evidence comes from the issue's Telegram observations.

Independent read-only footer inspection found:

| Stream | Final files | Stored rows | Footer errors |
| --- | ---: | ---: | ---: |
| Depth | 65 | 27,200 | 0 |
| Futures | 0 | 0 | 0 |
| Spot | 0 | 0 | 0 |
| Options | 77 | 379,494 | 0 |

The bounded first-three-file depth sample contained 2,400 rows / 12 side-packet
groups during 09:15:02–09:25:58 IST, but only two distinct ordered book payloads:
ten groups repeated prior payloads after excluding receive time/snapshot ID.
This confirms repeated depth observations and is consistent with cached/static
holiday books, but does not prove Dhan's internal caching mechanism. Options
metadata and 15,138 selected sample rows were inspected; option payload identity
and upstream cache provenance remain unresolved. No full-day row scan or replay
was run. Private aggregate evidence remains in ignored `tmp/issue14-holiday-evidence.json`.
Regardless of repeated payload attribution, missing futures/spot makes this day
fail the core collection gate. All original files were preserved.

In this source, legacy `*_rows` counters increment after `write_rows_to_chunk`
returns; they are still not an independent audit of readable persisted files.
Depth snapshot/option-request counts are different again. Reports now make these
distinctions explicit.

## Existing components changed

- `collectors/session_operations.py`: small calendar, notification ledger and
  read-only Parquet-evidence helpers used by the existing collector process.
- `collectors/dhan_depth_collector.py`: existing scheduler/auth/health/report
  integration; one feed incident monitor; writer completion acknowledgements.
- `tools/ops/unified_deploy.py` and `unified_deploy_remote.py`: one outcome
  notification attempt for an ordinary deployment invocation, after verification
  or failure. Existing service/transaction/approval paths are unchanged.
- Focused tests plus the existing deployment-order and frozen-normalizer tests.
  Original normalizers and golden Parquet schemas/values remain covered.

No new daemon, deployment mode, analytical engine or upstream acquisition owner.
The original singleton lock, data directories and `bash deploy.sh` remain.

## Calendar and timing

Continue using the existing absolute `NSE_HOLIDAY_FILE`. Its installed year/MM-DD
format is now parsed correctly; flat legacy date-to-name dictionaries remain
supported for 2026, supplemented by the reviewed NSE 2026
closures so an omitted holiday cannot silently reopen it. Missing/malformed files
and uncovered years produce UNKNOWN: keep the service idle, do not authenticate
or subscribe, and issue one critical calendar notice per date.
Parsed calendar configuration is cached for at most 30 seconds so packet-path
session checks do not repeatedly read JSON from disk.

For future years/special sessions the same file accepts:

```json
{
  "years": [2026],
  "holidays": {"2026-10-20": "Dussehra"},
  "special_sessions": {}
}
```

Add a year only after reviewing its complete NSE calendar. A special-session
date maps to an object containing `open` and `close` in `HH:MM` IST; optional
`auth` and `report` override the defaults of open-minus-25 and open-plus-5 minutes.
Explicit special hours override a weekend/holiday closure. Use the applicable
NSE circular; the synthetic 18:00–19:00 test is **not** a published Muhurat schedule.
Default operational collection hours remain 09:15–15:40, auth 08:50 and opening
report 09:20. These preserve the collector's configured capture window.

## Notification and persistence contracts

- `<COLLECTOR_DATA_ROOT>/_operations/notifications.json` records report attempts,
  incidents, observed interruption durations and received-row checkpoints.
  Atomic replacement, fsync and thread serialization preserve same-day identity.
  The file contains no authentication token. Do not delete it to repeat reports.
- Closed sessions generate no routine auth/opening/EOD/feed-health notices.
  Critical operational errors and deployment outcomes remain eligible.
- Feed failures require the 60-second startup grace and 30-second persistent
  failure condition. Recovery requires progressing fresh observations over at
  least five seconds. A socket alone, cached packet or initial readiness is not
  recovery. Depth also needs a recent HEALTHY integrity assessment.
- Daily auth reporting is once per session; Profile must actually validate.
  A process restart still needs authentication because access tokens remain
  process-local. It does not repeat the scheduled report; later real auth
  incidents remain independently reportable. Secrets are not added to the ledger.
- Opening reports show connection state separately from valid-data freshness,
  depth integrity, queued-row checkpoint counts, IPC drops, writer failures and
  readable final-file footer counts. Missing metrics say UNAVAILABLE.
- EOD samples feed health before stopping, then waits for FIFO flush barriers
  behind queued core/option rows. A timeout/write failure cannot pass. It reports
  PRE_STOP feed evidence separately from post-stop connection status. Core data
  failure means FAIL; supplemental defects, drops and incomplete restart coverage
  mean DEGRADED. Opening reports do not claim a flush occurred.
- Received counts are checkpointed lower bounds: an abrupt process death can
  lose the uncheckpointed tail. Persisted footer counts cover final parts for the
  entire date across restarts. These counts do not certify packet uniqueness,
  exchange timestamps, order-flow integrity or full column-data readability.
- New core/option parts are row-count checked and fsynced before publication.
  Sparse part numbers and abandoned temporary files are preserved. An ambiguous
  partial write is not retried automatically; it stays failed for reconciliation.
  A failed writer cannot produce the successful shutdown-drain message.
- Notification attempts are reserved before sending. Telegram offers no
  idempotency key: a crash/network timeout may leave DELIVERY_UNCONFIRMED, not
  provable exactly-once delivery. Repeated polling/restarts do not resend it.

The deployment outcome hook uses the existing transaction lock and a durable
attempt ID. Success must match the controller's verified release revision and
final status. It includes service states and a redacted failure reason. Telegram
credentials are used only by an isolated sending subprocess from the existing
protected collector environment; neither credentials nor authenticated URLs are
returned. Notification failure never changes activation/rollback semantics.
If SSH/configuration is unavailable, or the local process is forcibly killed,
delivery cannot be guaranteed; local output and retained transactions remain the
source of truth. No notification substitutes for live acceptance.

## Tests

`tests/session_operations_test.py` covers holiday/unknown calendars, special
hours, 08:50 scheduling, actual Profile validation, startup/restarts, incident
deduplication/progress recovery, concurrent report reservations, FIFO flush
failures, sparse/abandoned parts, real footer persistence, unknown metrics,
opening/EOD ordering and post-verification deployment notifications.

Run locally:

```text
.venv-unified/Scripts/python.exe -m pytest -q tests/session_operations_test.py
.venv-unified/Scripts/python.exe -m pytest -q
.venv-unified/Scripts/python.exe -m compileall -q backend collectors tools tests
.venv-unified/Scripts/python.exe -m tests.smoke_test
```

Final results: **35 focused tests passed**; **640 full-suite tests passed,
5 skipped in 77.79 seconds**. Compilation and the offline smoke test passed.
All seven `tests/*test.js` files passed with Node; `bash -n deploy.sh` passed.
The five skips are retained existing suite skips, not claimed as verified.

## Operator verification and rollback — not executed

1. Review the commit and calendar coverage at the **existing configured path**;
   retain journals, notification ledger, releases, temporary and final data parts.
2. With separate deployment approval, run **`bash deploy.sh`**. Existing staging,
   singleton checks, interruption approval and verification remain mandatory.
   `DEPLOYED_AWAITING_LIVE_VALIDATION` proves installation only;
   `DEPLOYED_LIVE_VERIFIED` requires the existing actual-data acceptance.
3. Read `bash deploy.sh --status` / `--logs` and the retained notification records.
   On a closed day confirm no auth/subscription and no routine notices. On the
   next trading session confirm validated auth, one opening report, actual fresh
   feeds, progressing terminal IPC, new readable parts, and one acknowledged
   post-close EOD. Compare a sample of report file/row counts with read-only footer
   inspection. Never infer this from WebSocket connection logs alone.
4. On failure retain evidence and use the existing deployment rollback policy.
   Do not manually restart known-broken `bb602936`/`04e93fa5`, erase the ledger,
   delete temporary parts or change lock identity. The existing controller may
   deliberately leave acquisition inactive. Select a reviewed safe correction
   and recover through `bash deploy.sh` with fresh approval; explicit rollback to
   a reviewed eligible target remains subject to the existing safeguards.
   The existing explicit command is `bash deploy.sh --rollback`; use it only
   after reviewing `--status` and confirming the retained target is eligible and
   safe, with separate operator approval. Do not use it to revive a known-broken
   collector or bypass a degraded transaction.

The deployment market-hours approval rules remain conservatively unchanged;
this issue does not relax them based on the operational calendar. Production
notification delivery and live behavior of this new revision still require
operator verification. The read-only service-state observation above is not
live-feed verification.

## PR #17 acceptance hardening (2026-10-21)

The remaining nine `send_telegram` calls were audited. Blanket suppression hid
option-chain session disable and depth-integrity failure notifications. These now
use stable per-session critical keys. The error-wrapper fallback remains critical
by default. Six routine calls (daily auth success, token recovery, depth healthy,
session start, session close and service online) explicitly opt into suppression;
the persistent operations ledger owns their operational reports. Unclassified
future callers default to a redacted, deduplicated critical notification, not silence.
Repeated depth failures still appear in the existing health incident lifecycle;
the immediate integrity diagnostic itself is attempted once per session.

An initial exhausted authentication attempt reserved `auth-result`, hiding a later
successful daily result. Recovery also depended on market progress, delaying it
before open. `Operations.authentication_validated` now closes an auth incident
immediately after successful Profile validation, once per incident. Market feed
recovery retains its independent fresh/progressing-data gate. Retrying temporary
failures inside the bounded authentication attempt produces only the final result;
exhausted/persistent failures remain deduplicated across process restarts. Failed
token generation/validation cannot retain a new authenticated-session marker;
rotation sets that marker only after validation. No token is persisted in the ledger.

Changed implementation: `collectors/dhan_depth_collector.py` and
`collectors/session_operations.py`. Regression coverage in
`tests/session_operations_test.py` checks every call-site classification, critical
alert delivery/deduplication, retry success, persistent failure, restart, repeated
auth incidents and rejected/unavailable/successful rotation validation.

Hardening verification:
- `.venv-unified/Scripts/python.exe -m pytest -q tests/session_operations_test.py tests/unified_reliability_test.py`: **48 passed**.
- Final full-suite and compilation results are recorded below.

The existing at-most-one delivery-attempt limitation remains: Telegram delivery
can be unconfirmed; the durable ledger and journal retain evidence. No production
access, service changes, real Telegram messages or historical-data modifications
were performed for this review. Existing verification and rollback instructions
above remain applicable; production delivery is not claimed verified.

Final hardening run: **647 passed, 5 skipped in 45.21 seconds** (pytest -q); compileall -q backend collectors tools tests passed. Existing skips remain unverified.
