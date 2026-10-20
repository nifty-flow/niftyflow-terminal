> Current hardening acceptance: [UNIFIED_HARDENING_ACCEPTANCE.md](UNIFIED_HARDENING_ACCEPTANCE.md). Its regression matrix, isolated workflow, rollback and NO-GO gates supersede conflicting statements below. Earlier test counts and AMT/Linux limitations below describe the pre-hardening candidate, not current verification.

# Unified market data rollback

Operator-only procedure requiring explicit approval to alter running services.
This candidate has not been deployed; no production rollback was performed.
Offline refusal paths, immutable writers and baseline callbacks are tested;
systemd/PID/socket/credential-path rollback rehearsal remains required on Linux.

## Preconditions

Before approving deployment, record the original collector source checksum/Git
revision, interpreter, script/working paths, singleton lock, holiday file, absolute
data destinations, sanitized unit files, and prior enabled/active service states.
Preserve protected configuration in place. Do not put secrets in backups shipped
with code, command lines, PRs or reports. Preserve the existing terminal release
and venv separately; it uses its own lock and must not inherit candidate packages.

The design's planning observation was collector active, terminal and independent
constituents inactive. Restore the operator-recorded actual baseline; do not
enable previously inactive consumers simply because their unit files exist.

## Abort criteria

Abort on unexpected extra upstream sockets; missing/incorrect futures contract;
missing depth/futures/spot or incomplete equity coverage after the agreed smoke
window; malformed/incorrect packets; stale values displayed as live; unresolved
IPC gaps; recurring rate limits; Parquet path/schema drift; writer errors/drops;
or loss of token recovery/Telegram/session behavior. Preserve diagnostic counters
without credentials or raw market data in Git.

## Restore sequence

1. Stop candidate terminal first so it cannot reconnect during restore. Stop
   candidate acquisition gracefully and wait for its PID and feeds to exit.
   The template uses SIGINT and a 90-second stop allowance to reach baseline
   shutdown and bounded equity flush. Record any pending/drop/error counters.
2. Confirm the original shared singleton lock is free. Do not bypass an owned
   lock or kill an unrelated collector. Ensure no independent Dhan consumers
   remain running before starting the original.
3. Restore original unit/config **paths and interpreter**, not a mixed candidate
   venv. Revert only the approved unit changes, reload systemd configuration as
   approved, and start the previously working original collector once.
4. Restore enabled/active states from the pre-cutover record. Keep terminal and
   constituents inactive if that was the working baseline. If direct terminal
   operation is separately authorized, set `NIFTYFLOW_FEED_SOURCE=dhan` only as
   part of a reviewed connection budget; never alongside unified acquisition.
5. Confirm the original collector's expected socket count, token/session health,
   Telegram and continuing writes to the original absolute data paths. During
   market closure, judge startup/session behavior, not fresh ticks.
6. Keep all completed candidate Parquet parts. Existing writers append new unique
   parts; do not truncate, deduplicate, relocate, overwrite or delete captures.
   Mark the cutover interval PARTIAL/REJECT for research until timestamp/coverage
   and book continuity are certified. Any missed observations remain missing.
7. After confirming no publisher owns the candidate socket, remove only a stale
   runtime socket if needed. Retain candidate source/config references and safe
   diagnostics for review. Do not delete datasets or production caches.

## Rehearsal and acceptance

Before production approval, rehearse on a separate Linux host with synthetic
upstream producers: candidate start, independent terminal restart, slow consumer,
collector crash/stale socket refusal, graceful flush, original lock contention,
unit restore, and original writer continuation. Inspect permissions under actual
service identities. A source revert alone does not restore unit paths or venvs.
Document exact revisions, commands, PIDs and counter changes without secrets.
This live/operator rehearsal remains pending; do not label rollback production-tested.
