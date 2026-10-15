> Current hardening acceptance: [UNIFIED_HARDENING_ACCEPTANCE.md](UNIFIED_HARDENING_ACCEPTANCE.md). Its regression matrix, isolated workflow, rollback and NO-GO gates supersede conflicting statements below. Earlier test counts and AMT/Linux limitations below describe the pre-hardening candidate, not current verification.

# Local market event protocol v1

Implemented in `collectors/local_ipc.py`; transport has no Dhan imports.
This is an observational feed, not exchange sequencing or order execution.

## Framing and negotiation

A frame is a four-byte unsigned network-order length followed by UTF-8 JSON.
Lengths 1..1,048,576 are accepted. NaN, empty frames, oversized frames, malformed
JSON and incompatible schema versions are rejected. EOF/partial frames close the
connection. No TCP bind, historical polling, compression or broker fallback exists.

The client first sends `{"schema_version":1,"event_type":"subscribe"}`.
The publisher responds with `schema_version`, `event_type=hello`, a random process
`epoch` UUID, and the latest distributed `sequence`. It then streams only events
after that boundary. There is no cached initial snapshot and no state replay.
Version 1 is the only supported version; negotiation rejects others rather than
silently downgrading. A terminal can restart without changing acquisition.

Each data/control event contains schema_version, epoch, sequence, stream,
event_type, exchange_segment, security_id, session_date, source_ts_ms,
received_ts_ms and payload. IDs are strings, segments use Dhan numeric values
0/1/2, session dates use Asia/Kolkata, received times use epoch milliseconds.
Source timestamps are extracted from binary Ticker/Quote/Full epoch fields when
positive; they are null for depth/control packets without a trustworthy exchange
epoch. Never infer them from the SDK's time-of-day string. Equity LTT retains its
raw epoch-derived ISO value in the existing payload field. Symbols are inside
equity payloads. Engine causality uses collector ingestion time, preserving the
boundary at which an observation actually became available.

| Stream | Payload |
|---|---|
| depth | side (`bid`/`ask`), rows of price/quantity/orders; one complete observed side packet |
| futures | Existing SDK Full dictionary, including BBO depth; adapter applies baseline normalization |
| spot | Existing SDK Ticker dictionary |
| equity_quote | Existing constituent storage row, including symbol and previous_close |
| control | state, optional feed/reason and collector monitoring metrics |

Transport order is publisher queue insertion order across producer threads, not
exchange event order. Sequence increments at distribution; producer queue drops
force subscriber disconnection and backlog discard. Subscriber queue overflow
disconnects that subscriber. Gaps, duplicate/backward sequences or epoch changes
require a new hello. A new hello invalidates local derived state. Sequence values
do not establish exchange depth completeness or absence of upstream loss.

## Recovery and causality

Before engine ingestion, the subscriber requires new valid bid and ask sides
within 1,500 ms plus fresh futures and spot observations. All bootstrap events
must be within 2,500 ms of the subscriber clock; they are delivered in transport
order. Missing observations are never fabricated. Repeated sides replace earlier
bootstrap sides. After readiness, a stream exceeding the age budget resets state;
this conservative policy can cause warm-up during quiet periods and needs live
validation. Stale/future timestamps, prior-session dates, per-stream backward
timestamps, malformed depth/prices and contract/segment mismatches are rejected.
Security-ID changes require reconnect/reset; daily resolution recreates mapping.

Core upstream control states other than RECEIVING invalidate readiness. Socket
acceptance alone reports CONNECTING/RECOVERING. Local readiness is independent
of upstream health. Control states include DISCONNECTED, CONNECTING, RECEIVING,
STALE, RECONNECTING, RATE_LIMITED and RECOVERING. Terminal health uses lowercase
values in existing lifecycle fields and exposes detailed local/collector metrics.

After a gap, the app recreates book/trade/event/liquidity/features/AMT/execution/
major/setup/signal state with the same configuration. It restores paper journal
deduplication and cooldowns. If that restore fails, paper emission is blocked.
AMT starts partial without historical backfill or persistent state restoration;
current-session bars, flows and value must warm up from new observations. This
trades availability for causal correctness; it does not reconstruct missed data.
UI receives `feed_reset` and clears live values/trails. Replay instances and engine
implementation files are unchanged. Local futures/spot use collector ingestion
timestamps rather than receipt-at-terminal wall time.

## Bounds and security

Defaults: 1,024 publisher events, 128 frames per subscriber, eight subscribers,
1 MiB/frame, two-second subscriber send/handshake timeout. Production frame and
rate distributions must be measured before accepting these limits. Acquisition
does bounded `put_nowait` only; socket writes/JSON encoding run outside acquisition.
Parquet queues are independent. Equity writing uses its own bounded 100,000-row
queue and flushes in 500-row/five-second batches, partitioned by each row's date.
Writer errors/drop counters must be monitored; no claim of lossless writing is made.

Use an administrator-owned private runtime directory (0750) and shared group;
socket mode is 0660. The publisher refuses an existing path and never unlinks it
at startup. Only its own socket inode is removed during orderly shutdown. Verify
ownership before operator removal of a stale socket after an unclean crash.
No credentials, raw tokens, URLs with authentication query strings or historical
market archives belong in IPC. Permissions, Linux fan-out, lag distribution and
independent restarts remain required validation on a Linux host.
