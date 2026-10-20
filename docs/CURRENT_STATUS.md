# Current verified checkpoint

Documentation review: **20 October 2026 (IST)**. Every operational statement below
has an evidence source/date; this page is not a continuously polled health report.
No VPS inspection, deployment or live-session certification was performed for this
documentation change.

## Source, installation and live verification

| Fact | Revision/status | Evidence and limits |
|---|---|---|
| Unified implementation baseline reviewed | `50638d642accf764390f00c38a7036aa8ff8279e` on `fix/live-validation-diagnostics-20261016` | Local Git and fetched origin, 20 October. This documentation branch is based on that code; its own revision is recorded by Git/PR metadata. |
| Default branch | `main` at `84f99286be49e83615eb211bc0aa05907014f79f` | Fetched 20 October. Unified implementation is still under review in [PR #3](https://github.com/hashimm10/niftyflow-terminal/pull/3); do not assume default-branch code has the same deployment behavior. |
| Application version | `0.15.4.3-phase10-4-3-historical-liquidity` | Root [VERSION](../VERSION), read 20 October; a version label is not an installed Git SHA. |
| Latest reported installed collector/terminal | `50638d642accf764390f00c38a7036aa8ff8279e` | Operator-reported installation in [Issue #4](https://github.com/hashimm10/niftyflow-terminal/issues/4), created/updated 20 October at 06:41:18 UTC (12:11:18 IST). Not independently rechecked on the VPS in this documentation task. |
| Live integrity certification of that installation | **Pending; not certified** | Issue #4 is OPEN as read on 20 October. No completed session report/PASS is recorded there. Installation, synthetic acceptance and a momentary `ready=true` are not live-session certification. |

The earlier independently inspected 19 October rollback left the collector inactive
and the `bb602936` terminal active. That is **historical**, predating Issue #4's
reported installation of `50638d6`; do not present it as today's current state.
See the [dated cutover report](LIVE_OBSERVER_DEADLINE_2026-10-19.md) for that evidence.

## Confirmed component and service model

The reviewed source implements one upstream owner and one credential-free terminal:

```text
Dhan depth + futures/spot + 50 constituent quotes (+ option polling)
  -> unified collector -> local AF_UNIX IPC -> terminal -> shared engines / API / UI
                      -> Parquet writers
Recorded Parquet -> causal replay -> shared analytical engines
```

| Service | Role | Current runtime evidence |
|---|---|---|
| `dhan-unified-collector.service` | Sole Dhan acquisition owner; original singleton lock, IPC publisher and collector writers | Installed revision reported in Issue #4; active state, freshness and continuity await that Issue's dated observations. |
| `niftyflow-local.service` | Local IPC subscriber, analytical engines and terminal API/UI; no upstream broker ownership | Same evidence boundary; being installed or enabled does not establish live readiness. |

Legacy `dhan-collector.service`, `niftyflow.service` and
`nifty-constituents-collector.service` are retained rollback/history references,
not services to start alongside unified acquisition. Original credential/data/lock
paths, separate environments and failed transaction journals must be preserved.
The ordinary workflow on a reviewed unified checkout is **`bash deploy.sh`**;
see [DEPLOYMENT](DEPLOYMENT.md) for approval and result meanings.

The [master architecture](NIFTYFlow_Master_Roadmap_and_Architecture.md) remains the
design reference. Engines, causal replay and paper-signal logic already exist;
this checkpoint does not assign a rebuild or establish trading edge.

## Known issues and research limits

- Live IPC reliability and all mandatory feed/writer criteria remain unproven for
  the reported installation until Issue #4 completes. The 19 October failed
  `bb94029` attempt recorded a terminal send timeout, stale depth, discarded events
  and incomplete constituent freshness. These are dated failure evidence, not
  claims about today's counters. The `50638d6` observer-budget fix improves deadline
  handling/diagnostics; it does not itself resolve those delivery/coverage faults.
- Phase 9 provides metadata inventory and bounded single-day descriptive replay.
  Session/window eligibility still needs packet/order/pairing/contract/gap evidence
  for the selected data. File presence and metadata eligibility are not certification.
- The Phase 2.1.3 eight-session audit remains complete on its stated user-reported
  evidence. Its favorable 30-second response is not a fill, profitable trade or
  independently proven predictive edge; the underlying archive was not reproduced
  by the documentation review. Incremental value remains a separate research task.
- Realistic fills, spread/slippage, costs, exits, MFE/MAE/P&L and out-of-sample
  strategy evaluation remain unresolved research limitations. Preserve causal
  decision-time boundaries and overlapping-event/day clustering. No broker orders.

## Task tracker and next three priorities

These Issues are OPEN as read on 20 October; their live contents and acceptance
criteria are authoritative for assignment. This documentation task implements none
of them and does not close them.

1. [#4 — Certify deployed unified feed on next live session](https://github.com/hashimm10/niftyflow-terminal/issues/4): dated read-only start/mid/close evidence for the installed SHA, counter deltas, mandatory feed/IPC/Parquet criteria and FULL/PARTIAL/REJECT coverage. No restart, deployment or monitoring redesign in that Issue.
2. [#5 — Certify one historical session for Phase 9 replay](https://github.com/hashimm10/niftyflow-terminal/issues/5): reuse existing inventory/readers; audit one actual session/windows and record bounded quality evidence. No broad replay rerun or profitability inference.
3. [#6 — Measure incremental value of strong-zone market-side exit](https://github.com/hashimm10/niftyflow-terminal/issues/6): begin only after #5 supplies eligible windows; compare causal matched setups, account for overlap/day uncertainty, and report INSUFFICIENT_DATA when appropriate. Do not reopen the frozen disappearance audit or change live signals.

Update this checkpoint only when new dated evidence changes a fact. Keep detailed
incident reports, research results and implementation acceptance criteria in their
existing documents/Issues instead of copying them here.
