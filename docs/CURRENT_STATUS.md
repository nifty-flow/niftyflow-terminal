# Current verified checkpoint

## 21 November 2026: PR #70 November 20 replay, local only

The recorded November 19 and 20 partitions were copied read-only to the local archive and the full November 20 replay cache was prepared. A 09:15:35.247 IST futures packet follows a 3,564 ms gap with 3,575 unallocated contracts; later counters decrease. Current volume-derived AMT levels remain unavailable, while the completed 09:15–10:15 IB is 25,522 / 25,340. The replay emitted zero finalized events and zero futures/options plans. A focused analyst-trail fix retains IB-only samples and labels stale AMT history; no engine or strategy thresholds changed. See [AMT + absorption V1](AMT_ABSORPTION_STRATEGY_V1.md#21-november-2026-recorded-20-november-replay-check). No production change, merge, or deployment occurred.

## 29 October 2026: constituent storage standardization, source only

Both constituent writers now partition under `YYYY/MM/DD`, defaulting to the
existing collector data root's `nifty/constituents`; explicit root overrides stay
honored. Instrument mapping CSVs are separated under `_metadata`. Shared readers
discover canonical and legacy mirrors without counting a copied part twice;
different-content collisions fail explicitly. A reviewed-manifest, copy-only
migration verifies bytes, rows and session dates and never deletes sources or
overwrites destinations. See [storage contract](CONSTITUENT_STORAGE.md).
No production migration, configuration reconciliation, deployment or restart
has occurred. Existing frozen source/qualification plans retain their pinned
baselines; this source change does not rebaseline or qualify any session.
## 2 November 2026: volume-validity correctness and bounded historical preflight

Source-only Issues #34/#5 corrections preserve atomic ASK commits and primary
acquisition/Parquet. Missing/decreasing counters and unreconciled boundaries now
taint dependent volume/AMT/research state instead of manufacturing qualification.
Original-order recovery fails closed and legacy analytical caches are preserved
but incompatible. See [contract and qualification limits](PHASE2_VOLUME_VALIDITY_ISSUE34.md).

The five-session plus October15 metadata preflight stopped at missing historical
source/state lineage: **0/116 independently qualified confirmations**, no certified
window duration. Corrected atomic historical counts remain UNKNOWN, not assumed
valid from adjacency. Original masks/data/reserves are unchanged. Phase2 remains
NO-GO and Phase3 closed. No merge, deployment, restart or historical replay.

## 29 October 2026: automatic daily receipt policy, source only

The unified collector prepares the approved daily 09:15–10:30 IST plan after
instrument resolution and before acquisition, without a daily file or environment
change. Existing Operations durability reserves one daily attempt, retains plan
fingerprints and reports durable START, completion or UNKNOWN. Interrupted runs
are not resumed/replaced to manufacture continuity; the next eligible day starts
fresh. The 09:45–10:15 qualification block, primary rows/IPC, singleton and all
receipt bounds remain unchanged. No production activation, deployment or restart
was performed. Phase 2 remains blocked and Phase 3 closed.

## 29 October 2026: PR #43 receipt safety corrections, offline only

The primary writer unwraps queued receipt batches even after deactivation or
rollover. Unsealed prior receipts become INCOMPLETE before replacement; missing
accounting remains UNKNOWN. Admission now checks combined active/pending-completion
occupancy against the unchanged 16,384 limit. Regression tests cover primary
row/schema/timestamp parity across receipt transitions and drain paths. No
production activation, deployment, schema/IPC change or qualification-policy
change. Phase 2 remains blocked and Phase 3 closed.

## 28 October 2026: minimal source-continuity receipt, offline only

Issue #34 adds an opt-in bounded companion receipt on the existing unified
collector path: observed generations/identity, actual queue admission and exact
durably committed Parquet row ranges. Existing primary schema/values/timestamps,
IPC, SDK, singleton ownership and analytical rules remain unchanged. Reconciliation
returns mapped evidence or UNKNOWN, never source-qualified research. See
[receipt/durability and operational-report semantics](SOURCE_CONTINUITY_RECEIPT_ISSUE34.md).

Synthetic tests reproduce negative opening ages from caller/state sampling order;
freshness semantics remain unchanged. Empty reported writer errors/readable EOD
parts do not certify source continuity, volume-derived AMT or missing crash tails.
No receipt/PR #38 activation, production access, deployment, restart, volume repair
or retrospective October 28 qualification occurred. Phase 2 remains blocked;
Phase 3 stays closed. The focused branch/PR records offline verification.

## 28 October 2026: atomic-pair review corrections, source only

Draft PR #42 retains atomic ASK commits and adds source-ID/segment checks before
analytical IPC publication, plus live/strict zero-price-row validation parity.
Mismatched or malformed primary side records remain preserved without schema
changes. Existing controls reset analytical state; singleton acquisition and
generation barriers remain intact. See the [correction evidence and legacy direct
adapter limitation](ATOMIC_DEPTH_PAIRING_ISSUE34.md#28-october-focused-independent-review-corrections).
This is Phase 2 source work, not a merge, deployment, live certification or
historical requalification. The roadmap remains #34 -> #35 -> #36 -> #37.

## 27 October 2026: atomic BID/ASK reconstruction, source only

The separately approved Issue [#34](https://github.com/hashimm10/niftyflow-terminal/issues/34)
implementation stages BID and commits a two-sided book only at corresponding
ASK availability. Existing IPC controls provide generation barriers, including
token rotation; startup validates side order before retaining a complete pair.
Strict replay requires an explicit continuity assertion and has a distinct cache
identity. See [behavior, compatibility and qualification limits](ATOMIC_DEPTH_PAIRING_ISSUE34.md).
Baseline main is `567fb4ed976de195102632a0dca9d9eef4e3bb2b`; the focused branch/PR
records the implementation SHA and verification. This is not deployment or
live-session certification. Primary side rows/schema and historical files are
unchanged; Issues #5/#34/#35 exclusions remain binding.

The older checkpoints below retain their original dates. GitHub now reports
PR #38 merged; that does not authorize its performance-blocked diagnostic
activation. This task performs no production inspection, deployment, service
restart, capture activation or historical strategy research.

## 25 October 2026: active provenance implementation, not live capture

Issue [#34](https://github.com/hashimm10/niftyflow-terminal/issues/34) is active.
The approved source-only change adds default-disabled, bounded provenance hooks
to the existing acquisition owner and an offline application-message / SDK /
normalizer / Parquet comparator. See [implementation and verification](DEPTH_PROVENANCE_ISSUE34.md).
No environment activation, deployment, restart, production access or live capture
is authorized or performed. The normalizer, primary Parquet schema/writer, IPC,
singleton lock and trading engines retain their existing contracts. Diagnostic
errors/caps disarm only the observer; no historical exclusion is lifted.

The earlier overhead review at `b917692` measured Windows added p99 0.501827 ms
and cold peak RSS increases 14.184 / 13.125 MiB (Windows/Linux). A subsequently
approved single startup-memory correction now extracts only the six normalizer
definitions, retaining independent full-AST verification. Final frozen cold RSS
passes: worst **4.211 MiB Windows / 4.500 MiB Linux**, with preparation included.
The final decision remains **BLOCKED**: Windows added p99/p99.9 **2.065/2.467 ms**
and watchdog disarm (494 retained sides); Linux added p99 **0.866 ms**. Targets
remain 0.5/2 ms, 8 MiB and the 2 ms watchdog. Full regression and Linux offline
acceptance pass. No further optimization, benchmark retry or code changes are
authorized under this completed scope; preserve PR #38 disabled and unmerged.

The source baseline is fetched `origin/main` `c88666d`; this task uses
`feature/issue34-bounded-depth-provenance`. Final code SHA and Draft PR are tracked
by Git/PR metadata. PRs #32 and #33 remain exploratory Drafts. Current VPS
installed collector/SDK hashes, unit state and lock owner remain unverified.

Dependent future milestones are **#35 -> #36 -> #37**, not missing engines:

- [#35](https://github.com/hashimm10/niftyflow-terminal/issues/35): independent,
  source-qualified 1m/5m research, gated on #34/#5 readiness. Preserve the unread
  October 19-23 validation reserve and existing exclusions.
- [#36](https://github.com/hashimm10/niftyflow-terminal/issues/36): first qualifying
  paper setup using existing Setup/Signal/PaperPlan/UI, requiring #35 GO and #9
  contract/cost provenance.
- [#37](https://github.com/hashimm10/niftyflow-terminal/issues/37): prospective
  paper validation after #36 and separate environmental approval.

The checkpoint below preserves its original **24 October** evidence boundaries;
its historical PR/production observations are not a fresh live health report.

Evidence reviewed **24 October 2026 (IST)**. This is a dated handoff, not a live
health report. Architecture is the design reference; this file is the current
checkpoint; GitHub Issues remain the task tracker. No production access or new
research replay was performed for this update.

## Source, merges and production are separate

| Checkpoint | Verified fact / evidence boundary |
|---|---|
| Initial handoff checkout | `feature/causal-event-research-evidence`, HEAD `d29f1746e38613b667f4e0b4cc4e3057fae93f2d`. Working tree was clean before documentation edits. Publication branch `docs/session-handoff-20261024` is based on verified main below; its final documentation SHA is recorded by Git/PR metadata. Private ignored research artifacts remain local. |
| GitHub / fetched `origin/main` | `bbf4aa83900128b57091f2e86e7c078207bf5a17`, verified by GitHub API and successful fetch on 24 October. The initial feature HEAD lacked PR #28/#29 additions. The documentation publication branch starts from this main revision and includes both; no application logic is changed. |
| Version label | [VERSION](../VERSION): `0.15.4.3-phase10-4-3-historical-liquidity`; this is not an installed SHA or completeness claim. |
| Production evidence | [Issue #4](https://github.com/hashimm10/niftyflow-terminal/issues/4) still names installed `50638d642accf764390f00c38a7036aa8ff8279e` (20 October). [22 October read-only frontend inspection](LIVE_LIQUIDITY_HISTORY_2026-10-22.md) confirmed that revision. The later [failed-installation investigation](AFTER_HOURS_STARTUP_TIMEOUT_2026-10-22.md) found inactive acquisition and the restored terminal after degraded rollback. These are dated facts, NOT current 24 October runtime observations. |
| Deployment / live certification | No evidence that PRs #27-#30 were installed or live-certified. Current installed SHA, unit states, lock ownership and collection health require fresh authorized read-only evidence. Issue #4 is OPEN; no complete live integrity PASS is established here. |

GitHub verified **no open PRs** at this review. Relevant merges:

| PR | Actual status | Merge evidence (UTC) |
|---|---|---|
| [#27: PaperPlan UI](https://github.com/hashimm10/niftyflow-terminal/pull/27) | MERGED | 22 Oct 18:09:37; `8ca3e9f2aa5fb12358bebf4eef60e82248379826` |
| [#28: V1 units/event contract](https://github.com/hashimm10/niftyflow-terminal/pull/28) | MERGED | 24 Oct 08:44:11; `4f56d8401fd01dcbef1c55c28e0b3d43c49a3cfb` |
| [#29: offline exhaustion observer](https://github.com/hashimm10/niftyflow-terminal/pull/29) | MERGED, not Draft | 24 Oct 08:44:29; `ab512ad923e6f1ad83f7084978a87cc433bd5ca8` |
| [#30: causal evidence capture](https://github.com/hashimm10/niftyflow-terminal/pull/30) | MERGED, not Draft | 24 Oct 08:44:50; `bbf4aa83900128b57091f2e86e7c078207bf5a17` |

Old Draft labels in retained reports describe their creation-time state; they do
not override this merge check. This handoff's edits remain local and uncommitted.

## Implemented functionality and tested boundaries

| Component | Existing implementation; qualification |
|---|---|
| Event V1 | Absorption/exhaustion/continuation evidence; actual finalized availability separated from logical completion. Not exchange-native aggressor truth or predictive certainty. See [availability correction](EVENT_AVAILABILITY_ISSUE8.md). |
| Liquidity / major liquidity | Observed zone lifecycles, grouped major regions and historical chart retention. A disappearing DOM level does not establish cancellation/execution. Live IPC reset invalidates current state without erasing already observed history or bridging real gaps. |
| AMT / Execution | Developing/prior-session 5-minute AMT and causal 1-minute bars/structure/flow context. Opening coverage, actual bar availability, historical continuity and prior-contract attribution remain prerequisites. |
| Feature | Unified causal MarketState, rolling price/flow, freshness/quality. Existing same-ms price-history replacement and distinct-millisecond evidence counts remain; no microsecond-complete analytical claim. |
| Setup V1 / Signal V1 | Existing four price-pattern families compose evidence into NO_SETUP/WATCH/SETUP_CANDIDATE, then NO_TRADE or one-time PAPER_SIGNAL with existing cooldowns/limits/journal. No broker execution; no gate relaxation or candidate-retry change in this work. |
| Replay / research | Shared engines, original receive-time cross-stream ordering, retained distinct quote observations, integer-ms outward timestamps, causal event/observation retrieval and incompatible-cache checks. [Precision limits](REPLAY_TIMESTAMP_ORDER_FIDELITY_ISSUE5.md) still apply; no automatic cache rebuild. Phase 9 inventory/readers and descriptive replay tools already exist. |
| UI | Existing live/replay analyst and heatmap, causal historical liquidity, Phase 8 signal cards and retained PaperPlan observations. UI is not an independent evidence source. |
| PaperPlan V1 | Verified-contract interface, pure deterministic calculation, exact signal-time snapshot binding, retained live/replay delivery, and conditional Entry-reference/SL/TP1/TP2/R:R UI. Reviewed costs required for net R:R. Missing/mismatched evidence returns explainable NO_PLAN without suppressing PAPER_SIGNAL. No fills/position lifecycle. [Integration](PAPERPLAN_DECISION_INTEGRATION_ISSUE9.md), [delivery](PAPERPLAN_OBSERVATION_DELIVERY_ISSUE9.md), [UI](PAPERPLAN_TERMINAL_UI_ISSUE9.md). |
| Exhaustion observer (#29) | Standalone offline lifecycle/funnel/control observer; merged on main, not integrated into Setup/Signal/live processing. Its fixed hypothesis is research, not a validated setup. |
| Event research capture (#30) | Default **disabled**. Opt-in context at actual event availability for all three significant families, using existing event outputs. Live default ring 100 events; **bounded, non-durable**, export before eviction/restart. Limits: 32 KiB/record, 1,000/day, 16/callback; skips/truncation/missingness explicit. Replay opt-in writes existing events.jsonl. No backfill, new database/queue/service or acquisition owner. [Contract and limitations](CAUSAL_EVENT_RESEARCH_EVIDENCE.md). |

**Conditional PaperPlan Entry/SL/TP UI exists, but no reliably generating,
validated evidence-driven trade setup currently exists.** Synthetic plans and
successful presentation tests do not establish real-session plan eligibility,
a generating opportunity model, executable fills or profitability.

V1 analytical units remain **0.05 points**, separate from verified exchange tick.
Feature event visibility is 10s; Setup's independent upper bound is 20s; effective
integrated visibility is their minimum (10s). [PR #28's interpretation](https://github.com/hashimm10/niftyflow-terminal/blob/4f56d8401fd01dcbef1c55c28e0b3d43c49a3cfb/docs/V1_ANALYTICAL_UNITS_EVENT_CONTRACT.md)
describes behavior, not proof of original intent, calibration or strategy-owner approval.

Prior implementation checks (not rerun for this documentation task): PR #30 head
`d29f174` passed **817 Python tests, 6 skips** on Windows, nine JavaScript suites,
smoke and backend compilation. Both [Linux CI runs](https://github.com/hashimm10/niftyflow-terminal/actions/runs/40077171388)
succeeded, including repeated IPC regressions. Local Linux acceptance recorded
zero terminal drops/gaps with capture disabled. Enabled synthetic callback median
was 1.301ms versus 0.249ms disabled; scheduling outliers exist. This is not enabled
production latency certification, nor a test of the final merged main as a unit.

## Research milestones and unresolved limits

The fixed comparison dates are **Sep 25, Sep 29, Oct 5, Oct 7, Oct 14, 2026**.
September 28 is discovery-only, never independent validation. Detailed reports
below are private ignored local artifacts, not available from a fresh Git clone;
preserve their manifests/scripts. If missing, stop and locate them, do not invent
results or silently rerun expensive jobs.

| Milestone | Verified retained result / limitation |
|---|---|
| [Sep 28 full-session Setup audit](../reports/generated/issue8-20260928/full-session-20261023/REPORT.md) | 239 unique WATCH patterns, zero candidates/signals. Actual unchanged-engine behavior; PARTIAL exploratory / BLOCKED_BY_DATA for certified stateful edge conclusions. |
| [Five-session exhaustion census](../reports/generated/issue8-exhaustion-census-20261023/REPORT.md) | 639 callback events; **564 in 09:20-15:15**, four location-qualified, zero C1/C2/final candidates. Three arms breached invalidation, one hit book integrity; all four had local quality exclusions. Later stages with no input are unassessed, not proof of intrinsic infeasibility. |
| [Unified event comparison](../reports/generated/issue8-event-comparison-20261023/REPORT.md) | Absorption leads descriptive short-horizon association; exhaustion mixed and continuation scarce. Original matched paths overlapped; do not claim independent incremental edge from them. |
| [Independent absorption study](../reports/generated/issue8-absorption-independent-20261023/REPORT.md) | 2,021 events; **645 qualified 30s, 253 qualified 120s** responses. SELL-flow absorption tested LONG: 60 cases/109 disjoint controls, median paired 30s difference +2.13 points, positive daily medians 5/5 (two dates only 3/4 cases). BUY-flow tested SHORT: 85/157, +2.40 points, positive 3/5 days. Suggestive, not validated incremental edge or executable setup. Zero qualified 120s matched comparisons; only one matched boundary case, one matched at-event structure case, no matched later-confirmation cases. |

- [Issue #5](https://github.com/hashimm10/niftyflow-terminal/issues/5): [Oct 6 bounded stateful window](../reports/generated/issue5-20261006/bounded-stateful-20261023-retry1/REPORT.md) remains PARTIAL. Receive-order correction lifts tie-only exclusions, not crossed/locked/duplicate-price, pairing, gap, freshness or cumulative-state exclusions. Padding means limited observed depth, not complete 200-level coverage or automatic loss. A clean isolated window does not certify accumulated AMT/zone/Feature/Signal state.
- [Issue #8](https://github.com/hashimm10/niftyflow-terminal/issues/8): no validated combined-evidence opportunity yet. Absorption controls are future-quiet-conditioned, cases overlap, day/direction/regime confounding remains. Only two major-context witnesses and 213/2,021 original execution-quality snapshots were retained; UNKNOWN is not a clean negative control. Capture #30 cannot retroactively reconstruct them.
- [Issue #9](https://github.com/hashimm10/niftyflow-terminal/issues/9): [Oct 6 contract evidence](../reports/generated/issue9-contract-20261006/REPORT.md) establishes recorded ID consistency (48704; futures segment 2, depth segment absent), not a causally VERIFIED historical contract bundle. Master/source-availability provenance remains incomplete. No fabricated metadata, authoritative source dates, tick/lot defaults or costs. Prior-session AMT cross-contract attribution also needs independent evidence.
- Phase 2.1.3 strong-zone exit audit remains closed on its previously reported evidence (653 exits, 646 responses); not a proven standalone edge. [Issue #6](https://github.com/hashimm10/niftyflow-terminal/issues/6) incremental study remains separate and quality-dependent. No fills, costs-adjusted performance or out-of-sample profitability claim follows from these LTP responses.

## Next Session - Start Here

1. Read `AGENTS.md`, this checkpoint, the assigned Issue/brief, and only its relevant documents/tests. Verify local branch/SHA/dirty work, current main and PR states. Review/preserve any pending work before changing branches; never reset/clean/stash it automatically. The documentation publication branch includes main's #28/#29 additions; the former feature HEAD did not.
2. **Immediate active task: Issue #34 provenance review and local verification.** Review the default-off diagnostic implementation and its measured overhead limitations before any separately authorized prospective capture. Do not activate it, deploy, restart services or inspect production under this source-only approval. Resolve source provenance and #5 readiness before #35; #36/#37 remain dependent future milestones. No new strategy audit or threshold change is implied.
3. Decide what causal context coverage and independent controls are sufficient, how missing/stale/cumulative-state evidence excludes an episode, and how reviewed contract/prior-AMT evidence will be supplied. Whether/when to enable capture and durably retain live exports remains an operator decision; #30 alone is not a full-session journal. Entry/SL/TP research requires stronger opportunity evidence first.

Relevant files: `backend/{event_engine,feature_engine,amt_context_engine,execution_context_engine,major_liquidity_engine,setup_engine,signal_engine,replay_engine,event_research,paper_contract,paper_plan,paper_plan_integration}.py`, `frontend/analyst-ui.js`, the linked reports/contracts, [Phase 9 guide](phases/phase9/PHASE9_GUIDE.md) and its [manifest](phases/phase9/PHASE9_MANIFEST.md). Inspect only the subset needed. Relevant regressions include `tests/event_research_test.py`, `event_availability_test.py`, `replay_receive_order_test.py`, engine tests and `paper_plan_ui_test.js`; focused checks precede broader suites.

Before any separately approved deployment: verify exact clean committed target,
actual installed units/SHA/transaction state, one acquisition owner and original
lock, preserved credentials/data/journals, existing tests and Linux acceptance.
The unified roles are `dhan-unified-collector.service` (sole upstream owner/Parquet)
and `niftyflow-local.service` (credential-free IPC terminal). Legacy
`dhan-collector`, `niftyflow`, `nifty-constituents-collector` names are historical,
not simultaneous owners. Normal command remains **`bash deploy.sh`**; use current
[unified verification](UNIFIED_MARKET_DATA_VERIFICATION.md) and controller source,
not legacy single-service instructions in `docs/DEPLOYMENT.md`. Preserve approval,
writer drain, lock release, rollback protections and history. Installation success
is separate from genuine fresh-market/IPC/continuity/readable-Parquet validation.
No deployment, service restart, capture activation or next implementation is
authorized by this handoff. Issues #4/#5/#8/#9 remain OPEN as checked 24 October.

Provenance: original checkpoint recovered at the same `docs/CURRENT_STATUS.md`
path from documentation commit `abdf203` (absent from main before this documentation PR), preserving
its design/operations/evidence separation and updating stale priorities. No second
status document was introduced; older operational/research reports stay intact.
