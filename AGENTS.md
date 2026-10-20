# NIFTYFlow Terminal — Codex Repository Instructions

## Mission and source of truth
NIFTYFlow is a real-time and replayable NIFTY market-microstructure research terminal.
Its intended decision path is: 5-minute Auction Market Theory (AMT) context + 1-minute execution context + observable DOM/resting liquidity + inferred futures flow + absorption/exhaustion/continuation evidence + price confirmation + risk -> deterministic, explainable LONG / SHORT / NO TRADE.
Use `docs/NIFTYFlow_Master_Roadmap_and_Architecture.md` as the design reference, `docs/CURRENT_STATUS.md` as the dated verified checkpoint, and GitHub Issues as the task tracker. Read only the sections relevant to the assigned Issue; consult the architecture before architectural or phase-scope changes. Use `VERSION` for the application version, Git for the source revision, and dated deployment evidence for the installed revision. They are different facts. Historical guides/reports retain their release-time scope; do not treat them as current operating instructions. Prefer verified source/tests when status claims conflict, and report the discrepancy without silently rewriting architecture or research conclusions.

## Scope and boundaries
- Preserve high-resolution book/flow processing. The 5-minute context and 1-minute execution layers consume derived features; do not reduce raw observations to candle-only analysis.
- Engines produce features; the Setup Engine composes evidence (`NO_SETUP` / `WATCH` / `SETUP_CANDIDATE`); the current Phase 8 Signal Engine produces `NO_TRADE` or one-time `PAPER_SIGNAL` with a hypothetical directional bias. It does not place trades. LONG / SHORT / NO TRADE is the longer-term decision vocabulary, not the exact present runtime statuses.
- Preserve both reversal/rotation and continuation/breakout setup families.
- Do not replace the deterministic system with indicator-only, DOM-only, candle-only, options-only, or AI/ML-only logic.
- Treat Event Engine V1 and Liquidity Zone Engine V1 as frozen foundations unless a reproducible defect or approved change requires otherwise.
- The heatmap is a visualization of data, not an independent analytical source of truth.

## Data semantics: non-negotiable
- Dhan 200-level DOM is a rolling observable window. A disappearing level does NOT prove cancellation, pulling, execution or absorption. Preserve observational classifications such as `WITHIN_VISIBLE_RANGE_UNOBSERVED`, `FAR_EDGE_BOOK_EXIT_LIKELY`, and `MARKET_SIDE_EXIT_OR_CROSS_LIKELY` when applicable.
- Displayed size is not necessarily executable liquidity; inferred futures order-flow direction is not exchange-native aggressor truth.
- Call patterns absorption/exhaustion/continuation **evidence**, never guaranteed events or predictive edge.
- Separate decision-time causal evidence from retrospective outcomes (MFE, MAE, later price movements, etc.).
- Do not leak future data through bar completion, replay seek, backfill, AMT/session values, event finalization, caches, or chart history.

## Completed Phase 2.1.3: Strong-Zone Exit Audit
- Treat the bounded eight-session Phase 2.1.3 validation as **complete**, not unimplemented: 653 eligible exit events, 646 usable 30-second responses, 424 favorable / 18 neutral / 204 unfavorable (65.63% favorable).
- This is earlier user-reported research evidence, not independently reproduced from the current GitHub ZIP. Eight sessions showed >50% favorable responses, but only 590 distinct event timestamps existed and response windows can overlap.
- `MARKET_SIDE_EXIT_OR_CROSS_LIKELY` is a **provisional continuation-related feature**, not evidence of an actual fill/cancellation or a proven standalone trading edge. Never convert a favorable 30-second endpoint response into an asserted profitable trade.
- Preserve the frozen audit conclusion. Do not rerun broad DOM disappearance research routinely; reopen only for a reproducible defect or a Phase 9 data-quality blocker. In Phase 9, measure its **incremental** value versus otherwise equivalent setups lacking the feature, using causal timestamps, clustered events, cost assumptions, and out-of-sample sessions.

## Live, replay and research correctness
- Live and replay should use the same analytical engines and decision rules, except documented feed/latency differences.
- A signal at timestamp T may only use observations available by T; tests must verify seeking backward does not reveal later information.
- Preserve historical liquidity price/timestamp anchoring and replay visualization correctness.
- Before evaluating strategy performance, validate DOM/futures/spot coverage, ordering, timestamps, book pairing, and session windows. Classify windows FULL/PARTIAL/REJECT; avoid performance claims from invalid windows.
- Strategy metrics require realistic transaction costs, slippage, fill assumptions, and out-of-sample validation. Never claim profitability from UI screenshots or a few sessions.

## Safety, credentials and environment
- Production is the Oracle VPS. The unified service names are `dhan-unified-collector.service` (sole upstream Dhan acquisition owner) and `niftyflow-local.service` (credential-free local IPC terminal). Configured/enabled does not mean active or live-verified; consult the dated checkpoint in `docs/CURRENT_STATUS.md`.
- The ordinary deployment command is `bash deploy.sh`; see `docs/DEPLOYMENT.md`. Legacy `dhan-collector.service`, `niftyflow.service` and `nifty-constituents-collector.service` are historical/rollback references, not additional owners to start. Preserve the original singleton lock, separate role environments, protected credentials, data paths and transaction journals.
- Do not stop/restart services, edit live collector processes, alter systemd, deploy, or change production data without explicit approval. Retain the existing fresh revision-specific approval and market-hours interruption protection; do not restart a known-broken collector to satisfy eligibility.
- No broker order placement or unattended automation. Paper signals only unless live execution is explicitly scoped and independently authorized.
- Never read, print, copy into documentation, log, stage or commit credentials from `.env`, tokens, account data, SSH keys, or real market-data archives. Use redacted sample config only.
- Keep `.venv`, caches, SQLite/WAL, Parquet, logs, raw captures, backfills, and benchmark outputs out of Git unless a deliberately small sanitized fixture is approved.
- Do not rewrite or delete historical replay datasets or production caches as a side effect of tests.

## Issue-focused editing workflow
1. One GitHub Issue = one focused implementation task. Inspect the Issue's problem, acceptance criteria and relevant files before editing. If the user supplies a bounded task without an Issue, use that brief; do not invent a research assignment.
2. When debugging, obtain precise failure evidence first: the exact command/revision, error/trace, relevant timestamps/counters and a reproducible case where possible. Distinguish confirmed causes from hypotheses. A generic last error is not sufficient evidence for a code change.
3. Prefer existing components and the smallest reliable fix. Do not add services, deployment modes, abstractions or unrelated guards without explicit approval. Explain the affected modules, invariants and material risks.
4. Do not silently expand scope. Report unrelated discovered problems separately and reference a follow-up Issue when available; do not implement them as incidental fixes.
5. Add/update meaningful tests for changed behavior, especially causal boundaries, zone lifecycle, live/replay parity, duplicate/cooldown handling and cache compatibility. Run focused Python/JavaScript checks first; broaden testing when the change, failures or required pipeline checks justify it. For Python code changes, at minimum run `python -m compileall -q backend`. For documentation-only changes, check links, scope and consistency; do not trigger deployment or broad research jobs. Never claim a check passed unless it ran.
6. Report changed files, exact tests/commands and outcomes, remaining risks, relevant compatibility/schema implications, and commit SHA. For benchmarks include the baseline, hardware and evaluation window. Distinguish source implementation, installation, synthetic acceptance and actual live verification. Do not claim production verification without dated evidence of real production behavior.
7. No silent signal threshold tuning or retroactive modification of historical signal decisions. Record hypotheses and confirmed changes in the relevant release notes; change architecture/phase scope only when approved and supported.
8. Use a separate branch and PR for review; avoid direct modifications to the stable production branch. Do not merge or deploy as a side effect of implementing an Issue.

## First task in a fresh Codex session
Inspect the assigned GitHub Issue (or the user's explicit bounded brief), its acceptance criteria, and the relevant files/tests. Read `docs/CURRENT_STATUS.md` for the date and limits of existing evidence, then only the documentation needed for that task. State the minimal next action and any missing evidence. If Issue access is unavailable, say so rather than guessing its contents.

Phase 9 inventory/replay work is conditional on the assigned Issue; do not automatically start it, audit every engine or reopen the completed Phase 2.1.3 research. When a relevant Issue involves parent `dhan-pipeline` dependencies, identify their contracts/versioning without importing market data or secrets. Preserve every DOM, causal replay, signal research and data-integrity rule above.
