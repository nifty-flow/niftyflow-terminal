# NIFTYFlow Terminal — Codex Repository Instructions

## Mission and source of truth
Read `docs/CURRENT_STATUS.md` for the dated verified checkpoint. The master architecture remains the design reference; the assigned GitHub Issue or explicit user brief defines the task.
NIFTYFlow is a real-time and replayable NIFTY market-microstructure research terminal.
Its intended decision path is: 5-minute Auction Market Theory (AMT) context + 1-minute execution context + observable DOM/resting liquidity + inferred futures flow + absorption/exhaustion/continuation evidence + price confirmation + risk -> deterministic, explainable LONG / SHORT / NO TRADE.
Read `docs/NIFTYFlow_Master_Roadmap_and_Architecture.md` before architectural or phase-scope changes. Inspect `VERSION`, relevant existing phase guides/release notes, and relevant tests as needed. The root `README.md` includes historical v0.9.1 notes; use `VERSION` for the release version. The architecture has been updated for the v0.15.4.3 source baseline; still verify current code before treating any phase as unimplemented. Prefer current source and verified tests when status claims conflict; document the discrepancy instead of silently changing the architecture.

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
- Production is the Oracle VPS. The unified roles are `dhan-unified-collector.service` (sole upstream acquisition owner) and `niftyflow-local.service` (IPC terminal); `niftyflow.service` is a legacy name. Verify actual installed state before operational claims. Do not stop/restart services, edit live collector processes, alter systemd, deploy, or change production data without explicit approval. The ordinary deployment command remains `bash deploy.sh`.
- No broker order placement or unattended automation. Paper signals only unless live execution is explicitly scoped and independently authorized.
- Never read, print, copy into documentation, log, stage or commit credentials from `.env`, tokens, account data, SSH keys, or real market-data archives. Use redacted sample config only.
- Keep `.venv`, caches, SQLite/WAL, Parquet, logs, raw captures, backfills, and benchmark outputs out of Git unless a deliberately small sanitized fixture is approved.
- Do not rewrite or delete historical replay datasets or production caches as a side effect of tests.

## Editing workflow
1. Inspect the existing implementation and relevant historical decisions before proposing edits. Make the smallest change that solves the validated problem.
2. Explain the affected modules, invariants, and risks. Prefer a focused patch over whole-file replacement or broad refactoring.
3. Add/update unit and integration tests for every changed behavior, especially causal boundaries, zone lifecycle, live/replay parity, duplicate/cooldown handling, and cache compatibility.
4. Run relevant existing Python and JavaScript tests. At minimum check `python -m compileall -q backend`; determine tests from actual repository contents. Never claim tests passed if they were not run.
5. Report exact commands and outputs, changes to APIs/schema, compatibility/migration concerns, and any benchmarks (including baseline/hardware/window).
6. No silent signal threshold tuning or retroactive modification of historical signal decisions. Record hypotheses and changes in release notes and update architecture/phase documents only when confirmed.
7. Use branches and pull requests for nontrivial changes; avoid direct modifications to the stable production branch.

## First task in a fresh Codex session
Read `docs/CURRENT_STATUS.md`, then inspect the assigned GitHub Issue (or explicit user brief), its acceptance criteria and relevant files/tests. Verify branch, commit, uncommitted work and current PR/merge status; preserve local changes before any checkout. Distinguish source implementation, research hypotheses, installation and dated live verification. State the smallest next action and missing evidence; do not automatically begin a replay or implementation.

Read only documentation relevant to that task. Read the master architecture before architectural/phase-scope changes; for assigned historical research, use `docs/phases/phase9/PHASE9_GUIDE.md`, its manifest and existing `tools/research/phase9_inventory.py` / `phase9_validate.py` as needed. Existing engines, replay, PaperPlan UI and metadata inventory are implemented; do not assign a rebuild or claim a validated opportunity from their existence. Inspect the relevant engine/paper-journal/replay integration and tests when required. Identify parent `dhan-pipeline` dependency contracts/versioning only when relevant, without importing market data or secrets. Preserve every DOM, causal replay, signal research and data-integrity rule above.
