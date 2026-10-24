# Multi-session absorption reversal research V1

Measured 24 October 2026; refs Issue #8, source-integrity dependency #5, prior exploratory Draft #32. [Frozen protocol](ABSORPTION_REVERSAL_RESEARCH_V1_PROTOCOL.md), commit `687f3a547e00866ce16101ae4a3b3cecdb8d4ead`, frozen before implementation and new outcomes.

## Decision

**Neither arm currently merits a focused paper-trading setup.** There are observable reversal confirmations, but no source-qualified confirmation and no eligible non-absorption controls under the frozen protocol. Limited futures-path-qualified responses are mixed and concentrate in a few dates. Incremental, repeatable absorption value is **NOT ESTIMABLE**; positive LTP differences cannot establish fills or profitability. Preserve this protocol and the untouched validation reserve; any next study requires separate scope and a source-quality/common-support review, not threshold tuning or infrastructure expansion.

## Feasibility, event meaning and causal hypothesis

All five retained exploratory sessions are available: September 25/29 and October 5/7/14, 2026. All 2,021 retained actual-availability absorption observations were loaded. Admission [09:20,15:15) contains 1,823 observations; 198 outside remain accounted for. Existing source manifests/masks and recorded futures were reused. No full depth replay or new historical session was run. October 19–23 is reserved and was not inspected; its availability and prior research exposure must be checked before calling later results independent validation. September 28 remains discovery-only.

Event V1 absorption is a roughly two-second **evidence classification**: meaningful usable inferred flow against displayed quantity; persistent or replenished liquidity; displayed reduction or replenishment; stalled price progression; no observed level cross; existing minimum score. This is not proof of absorbed exchange-native aggressor volume. `flow_volume`, `flow_ratio`, `anchor_qty`, scores, held books, replenishment and the 1s/2s price-progress observations support intensity descriptions. They do not establish a multi-minute auction or unique executed volume. Disappearance does not prove pulling, cancellation or a fill.

A 120-second cluster is fixed to its earliest same-side actual availability and never extended. Singles are retained. Repeated clusters have multiple distinct anchors; the sustained stratum spans >=60 seconds of event availability within the fixed window. This means repeated observed evidence across minutes, **not continuous absorption throughout those minutes**. Opposite sides remain distinct and can overlap. Summed emitted flow quantities/held books/replenishment are explicitly overlapping observation summaries, not unique native traded volume or book counts.

The completed cluster becomes usable at its first recorded close quote F. For both arms, the confirmation candle starts at/after F and publishes its completion C within 600 seconds of F. LONG requires SELL-flow absorption first, a prior bearish candle, a new candle trading below the prior low, then a bullish completed close above the prior open. SHORT is the exact inverse. Adjacent completed candles and <=15s observed quote gaps are required. The first matching candle is selected; no later candle can replace it for cleaner quality or a better outcome. A, nominal candle end and actual C remain distinct. AMT/liquidity location is explanatory, with no VAL/VAH or NORMAL-DOM-spread gate.

## Population and opportunities

| Session | All events | In admission | Raw clusters | Sustained / repeated / single | 1m LONG / SHORT | 5m LONG / SHORT |
|---|---:|---:|---:|---|---|---|
| 2026-09-25 | 347 | 328 | 155 | 62 / 32 / 61 | 13 / 6 | 2 / 3 |
| 2026-09-29 | 467 | 401 | 165 | 56 / 45 / 64 | 9 / 8 | 1 / 1 |
| 2026-10-05 | 437 | 402 | 166 | 72 / 43 / 51 | 8 / 12 | 2 / 4 |
| 2026-10-07 | 423 | 372 | 167 | 63 / 47 / 57 | 11 / 12 | 3 / 2 |
| 2026-10-14 | 347 | 320 | 143 | 62 / 31 / 50 | 5 / 9 | 2 / 3 |

Totals: **796 raw clusters** (315 sustained, 198 repeated over <60s, 283 single-anchor), yielding **93 unique 1m** and **23 unique 5m confirmations**. The same-side/time confirmation is deduplicated across linked clusters. Across arms, 221 cluster/arm links confirmed; 1,367 had no matching confirmation and four lacked a timely cluster-close quote (two clusters, each assessed in both arms). The 116 confirmations are not 116 independent trades.

The disjoint sensitivity cohort retains **50 1m** and **18 5m** confirmations. Per arm, evidence starts strictly after the preceding retained response's latest allowed endpoint (C+610s), regardless of outcomes or quality. The arms still share clusters/dates/path information and must not be pooled as independent experiments. Within a deduplicated episode, sustained means at least one linked cluster is sustained.

Counts, latency and geometry below use the independent cohort. “Price A→C” is futures-evidence qualification only, not DOM/source qualification. Latency is earliest representative cluster A→actual C, including the 120s cluster window; both arms share the same post-F deadline.

| Session | Arm | Side | All C | Disjoint C | Price A→C | Median latency s | Median stop points | Two causal target refs |
|---|---|---|---:|---:|---:|---:|---:|---:|
| 2026-09-25 | 1m | LONG | 13 | 7 | 6 | 582.55 | 12.30 | 4 |
| 2026-09-25 | 1m | SHORT | 6 | 3 | 2 | 500.21 | 4.10 | 3 |
| 2026-09-25 | 5m | LONG | 2 | 1 | 1 | 699.81 | 21.30 | 1 |
| 2026-09-25 | 5m | SHORT | 3 | 3 | 3 | 622.27 | 22.40 | 2 |
| 2026-09-29 | 1m | LONG | 9 | 5 | 5 | 605.54 | 9.50 | 5 |
| 2026-09-29 | 1m | SHORT | 8 | 4 | 4 | 384.28 | 9.95 | 4 |
| 2026-09-29 | 5m | LONG | 1 | 1 | 1 | 572.81 | 24.40 | 1 |
| 2026-09-29 | 5m | SHORT | 1 | 1 | 1 | 507.63 | 22.30 | 1 |
| 2026-10-05 | 1m | LONG | 8 | 2 | 0 | 552.79 | 17.40 | 2 |
| 2026-10-05 | 1m | SHORT | 12 | 8 | 2 | 613.93 | 13.70 | 4 |
| 2026-10-05 | 5m | LONG | 2 | 1 | 1 | 562.98 | 48.10 | 1 |
| 2026-10-05 | 5m | SHORT | 4 | 4 | 0 | 602.22 | 32.35 | 2 |
| 2026-10-07 | 1m | LONG | 11 | 7 | 0 | 633.01 | 10.20 | 3 |
| 2026-10-07 | 1m | SHORT | 12 | 5 | 0 | 555.27 | 14.10 | 2 |
| 2026-10-07 | 5m | LONG | 3 | 2 | 0 | 513.32 | 28.00 | 1 |
| 2026-10-07 | 5m | SHORT | 2 | 2 | 0 | 579.12 | 23.20 | 2 |
| 2026-10-14 | 1m | LONG | 5 | 3 | 1 | 657.65 | 21.90 | 3 |
| 2026-10-14 | 1m | SHORT | 9 | 6 | 0 | 629.58 | 14.65 | 3 |
| 2026-10-14 | 5m | LONG | 2 | 1 | 1 | 644.99 | 38.10 | 1 |
| 2026-10-14 | 5m | SHORT | 3 | 2 | 0 | 653.95 | 38.85 | 0 |

All 116 deduplicated confirmations have unrounded research Entry/SL references; 82 have two causal target references. Entry uses the actual C futures ask for LONG / bid for SHORT, with valid positive uncrossed execution BBO. Stops use the confirmation candle extreme buffered by 0.10 analytical points. Targets retain causal developing VAL/VPOC/VAH, available IB and prior candle extrema. Targets can be unavailable or too few; this is reported without inventing objectives. The target pool remains incomplete because fresh opposing major/prior-contract context was not retained. No exchange tick, lot, contract verification, cost model, slippage or fill assumption was fabricated. **Trade-eligible plans: zero**, irrespective of descriptive geometry.

## Source integrity and context

All **116/116 confirmation evidence windows intersect DEPTH_INTEGRITY** under the retained Issue #5 policy. Other overlapping reasons: 61 MISSING_OR_STALE_futures, 22 MISSING_OR_STALE_depth, six INVALID_QUOTE_futures, two GAP_30S_QUARANTINE_futures. Source-qualified confirmations and full-source-qualified outcomes are zero in both arms. This is not 116 bad BBOs exactly at C: every C execution BBO supports research geometry. It is an interval-level evidence-integrity failure, including recovery policy. No input masks were applied to manufacture a different event sequence.

Futures-only evidence through C qualifies for **43/93 1m** and **9/23 5m** confirmations. Qualified response denominators can shrink further over each horizon. Missing/stale futures masks include the existing 2.5-second source-age limit; successful candle construction alone does not clear those exclusions. Cumulative depth/AMT/zone certification remains UNKNOWN, prior-session AMT was not seeded, and price-only engine projection does not fabricate historical book/Execution quality. All captured AMT levels are developing, causal levels.

Original A context and limited major-region witnesses remain attached to clusters as explanatory fields. Fresh major context at C is UNKNOWN. The pilot's broad NORMAL-spread gate was removed only from this new offline price-behavior hypothesis, not from any production rule or trade-eligibility policy. DOM width at C was not reconstructed, and futures execution spread must not be confused with it.

## Forward responses, MFE and MAE

Responses start at actual C's observed LTP, not at nominal candle end, cluster A, completed-bar close or assumed fill. Endpoints are first quotes at/after horizon, at most 10s late, before 15:30. MFE/MAE use only subsequent observations through the nominal horizon, excluding any late endpoint overshoot. A future exclusion censors a measurement; it cannot change confirmation or choose another episode.

The table gives the **disjoint, futures-path-qualified** cohort per session/direction. Cell format: **n; median signed points; median MFE / MAE**. A dash is unmeasurable under the frozen quality/horizon rules, not zero return. All these rows remain depth/source-excluded and research-only.

| Session | Arm | Side | +30s | +2m | +5m | +10m |
|---|---|---|---|---|---|---|
| 2026-09-25 | 1m | LONG | 6; -0.15; 4.50 / 1.75 | 6; 0.00; 6.00 / 4.25 | 5; 2.00; 7.00 / 7.50 | 4; -0.25; 13.50 / 6.50 |
| 2026-09-25 | 1m | SHORT | 2; -2.35; 2.00 / 4.35 | 2; 3.75; 4.00 / 4.85 | 2; 6.80; 8.50 / 5.20 | 2; 4.75; 13.00 / 5.20 |
| 2026-09-25 | 5m | LONG | 1; 2.10; 6.10 / 2.90 | 1; 11.80; 12.10 / 5.40 | 1; 7.10; 13.40 / 5.40 | 1; 19.10; 28.60 / 5.40 |
| 2026-09-25 | 5m | SHORT | 3; -0.50; 0.00 / 3.10 | 3; -2.00; 0.00 / 7.10 | 2; 8.15; 10.35 / 3.55 | 2; 5.45; 13.45 / 4.90 |
| 2026-09-29 | 1m | LONG | 5; -2.40; 0.90 / 6.90 | 5; -0.50; 3.00 / 6.90 | 5; -3.90; 11.90 / 11.50 | 5; -6.40; 11.90 / 11.50 |
| 2026-09-29 | 1m | SHORT | 4; -1.15; 0.75 / 4.70 | 3; -4.90; 1.70 / 9.20 | 3; 3.30; 14.20 / 12.80 | 3; 11.30; 15.60 / 12.80 |
| 2026-09-29 | 5m | LONG | 1; 1.80; 1.80 / 0.00 | 1; -0.50; 6.80 / 3.70 | 1; 1.80; 11.80 / 7.70 | 1; -19.20; 11.80 / 22.20 |
| 2026-09-29 | 5m | SHORT | 1; -5.80; 0.00 / 7.40 | 1; 6.20; 6.20 / 7.40 | 1; 2.60; 14.10 / 7.40 | 1; 1.60; 14.10 / 9.40 |
| 2026-10-05 | 1m | LONG | 0; — | 0; — | 0; — | 0; — |
| 2026-10-05 | 1m | SHORT | 2; -6.95; 0.00 / 9.95 | 2; -14.40; 0.00 / 17.45 | 2; -1.20; 1.05 / 22.00 | 0; — |
| 2026-10-05 | 5m | LONG | 0; — | 0; — | 0; — | 0; — |
| 2026-10-05 | 5m | SHORT | 0; — | 0; — | 0; — | 0; — |
| 2026-10-07 | 1m | LONG | 0; — | 0; — | 0; — | 0; — |
| 2026-10-07 | 1m | SHORT | 0; — | 0; — | 0; — | 0; — |
| 2026-10-07 | 5m | LONG | 0; — | 0; — | 0; — | 0; — |
| 2026-10-07 | 5m | SHORT | 0; — | 0; — | 0; — | 0; — |
| 2026-10-14 | 1m | LONG | 1; 10.40; 10.40 / 0.00 | 1; 5.60; 10.60 / 3.50 | 0; — | 0; — |
| 2026-10-14 | 1m | SHORT | 0; — | 0; — | 0; — | 0; — |
| 2026-10-14 | 5m | LONG | 0; — | 0; — | 0; — | 0; — |
| 2026-10-14 | 5m | SHORT | 0; — | 0; — | 0; — | 0; — |

The limited two-minute responses do not show consistent daily directional improvement. For 1m LONG, measurable daily medians are 0.00, -0.50 and +5.60 (the last is one observation); 1m SHORT has +3.75, -4.90, -14.40. October 7 contributes no qualified independent path. Five-minute directional samples are only 1–3 per qualifying day at two minutes. Cross-session pooled values below are descriptive, not equal-weighted daily estimates or independent validation.

| Arm | Side | Cohort | Disjoint confirmations | +2m n | +2m median | IQR points | Positive fraction |
|---|---|---|---:|---:|---:|---|---:|
| 1m | LONG | All clusters | 24 | 12 | 0.75 | -2.10–3.65 | 0.50 |
| 1m | LONG | Sustained links | 16 | 7 | 2.00 | -2.20–4.50 | 0.57 |
| 1m | SHORT | All clusters | 26 | 7 | -4.90 | -7.55–2.20 | 0.29 |
| 1m | SHORT | Sustained links | 11 | 2 | -7.80 | -13.90–-1.70 | 0.50 |
| 5m | LONG | All clusters | 6 | 2 | 5.65 | 2.57–8.72 | 0.50 |
| 5m | LONG | Sustained links | 2 | 0 | — | —–— | — |
| 5m | SHORT | All clusters | 12 | 4 | 2.10 | -2.55–7.97 | 0.50 |
| 5m | SHORT | Sustained links | 5 | 1 | -2.00 | -2.00–-2.00 | 0.00 |

Every day's full count/latency/risk and response median/IQR/positive fraction/MFE/MAE statistics, including ALL, INDEPENDENT and SUSTAINED_INDEPENDENT cohorts and all four horizons, are retained in private `study/metrics.csv` and per-day `metrics.jsonl`. Case-level geometry, outcome censor reasons and original confirmation orders are retained in `episodes.jsonl` / `outcomes.jsonl`. No raw market-data archive is included in this PR.

## Non-absorption controls and repeatability boundary

There are **106 price-reversal patterns on 1m** and **29 on 5m**, before absorption association. There are **zero controls on either arm** with the frozen past-only no-absorption interval [C-720s,C]. Hence zero exact disjoint matched comparisons. This absence rule uses no future quietness and was not relaxed after observing the result. It exposes lack of unexposed support in these event-dense exploratory sessions; it does not prove absorption adds value or that a price-only reversal fails.

Matched comparison is **NOT ESTIMABLE**. The same-direction, same-arm, same-session/30-minute/range/tier matching and disjoint-path rules cannot create a control pool when the defining absence condition has no support. No threshold was optimized or substituted to manufacture trades. Sparse futures-path results and no qualified case/control pairs preclude recommending either arm for a paper setup. The two-minute single-session #32 reclaim pilot and this new structure study test different frozen hypotheses and are both exploratory.

## Reproduction, tests and compatibility

```powershell
.\.venv-unified\Scripts\python.exe -m tools.research.absorption_reversal --retained-root reports/generated/issue8-exhaustion-census-20261023/census-final --origins-root reports/generated/issue8-absorption-independent-20261023/analysis-final --freeze-file reports/generated/absorption-reversal-v1-20261024/freeze.json --output-dir reports/generated/absorption-reversal-v1-20261024/study
```

Exit 0. Five serial quote-only runs total **70.293 seconds**, **130,096 quotes**, **1,870 completed 1m bars** and **370 completed 5m bars**. Windows / CPython 3.14.8, existing `.venv-unified`, Intel i7-14650HX. This is one run's elapsed time, not a comparative performance benchmark. Original source-file sizes/mtimes and retained input SHA-256 hashes were verified unchanged before/after. AMT and Execution price-bar reconstruction matched **15,376 exact retained field values** at 1,922 pre-close event availability observations (including all admitted observations). No future context was substituted. The 99 other events are outside the pre-15:30 reconstruction domain and remain accounted for.

Protocol SHA-256: `6f2540e00e5464dbe23cc8180424aecc844cf377c072bfe496be4086cd97ca7f`. The private freeze records its pre-analysis UTC timestamp and commit. The run manifest records implementation/engine hashes, interpreter and platform. All output directories are fresh; reruns require another new directory. Local retained inputs are required: if missing, stop rather than regenerating events or substituting sessions. Outputs and historical data are ignored, not staged.

```powershell
.\.venv-unified\Scripts\python.exe -m pytest -q -p no:cacheprovider --basetemp=tmp/absorption-reversal-unit-20261024 tests/absorption_reversal_test.py
# 19 passed in 0.17s
.\.venv-unified\Scripts\python.exe -m pytest -q -p no:cacheprovider --basetemp=tmp/absorption-reversal-focused-retry1 tests/absorption_reversal_test.py tests/event_availability_test.py tests/replay_receive_order_test.py tests/phase5_execution_context_test.py tests/amt_context_engine_v1_test.py tests/phase9_tests.py
# 89 passed in 2.00s
.\.venv-unified\Scripts\python.exe -m pytest -q -p no:cacheprovider --basetemp=tmp/absorption-reversal-full-20261024
# 901 passed, 6 skipped in 47.05s
.\.venv-unified\Scripts\python.exe -m compileall -q backend
.\.venv-unified\Scripts\python.exe -m py_compile tools/research/absorption_reversal.py
# Both exit 0
Get-ChildItem tests/*test.js | ForEach-Object { node $_.FullName; if ($LASTEXITCODE -ne 0) { throw "JavaScript suite failed: $($_.Name)" } }
# All 11 suites PASS
```

An earlier focused command referenced nonexistent `tests/phase4_amt_context_test.py` and ran no tests; it was corrected to the existing AMT suite above. Tests cover fixed clustering, duplicated anchors/IDs, time boundaries, symmetric strict rejection, gaps, actual publication, freeze/expiry, deduplication, masks, immutable confirmations under later quality changes, disjoint windows, geometry, censored/late endpoints, causal control absence and real engine publication behavior.

This is one standalone offline module plus focused tests/protocol/report. No production Event, Feature, AMT, Execution, Setup, Signal, PaperPlan, UI, API, schema, cache, database or service behavior changed; no migration or deployment is required. Existing engine imports are reused without registering a new engine. No order placement, merge, production action or historical-data repair was performed.
