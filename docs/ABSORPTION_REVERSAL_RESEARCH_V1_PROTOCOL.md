# Absorption reversal research V1: frozen exploratory protocol

Frozen 24 October 2026 before implementing/analyzing new outcomes. Refs #8/#5;
Draft #32 is prior exploration, not an independent validation set. No production
engine or strategy threshold changes. This specifies new offline hypotheses.

## Population and evidence

Exploratory dates only: 2026-09-25, 2026-09-29, 2026-10-05, 2026-10-07,
2026-10-14. Reuse all retained absorption A observations and exact original
availability orders, plus existing quality manifests/masks and recorded futures.
Admission [09:20,15:15) IST; count all other emissions separately. Do not read
September 28 or other historical sessions. Reserve **October 19–23, 2026** for
later independent validation; availability/integrity of those sessions is not
certified or inspected in this study. No tuning or session substitution.

A single Event V1 absorption candidate is approximately two seconds of inferred
flow, displayed-liquidity and stalled-price evidence. It is not a multi-minute
event or exchange-native aggressor truth. Retain event count, distinct anchor
count, anchor/availability span, scores, flow ratios, observed held books and
replenishment. Summed event-reported flow quantity is an overlapping observation
summary, not independently deduplicated exchange volume. No intensity cutoff.

Group each side independently in **fixed anchored 120-second windows**: earliest
unassigned actual event availability A starts [A,A+120s); later same-side events
inside link without extending the window. Opposite sides stay separate but may
overlap. Unique original anchor timestamps prevent duplicate anchors from being
called repeated evidence. Label SINGLE, REPEATED_LT_60S, or SUSTAINED_GE_60S
(>=2 distinct anchors and availability span >=60s). All groups are studied;
sustained groups are the explicitly multi-minute stratum. No VAL/VAH, major,
score, flow-direction confirmation or NORMAL-DOM-spread eligibility gate.

The cluster is first usable at F, the first recorded futures quote at/after
A+120s, after incorporating only events already available. Confirmation candles
must start strictly after or at F in original time order. No cluster can use its
later members before F. Missing cluster-close quote (>2.5s late) is explicit.

## Comparable 1-minute and 5-minute hypotheses

SELL-flow absorption tests LONG; BUY-flow tests SHORT. Use existing Execution
1-minute bars and existing AMT 5-minute bars, reconstructed from original ordered
futures quotes with existing Trade/Feature/Execution/AMT engines (no depth-engine
rerun). Bars become usable only at the actual quote publishing their close C.
Require adjacent complete bars, finite prices and largest quote gap <=15s.

For LONG: prior candle closes below its open; confirmation candle trades strictly
below the prior low, closes above its own open and above the prior open. SHORT is
the exact inverse: prior up candle, sweep strictly above prior high, bearish close
below prior open. Thus observed attempted continuation fails and a completed
opposite candle reclaims the prior body. Require the confirmation candle to start
at/after F and actual C <=F+600s for **both** arms. Select the first matching
candle, without inspecting outcomes or quality to choose a later match. No AMT
boundary is substituted for this price-only structural definition.

Each cluster gets at most one confirmation per arm. Multiple clusters sharing
arm/side/original C are one confirmation episode with all links retained; earliest
cluster is representative. Report raw linked counts and deduplicated episodes.

## Qualification and independence

Keep causal selection immutable. Separately label complete event evidence,
futures quote integrity, depth/spot quality, current execution BBO and cumulative
state uncertainty. Price-path qualification uses retained futures stale/gap/
invalid-quote masks and complete bars. Source qualification additionally requires
all original common-source masks clear from min(earliest event anchor-32s, prior
bar start) through C. No arbitrary forgiveness of depth recovery or quote failures.
Full-window quality through each outcome endpoint is a separate retrospective
label, never a confirmation filter. Missing context is UNKNOWN, not false.

All deduplicated confirmations are descriptive and may overlap. For the
independent sensitivity cohort, per session/arm sort by C and retain the earliest
episode whose evidence-start is strictly after the previous retained episode's
C+610s. Selection precedes outcomes and quality filtering. This makes evidence
and the longest allowed response endpoint disjoint within an arm, across sides.
Do not call the two arms independent: they share dates, clusters and quote paths.
Also report connected response-window components and unique cluster counts.

## Outcomes and research geometry

From actual C, use observed futures LTP at C as the price-response origin. At
30/120/300/600s, use first real quote at/after nominal horizon, <=10s late, strictly
before 15:30. No interpolation, session substitution or incomplete tail horizon.
MFE/MAE use only quotes after C through nominal horizon, excluding late endpoint
overshoot. Report signed points, positive fraction including flats, median/IQR,
MFE/MAE and sample denominators per date/direction/arm/cluster stratum. Report
price-qualified and stricter full-source-qualified outcomes separately.

At C retain ask for LONG / bid for SHORT, if finite positive and bid<ask. SL is
confirmation candle low minus 0.10 analytical points for LONG / high plus 0.10
for SHORT. No risk cap or R:R eligibility cutoff. Targets are nearest favorable
distinct causal developing VAL/VPOC/VAH, available IB and prior candle extrema.
Retain raw provenance, omit stale AMT, and label the pool incomplete because fresh
opposing major/prior-contract context is unavailable. No exchange-tick rounding
without verified metadata; geometry is unrounded research references, never
PaperPlan. Trade-eligible plans remain zero without verified contract, costs,
slippage and fill assumptions. LTP displacement is not P&L.

## Controls and comparison

Controls are the identical two-candle reversal pattern in the same arm, with no
absorption of either side during [C-720s,C] (120s clustering +600s confirmation
window). Require this whole interval observed since session open. This is a
**past-only** absence condition; later absorption is allowed and cannot remove a
control. No future-quiet conditioning. Lack of support is NOT ESTIMABLE, never
grounds to relax the rule. Report raw pattern/control-pool counts.

For each independent case, choose at most one unused control with exact same
session, arm, side, 30-minute C bucket, floor(prior-bar-range/5 points), and
source-qualification tier. Both require price-qualified evidence through C.
Nearest clock distance, ties original order; no fallback. Controls' evidence
starts C-752s (same 32s safety lookback); reserve their closed intervals through
C+610s disjoint from every independent case and previously assigned control in
that arm. Allocate without examining forward prices or horizon quality; censor
case/control outcomes afterward without replacement. Report unmatched counts,
paired response differences only where both price paths qualify, and stricter
source-qualified pairs separately. Case/control differences are observational,
not causal effects. No pooled significance claim or optimized thresholds.

## Decision

Report all layers: raw clusters, causal deduplicated confirmations, independent
episodes, source-qualified confirmations, geometry availability and trade-eligible
plans. A focused paper-setup recommendation requires repeatable source-qualified
responses across directions/dates and adequate disjoint controls, not positive
unadjusted LTP movements. Otherwise recommend further bounded research or STOP
with the precise evidence gap. No implementation/deployment of a live setup here.
