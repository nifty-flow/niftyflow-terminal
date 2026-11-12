# Issue #9: one-lot offline paper execution spec (draft for approval)

This specifies a hypothetical NIFTY futures trade, not an order or a validated
strategy. It consumes the original, durable `PAPER_SIGNAL` / `PROVISIONAL_PLAN`
observation from PR #65. It never recalculates the plan from later market state.
`NO_PLAN` and `NO_TRADE` cannot open a position. Contract ID, expiry, tick, lot
size and a dated reviewed cost schedule must be verified for the replay date.
This document proposes an execution policy; PaperPlan and current replay
produce no modeled fill or position lifecycle.

## Decisions and evidence

1. Process futures quotes in original receive order, using receive time and
   retained source ordinal to break equal timestamps. A quote is eligible only
   after the signal's recorded publication boundary. At equal millisecond
   timestamps, require a proven later source ordinal; if the signal lacks an
   ordinal linkage, require a strictly later timestamp. Require the same contract and session,
   valid uncrossed bid/ask, and the existing futures freshness/continuity
   mask throughout entry and holding. LTP alone is not an executable quote.
   Do not treat displayed best size as a proven fill. One position at a time;
   record later signals as `SKIPPED_POSITION_BUSY` while an entry is pending
   or a position is open, without opening another trade.
2. Select the exact futures contract bound to the persisted VERIFIED plan:
   security ID, segment, expiry, exchange tick and lot size must agree with
   independently dated contract evidence and replay quotes. For each new
   session, use that day's independently verified nearest unexpired NIFTY
   futures contract selected by the existing collector convention. Exclude
   expiry-day entries as PaperPlan does. Never synthesize a roll, splice
   prices across contracts or carry an open position into another date.
   A mid-position identity change censors the attempt.
3. Entry uses the first eligible later quote within 2.5 seconds of the signal.
   LONG uses ask plus one adverse tick; SHORT uses bid minus one adverse tick.
   This is a *modeled* fill at that quote, with one lot of the plan's verified
   contract. If no such quote arrives, or the modeled entry is no longer
   strictly between structural SL and TP1, record `NO_ENTRY`, not a fill.
   Do not use the signal-time entry reference as the fill price.
4. Freeze the plan's structural SL and TP1 at signal time. For one lot, **TP1
   exits the entire position**; TP2 remains a recorded, unused objective. Do
   not split a lot or count a second target exit. PaperPlan's default
   `tranche_lots=(1,1)` describes two planned lots; this simulator deliberately
   uses **one** verified contract lot and must not reuse the plan's indicative
   two-tranche net-cost figures. Recompute one-entry/one-exit costs from the
   modeled prices. For LONG, process each later
   valid bid: bid <= SL triggers STOP; bid >= TP1 triggers TARGET. For SHORT,
   use ask >= SL or ask <= TP1. The first qualifying quote in original order
   decides. Never infer an intrabar path from high/low. If observations only
   show that both barriers may have been crossed in an unordered interval,
   return `UNKNOWN_EXIT_ORDER`.
5. LONG STOP price is `min(SL, observed bid) - 2 ticks`; LONG TARGET price is
   `min(TP1, observed bid) - 2 ticks`. SHORT mirrors this with
   `max(SL/TP1, observed ask) + 2 ticks`. This caps favorable target improvement
   and charges adverse gap-through and exit slippage. The ordinary holding
   deadline is entry + **15 minutes**. The hard cutoff is **15:25:00.000 IST**:
   no quote at or after it may fill or resolve an exit. Start a scheduled
   preclose exit window at **15:24:57.500 IST**; entry at or after that time is
   `NO_ENTRY`. If the ordinary deadline is earlier, use the first valid quote
   in `[deadline, deadline + 2.5s]`, strictly before the preclose window. If
   none arrives, censor at the deadline. If preclose begins first, use its
   first valid quote in `[15:24:57.500, 15:25:00.000)`. If none arrives,
   censor at 15:25. The preclose window takes precedence over a later or
   equal ordinary deadline. On every eligible quote, including one exactly
   at a deadline, evaluate STOP/TARGET **before** scheduled exit. A scheduled
   exit uses observed bid minus 2 ticks for LONG or ask plus 2 ticks for
   SHORT. No overnight carry or post-cutoff fill is inferred.
6. Any unresolved quote gap, source/contract change, reset, missing side or
   ambiguous order while exposed produces a censored `UNKNOWN_EXIT` with the
   last verified state; it never becomes a stop, target, zero return or later
   recovered fill. Do not stitch fragments. An interrupted entry window yields
   `NO_ENTRY` with its evidence reason. A reliable complete quote path is a
   prerequisite for a resolved exit.
7. Freeze initial risk at modeled entry. Structural risk is directional
   distance from entry to the plan's SL, in points and exchange ticks.
   Gross modeled risk uses the adverse two-tick stop fill **at SL**, before
   any gap-through; it is the positive gross R denominator. Gross R is
   realized gross points divided by gross modeled-risk points. A stop gap
   can lose more than 1 R. With a reviewed cost schedule, net modeled risk
   is the positive INR loss at that same non-gap stop after charges. Net R is
   realized net INR divided by that frozen net risk. If net risk is missing
   or nonpositive, net R is UNKNOWN. Never reset initial risk using the
   eventual exit.
8. Gross points are direction × (modeled exit − modeled entry). Gross INR is
   points × verified lot size. Subtract a separately reviewed, date-effective
   brokerage/tax/fee schedule applied to actual modeled entry and exit
   turnover; costs are not zero by default. Reuse PaperPlan's named cost
   fields and upward charge rounding (brokerage, exchange, IPFT, SEBI, STT,
   stamp, GST). If the schedule is absent or unreviewed, report gross geometry
   but `NET_UNKNOWN` and exclude the trade from cost-aware results. Slippage
   is already in modeled fill prices and must not be charged twice. `NO_ENTRY`
   has no position, P&L or R. A censored position retains entry, initial
   risk, interruption timestamp, last verified quote/ordinal and reason;
   exit fill, realized gross/net P&L and R are UNKNOWN, never zero or an
   inferred mark. Count it in admitted-entry and censoring denominators.

## Worked synthetic LONG examples

The existing `tests/paper_plan_test.py::case('BUY')` gives a fictional
2026-10-12 plan: signal-time entry reference 22680, SL 22670, TP1 22730,
TP2 22755, tick 0.10 and lot size 65. For the first three examples, the first later
valid quote has ask 22680.20, so modeled entry is 22680.30. Assume the
quote path is otherwise valid and continuous. Times below are relative to the
signal; the entry quote is at +0.100 seconds. Structural initial risk is
10.30 points / 103 ticks. Gross modeled initial risk, including the two-tick
stop slippage assumption, is 10.50 points / 105 ticks / ₹682.50 per lot.

| Example | Later quote evidence | Deterministic result |
| --- | --- | --- |
| Target | At +60s, valid bid 22730.10; no earlier barrier. | `TARGET` at 22729.80; gross +49.50 points / +₹3,217.50, **+4.7143 gross R**. TP2 is unused. |
| Stop | At +60s, valid bid 22669.90; no earlier barrier. | `STOP` at 22669.70; gross −10.60 points / −₹689.00, **−1.0095 gross R** because of gap-through. |
| Indeterminate | A 10-second source/quote gap follows entry; the first later bid is 22731. | `UNKNOWN_EXIT` at the gap boundary. The later quote cannot establish that TP1 preceded SL; no exit price or P&L is assigned. |
| Hard cutoff | Timestamp-shifted synthetic variant of the same LONG geometry: signal **15:14:59.000**, entry quote **15:14:59.100** (ask 22680.20), no barrier, first valid preclose quote **15:24:58.000** (bid 22690.00). | `TIME_EXIT` at 22689.80; gross +9.50 points / +₹617.50, **+0.9048 gross R**. A quote at 15:25:00.000 cannot replace it. |

For **arithmetic illustration only**, the fictional cost rates in
`tests/paper_plan_test.py::policy` plus one entry tick and two exit ticks yield
target charges ₹883.45 (net +₹2,334.05), stop charges ₹881.36
(net −₹1,570.36), and cutoff charges ₹882.38 (net −₹264.88).
The non-gap modeled stop charges are ₹881.36, so synthetic net initial risk
is ₹1,563.86. Net R is respectively **+1.4925, −1.0042 and −0.1694**.
The gap example has no realized R. This fixture is not an approved historical
broker tariff.

## Existing Issue #8 baseline limitation

The retained September 28 unchanged-engine diagnostic reported 239 unique
WATCH patterns, **zero** setup candidates and **zero** PAPER_SIGNALs; it was
`BLOCKED_BY_DATA` for certified stateful strategy conclusions
(`reports/generated/issue8-20260928/full-session-20261023/REPORT.md`). Its
source/contract record was not a VERIFIED PaperPlan bundle. These fictional
PR #65 examples establish neither a historical opportunity nor the frequency
of simulator-eligible signals. Issue #8's signal-behavior baseline and Issue
#5's source qualification still govern any real-session interpretation.
Signal V1 admits signals only before 15:15 IST. The cutoff row is a
timestamp-shifted synthetic case, not an observed late-session signal.

## Smallest implementation task

Add one detached, deterministic offline simulator consuming a persisted
PaperObservation, verified contract, reviewed cost policy and original-order
quality-annotated futures quotes. Emit one immutable result per signal ID:
`NO_ENTRY`, `TARGET`, `STOP`, `TIME_EXIT`, `UNKNOWN_EXIT`, or
`UNKNOWN_EXIT_ORDER`; entry/exit quote references and ordinals; frozen plan
levels; modeled fills; one-lot quantity; initial risk, gross/net points,
INR and R when known; fees, censoring reason and source/contract identity.
Test the four cases
above, SHORT symmetry, one-position exclusion, equal-timestamp ordering,
deadline, gaps, missing quotes and restart of the original plan. No broker
call, strategy change or live integration is part of this task.

The owner approved these synthetic offline assumptions for the Issue #9
prototype. This approval does not authenticate any real session or tariff.

## Detached synthetic interface

`tools.research.paper_execution.simulate_day` accepts journal-loaded
PaperObservations in signal order, original-order futures quotes, a
`selected_contract` envelope, and an optional reviewed cost policy. Each
quote supplies integer receive `timestamp_ms`, integer `source_ordinal`,
best bid/ask, security ID, segment, source generation and externally evaluated
`quality_status=PASS`. `selected_contract` supplies a VERIFIED contract and
`NEAREST_UNEXPIRED` session selection. These labels are **caller evidence
inputs**, not independent authentication performed by the simulator; real
replay must establish them with existing source/contract validators first.
The function performs no I/O, source audit, broker call or live integration.
