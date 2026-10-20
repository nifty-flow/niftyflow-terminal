# NIFTYFlow — Master Architecture, Scope, Roadmap & Non-Deviation Reference

> **Navigation (20 October 2026):** This remains the design reference. Dated status, deployment and next-action sections below retain their original audit scope. See [CURRENT_STATUS](CURRENT_STATUS.md) for the latest recorded checkpoint and evidence limits; [GitHub Issues](https://github.com/hashimm10/niftyflow-terminal/issues) assign implementation work. Read only sections relevant to the assigned Issue, as directed by [AGENTS.md](../AGENTS.md). This note does not revise the architecture or historical research conclusions.

**Document purpose:** Canonical project-reference document for NIFTYFlow. Use this file as the source of truth when continuing development in a future chat so the project does not drift away from the original goal.


> **Implementation audit (14 October 2026)** — This document's design rules remain canonical. The status and roadmap sections below have been reconciled against the uploaded `niftyflow-terminal-main.zip` source snapshot (`VERSION` = `0.15.4.3-phase10-4-3-historical-liquidity`). Statements about actual historical performance require separately verified datasets and reports, which were **not** contained in that ZIP. Source code, release notes and focused unit tests establish *implementation*, not profitable trading performance.
>
> **Priority:** Phase 2.1.3 is closed on the reported eight-session evidence. Recover and complete Phase 9 historical research/strategy validation. Core application phases 3–8 are no longer future builds. Phase 10.4.3 is an implemented replay/UI release, **not** proof that the original roadmap's Phase 10 live paper-signal study has been completed.


**Project:** NIFTYFlow — NIFTY Order-Flow / Market-Microstructure Terminal  
**Primary market:** NIFTY Futures + NIFTY Spot + Dhan 200-level DOM  
**Primary execution timeframes:** 5-minute context + 1-minute execution  
**Primary signal output:** `LONG` / `SHORT` / `NO TRADE`  
**Research principle:** Replay first, validate locally, then deploy live

---

# 1. Final Project Goal

NIFTYFlow is intended to become a **real-time and replayable NIFTY order-flow terminal** that combines:

- Auction Market Theory (AMT)
- 5-minute market/auction context
- 1-minute execution context
- Dhan 200-level DOM
- Resting liquidity
- Major liquidity zones
- Historical/live liquidity heatmap
- Futures order-flow inference
- Delta
- CVD
- Absorption evidence
- Exhaustion evidence
- Continuation evidence
- Liquidity response
- Price response
- A deterministic, explainable Signal Engine

The final system should not merely show many indicators. It should combine them into a coherent **trade setup framework**.

The target workflow is:

```text
WHERE IS PRICE?
        ↓
AMT / MARKET CONTEXT
        ↓
WHERE IS IMPORTANT LIQUIDITY?
        ↓
DOM / RESTING LIQUIDITY / MAJOR ZONES
        ↓
WHAT IS AGGRESSIVE FLOW DOING?
        ↓
DELTA / CVD / FLOW
        ↓
WHAT JUST HAPPENED?
        ↓
ABSORPTION / EXHAUSTION / CONTINUATION
        ↓
DID LIQUIDITY HOLD / FAIL / REPLENISH?
        ↓
PRICE CONFIRMATION
        ↓
RISK / REWARD
        ↓
SIGNAL ENGINE
        ↓
LONG / SHORT / NO TRADE
```

---

# 2. Canonical High-Level Architecture

```text
                         RAW DHAN DATA
                              │
               ┌──────────────┴──────────────┐
               │                             │
         200-Level DOM                  Futures Full
               │                             │
               ▼                             ▼
      LIQUIDITY ENGINE                  FLOW ENGINE
               │                             │
               │                        Delta / CVD
               │                             │
               └──────────────┬──────────────┘
                              ▼
                    NIFTYFlow EVENT ENGINE
                              │
               ┌──────────────┼──────────────┐
               ▼              ▼              ▼
          Absorption      Exhaustion    Continuation
           evidence        evidence      evidence
               │              │              │
               └──────────────┼──────────────┘
                              ▼
                       FEATURE ENGINE
                              │
                ┌─────────────┴─────────────┐
                ▼                           ▼
          5-MIN CONTEXT                1-MIN EXECUTION
                │                           │
          AMT / Value                  Order Flow
          VAH / VAL                    Absorption
          VPOC                         Exhaustion
          VWAP                         Liquidity response
          Structure                    Delta / CVD
          Auction state                Price response
                │                           │
                └─────────────┬─────────────┘
                              ▼
                        SETUP ENGINE
                              │
                   LOCATION + EVENT + FLOW
                  + LIQUIDITY + PRICE + RISK
                              │
                              ▼
                       SIGNAL ENGINE
                    LONG / SHORT / NO TRADE
                              │
                              ▼
                    NIFTYFlow USER INTERFACE
                              │
         ┌────────────────────┼────────────────────┐
         ▼                    ▼                    ▼
       Heatmap               DOM                 Chart
         │                    │                    │
         └───────────┬────────┴────────┬───────────┘
                     ▼                 ▼
                  Delta/CVD        Event bubbles
                     │                 │
                     └───────┬─────────┘
                             ▼
                         Setup/Signal
```

---

# 3. Raw Data Sources

## 3.1 Dhan 200-Level DOM

Used for:

- displayed resting bid liquidity
- displayed resting ask liquidity
- liquidity persistence
- replenishment
- reductions/additions
- level interaction
- level reached/locked/crossed observations
- liquidity zones
- heatmap
- DOM visualization

**Permanent limitation:** A level disappearing from a 200-level rolling DOM does **not** prove cancellation, execution, pulling, or absorption.

The feed is an observable rolling window. A level can disappear because it moves outside the visible range or because of other book/window effects.

Preferred observable classifications:

```text
WITHIN_VISIBLE_RANGE_UNOBSERVED
FAR_EDGE_BOOK_EXIT_LIKELY
MARKET_SIDE_EXIT_OR_CROSS_LIKELY
```

Do not claim:

```text
LIQUIDITY_CANCELLED
LIQUIDITY_PULLED
ORDER_EXECUTED
```

unless another data source actually supports that conclusion.

## 3.2 NIFTY Futures Full

Used for:

- price
- futures volume
- cumulative-volume increments
- inferred flow activity
- delta
- CVD
- price/flow relationships
- flow-event anchors
- absorption/exhaustion/continuation evidence

Flow direction must be described as **inferred** when the feed does not provide exchange-native aggressor-side truth.

## 3.3 NIFTY Spot

Used for:

- index price display
- index context
- chart/reference price
- futures/spot cross-checking

---

# 4. Data and Replay Foundation

This is substantially complete.

```text
Dhan
  ↓
Parquet collector
  ↓
Research dataset
  ↓
Integrity audit
  ↓
Book reconstruction
  ↓
Replay Engine
  ↓
Interactive Replay UI
```

Historical replay is a core requirement. Significant strategy logic must be testable without waiting for market hours.

---

# 5. Event Engine V1 — Status and Scope

**2026-10-14 source audit:** Implemented in `backend/event_engine.py`, wired into live `backend/app.py` and replay `backend/replay_engine.py`; evidence semantics stay frozen pending objectively justified fixes. This is *not* a profitability or ground-truth classification claim.


## Status

**Core implementation: COMPLETE / FROZEN**

Event Engine V1 should no longer be treated as an unfinished 90% component. Its core contract is implemented.

## Responsibility

The Event Engine answers:

> **“Something meaningful just happened at this flow/liquidity interaction.”**

It consumes:

- flow events
- current/fresh DOM book state
- price events

It produces evidence for:

- absorption
- exhaustion
- continuation

## Implemented concepts

- flow anchor
- opposing liquidity identification
- fresh-book requirement
- causal 2-second interaction window
- displayed quantity reduction observation
- displayed quantity addition observation
- replenishment observation
- held-liquidity observation
- level reached
- level locked
- level crossed
- level disappeared
- level reentered
- absorption evidence
- exhaustion evidence
- continuation evidence
- evidence scoring
- candidate families
- causal classification
- event finalization / flush
- pending-event handling
- live UI payload
- chronology / future-data protections
- replay compatibility

The engine deliberately separates **live-available causal evidence** from later price outcomes.

It must not claim:

- true absorption
- true exhaustion
- true continuation
- actual execution
- actual cancellation
- hidden liquidity
- trader intent
- guaranteed reversal/continuation
- probability/edge

unless a later validated research layer genuinely supports that claim.

## What remains

Not another large Event Engine build.

Remaining work is primarily:

1. Full historical replay validation.
2. Threshold validation.
3. Integration with the Unified Feature Engine / Setup Engine.
4. Live paper-signal validation.
5. Bug fixes when objective tests identify a defect.

Do not create Event Engine V2 merely to add complexity.

---

# 6. Liquidity Zone Engine V1 — Status and Scope

**2026-10-14 source audit:** Implemented in `backend/liquidity_zone_engine.py`, integrated live and replay. Phase 10.4.2 optimized its hot path without deliberately changing observable outputs; 10.4.3 changed historical rendering rather than zone classification. The separate Phase 2.1.3 strong-zone exit audit has no verified completion artifact in the supplied repository.


## Status

**Core implementation: COMPLETE / FROZEN**

The core Liquidity Zone Engine is implemented and hardened.

Its purpose is:

> **“Where is meaningful displayed liquidity, and how has it behaved over time?”**

## Core score model

Current starting model:

```text
Size             25
Persistence      25
Replenishment    20
Interactions     15
Survival         10
Proximity         5
                 ---
                 100
```

Current starting thresholds include:

```text
minimum size percentile = 85
DEVELOPING threshold    = 45
STRONG threshold        = 70
interaction distance    = 1.5 ticks
removal missing books   = 2
```

These are research/engineering heuristics, not automatically proven trading thresholds.

## Lifecycle

```text
NEW
 ↓
DEVELOPING
 ↓
STRONG
 ↓
WEAKENING
 ↓
REMOVED / CROSSED
```

Phase 2.1 fixed a lifecycle-accounting defect where terminal zones could repeatedly contribute to removal accounting.

## What remains

Core implementation is done.

Remaining work:

1. Validate lifecycle semantics.
2. Preserve the completed Phase 2.1.3 eight-session Strong-Zone Exit Audit as a bounded research conclusion.
3. Maintain the implemented Major Liquidity Zone / Cluster layer; validate usefulness in Phase 9.
4. Validate thresholds and marginal predictive contribution using qualified replay research.
5. Maintain the implemented integration with the Setup Engine.

Do not keep expanding lifecycle complexity unless validation reveals a genuine deficiency.

---

# 7. Phase 2.1 Research Conclusion

Phase 2.1.1 / 2.1.2 established an important rule.

For the 2026-10-05 depth dataset:

```text
Paired books                         166,687
Missing episodes                   2,686,486
Reentries                           2,680,858
```

Approximate missing-episode classification:

```text
WITHIN_VISIBLE_RANGE_UNOBSERVED       85.25%
FAR_EDGE_BOOK_EXIT_LIKELY             13.73%
MARKET_SIDE_EXIT_OR_CROSS_LIKELY       1.03%
```

The dominant phenomenon is visible-window churn.

Therefore:

```text
LEVEL DISAPPEARED
       ≠
LIQUIDITY CANCELLED
```

This is a permanent design rule.

---

# 8. Phase 2.1.3 — Strong-Zone Exit Audit

## Purpose

This phase is a **validation audit**, not the final product.

It answers:

1. When a level that was genuinely STRONG becomes unobserved, what observable exit classification does it receive?
2. How long does it remain observable before formal lifecycle transition?
3. What were the zone metrics immediately before exit?
4. Is the post-exit price behavior meaningful?
5. Is strong-zone disappearance mainly rolling-DOM churn or potentially useful information?

## Measure

Before exit:

```text
zone score
size percentile
current quantity
peak quantity
minimum quantity
persistence
observed books
consecutive books
replenishment cycles
reduction events
addition events
interactions
aggressive-volume interaction
reached count
distance to price
```

At exit:

```text
observable exit reason
within-visible
far-edge
market-side/cross-likely
formal lifecycle transition
```

After exit:

```text
+1s
+5s
+10s
+30s
MFE
MAE
```

Post-exit movement is **retrospective research outcome**, not causal live evidence.

## Completed bounded validation — eight sessions (historical research evidence)

**Status: COMPLETE / CLOSED as a bounded audit.** This result is based on the earlier user-provided Phase 2.1.3 validation summary (the raw per-event audit outputs and frozen validity manifest were not included in the latest GitHub ZIP). Do not describe it as independently rerun from repository data.

- Sessions: 2026-09-21, 09-23, 09-25, 09-28, 09-29, 2026-10-05, 10-06, 10-07 (eight sessions).
- Eligible events: **653**; usable 30-second responses: **646**; 7 lacked usable 30-second response values.
- Favorable: **424**; neutral: **18**; unfavorable: **204**; favorable fraction **424/646 = 65.63%** (neutral responses remain in denominator).
- Session favorable rates: Sep 21 **72.73%**; Sep 23 **66.67%**; Sep 25 **62.86%**; Sep 28 **65.45%**; Sep 29 **71.13%**; Oct 5 **70.92%**; Oct 6 **57.14%**; Oct 7 **62.33%**. All eight reported over 50%, but the sessions are not a randomized independent sample.
- ASK: 356 usable responses, **67.70%** favorable, median side-aligned **+51 ticks**. BID: 290 usable, **63.10%** favorable, median **+40 ticks**. These are descriptive price-response measures, not executable returns.
- Required 30-second endpoint aligned movement thresholds: 10 ticks **63.31%**, 25 ticks **56.50%**, 50 ticks **50.00%**, 75 ticks **41.02%**, 100 ticks **34.83%**. These are endpoint measures, **not MFE, target fills or realized P&L**.
- Dependence: 653 rows came from **590 distinct timestamps**; nearby responses can overlap. An exploratory grouping produced 434 same-side event clusters with about 63.6% positive average aligned response, but this is not a rigorous cluster-adjusted confidence interval. The earlier event-level 95% interval (61.89%–69.19%) overstates statistical independence if presented without qualification.

**Decision:** Retain `MARKET_SIDE_EXIT_OR_CROSS_LIKELY` as a **provisional continuation-related feature candidate** for controlled Phase 9 comparisons; do not treat it as execution, cancellation, proof of absorption, an independently actionable signal or demonstrated trading edge. The appropriate next test is incremental predictive contribution in the full setup framework versus a baseline without this feature, with signal-time availability, overlapping events, trading costs and out-of-sample results controlled.

**Closure rule:** No routine extension of full-day DOM disappearance audits. Reopen Phase 2.1.3 only for a reproducible classification/lifecycle defect or evidence that materially affects the Phase 9 research result. Preserve original frozen audit manifests/results outside large raw-data Git commits, and version-control a safe summary and method if available.

## Decision rule

After Phase 2.1.3:

- fix genuine engine defects only
- record the conclusion
- freeze the lifecycle research branch
- move upward to the feature/context architecture

Do not spend the project indefinitely analyzing level disappearance.

---

# 9. Flow Engine

**Implementation clarification (2026-10-14):** Flow/Delta/CVD functionality exists across `backend/engine.py` (`TradeEngine`) and `backend/feature_engine.py` (`UnifiedFeatureEngineV1`); the repository does **not** contain a separate `backend/flow_engine.py`. Direction is still inferred, not exchange-native aggressor truth.


The Flow Engine converts Futures activity into reusable flow features.

Target features:

```text
buy volume
sell volume
unknown volume
delta
CVD
volume acceleration
delta acceleration
flow imbalance
large-volume events
price / delta divergence
flow persistence
flow bursts
```

Important: use **inferred flow** terminology when exchange-native aggressor classification is unavailable.

The Flow Engine publishes standardized features for downstream engines.

---

# 10. AMT / Market Context Engine

**Implementation status (2026-10-14): IMPLEMENTED — further research validation needed.** `backend/amt_context_engine.py` provides the 5-minute auction context, with prior/current-session restoration via `backend/amt_session_recovery.py` and app/replay bootstrapping. The following list describes target/implemented capabilities, not a future build announcement.


Major next development area.

Purpose:

> **“Where is price in the auction, and what kind of market is occurring?”**

## 5-minute context

Primary timeframe: **5-minute**.

Features should include:

### Previous session

```text
VAH
VAL
VPOC
value-area width
previous high
previous low
close
```

### Current session

```text
developing VPOC
developing VAH
developing VAL
value migration
initial balance high
initial balance low
opening location
session high
session low
VWAP
```

### Auction interpretation

Potential states:

```text
BALANCE
ROTATION
OPENING_DRIVE
TRENDING
VALUE_ACCEPTANCE
VALUE_REJECTION
BREAKOUT
FAILED_BREAKOUT
INITIATIVE_MOVE
RESPONSIVE_MOVE
```

AMT answers:

**WHERE ARE WE?**

---

# 11. 1-Minute Order-Flow Execution Context

**Implementation status (2026-10-14): IMPLEMENTED — research validation pending.** `backend/execution_context_engine.py` implements closed-bar causal execution context and data-quality gates; it is called by both `backend/app.py` and `backend/replay_engine.py`. No live order execution is implied.


Primary timeframe: **1-minute**.

This is the fast decision layer.

Target features:

```text
1M delta
1M CVD
flow acceleration
absorption evidence
exhaustion evidence
continuation evidence
major liquidity interaction
resting liquidity response
replenishment
reduction
price displacement
price rejection
price/flow divergence
sweep-like events
```

This layer answers:

**WHAT IS HAPPENING NOW?**

---

# 12. Resting Liquidity

Resting liquidity is the displayed order-book structure around price.

The application should eventually expose:

```text
strong bid liquidity
strong ask liquidity
persistent liquidity
replenishing liquidity
weakening liquidity
recently interacted liquidity
observable unobserved liquidity
```

Displayed size is not guaranteed executable liquidity.

Zone strength should be behavior-based:

```text
size
+
persistence
+
replenishment
+
interaction
+
survival
```

A single large order is not automatically a major liquidity zone.

---

# 13. Major Liquidity Zones

**Implementation status (2026-10-14): IMPLEMENTED — statistical utility unproven.** `backend/major_liquidity_engine.py` aggregates qualifying active displayed-liquidity levels into candidate regions. It is not a validated support/resistance or order-fill oracle.


This is a layer above individual price levels.

Example:

```text
Individual levels:

23460
23465
23470
23475
23480

       ↓ clustering

MAJOR BID ZONE
23460–23480
```

A Major Liquidity Zone should eventually expose:

```text
zone range
dominant side
strength
persistence
replenishment
interaction count
price response
distance from current price
```

The Major Zone layer should aggregate the level-level engine rather than replace it.

---

# 14. Liquidity Heatmap

**Implementation status (2026-10-14): LIVE/REPLAY VISUALIZATION IMPLEMENTED.** `frontend/analyst-ui.js`, `frontend/index.html`, `frontend/replay.html`, and Phase 10.4.3's `/api/replay/analyst-history` support persistent in-replay price/time anchored historical observations. Live browser history is still bounded and is **not restored after page refresh**. Replay heatmap history is sampled rather than a full exchange-native time-and-sales record.


The heatmap is the visualization of the time/price liquidity surface.

Conceptually:

```text
time →
price
  ↑
  │     strong ask liquidity
  │█████████████████
  │
  │      price
  │       ╲
  │        ╲
  │         ╲
  │
  │██████████████████
  │     strong bid liquidity
```

Eventually display:

- persistent liquidity
- new liquidity
- reduced liquidity
- replenishment
- major zones
- price
- event bubbles
- signal markers

The heatmap is a **visual layer over validated features**, not a separate analytical source of truth.

---

# 15. Absorption

Absorption is an **evidence pattern**, not certainty.

Example buying-absorption evidence:

```text
aggressive buying
+
price makes poor upward progress
+
opposing displayed liquidity persists/replenishes
+
repeated interaction
=
BUYING ABSORPTION EVIDENCE
```

Example selling-absorption evidence:

```text
aggressive selling
+
price makes poor downward progress
+
opposing displayed liquidity persists/replenishes
+
repeated interaction
=
SELLING ABSORPTION EVIDENCE
```

Absorption alone must not generate a trade.

---

# 16. Exhaustion

Exhaustion asks:

> **“Is aggressive flow losing the ability to produce price progress?”**

Example:

```text
large aggressive buying
+
large delta
+
new/extreme price
+
poor price extension
+
failed follow-through
=
BUYING EXHAUSTION EVIDENCE
```

Inverse for selling.

Exhaustion does not automatically imply reversal.

---

# 17. Continuation

Continuation evidence captures sustained directional behavior.

Example:

```text
strong directional flow
+
price displacement
+
supporting liquidity behavior
+
follow-through
=
CONTINUATION EVIDENCE
```

The final Signal Engine must support both:

```text
reversal / rotation setups
```

and:

```text
continuation / breakout setups
```

---

# 18. Unified Feature Engine

**Implementation status (2026-10-14): IMPLEMENTED.** `backend/feature_engine.py` produces the versioned `MarketState` and context fields consumed by downstream execution/setup/signal layers; live and replay share these contracts. The `MarketState(...)` block below is an architectural illustration, not an exact Python constructor signature.


This is the main bridge between the existing engines and the final trade setup.

All analytical engines should publish standardized features into a common market state.

Example:

```python
MarketState(
    timestamp,

    # Price
    spot,
    futures,
    mid,

    # AMT / 5M context
    vpoc,
    vah,
    val,
    vwap,
    ib_high,
    ib_low,
    auction_state,
    value_location,

    # Flow
    delta,
    cvd,
    delta_rate,
    volume,
    flow_imbalance,

    # Liquidity
    nearest_bid_zone,
    nearest_ask_zone,
    strong_bid_zones,
    strong_ask_zones,
    liquidity_persistence,
    replenishment,
    reduction,

    # Event evidence
    absorption,
    exhaustion,
    continuation,

    # Price response
    displacement,
    rejection,
    acceptance,

    # Risk/context
    distance_to_zone,
    distance_to_structure,
)
```

Exact implementation may change. The architectural principle should not:

> **Engines produce features. The Setup Engine consumes features.**

Avoid tightly coupling every engine directly to every other engine.

---

# 19. 5-Minute + 1-Minute Design

Do not reduce all raw data to 1-minute candles.

Correct architecture:

```text
RAW BOOK / FLOW DATA
        ↓
HIGH-RESOLUTION ENGINES
        ↓
FEATURE STORE
        │
        ├───────────────┐
        ▼               ▼
   5-MIN CONTEXT    1-MIN EXECUTION
        │               │
        └───────┬───────┘
                ▼
           SETUP ENGINE
```

### 5-minute role

```text
Where are we?
What is the auction state?
What are the important structural levels?
Are we near value / structure / major liquidity?
```

### 1-minute role

```text
What is happening now?
What is aggressive flow doing?
Is there absorption/exhaustion/continuation?
Did liquidity hold/fail/replenish?
Did price confirm?
```

---

# 20. Setup Engine

**Implementation status (2026-10-14): IMPLEMENTED.** `backend/setup_engine.py` provides the observed `NO_SETUP`, `WATCH` and `SETUP_CANDIDATE` statuses. The conceptual `VALID/INVALID` names and example below describe the strategy intention, **not** exact runtime status literals or validated trading setups.


The Setup Engine sits between evidence and the final signal.

It should first build a **structured setup**, not immediately return LONG/SHORT.

Example:

```text
Setup #1842

Context:
    5M auction = VAL rejection

Location:
    major bid zone = 23465
    price near zone

Liquidity:
    strong bid
    score = 82
    replenishment = high
    interaction = high

Flow:
    selling pressure elevated
    delta now weakening

Event:
    selling absorption evidence

Price:
    failed break below VAL
    reclaimed trigger level

Risk:
    invalidation = 23459
    target = 23480

R:R:
    1 : 2.5
```

Then:

```text
SETUP VALID
```

or:

```text
SETUP INVALID
```

This separation makes research and debugging much easier.

---

# 21. Signal Engine V1

**Implementation status (2026-10-14): IMPLEMENTED AS PAPER-ONLY ELIGIBILITY.** `backend/signal_engine.py` returns `NO_TRADE` or a one-time `PAPER_SIGNAL`, carrying a hypothetical side/bias and explicit quality/risk/duplicate/cooldown gates; `backend/paper_signal_journal.py` journals live paper observations. This is **not** an executable LONG/SHORT order system; fill prices, realized exits, position management, fees, P&L, and predictive edge are not implemented/proven.


The Signal Engine should be deterministic and explainable initially.

It answers:

> **“Given location, context, event, flow, liquidity, price response and risk, is there a trade?”**

Conceptual pipeline:

```text
LOCATION
   ↓
VALID 5M CONTEXT?
   ↓
LIQUIDITY CONTEXT?
   ↓
EVENT EVIDENCE?
   ↓
FLOW CONFIRMATION?
   ↓
PRICE CONFIRMATION?
   ↓
RISK / REWARD ACCEPTABLE?
   ↓
COOLDOWN / DUPLICATE CHECK
   ↓
LONG / SHORT / NO TRADE
```

The engine should usually be selective. `NO TRADE` is a first-class outcome.

---

# 22. Example Long Setup

```text
5M:
    Price near VAL / structural support
    Auction showing rejection

        +

Liquidity:
    Strong bid zone nearby
    Persistent
    Replenishing
    Survives interaction

        +

1M:
    Strong selling flow occurs
    Price fails to continue lower

        +

Event:
    Selling absorption evidence

        +

Flow:
    Delta pressure weakens
    CVD turns

        +

Price:
    Trigger level reclaimed

        +

Risk:
    Nearby logical invalidation
    Acceptable R:R

        ↓

      LONG
```

---

# 23. Example Short Setup

```text
5M:
    Price near VAH / structural resistance
    Auction showing rejection

        +

Liquidity:
    Strong ask zone nearby
    Persistent
    Replenishing
    Survives interaction

        +

1M:
    Strong buying flow occurs
    Price fails to continue higher

        +

Event:
    Buying absorption evidence

        +

Flow:
    Delta pressure weakens

        +

Price:
    Trigger level rejected

        +

Risk:
    Nearby logical invalidation
    Acceptable R:R

        ↓

      SHORT
```

---

# 24. Continuation Setup

A reversal-only system is not the goal.

Example:

```text
5M:
    Initiative move / breakout
    Price accepted above structure

        +

Liquidity:
    supporting bid liquidity
    or opposing liquidity changes with observable evidence only

        +

Flow:
    strong directional delta
    sustained CVD

        +

Event:
    continuation evidence

        +

Price:
    displacement + follow-through

        +

Risk:
    pullback/invalidation well defined

        ↓

      LONG CONTINUATION
```

Inverse for short continuation.

---

# 25. Replay / Research Validation

**Implementation status (2026-10-14): PARTIAL.** `tools/research/phase9_inventory.py` and `tools/research/phase9_validate.py` provide metadata-level inventory, full-engine single-day replay, deduplicated candidates/paper observations and forward futures price responses at 1/5/15/30 minutes. The richer trade-performance analysis described below (MFE/MAE, stop/target, costs, drawdown, out-of-sample expectancy) is **not** implemented by those scripts. See Section 29 and the source-evidence appendix.


Interactive Replay is a core research tool, not merely a visualization feature.

Eventually the system should answer questions such as:

```text
Find every historical instance where:

5M near VAL
+
strong bid zone
+
selling absorption
+
delta reversal
+
price reclaim
```

and calculate:

```text
number of setups
win rate
MFE
MAE
average excursion
time to target
time to stop
maximum adverse excursion
maximum favorable excursion
```

Break down results by:

```text
auction state
time of day
volatility regime
long vs short
reversal vs continuation
location type
liquidity type
```

A visually attractive setup is not considered validated until the replay data supports it.

---

# 26. Research Rules

These rules are permanent.

## Rule 1 — Replay before live confidence

Significant logic changes should first be tested on historical replay.

## Rule 2 — No future leakage

A feature that only becomes available after the decision point must never be used to justify a live signal.

## Rule 3 — Separate evidence from outcome

```text
ABSORPTION EVIDENCE
```

is a live-time observation.

```text
+30s price moved +20 ticks
```

is a retrospective outcome.

Never mix them.

## Rule 4 — Do not overclaim DOM semantics

Displayed liquidity changes are observations. They are not automatically:

```text
execution
cancellation
pulling
hidden orders
intent
```

## Rule 5 — Avoid indicator soup

Every feature has a role:

```text
AMT       = LOCATION / CONTEXT
Liquidity = STRUCTURE / RESPONSE
Flow      = AGGRESSION
Event     = WHAT JUST HAPPENED
Price     = CONFIRMATION
Risk      = TRADE VALIDITY
Signal    = DECISION
```

## Rule 6 — Prefer deterministic logic first

Build Signal Engine V1 using transparent rules before introducing AI/ML.

## Rule 7 — Optimize later

Do not tune dozens of thresholds before the architecture is complete.

---

# 27. Non-Deviation Guardrails

Future development must not silently change the project's objective.

The final objective remains:

> **5-minute AMT/context + 1-minute order-flow execution + DOM/heatmap/liquidity + absorption/exhaustion/continuation evidence + deterministic Signal Engine producing explainable LONG/SHORT/NO TRADE setups.**

Do not replace the main architecture with:

- an indicator-only strategy
- a candle-only strategy
- an AI-only strategy
- an options-only signal engine
- a DOM-only system
- a backtester with no live terminal
- a heatmap with no setup logic

These can be research extensions, but they are not replacements for the main scope.

---

# 28. Current Project Status — Audited 2026-10-14

**Source baseline:** `niftyflow-terminal-main.zip`; `VERSION = 0.15.4.3-phase10-4-3-historical-liquidity`. This status *supersedes the obsolete phase-3-era status list*, but does not supersede the strategy architecture in earlier sections.

### Status vocabulary

- **IMPLEMENTED:** application module/wiring exists; its behavior has focused code or regression-test evidence. Does **not** mean market edge is validated.
- **PARTIAL / PARKED:** tooling exists but the full original research deliverable is unfinished or lacks evidence of execution.
- **PENDING:** original objective has not been demonstrated in the supplied source or reports.
- **EXTERNAL / UNVERIFIED:** functionality may be running on the VPS or in a parent directory, but its full source/results were not included in this repository ZIP.

| Original roadmap area | Status | Audited implementation / boundary |
|---|---|---|
| Phase 1 — data, replay, UI foundation | **IMPLEMENTED (terminal); external collector unverified** | `backend/dhan_adapter.py`, `backend/engine.py`, `backend/replay_engine.py`, `backend/replay_timeline.py`, `backend/replay_api.py`, `frontend/`. Raw Parquet collectors live outside this ZIP, per source paths. |
| Phase 2 — Event Engine V1 | **IMPLEMENTED / CORE FROZEN** | `backend/event_engine.py`; live + replay integration. Absorption/exhaustion/continuation **evidence**, not ground truth. |
| Phase 2 — Liquidity Zone Engine V1 | **IMPLEMENTED / CORE FROZEN** | `backend/liquidity_zone_engine.py`; lifecycle and 10.4.2 optimization; no inference of cancellations or executed orders from disappearance. |
| Phase 2.1.1–2.1.2 | **HISTORICALLY REPORTED DONE** | Earlier architecture and `tools/research/phase2_1_replay_compare.py`/tests support lifecycle research; underlying previous datasets/reports not contained in ZIP. |
| Phase 2.1.3 — Strong-Zone Exit Audit | **COMPLETE — BOUNDED 8-SESSION VALIDATION** | Earlier user-provided audit summary: 653 eligible, 646 usable, 424 favorable (65.63%); dependent/overlapping events and no proven trading edge. Raw research files absent from source ZIP; see Section 8. |
| Phase 3 — Unified Feature Engine | **IMPLEMENTED** | `backend/feature_engine.py`, `tests/feature_engine_v1_test.py`; shared `MarketState`. |
| Phase 4 / 4.0.1 — AMT 5m Context | **IMPLEMENTED** | `backend/amt_context_engine.py`, `backend/amt_session_recovery.py`, live startup and replay prior-session seed; quality/coverage flags matter. |
| Phase 5 — 1m Execution Context | **IMPLEMENTED** | `backend/execution_context_engine.py`, `tests/phase5_execution_context_test.py`; closed 1m bar plus flow/zone/context evidence. |
| Phase 6 — Major Liquidity Aggregation | **IMPLEMENTED** | `backend/major_liquidity_engine.py`, `tests/phase6_major_liquidity_test.py`; candidate clusters only. |
| Phase 7 — Setup Engine V1 | **IMPLEMENTED** | `backend/setup_engine.py`, `tests/phase7_setup_engine_test.py`; `NO_SETUP` / `WATCH` / `SETUP_CANDIDATE`. |
| Phase 8 — Paper Signal Engine V1 | **IMPLEMENTED (PAPER-ONLY)** | `backend/signal_engine.py`, `backend/paper_signal_journal.py`, `tests/phase8_signal_engine_test.py`; `NO_TRADE` or one-time `PAPER_SIGNAL`; no broker orders or fill/P&L simulation. |
| Phase 9 — Historical Research V1 | **PARTIAL / PARKED** | `tools/research/phase9_inventory.py`, `tools/research/phase9_validate.py`, `tests/phase9_tests.py`, `docs/phases/phase9/PHASE9_GUIDE.md`; metadata inventory, single-day full replay + 1/5/15/30m descriptive futures response. No uploaded research-day results, full dataset certification or original profitability validation. |
| Phase 10 release series — Analyst UI / Replay optimization | **IMPLEMENTED THROUGH 10.4.3** | Canvas analyst UI, replay SQLite cache and time-anchored historical liquidity; newest evidence in `docs/phases/phase10/PHASE10_4_3_RELEASE_NOTES.md`, `backend/replay_*`, `frontend/analyst-ui.js`. User's VPS test/service logs in chat support deployment, not full live-session validation. |
| Original roadmap Phase 10 — live paper-signal *validation study* | **PENDING** | Runtime produces paper observations, but a longitudinal study comparing live signals against causal replay and realistic outcomes is not in the ZIP. **Do not confuse this with the v0.15.x 'Phase 10' UI releases.** |
| Original roadmap Phase 11 — productionization/optional automation | **PARTIAL FOUNDATION / MOSTLY PENDING** | Some service/recovery/journal pieces exist; no validated production execution, cost-aware backtest, or real-order system. Automated broker execution remains out of V1 scope. |

### Engineering baseline vs strategy evidence

- The codebase has a coherent real-time + replay integration through Phase 8, with reusable engines rather than two intentionally divergent trading systems.
- Selected focused unit tests and the source code support the presence of these features. The ZIP includes **no full-market-day recorded dataset, strategy backtest report, trade ledger, holdout report or proof of positive expectancy**.
- Do **not** call a Phase 8 `PAPER_SIGNAL` a filled or profitable trade. Neither a visually convincing heatmap nor successful regression tests establish trading edge.
- Missing repository assets: `AGENTS.md` and this master architecture file were **not included in the uploaded GitHub ZIP**; commit the updated document to `docs/` and add a root `AGENTS.md` before relying on Codex for project context.

---

# 29. Master Roadmap — Reconciled with Source Releases

The original *functional sequence* remains binding, but past labels and source-release phase names differ. The original plan called live paper validation **Phase 10**, while the released `v0.15.x` code calls the **analyst UI, historical liquidity and replay optimization** series Phase 10. Both terms appear in existing documents. Until explicitly renumbered, always write the **full milestone name**, not just “Phase 10.”

## Phase 1 — Data & Replay Foundation — IMPLEMENTED

- In-repository live ingestion adapter, normalized book/trade state, corrected paired depth reconstruction, deterministic Parquet replay, SQLite cached timeline, replay browser and REST/WebSocket endpoints.
- Source: `backend/dhan_adapter.py`, `backend/engine.py`, `backend/replay_engine.py`, `backend/replay_timeline.py`, `backend/replay_jobs.py`, `backend/replay_api.py`, `frontend/`.
- **Boundary:** actual `dhan-pipeline` collectors and archived market datasets live outside this GitHub ZIP. Audit or separately version-control the safe collector code before claiming complete reproducibility.

## Phase 2 — Liquidity + Event Foundation — IMPLEMENTED / CORE FROZEN

- Event Engine V1 supports causal absorption, exhaustion, continuation **evidence**; zone engine scores persistence, replenishment, interaction and lifecycle; Phase 2.1 hardening addresses removal-accounting semantics.
- Preserve observation-vs-interpretation constraints. No speculative "confirmed cancellations/fills."
- Phase 2.1.3 Strong-Zone Exit Audit: **completed as a bounded eight-session validation** (see Section 8). Keep the result frozen as a provisional research feature; do not repeat the audit absent a reproduced defect or material Phase 9 blocker.

## Phase 3 — Unified Feature Engine — IMPLEMENTED

- `backend/feature_engine.py` publishes versioned `MarketState` and quality/freshness checks; used by subsequent context, setup and signal engines.
- Evidence: `tests/feature_engine_v1_test.py` and live/replay orchestration.

## Phase 4 — AMT / 5m Context Engine — IMPLEMENTED

- `backend/amt_context_engine.py`, `backend/amt_session_recovery.py` provide 5m AMT, profile/value context, session coverage, prior-session seeding and restart restoration.
- Data-quality/coverage and closed-bar causality remain research gates, not optional decorations.

## Phase 5 — 1m Execution Context — IMPLEMENTED

- `backend/execution_context_engine.py` assembles closed 1m price bar, quote/flow quality, major/nearby liquidity, rejection/acceptance and market evidence.
- The result is **evidence/context**, not broker execution.

## Phase 6 — Major Liquidity Zone Layer — IMPLEMENTED

- `backend/major_liquidity_engine.py` clusters meaningful within-side displayed-liquidity levels into candidate regions. It does not upgrade visible depth into certain institutional orders, support/resistance or future price reactions.

## Phase 7 — Setup Engine V1 — IMPLEMENTED

- `backend/setup_engine.py` combines location, AMT, flow, major liquidity, event, closed 1m confirmation and invalidation reference.
- **Runtime outputs:** `NO_SETUP`, `WATCH`, `SETUP_CANDIDATE`. These are *not yet simulated executed trades*.

## Phase 8 — Paper Signal Engine V1 — IMPLEMENTED, RESEARCH-ONLY

- `backend/signal_engine.py` produces `NO_TRADE` or one-time `PAPER_SIGNAL` from eligible setup candidates using data quality, closed triggers, risk geometry, session window, duplicate, cooldown and daily-limit checks.
- `backend/paper_signal_journal.py` persists live observations. There are no broker orders, option contract selection, stops/targets as placed orders, fills, fee model, realized P&L or proof of profitable expectancy.
- Directional long/short intent remains a **hypothetical bias** until an explicit execution/research trade definition is specified.

## Phase 9 — Historical Replay Strategy Validation — PARTIAL; NEXT MAJOR TASK

**Already implemented (Phase 9 V1 research toolkit):**

1. `tools/research/phase9_inventory.py` inventories `depth_200`, `futures_full`, optional `spot` Parquet day files using metadata/Arrow footers and records **provisional** candidates, not clean-session certifications.
2. `tools/research/phase9_validate.py` seeds nearest prior-session AMT, invokes the **existing** Phase 8 replay engine on one day, counts deduplicated candidates/paper observations, records last-observed per-minute statuses/blockers, and calculates actual observed futures price changes at 1/5/15/30 minutes with bounded censoring.
3. `tests/phase9_tests.py` covers inventory and no-lookahead/gap-censored response helpers (five tests).
4. This phase deliberately avoids modifying the live service or generating execution/P&L claims.

**Still required before calling the *original Phase 9 objective* complete:**

1. Verify source-day eligibility: DOM/futures/spot coverage, packet ordering, paired books, expiry/contract continuity, gaps, feed reconnections, and prior-session AMT availability. Classify `FULL` / `PARTIAL` / `REJECT`.
2. Run and archive a full-session pilot on real 2026 data; the uploaded ZIP contains **no Phase 9 inventory CSV, summary JSON, or observations CSV**.
3. Define a **hypothetical executable instrument and trade lifecycle** (entry trigger, no duplicate/re-entry ambiguity, stop, target, holding time, exit hierarchy, realistic spread/slippage/brokerage/taxes, and sizing) before estimating net results.
4. Implement research outputs for MFE, MAE, stop/target/time exits, hit-rate, net/gross expectancy, drawdown and feasible signal frequency. The Phase 9 V1 code currently calculates **price response only**, not these metrics.
5. Evaluate by reversal/continuation family, auction state, time of day, liquidity type, data quality and volatility regime. Compare with baselines/controls.
6. Validate live-time causality and duplicate suppression; use day-separated out-of-sample splits, pre-registered rules and clustered uncertainty. Do not tune every threshold against the same few sessions.
7. Conclude **promising / inconclusive / no edge** from evidence; do not auto-promote to broker execution on a favorable result.

**Current recommendation:** keep Phase 9 parked for *new feature development*, but immediately resume it as a validation/audit workstream. Begin with metadata inventory and a bounded pilot, then add the minimal missing metrics. Do not start a new Signal Engine V2 or another heatmap overhaul without a measured blocker.

## Phase 10 Release Family — Analyst UI and Replay Reliability — IMPLEMENTED THROUGH v0.15.4.3

- `0.15.0`: shared analyst canvas with 1m/5m candles, AMT overlays, DOM/heat, events and replay controls.
- `10.1/10.2/10.3`: chart/presentation and context/trail refinements as documented in the included deployment/release guides.
- `10.4/10.4.1`: asynchronous prepared SQLite replay jobs, cache resilience and profiling.
- `10.4.2`: optimized Liquidity Zone Engine replay hot paths with parity testing; no promise of a universal speedup.
- `10.4.3`: restores historical liquidity visualization with price/time anchoring, on-demand indexed or legacy SQLite backfill, causal seeking, bounded reads and in-page live history retention.
- **Known remaining gaps:** live page refresh cannot reconstruct old client-only liquidity history; sampled historical heatmap is not every depth update; replay preparation is not resumable mid-job; full-session VPS speed/visual QA depends on production data.

This completed **visualization/replay release line** should not be mistaken for completion of Phase 9 or the originally planned live paper validation.

## Original Roadmap Phase 10 — Live Paper-Signal Validation — PENDING AS A STUDY

- The **paper observation machinery already exists** (Phase 8), but live-forward signal quality and equivalence to historical replay remain unproven.
- Required work: multi-session live capture; outcome-matched journal; live vs replay parity; timestamp and data-quality audits; cost-aware paper trade study; documented no-trade/blocker frequency.
- No real order placement.

## Original Roadmap Phase 11 — Productionization / Optional Automation — FOUNDATION PARTIAL

- Existing foundations: FastAPI/uvicorn server, systemd example, bounded cache jobs, AMT checkpointing, analyst trail persistence, paper-signal journal.
- Pending: production monitoring/alerts, recoverable collection and replay checkpoints, runbooks, CI, dataset manifests/provenance, statistically credible strategy reports and controlled deployment automation.
- Broker/automatic execution is **out of V1 scope** and must be separately designed, authorized and tested if ever pursued.

---

# 30. Final UI Concept

The final terminal should expose the analytical hierarchy clearly:

```text
┌─────────────────────────────────────────────────────────────┐
│ NIFTY 5-MIN CONTEXT                                        │
│ Auction: VAL Rejection                                     │
│ VAH: xxxx  VAL: xxxx  VPOC: xxxx  VWAP: xxxx             │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│                  HEATMAP + PRICE                            │
│                                                             │
│     Major Ask Zone                                          │
│  █████████████████████                                      │
│                 Price                                       │
│                  ↓                                          │
│        ● Absorption Event                                   │
│        ● Exhaustion                                         │
│                                                             │
│  █████████████████████                                      │
│     Major Bid Zone                                          │
│                                                             │
├─────────────────────────────────────────────────────────────┤
│ 1-MIN ORDER FLOW                                            │
│ Delta | CVD | Volume | Absorption | Exhaustion | Continue  │
├───────────────────────────────┬─────────────────────────────┤
│ DOM                           │ SIGNAL ENGINE               │
│ Bid / Ask / Zones             │ LONG / SHORT / NO TRADE    │
│ Liquidity response            │ Setup explanation           │
└───────────────────────────────┴─────────────────────────────┘
```

Exact styling may change. Analytical hierarchy should not.

---

# 31. Live vs Replay Architecture

A critical requirement is that live and replay use the same analytical engines.

```text
LIVE:
Dhan → Engines → Features → Setup → Signal

REPLAY:
Parquet → Engines → Features → Setup → Signal
```

Do not create separate backtest logic for the same analytical concept unless a difference is explicitly required by data availability or latency.

This is critical for research validity.

---

# 32. Data Quality Requirement

Before using a historical session for strategy validation, verify:

```text
DOM coverage
Futures coverage
Spot coverage
timestamp integrity
ordering
book pairing
valid entry window
```

Classify research windows appropriately as:

```text
FULL
PARTIAL
REJECT
```

Only valid windows should support strategy conclusions.

---

# 33. Preferred Terminology

Use:

```text
Observable liquidity
Displayed liquidity
Liquidity evidence
Absorption evidence
Exhaustion evidence
Continuation evidence
Replenishment
Reduction
Persistence
Interaction
Level reached
Level locked
Level crossed
Level unobserved
```

Avoid unsupported certainty such as:

```text
Liquidity definitely cancelled
Order definitely executed
Hidden order detected
Trader intent detected
True absorption proven
Guaranteed reversal
Guaranteed continuation
```

---

# 34. What the Project Is Not

NIFTYFlow is not intended to become:

```text
an unrelated collection of indicators
```

or:

```text
a prediction engine claiming certainty
```

or:

```text
an AI/ML system built before deterministic rules are validated
```

or:

```text
a system that trades simply because absorption or a liquidity disappearance was detected
```

---

# 35. Design Philosophy

The core principle is:

```text
LOCATION
   +
LIQUIDITY
   +
FLOW
   +
EVENT
   +
PRICE
   +
RISK
   =
SETUP
   =
SIGNAL
```

No single feature should dominate the decision.

Examples:

```text
Strong liquidity  → not automatically a trade
Absorption        → not automatically a trade
Large delta       → not automatically a trade
VAH / VAL         → not automatically a trade
```

The objective is **confluence of independent evidence**.

---

# 36. Immediate Next Actions — As of 2026-10-14

1. **Commit this updated canonical architecture** to `docs/NIFTYFlow_Master_Roadmap_and_Architecture.md` in the private GitHub repository. Add root `AGENTS.md` (not present in the provided ZIP); have it point to this canonical file.
2. Update stale entry points: root `README.md` still starts with v0.9.1/Phase 3, while root `VERSION` is v0.15.4.3; `backend/app.py` still advertises FastAPI version `0.15.2-phase10-2-analyst-ui`. Reconcile metadata/documentation without changing strategy behavior.
3. Before coding with Codex, run a **read-only module/dependency and Phase 9 audit**. In particular, locate external `dhan-pipeline` collectors, real market data root, runtime config, and service deployment dependencies. Do not commit raw Parquet/SQLite, credentials or local state.
4. From the actual VPS research dataset, use `tools/research/phase9_inventory.py` and run a packet-integrity/coverage audit on one candidate day. An inventory `CANDIDATE_FOR_PACKET_AUDIT` is **not** a clean-data label.
5. Run the existing `tools/research/phase9_validate.py` against one complete, qualified day on adequate compute resources, archive the summary/observations and inspect blocker reasons, signal frequency, prior-session seeding and censored horizons.
6. Build only the missing Phase 9 research metrics once data quality is established: executed-instrument hypothesis, MFE/MAE, stop/target paths, transaction costs, true session-level expectancy/drawdown and out-of-sample controls.
7. Validate signal behavior on several distinct sessions and regimes; reject unsupported predictive claims. Only then begin an explicit multi-session **live paper-signal validation study**. Automatic trading is not a V1 milestone.
8. Treat Phase 2.1.3 as closed; reopen only for a reproducible defect or a material Phase 9 blocker. Consider persistent server-backed live chart history separately if needed for study integrity.

The principle remains **replay first → evidence → paper validation**, not aesthetics → more indicators → real execution.

---

# 37. Future Chat Instructions

When this file is supplied in a future conversation, treat it as the canonical project context.

Before proposing a feature, ask:

```text
Does this directly support the final NIFTYFlow goal?
```

If yes, place it in the correct phase/layer.

If no, do not add it to the main roadmap.

Preserve this separation:

```text
RAW DATA
↓
ENGINES
↓
FEATURES
↓
5M CONTEXT + 1M EXECUTION
↓
SETUP
↓
SIGNAL
```

Preserve this research distinction:

```text
LIVE-AVAILABLE EVIDENCE
vs
RETROSPECTIVE OUTCOME
```

Preserve this data limitation:

```text
OBSERVATION
vs
CAUSAL INTERPRETATION
```

When uncertain whether a task belongs in scope, prefer the smallest change that moves the system toward the final trade-setup architecture.

---

# 38. One-Sentence Project Definition

> **NIFTYFlow is a replayable and real-time NIFTY order-flow terminal that combines 5-minute auction context with 1-minute microstructure analysis across DOM, resting liquidity, major liquidity zones, heatmap, delta/CVD, absorption, exhaustion and continuation evidence, and produces explainable LONG / SHORT / NO TRADE setups through a deterministic Signal Engine.**

---

# 39. Version / Status Note

This document is a planning and architecture reference, not a replacement for source code.

When implementation and this document disagree:

1. Verify the current source code.
2. Determine whether the code changed intentionally.
3. Update this document only after the architectural decision is confirmed.

The purpose of this document is to prevent accidental scope drift while allowing deliberate, evidence-based improvements.

---

# 40. Source Evidence & Validation Inventory (14 October 2026)

The supplied GitHub archive contains roughly 125 repository entries, including 20 Python backend modules, UI assets, phase guides and tests. The application version is from root `VERSION`; the master architecture and `AGENTS.md` were **not included in that archive** at audit time.

### Source-to-component map

| Component | Main source and evidence |
|---|---|
| Dhan live input | `backend/dhan_adapter.py`; `backend/engine.py` (`OrderBookEngine`, `TradeEngine`); app callbacks `on_depth`, `on_futures`, `on_spot` |
| Core microstructure | `backend/event_engine.py`, `backend/liquidity_zone_engine.py` |
| Unified features | `backend/feature_engine.py` (`UnifiedFeatureEngineV1`, `MarketState`) |
| Auction / prior-session | `backend/amt_context_engine.py`, `backend/amt_session_recovery.py`, replay `_seed_previous_session_amt` |
| 1m context | `backend/execution_context_engine.py` (`ExecutionContextEngineV1`) |
| Major liquidity | `backend/major_liquidity_engine.py` |
| Setup + signal | `backend/setup_engine.py`, `backend/signal_engine.py`, `backend/paper_signal_journal.py` |
| Live orchestration/API | `backend/app.py`; `/api/market-state`, `/api/amt-context`, `/api/execution-context`, `/api/major-liquidity-zones`, `/api/setup-context`, `/api/signal-context`, `/api/paper-signal-history` |
| Historical engine | `backend/replay_engine.py` (`ReplayEngineV1`, `merge_records`) processes raw recorded inputs causally |
| Cached replay | `backend/replay_jobs.py`, `backend/replay_timeline.py`, `backend/replay_view.py`, `backend/replay_api.py` |
| Historical liquidity backfill | `GET /api/replay/analyst-history`, `analyst_samples` indexed table or `EXISTING_FRAMES` fallback |
| Frontend | `frontend/index.html`, `frontend/replay.html`, `frontend/analyst-ui.js`, `frontend/analyst-ui.css` |
| Historical Phase 9 research | `tools/research/phase9_inventory.py`, `tools/research/phase9_validate.py`, `tests/phase9_tests.py`, `docs/phases/phase9/PHASE9_GUIDE.md` |

### Tests/limits of this audit

- **Passing in the audit environment:** backend Python byte-compilation; `tests/phase9_tests.py` (5 tests), `tests/phase7_setup_engine_test.py` (18), `tests/phase8_signal_engine_test.py` (17), `tests/phase6_major_liquidity_test.py` (13), `tests/phase5_execution_context_test.py` (7), `tests/phase4_replay_amt_seed_test.py` (2), `tests/phase10_4_3_test.py` (5), `tests/phase10_4_3_chart_test.js` (PASS), `tests/replay_ui_integration_test.py` (PASS). These are focused tests, not a complete end-to-end test matrix.
- **Earlier user-supplied VPS evidence:** Phase 10.4.3/10.4.2 and replay regression tests passed; `niftyflow.service` was active; a legacy `2026-10-13 09:15–09:30` replay cache was READY with 2,152 view frames, 33.1 MiB and a 1.379s probe read. These are historical run results, not an independently rerun session in this audit.
- **Not tested end-to-end in this audit:** real Dhan sockets; full Parquet feed reconstruction; all market sessions; true low-latency live service operation; realistic fills and profitability. Market data was not bundled, and this local environment does not have `pyarrow` or `dhanhq` installed.
- **Phase 2.1.3 was completed according to the earlier user-provided eight-session validation summary**, but its underlying frozen manifests/event-level results are not present in this GitHub archive; see Section 8.
- **No Phase 9 research output artifacts** (`phase9_summary.json`, `phase9_observations.csv`, inventory CSV) were included. Completion of data qualification and statistical trade validation must therefore remain unverified.

### Release/documentation drift to fix

- Root `README.md` header still reads `NIFTYFlow Terminal v0.9.1 — Phase 3.0.1`, despite root `VERSION` being `0.15.4.3`.
- `backend/app.py` FastAPI metadata still advertises `0.15.2-phase10-2-analyst-ui`.
- All release notes and phase guides are valuable historical records; **do not edit them retroactively** to pretend their release-time scope included later features. Add current status here and update the README instead.
- GitHub ZIP excludes parent-directory collectors and large research datasets by design. Keep it that way; document the boundaries and secure access paths.

---

# 41. Development Rules for Codex and Future Contributors

1. Read this document, `AGENTS.md`, the current source and tests before proposing changes; distinguish design intent from verified implementation.
2. Keep the 5m AMT / 1m execution / depth-flow-event / setup / paper signal separation intact.
3. Never use a future observation for a historical decision. Keep retrospective outcomes outside decision-time feature objects.
4. Rolling 200-level DOM omissions are **not** confirmed cancellations, executions or hidden liquidity.
5. Preserve common live/replay analytical semantics; test at the data-source boundary and exact availability timestamp.
6. Do not alter parameters, scoring thresholds, contracts or schema without explicit justification, backward-compatibility review and regression evidence.
7. Keep collected data, SQLite caches, personal/broker credentials and local environment files outside Git; version control reproducible code, contracts, tests and safe configuration examples.
8. Treat broker order placement as disabled for V1; paper observations are not live trading instructions.
9. Run focused tests and document differences; deploy reviewed commits, not unreviewed ZIP overlays, to the Oracle VPS.
10. For the next iteration prioritize Phase 9 validated research over new visualization layers or an untested Signal Engine V2.

