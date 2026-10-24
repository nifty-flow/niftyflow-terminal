# V1 analytical units and event availability

**Status: proposed V1 contract interpretation; strategy-owner approval pending.**
This document describes existing implementation behavior and the interpretation
proposed for approval. It is not proof of original design intent, calibrated
thresholds or strategy effectiveness. It changes no defaults, classifications,
availability rules, engine contracts or historical decisions.

## Analytical units versus exchange specifications

The current V1 default analytical tick is **0.05 NIFTY points**. A configured
distance of N analytical ticks means N × that engine's analytical tick size in
price points. This is distinct from an instrument's independently verified,
session-effective **exchange tick**, used for legal price rounding by PaperPlan.
For example, an exchange tick of 0.10 does not automatically change a V1
analytical setting of 0.05. An analytical distance is not an exchange-tick count,
executable fill or currency risk for an entire lot.

This separation is consistent with the [verified-contract input](PAPERPLAN_VERIFIED_CONTRACT_ISSUE9.md)
and Phase 6's documented point conversions. Both the 0.05 defaults and the
different event-age defaults below already exist in the initial repository
baseline (`151ecd5`). Earlier selection rationale is not established by that
history. The interpretation proposed here preserves current point widths; it
does not assert that the original authors deliberately calibrated them against
a different exchange tick.

### Default price-distance meanings

These are current defaults, not substitutes for explicitly configured values.

| Consumer / rule | Analytical ticks | NIFTY points |
|---|---:|---:|
| Feature WIDE spread begins | >=10 | >=0.50 |
| Feature VERY_WIDE spread begins | >=20 | >=1.00 |
| Major aggregation maximum neighboring gap | <=10 | <=0.50 |
| Major aggregation maximum region span | <=30 | <=1.50 |
| Execution nearby-zone maximum distance | <=40 | <=2.00 |
| Setup maximum major-region proximity | <=80 | <=4.00 |
| Setup maximum event-to-trigger distance | <=100 | <=5.00 |
| Setup structural invalidation buffer | 2 | 0.10 |
| Setup/Signal invalidation-distance bounds | 2–300 | 0.10–15.00 |
| Signal maximum reference drift | <=80 | <=4.00 |
| Event absorption maximum 2s progress | <=3 | <=0.15 |
| Event continuation minimum 2s progress | >=4 | >=0.20 |
| Event exhaustion minimum 1s/2s extension | >=4 | >=0.20 |
| Event exhaustion maximum additional 2s increment | <=2 | <=0.10 |
| Liquidity interaction / cross-confirmation distance | 1.5 / 1 | 0.075 / 0.05 |
| Liquidity proximity-score distance scale | 20 | 1.00 |

Event and Liquidity rows are components of existing combined evidence/scoring
rules, not sufficient conditions for a class or a proven execution. Non-price
conditions, including classified-flow observation counts, imbalance and source
freshness, do not acquire point units.

**Spatial anchors matter:** Setup's major proximity is the completed bar's low
for BUY bias, or high for SELL bias, to the closest boundary of a qualifying
same-side region. Event location is event price to the developing AMT trigger,
not event price to that region. A derived AMT level need not be an exchange-quoted
price. No absent region or price may be fabricated to satisfy either test.

Sources: [Feature](../backend/feature_engine.py), [Setup](../backend/setup_engine.py),
[Major](../backend/major_liquidity_engine.py), [Execution](../backend/execution_context_engine.py),
[Event](../backend/event_engine.py), [Liquidity](../backend/liquidity_zone_engine.py),
[Signal](../backend/signal_engine.py).

Live components have separate environment-configurable analytical tick settings;
they are not automatically derived from broker metadata or synchronized with one
another. Replay uses its existing default engine construction. This document
does not change that wiring or assert any production environment values.
Changing only one scale can alter point thresholds and live/replay parity.
Price-key normalization and scoring also consume the scale, so replacing 0.05
with an exchange tick is not a harmless labeling correction.

## Actual availability and independent age limits

Let A be actual emission/finalization time and T the observation's as-of time.
Age means **T − A**, not time since anchor, logical window completion, receipt
of a replay query, reconnect or UI refresh.

1. Event Engine's normal direct evidence window is 2 seconds. Logical completion
   and actual emission can differ when the next callback arrives later. Full
   payload `finalized_timestamp_ms` and UI availability timestamps represent
   actual emission; `logical_completion_timestamp_ms` describes evidence-window
   completion. Completed evidence is never available before A.
2. Feature normalizes actual availability into `available_at_ms`, selects the
   latest event available as of T, and exposes it only while age is nonnegative
   and **<= `FeatureEngineConfig.max_event_age_ms`**, default **10,000 ms**.
   Exactly 10,000 ms is visible; 10,001 ms is not. Family views use the same cap.
   This does not select an older matching event or create another retention layer.
3. Setup independently requires nonnegative age **<=
   `SetupConfig.max_event_age_ms`**, default **20,000 ms**. Exactly 20,000 ms
   passes the age condition in a directly supplied MarketState; 20,001 ms does
   not. Correct classification/direction, complete causal evidence, location,
   and availability no earlier than trigger confirmation minus 60 seconds are
   still required. Passing age alone does not establish a Setup candidate.
4. In the normal Feature-to-Setup path, the effective age upper bound is
   **min(Feature limit, Setup limit): 10,000 ms by default**. Setup's 20-second
   standalone upper bound does not promise 20 seconds of Feature visibility.
   Events older than Feature's limit arrive at Setup as absent; Setup cannot
   revive them. This composition is an age condition, not sufficient eligibility.

Example: anchor T0, logical completion T0+2s, actual emission T0+5s. The event
must be absent at T0+3s and T0+4999ms. At T0+5s its availability age is zero;
default Feature visibility can extend through T0+15s inclusive. Earlier captured
frames remain unchanged. Partial forced finalization still fails Setup's
complete-window requirement. Legacy payload fallbacks remain supported but
cannot establish an omitted actual-emission clock. See the
[causal availability correction](EVENT_AVAILABILITY_ISSUE8.md).

## Interpretation, approval and compatibility

Phase 7 historically states a 20-second event upper bound, while Feature has a
10-second default. No retained explanation establishes whether their stricter
composition was deliberately selected. **The proposal for strategy-owner
approval is to describe current integrated V1 as the minimum of the two limits,
and preserve the existing analytical point widths.** This is a present contract
interpretation, not a retrospective claim about original intent.

The retained Issue #5 October 5 diagnostic establishes neither a profitable
missed signal nor a reason to relax a rule. Its joint proximity/event near-miss
also failed timing, flow, location and spread checks. Those private observations
are research context, not normative thresholds or independently certified data.

A requirement for a different point width, exchange-linked scale, effective
20-second integrated window, or different event-selection policy needs explicit
strategy-owner approval as a separate behavioral task, with causal/compatibility
review and appropriately versioned historical outputs. Do not silently change
defaults, introduce retention mechanisms, reinterpret old signals, rebuild
caches or deploy under this documentation change.

## Regression coverage

[V1 contract tests](../tests/v1_analytical_contract_test.py) exercise the actual
Feature snapshot and Setup APIs at 9,999/10,000/10,001 and
19,999/20,000/20,001 ms, future availability, composed independent limits,
delayed actual emission for full/UI payloads, immutable earlier frames, spread
boundaries, 4-point region and 5-point event distances, and Major's 0.50/1.50-point
aggregation limits. Constructor overrides appear only in synthetic tests of
composition; application defaults and runtime configuration are unchanged.

No application code, public schema, strategy rule or cache version changes.

Local Windows verification for this documentation/test change (2026-10-23):

```text
python -m pytest tests/v1_analytical_contract_test.py tests/event_availability_test.py tests/feature_engine_v1_test.py tests/phase6_major_liquidity_test.py tests/phase7_setup_engine_test.py tests/phase8_signal_engine_test.py -q
# 100 passed
python -m pytest -q
# 834 passed, 6 skipped
python -m compileall -q backend
# passed
```

These are synthetic/local regression results, not production or historical
strategy verification. Linux acceptance is separately reported by the PR's CI.
