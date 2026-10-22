# Issue #9: PaperPlan V1 pure calculation

`backend.paper_plan.calculate_paper_plan` calculates an optional detached
`NIFTYFlow-PaperPlan-V1` result beside an original Signal V1 PAPER_SIGNAL. It is
not called by the live app or replay orchestrator. No existing engine, MarketState,
journal, collector, IPC, UI or deployment code changes.

This PR is stacked on PR #22's verified-contract prerequisite. It does not merge
that prerequisite or independently verify any actual contract. All new examples
and test contracts/cost schedules are fictional synthetic fixtures.

## Inputs and unchanged contracts

```python
paper_plan = calculate_paper_plan(
    verified_contract,       # VERIFIED result from PR #22, bound to this signal
    signal_context,          # unchanged NIFTYFlow-Signal-V1 envelope
    signal_time_snapshot,    # causal NIFTYFlow-MarketState-V1.5, timestamp == T
    reviewed_cost_policy=None,
    tranche_lots=(1, 1),      # two planned tranches; no position is opened
    quality_config=None,     # existing FeatureEngineConfig; defaults unchanged
)
```

The function requires matching signal IDs, session dates, candidate and futures
reference, valid dated contract specs, positive verified lot/tick, and a snapshot
at the exact signal timestamp. Future or stale source times cannot be made valid
by FRESH flags. Book/flow/liquidity/AMT age limits reuse FeatureEngineConfig;
major age/list completeness reuse SetupConfig. Actual limits used are returned.
The original signal is not reevaluated, mutated, hidden or replaced on rejection.
Its eligibility, cooldown, daily limits, output fields and journal semantics remain
unchanged. Results are associated by signal/candidate ID, not appended to journals.

PR #22 permits metadata on expiry day; the separate proposed PaperPlan expiry-day
exclusion is applied here. No calendar discovery or contract-roll inference occurs.
Trust in the VERIFIED result and causal snapshot belongs to the caller. This
function cannot authenticate a forged Python dictionary or reconstruct missing
source provenance. No environment tick or current instrument master is substituted.

## Price and objective rules

- LONG provisional entry reference: signal-time best ask rounded upward to the
  exchange tick. SHORT: best bid rounded downward. Both positive BBO sides,
  normal spread and an uncrossed/unlocked book are required. Raw BBO values and
  their source time are retained. This is quote geometry, **never an actual or
  simulated future fill**. There is no 100ms wait or future-entry observation.
- SL reuses `paper_signal.structural_invalidation_reference`; round LONG down,
  SHORT up, and require the stop to remain positive and on the risk side. Do not
  add another structural buffer or recalculate an engine threshold in exchange
  tick units. Existing analytical tick settings are never read for price rounding.
- Developing pool: VPOC/VAH/VAL with valid value geometry; IB high/low only if
  `ib_available=true`. An advertised usable but malformed level is rejected.
- Prior pool: VPOC/VAH/VAL, session high/low/close only from an earlier COMPLETE,
  usable summary with valid geometry and an explicit same-contract
  `previous_session.contract_identity`. Existing AMT summaries do not include
  this identity. Offline callers may supply the reviewed historical attribution
  on a copied snapshot; otherwise prior targets are omitted with
  `PREVIOUS_CONTRACT_UNVERIFIED`, never guessed from the current contract.
- Opposing pool: complete `setup_candidate_regions`, major ASK near/lower edges
  for LONG, major BID near/upper edges for SHORT. Display `regions` truncation
  is not substituted for this source list. Malformed/incomplete/stale sources
  reject the plan; an opposing region overlapping entry also rejects it.
- Filter levels already behind entry. Place each target one exchange tick before
  the objective (floor minus tick for LONG; ceiling plus tick for SHORT). A
  favourable objective too close after rounding rejects the plan instead of
  being skipped for a farther target. Collapse identical rounded target prices
  while retaining all source labels/context timestamps/prices/region IDs. Sort
  by directional distance and take the nearest two distinct targets.
- Fewer than two usable targets returns NO_PLAN. Targets retain detached source
  values; later caller mutation cannot change them. No moving targets, fixed-R
  fallback or quality-rule relaxation is implemented.

Gross risk is directional entry-reference minus stop distance. Gross reward is
each target's directional distance from that reference; gross RR divides by the
positive risk. Prices, points and ratios are decimal strings; timestamps/units
remain integers. Arithmetic uses a fixed 50-digit decimal context independent of
ambient precision, rounding or traps. This does not create finer observation-time
semantics than the existing integer-ms Signal/Feature contracts.

## Optional reviewed cost input

No tariff is built in. `reviewed_cost_policy` is an explicit trusted caller input,
not a claimed self-verification: the caller must independently review the rates,
sources, units and historical applicability before supplying it. Required fields:

- `schema_version=NIFTYFlow-IndicativeFuturesCosts-V1`, `status=REVIEWED`,
  `policy_id`, `review_reference`, inclusive `effective_from`/`effective_to`.
- Nonempty `sources`: each has `reference`, `sha256`, `source_date` and evidenced
  `available_at_ms <= signal time`. Publication dates must also be consistent.
- Explicit nonnegative `brokerage_per_order` in INR; decimal **fractions**
  `exchange_rate`, `ipft_rate`, `sebi_rate`, `stt_sell_rate`, `stamp_buy_rate`,
  `gst_rate`. Percentage rates must be at most 1; 18% is 0.18, not 18.
- Explicit integer `entry_slippage_ticks` and `exit_slippage_ticks`, both >=0.

Cost assumptions adjust the quote reference adversely for entry, and stop/target
prices adversely for exit. These are indicative arithmetic scenarios, not simulated
observations or fills. Directional bid/ask already includes the entry spread;
there is no additional invented fixed spread charge. One entry brokerage is
allocated by tranche units, plus one exit brokerage per tranche. NSE/IPFT/SEBI
rates apply to both-side turnover; STT to sell turnover; stamp to buy turnover;
GST to brokerage plus exchange/IPFT/SEBI charges. Brokerage allocation and other
charge lines round upward to paise; STT/stamp round upward to rupees per tranche.
This conservative model rounding is not exact broker contract-note reconciliation.

Per-tranche indicative net risk includes entry/stop slippage and stop-path charges
per unit. Net reward includes entry/target slippage and target-path charges per
unit. Net RR divides these values; low or negative net reward stays visible.
No minimum-RR eligibility policy is applied in this bounded calculation task.

Absent, unreviewed, stale, future-published, malformed or incomplete policies return
`cost_model.status=COST_MODEL_UNAVAILABLE`, an explicit reason and `tranches=null`.
Gross geometry remains available; missing costs never mean zero costs. An explicit
reviewed zero-cost synthetic policy is distinguishable from an absent policy.
Output copies only known policy/source fields and normalizes numeric rates.

## Output and exclusions

Status is `PROVISIONAL_PLAN` with a plan, or `NO_PLAN` with explicit reason(s)
and `plan=null`. The result always says `paper_only=true`, `execution_enabled=false`
and `fill=null`. Entry reference also has `fill=null`. Planned tranche units are
verified lot size times configured lot counts, not filled or held quantities.
Invalid plans do not suppress the original PAPER_SIGNAL. Optional IB/prior
omissions are reported separately from mandatory evidence failures.

No simulated entry, stop or target execution, position reservation, time exits,
partial fill, paper-journal events, live supply, cost-document fetching, new
engine or historical replay/cache rebuild is included. RR qualification, runtime
integration and lifecycle simulation require separate bounded approval. A valid
provisional result is not evidence of executability, complete research coverage
or profitability.

## Test evidence

```text
.venv-unified/Scripts/python.exe -m pytest -q tests/paper_plan_test.py tests/paper_contract_test.py tests/phase8_signal_engine_test.py tests/phase7_setup_engine_test.py tests/event_availability_test.py tests/replay_receive_order_test.py
```

**193 passed in 2.31 s**. Covers synthetic LONG/SHORT, nearest-objective ordering,
coincident sources, 0.10/0.25 exchange ticks, wrong/missing/stale/future inputs,
expiry-day exclusion, same-contract prior attribution, detached deterministic
outputs, unchanged signals, hand-checked cost arithmetic, configurable tranches,
unavailable versus explicitly zero costs, JSON serialization and ambient decimal
context isolation. Backend compileall and all eight JavaScript suites passed.
Production and historical data were not accessed or changed. Keep PR Draft.

Full local Python run: `.venv-unified/Scripts/python.exe -m pytest -q`:
**781 passed, 6 platform skips in 52.21 s**. No live verification is claimed.
