# Detached displayed-liquidity rejection ledger

`tools/research/displayed_liquidity_rejection.py` prepares a synthetic-first,
offline Issue34/5 experiment. It does not integrate with the production terminal,
Event/Feature/Setup/Signal engines, Parquet readers or a trading interface.
Phase2 remains incomplete and Phase3 Issue35 remains blocked.

## Frozen reference

Implements the separately approved local `HYPOTHESIS_V1.md` in
`reports/generated/issue34-volume-reordering-depth-price-20261103/`.
SHA-256: `69ff01528c72dda5e41dfb5d7759591d52d8263cfdc5b090191546b19c2a5452`.
That assessment proposal is unchanged. Neither frozen Issue35 protocol changes.

Fresh OrderBookEngine and LiquidityZoneEngine instances consume native200-row
BID then ASK packets and futures price observations, in `(receive_ns, ordinal)`
order. Only ASK completion reaches zones. Crossed/locked, malformed and
out-of-order books invalidate the analytical epoch. Only `on_book` and
`on_price` are invoked on the zone engine; no inherited state or flow inputs
are accepted. Existing ExecutionContextEngine creates causal OHLC bars; only its
price-bar publication is consumed. Its volume/AMT-dependent context labels are
not claimed as qualified. The existing `first_close_decision` helper is reused.

Zones are accounted from birth, including warm-up failures. Flow-free STRONG70,
30s persistence and20 books precede two distinct visits within1.5 contract ticks,
separated by a departure. The first completed1m bar containing the second visit
is decisive, at actual publication: BID close above the fixed level confirms
LONG; ASK close below confirms SHORT; equality/other side fails permanently.
A visit exactly at a bar boundary belongs to the next bar. Partial/missing first
bars cancel UNKNOWN. REMOVED/CROSSED zones invalidate pending attempts; a
reappearance receives a new lifecycle ID. Pending confirmation expires at600s.

The publication observation cannot be its own reference quote. A subsequent
observation with the same receive time but a higher original ordinal can be.
Reference is observed futures price only; execution stays UNKNOWN. Signed price
responses at30/120/300s use the first observation at/after the horizon, at most10s
late, with path MFE/MAE. No fills, Entry/SL/TP, returns, signals or profitability.
Unavailable responses stay UNKNOWN, never zero. Known failures remain failures.

## Evidence contract

Instantiate `DisplayedLiquidityLedger([security_id, 2], tick_size=known_tick)`.
Call `observe((receive_ns, ordinal), kind, payload, evidence, initialize=...)`.
Kinds are `bid`/`ask` with original rows, or `price` with `{'price': number}`.
No file loader, CLI historical runner or automatic source certification exists.

Each evidence object must contain:

* `status='PASS'`, a nonempty immutable evidence `reference`;
* observed `identity=[security_id, 2]`, nonempty `source_generation` and
  `delivery_generation` strings; use an evidence-bound composite source reference
  when depth and price have different upstream generation counters;
* integer `start_ns <= analytical origin` and inclusive `end_ns >= current time`;
* explicit `checks` PASS for `identity`, `original_order`,
  `source_admission_loss`, `depth_integrity`, `freshness`, `gap_recovery`,
  `state_lineage`, `delivery_continuity`;
* `state_origin_known=True` and `initialize=True` at known fresh initialization.

The caller must evaluate these checks using unchanged Issue5/34 masks and actual
receipt/file/identity/state evidence. A receipt marked MAPPED or caller-supplied
PASS without independently reviewed backing is not certification. Missing checks
are UNKNOWN, FAIL is REJECTED. This ledger verifies observed local constraints
but cannot discover unrecorded upstream loss, validate a fabricated evidence
reference, or distinguish silent source generation changes absent caller evidence.
There is no cumulative-volume/AMT dependency in this distinct hypothesis; those
existing production quality labels remain untouched and UNKNOWN where applicable.

Local book/price freshness limits remain1500/2500ms. A gap over5s taints from
30s before the previous observation and prevents reinitialization until30s after
the new observation. Any invalid input, unknown mask, identity/session/source or
delivery-generation change cancels pending state, censors dependent responses and
requires explicit fresh initialization. It never bridges lost observations.
An unresolved BID retains its original evidence timestamp until a valid ASK
completes it. Missing/invalid counterparts taint dependent confirmations and
responses from that BID timestamp, including endpoints already observed before
discovery. Outcomes whose complete evidence ends before it remain qualified.
Full initialization history is retained conservatively as each attempt's start;
30s score saturation is not a license to discard older state. Same-epoch attempts
sharing this history are clustered as dependent, not independent trials.

## Output and bounds

`snapshot()` returns detached deep copies; `finish()` marks incomplete attempts,
missing ASK/reference and unobserved endpoints explicitly. Results expose
OBSERVED/QUALIFIED/UNKNOWN/REJECTED qualification, separate decisions and per-horizon
status, epoch/source/delivery references, evidence exclusions and conservative
overlap clusters. QUALIFIED means only this restricted dependency contract,
never MarketState/Event/Setup qualification. Confirmation evidence can remain
qualified while later response windows are censored.

Per-session defaults cap100,000 observations and10,000 zone attempts. Limit
exhaustion stops evidence fail closed. Outputs are in-memory detached structures;
the caller may serialize JSON/JSONL. Path extrema use constant memory per attempt.
All calls consume the observation budget, including malformed/reversed input.
One terminal overflow record is retained; calls after termination raise without
growing counters or evidence. Existing per-call diagnostic records remain bounded
by the charged call count; this does not introduce another queue or capacity.
No primary file is opened or written by the module.

## Review and prospective prerequisites

An explicitly opt-in offline [bounded census profile](BOUNDED_RESEARCH_CENSUS.md)
retains finalized lifecycles on disk. Legacy defaults and the cumulative cap above
remain unchanged. Streaming manifests are not source qualification, and real-data
use requires independent review and separate authorization.

`tests/displayed_liquidity_rejection_test.py` uses deterministic synthetic depth,
prices and explicitly synthetic evidence. Its autouse guard makes zone on_flow
raise; both directions and source/reset/publication/response boundaries are tested.
The ignored synthetic output/report directory is
`reports/generated/displayed-liquidity-ledger-20261104/`.

Before real data: separately approve a prospective protocol with an unopened
roster, reference/mapping validation, actual source and zone-state qualification,
price-only controls, selection/nonoverlap rules, sample floors and censoring.
This implementation does not match controls or run a study. Complete required
history through the response endpoint must qualify; the idealized150s minimum
for a120s response (330s for300s) is insufficient without visits, a complete bar
and publication/reference delays. November3 fixed-block NO-GO is unchanged.
