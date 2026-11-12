# Experimental paper observation durability

The existing Setup V1, Signal V1 and PaperPlan rules are unchanged. A new live
`PAPER_SIGNAL` now appends its original `NIFTYFlow-PaperObservation-V1` envelope
to the existing session JSONL journal. The record includes the original signal,
`PROVISIONAL_PLAN` or `NO_PLAN`, signal-time Entry reference, structural stop,
available TP1/TP2, contract/evidence references and rejection reasons. The
existing fsync and signal-ID deduplication apply to the entire envelope.

On startup or local analytical reset, the journal restores original signal IDs
into Signal V1 and complete plan observations into PaperPlanIntegration. It does
not recalculate prices or objectives from newer data. Old signal-only journal
rows continue to suppress duplicate signals but yield no invented plan. A
truncated trailing JSONL line is ignored under the existing journal policy.

Replay cache creation, replay observation ordering and the UI contract are
unchanged. The live UI receives the observation after the journal write attempt;
if writing fails, the original paper signal still exists, but its unpersisted
plan is removed from the in-memory observation store and is not sent to the UI;
the failure is logged. A failed append rolls back to the prior file boundary;
an incomplete trailing line blocks later plan appends until reviewed. Plan
observations remain bounded to 256 in memory. Neither an Entry
reference nor a provisional plan represents a fill, order, validated strategy
or source-qualified real-market opportunity. Issue #36's Issue #35 GO gate is
unchanged; this is an experimental infrastructure prototype only.
