# Issue #9: saved-journal offline paper session command

This command is a thin file adapter for `simulate_day`; it neither discovers
market data nor certifies its source quality. The committed fixture is entirely
fictional. No broker order, replay, live signal or strategy result is produced.

From the repository root:

```powershell
python -m tools.research.paper_session_runner `
  --journal-root tests/fixtures/issue9_paper_session/journal `
  --date 2026-10-12 `
  --quotes-jsonl tests/fixtures/issue9_paper_session/quotes.jsonl `
  --session-contract-json tests/fixtures/issue9_paper_session/session_contract.json `
  --output reports/generated/issue9-paper-session-runner-demo-20261113/report-c.json
```

For another run, change only `--output` to a new path. Existing reports are
never overwritten. `--cost-policy-json PATH` is optional; omit it when a
dated, reviewed policy is unavailable. The fictional tariff in
`tests/paper_plan_test.py::policy` is suitable only for synthetic tests.

The runner loads complete saved PaperObservations through
`PaperSignalJournal.load_observations`, rejects malformed journal lines,
loads quote JSONL **in file order**, and passes it to the existing simulator.
Every quote requires `timestamp_ms`, `source_ordinal`, bid/ask, contract
identity, `source_generation` and an externally established
`quality_status`. A self-declared `PASS`, `VERIFIED` or
`NEAREST_UNEXPIRED` field is not independent source qualification. The
caller must establish those claims before any real-session interpretation.

The report contains each full per-signal result, count totals, and resolved
input paths, sizes and SHA-256 hashes. Unknown realized P&L and R stay JSON
`null`. Publication is exclusive and atomic in the output directory;
malformed or unordered input exits nonzero with `PAPER_SESSION_FAILED` and
does not publish a report.

The committed synthetic fixture produces **2 signals, 2 entries, 1 resolved
TARGET and 1 censored UNKNOWN_EXIT**. With no cost policy, both net results
are null. Two runs with the same paths and bytes produced identical report
SHA-256 `4ddbc142fde6c5f6e62993d87f861ea13c1fbaac8c0239502958edb31a376917`.
This digest is local-path dependent because input references include resolved
paths; changing checkout location intentionally changes the report digest.
