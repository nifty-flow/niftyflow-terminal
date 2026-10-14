# Phase 10.2 — v0.15.2

Live+replay UI quality release built over Phase 10.1. Phase 9 historical research remains paused.

- Correct A/E/C bubble radius normalization using Event Engine family maxima (15/10/10), not 100.
- Default Medium+ evidence view and higher-contrast class/side bubbles. 5M candlesticks aggregate existing short-window candidates visually; prominent overlapping bubbles are decluttered rather than hiding source events from the journal.
- Distinguish aggressive-flow side from the *potential passive absorber* in tooltip and inspector.
- Add causal later-completed 1M price-response diamonds (favorable/adverse, not confirmation) and replay lookahead safeguards.
- Add historical sampled VWAP/VAH/VAL/VPOC/IB trails instead of a full-width line at the latest developing level. Read past values at cursor time. Gaps remain gaps.
- Save live observed level samples in a daily JSONL journal so refreshes/restarts preserve the actual historical trail; coarse 5M recovered checkpoints remain explicitly distinguishable.
- Add replay AMT history to a new SQLite table and isolated Phase 10.2 replay cache.
- Add near-price major liquidity rendering, setup trigger/invalidation visual references and quality-aware readouts.
- Cache DOM heatmap raster between expensive changes while keeping overlay rendering responsive.
- No changes to strategy engines, signal decision rules, broker order placement or paper-only safeguards.
