"""Write read-only findings from trade_quality_v1_audit.py CSV outputs."""
from __future__ import annotations

import csv
import json
from collections import Counter, defaultdict
from pathlib import Path
from statistics import mean, median


ROOT=Path('outputs/niftyflow_trade_quality_v1')
OLD=Path('outputs/niftyflow_trade_outcome_audit')


def rows(name):
    with (ROOT/name).open(newline='',encoding='utf-8-sig') as handle:
        return list(csv.DictReader(handle))


def n(value):
    try:return float(value)
    except (ValueError,TypeError):return None


def fmt(value,digits=2):
    value=n(value)
    return f'{value:,.{digits}f}' if value is not None else 'unavailable'


def table(headers, data):
    return '| '+' | '.join(headers)+' |\n| '+' | '.join(['---']*len(headers))+' |\n'+''.join(
        '| '+' | '.join(str(v) for v in line)+' |\n' for line in data)


def main():
    meta=json.loads((ROOT/'audit_metadata.json').read_text(encoding='utf-8'))
    spread=rows('bbo_session_spread_statistics.csv')
    entries=rows('entry_quote_provenance.csv')
    gaps=rows('quote_gap_sensitivity.csv')
    directional=rows('directional_ltp_path.csv')
    scenarios=rows('trade_quality_comparison.csv')
    decisions=rows('all_136_plan_quality_decisions.csv')
    opportunities=rows('structural_opportunities.csv')
    frozen=json.loads(Path('niftyflow_2026-11-16_to_20_research_plans.json').read_text(encoding='utf-8'))
    plans={p['plan_id']:p for p in (json.loads(r['raw_plan_json']) for r in frozen)}
    old=json.loads((OLD/'audit_intermediate.json').read_text(encoding='utf-8'))
    original={r['plan_id']:r for r in old['outcomes'] if r['holding_minutes']==30}
    all_day=[r for r in spread if r['cohort']=='ALL_PACKETS']
    at_entry=[r for r in spread if r['cohort']=='ENTRY_FIRST_QUOTE']
    target=next(r for r in entries if r['signal_ist'].startswith('2026-11-20 09:57:01'))
    data_root=Path(meta['verification']['2026-11-20']['futures_files'][0]).parents[4]
    provenance_files=list((data_root/'_instrument_provenance'/'2026-11-20').glob('*.json'))
    receipt_files=list((data_root/'_source_receipts'/'2026-11-20').glob('*.json'))
    entry_age=[float(r['dom_age_ms']) for r in entries if r['dom_age_ms']]
    pair_skew=[float(r['dom_pair_skew_ms']) for r in entries if r['dom_pair_skew_ms']]
    narrow=min(entries,key=lambda r:float(r['spread_points']))
    widest=max(entries,key=lambda r:float(r['spread_points']))
    source_table=table(['Date','Full packets','Valid','Missing/partial','Locked/crossed','LTP outside','Median spread','P95 spread','Max spread','Median ticks'],[
        (r['date'],r['observations'],r['valid_bbo'],r['missing_or_partial'],
         f"{r['locked_bbo']}/{r['crossed_bbo']}",r['ltp_outside_bbo'],
         fmt(r['median_points']),fmt(r['p95_points']),fmt(r['max_points']),fmt(r['median_ticks'],0))
        for r in all_day])
    entry_table=table(['Date','First entry quotes','Median spread','P95','Maximum','All Full–DOM aligned within 1s'],[
        (r['date'],r['observations'],fmt(r['median_points']),fmt(r['p95_points']),
         fmt(r['max_points']),
         meta['verification'][r['date']]['dom']['aligned_within_1s']) for r in at_entry])
    bbo=f'''# NIFTYFlow BBO verification — 16–20 November 2026

**Decision: `BBO_VERIFIED_AS_RECORDED`.** The wide futures Full BBO values are present in the original recorded packet depth, persisted BBO fields and replay normalization. This verifies the archived fields and processing path, **not the actual exchange order book**. All five dated source receipts have `source_qualified=false`; no packet-level source generation proves lossless delivery.

## Source path and identity

The recorded Dhan Futures Full `depth` carries five-level bid/ask rows. The collector stores row 0 as `best_bid_price` / `best_ask_price`; the replay reads those same columns and TradeEngine consumes both sides from that one futures packet. Across {meta['checks']['total_packets']:,} Full observations, row 0 matched the highest valid bid and lowest valid ask in its own depth every time. The raw wire depth, recorded depth and normalized BBO had **zero mismatches**. No BBO price was off the dated 0.1-point exchange tick. The dated instrument provenance identifies NIFTY futures security ID 61471, exchange segment 2, expiry 2026-11-23. No futures Full BBO is sourced from 200-level DOM.

For the 20 November example, the dated contract metadata came from `{provenance_files[0] if provenance_files else 'UNAVAILABLE'}` and the source qualification receipt from `{receipt_files[0] if receipt_files else 'UNAVAILABLE'}`. The output `audit_metadata.json` lists every futures input file and the five dated contract identities; `entry_quote_provenance.csv` gives exact original file and row for each conditional entry.

{source_table}

{entry_table}

The full-session spread distributions are in `bbo_session_spread_statistics.csv`, including mean, p90, p95, p99, time bands, signal-as-of and absorption-as-of cohorts. All five sessions have zero missing, locked or crossed Full BBO rows in the recorded futures packets. LTP falls outside the same packet's BBO in some rows; this can reflect different observation moments within a Full update and is **not** evidence of an executable quote or an exchange defect. The quote integrity gate records that distinction.

## The 20 November 09:57:01 entry

Original plan `{target['plan_id']}` signaled at {target['signal_ist']} IST with Entry {target['original_entry']}, SL {target['stop']}, TP1 {target['tp1']}. The first strictly later futures Full packet was received at **{target['raw_received_at']}**, source ordinal **{target['source_ordinal']}**, file row **{target['source_file_row']}** in `{target['source_file']}`. Its contract was `{target['raw_security_id']}` / segment `{target['raw_exchange_segment']}`; raw stored and raw depth best bid/ask were **{target['raw_stored_bid']} / {target['raw_stored_ask']}**. Raw wire depth and normalized BBO agree. LTP was {target['raw_ltp']}. Spread was **{target['spread_points']} points, {target['spread_ticks']} dated ticks**. The conditional ask plus one adverse tick yielded {target['modeled_entry']}, a {target['entry_deterioration']}-point deterioration from the frozen entry reference.

The separately reconstructed legacy 200-level DOM most recently had bid/ask **{target['dom_bid']} / {target['dom_ask']}**, {target['dom_age_ms']} ms before the Full packet, with {target['dom_pair_skew_ms']} ms between its side packets. It too showed a wide spread, but latest-side DOM is asynchronous and not source-certified, so it is diagnostic corroboration only.

Other entry examples: the narrowest recorded first quote was **{narrow['spread_points']} point** at {narrow['quote_receive_ist']} IST (bid/ask {narrow['raw_stored_bid']} / {narrow['raw_stored_ask']}); the widest was **{widest['spread_points']} points** at {widest['quote_receive_ist']} IST (bid/ask {widest['raw_stored_bid']} / {widest['raw_stored_ask']}). The 18 November 09:52:01.457 IST trend-pullback entry had a 9.3-point spread and its conditional SL quote appeared 0.482 seconds later; it is not proof of an actual fill.

Across the five days, {sum(int(meta['verification'][d]['dom']['aligned_within_1s']) for d in meta['verification']):,} Full observations had a causally prior legacy DOM book within 1 second; {sum(int(meta['verification'][d]['dom']['exact_bbo_matches']) for d in meta['verification']):,} had exactly matching sides. At the 126 conditional entries, {sum(0<=age<=1000 for age in entry_age)} reconstructed books were within 1 second, median age was {median(entry_age):.1f} ms and median bid/ask side skew was {median(pair_skew):.1f} ms. The median Full-minus-DOM spread difference was zero on each date, while nonzero differences remain expected with asynchronous feeds. Full-packet and entry-cohort medians are comparable across dates; wide spreads are not confined to strategy signals. No stale DOM side was substituted for a Full BBO.

**Unverified:** exchange-native book truth, exact timing inside the upstream Full update, missing upstream packets, and source generation continuity. No quote was interpolated or repaired. No collector, TradeEngine or replay BBO code was changed.
'''
    (ROOT/'BBO_VERIFICATION_REPORT.md').write_text(bbo,encoding='utf-8')

    gap_table=table(['Continuity','Window','Entries','TP1','SL','Ambiguous','Unknown','Time','Cutoff','Mean resolved gross R'],[
        (f"{int(gap)/1000:g}s",f'{minutes}m',s['conditional_entries'],s['tp1_first'],s['sl_first'],
         s['ambiguous'],s['unknown']-s['ambiguous'],s['time_exit'],s['session_cutoff'],
         fmt(s['mean_resolved_gross_r']))
        for gap in ('2500','5000','10000') for minutes in (15,30,45)
        for s in [summary_gap(gaps,int(gap),minutes)]])
    directional_table=table(['Window','Observed TP1 first','Observed SL first','No touch','Gap before touch','TP2 later observed','TP2 with prior gap'],[
        (str(minutes)+'m' if minutes else 'Remaining session',
         c['OBSERVED_TP1_FIRST'],c['OBSERVED_SL_FIRST'],c['NO_OBSERVED_BARRIER'],
         sum(r['gap_before_first']=='True' for r in subset if r['first_observed_barrier']!='NO_OBSERVED_BARRIER'),
         sum(r['tp2_status']=='TP2_OBSERVED' for r in subset),
         sum(r['tp2_status']=='TP2_OBSERVED' and r['gap_before_tp2']=='True' for r in subset))
        for minutes in (15,30,45,None)
        for subset in [[r for r in directional if r['window_minutes']==(str(minutes) if minutes else 'REMAINING_SESSION')]]
        for c in [Counter(r['first_observed_barrier'] for r in subset)]])
    compare_all=[r for r in scenarios if r['dimension']=='ALL']
    scenario_table=table(['Scenario','Retained','Unique','Entries','TP1','SL','Unknown','No entry','Mean gross R','Coverage'],[
        (r['scenario'],r['retained_candidates'],r['unique_opportunities'],
         r['conditional_entries'],r['tp1_first'],r['sl_first'],r['unknown'],r['not_entered'],
         fmt(r['mean_resolved_gross_r']),f"{100*float(r['resolved_coverage']):.1f}%") for r in compare_all])
    counts=Counter(x['outcome'] for x in original.values())
    by_setup=table(['Setup','Plans','Structural pass','Combined pass','First combined opportunity','Baseline TP1 / SL'],[
        (setup,sum(p['setup_type']==setup for p in plans.values()),
         sum(q['setup']==setup and q['STRUCTURAL_status']=='PASS' for q in decisions),
         sum(q['setup']==setup and q['COMBINED_25_25_75_status']=='PASS' for q in decisions),
         sum(q['setup']==setup and q['combined_first_eligible']=='True' for q in decisions),
         f"{sum(original[q['plan_id']]['outcome']=='TP1_FIRST' for q in decisions if q['setup']==setup)} / {sum(original[q['plan_id']]['outcome']=='SL_FIRST' for q in decisions if q['setup']==setup)}")
        for setup in ('BREAKOUT_ACCEPTANCE_RETEST','VALUE_EDGE_REJECTION','TREND_PULLBACK_ABSORPTION','FAILED_AUCTION')])
    regime=defaultdict(Counter)
    for q in decisions:
        regime[(q['setup'],plans[q['plan_id']]['auction_regime'])][original[q['plan_id']]['outcome']]+=1
    breakout=[p for p in plans.values() if p['setup_type']=='BREAKOUT_ACCEPTANCE_RETEST']
    episodes=Counter((p['session_date'],p['direction'],(p.get('auction_references') or {}).get('accepted_at_ms')) for p in breakout)
    accepted_ages=[(p['timestamp_ms']-p['auction_references']['accepted_at_ms'])/60_000 for p in breakout if p['auction_references'].get('accepted_at_ms')]
    quote_anomaly='2026-11-20 11:22:04.354435 and 11:22:04.389760 IST: same contract 61471/2, LTP 25524.5, BBO 25523.3/25530.0; cumulative volume fell from 1,801,865 to 1,800,435 (1,430 units).'
    quality=f'''# NIFTYFlow Trade Quality V1 — frozen 136-plan comparison

**Research-only result.** All 136 original plans and Entry/SL/TP levels are unchanged, remain `RESEARCH_ONLY / PROFILE_INCOMPLETE`, and have `NOT_EXECUTABLE` options plans. The experimental Entry Quality Gate and structural ledger are replay-only sidecar evaluations. Neither establishes fills or profitability.

## BBO and execution evidence

The archived wide futures Full BBO is **verified as recorded**, including the 20 November 09:57:01 10.8-point example. See `BBO_VERIFICATION_REPORT.md` and 126 row-level packet provenance records. No extraction correction was justified, so scenario B equals A. Recorded source lineage and exchange book truth remain unverified. Only five of 126 conditional entries had a first spread ≤0.5 points.

## Directional observations versus conditional executable quotes

Chronological LTP reference-price observations are below. A gap before an observed touch means the opposing barrier may have crossed unseen. TP2 is a subsequent objective, never an additional realized win. These are **not execution outcomes**.

{directional_table}

The reviewed 2.5-second conditional BBO baseline had {counts['TP1_FIRST']} TP1 first, {counts['SL_FIRST']} SL first, {counts['UNKNOWN_EXIT']} unknown and {counts['NOT_ENTERED']} not entered. It does not support a net or realized P&L claim.

### Exit quote-gap sensitivity (same ≤2.5-second entry window)

{gap_table}

The 5- and 10-second paths are experimental assumptions. A completed 1-minute range touching either barrier inside a relaxed gap is labeled `AMBIGUOUS_OUTCOME`; it never supplies an exact barrier order. A missing completed range remains unknown. No later quote is treated as proof of what happened inside a gap. The longer windows remain difficult to compare because the 2.5-second baseline is censored early; identical 15/30/45-minute baseline counts do **not** imply a 15-minute optimal hold.

At 30 minutes, the 5-second assumption changed 75 baseline unknown classifications: 29 to observed SL first, 11 to observed TP1 first, 3 to session cutoff and 32 to ambiguous. Five remained unknown. The 10-second assumption made no further classification change in these paths; that does not make a 10-second gap safe.

One original path was censored by a volume-counter decrease: {quote_anomaly} These adjacent recorded price/quote fields are internally continuous despite invalid volume lineage. A separate price-only continuation still encounters a later >2.5-second quote gap, so **its exit remains unknown**. This supports independent price-quality assessment, not retroactive volume repair or source certification. The published 2.5-second baseline remains unchanged.

## Entry geometry and opportunities

The gate keeps original levels separately from first later ask/bid plus one adverse entry tick. It checks already-observed LTP barriers, target/stop geometry and two adverse exit ticks. The experimental screens compare deterioration at 10/25/50% of original risk, spread at 10/25/50% of risk, and remaining reward at 50/75%. Scenario H uses an **illustrative fixed combination** of a 25% deterioration cap, 25% spread/risk cap and 75% reward floor, then selects the first gate-passing candidate in each causal structural opportunity. No minimum R:R was added.

{scenario_table}

`Mean gross R` is the resolved conditional subset only; filtering changes coverage and can remove unknown outcomes. No scenario has complete portfolio R. The `trade_quality_comparison.csv` file has per-session and per-setup rows, median resolved R, removals by baseline outcome, and reason counts. The one-active figures there stop after unknown exits instead of reopening a fictional flat position.

{by_setup}

The 108 breakout retest plans reference {len(episodes)} distinct dated direction/acceptance episodes; {sum(c>1 for c in episodes.values())} episodes generated multiple plans. Acceptance-to-signal age has median {median(accepted_ages):.1f} minutes and maximum {max(accepted_ages):.1f} minutes. The frozen plan contains an acceptance timestamp, but does not always persist the exact accepted boundary snapshot; nearest-level claims are therefore limited. The structural ledger found **{len(opportunities)}** opportunities and **{136-len(opportunities)}** repeated plans, versus the earlier proximity-only audit's 26 clusters containing 66 plans. Scenario G selects the first conditional entry candidate per structural opportunity, so its retained count also excludes ten original no-entry plans. The stricter structural identity avoids treating every nearby price as one acceptance episode. `structural_opportunities.csv` retains lifecycle, uncertainty and all member plan IDs. A quote-quality rejection does not invalidate the structural opportunity.

The original trend-pullback sample is 11 plans (4 conditional TP1 first, 2 SL first, 4 unknown, 1 not entered). The failed-auction sample is only 2. Their apparent hit rates cannot be ranked reliably. Breakout retests in BALANCED and TRANSITION regimes warrant manual review of defended level, accepted boundary and age; no extra confirmation was introduced.

## Interpretation and recommendations

1. **Engineering correctness:** retain packet-level BBO provenance, dated tick-size checks, explicit invalid/locked/crossed handling, and separate volume versus price quality. These are defensible checks. Do not label the conditional gate `executable` while source receipts remain unqualified.
2. **Opportunity accounting:** use structural episode identity in future research reports to avoid counting repeated descriptions of the same move as independent opportunities. The fixed five-point defended-level tolerance is experimental and should be checked prospectively; it is not a strategy parameter.
3. **Economic hypothesis:** first-quote spread and deterioration often consume much of the small TP1 reward. Scenario variants show how many favorable and unfavorable *observed* outcomes each screen removes; five heavily censored sessions cannot choose a production threshold. The strictest spread screens remove favorable cases too.
4. **Next prospective evaluation:** collect qualified source and synchronized quote lineage, then observe first eligible entry geometry, distinct acceptance episodes, later price confirmation and complete exit paths on new sessions. Review entry proximity and structural stop/target geometry as hypotheses only. Do not widen stops, shorten targets, or move entries based on these five sessions.

## Operational boundaries

Enable the experiment locally by running `python -m tools.research.trade_quality_v1_audit --data-root <existing-local-NIFTY-directory>` and `python -m tools.research.trade_quality_v1_report`, opening `/replay`, selecting **Replay approximation · research only**, then checking **Experimental replay-only Entry Quality Gate + structural opportunity grouping**. The sidecar endpoint filters decisions as of the current replay frame; backward seeking cannot display future plans. Strict/live mode never reads these decisions. Existing V1.13 caches are untouched; the sidecar is independently labeled `NIFTYFLOW_TRADE_QUALITY_V1_OFFLINE`. No live orders, paper fills, option P&L, collector changes or strategy changes were made.

The historical options quote evidence remains insufficient. Unknown quote paths, missing source generation and incomplete volume profiles limit all trading-performance conclusions.
'''
    (ROOT/'NIFTYFLOW_TRADE_QUALITY_V1_REPORT.md').write_text(quality,encoding='utf-8')
    print('REPORTS_WRITTEN',len(quality),len(bbo))


def summary_gap(rows,gap,minutes):
    selected=[r for r in rows if int(r['gap_ms'])==gap and int(r['holding_minutes'])==minutes]
    counts=Counter(r['outcome'] for r in selected)
    resolved=[n(r['gross_r']) for r in selected if n(r['gross_r']) is not None]
    return dict(conditional_entries=sum(bool(r['entry_ts']) for r in selected),
                tp1_first=counts['TP1_FIRST'],sl_first=counts['SL_FIRST'],
                ambiguous=counts['AMBIGUOUS_OUTCOME'],
                unknown=counts['UNKNOWN_EXIT']+counts['AMBIGUOUS_OUTCOME'],
                time_exit=counts['TIME_EXIT'],session_cutoff=counts['SESSION_CUTOFF'],
                mean_resolved_gross_r=mean(resolved) if resolved else None)


if __name__=='__main__':
    main()
