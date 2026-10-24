"""Frozen, offline absorption-cluster / candle-reversal comparison; no live wiring.

Retained actual event availability is joined to existing quote-driven engines.
Source masks and outcomes annotate decisions; neither can select a later candle.
See docs/ABSORPTION_REVERSAL_RESEARCH_V1_PROTOCOL.md for the fixed hypotheses.
"""
from __future__ import annotations

import argparse
from bisect import bisect_left, bisect_right
from collections import Counter, defaultdict
from copy import deepcopy
from datetime import datetime
import gzip
import hashlib
import json
import math
from pathlib import Path
import platform
import statistics
import sys
import time

NS, MS = 1_000_000_000, 1_000_000
DAYS = ('2026-09-25', '2026-09-29', '2026-10-05', '2026-10-07', '2026-10-14')
HORIZONS = (30, 120, 300, 600)
CLUSTER_S, CONFIRM_S, ENDPOINT_LATE_S = 120, 600, 10
VERSION = 'Absorption-Reversal-Research-V1'
PROTOCOL = Path('docs/ABSORPTION_REVERSAL_RESEARCH_V1_PROTOCOL.md')


def stamp(day, clock):
    return int(datetime.fromisoformat(day + 'T' + clock + '+05:30').timestamp()) * NS


def finite(value):
    try:
        return value is not None and not isinstance(value, bool) and math.isfinite(float(value))
    except (ValueError, TypeError):
        return False


def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


class Mask:
    """Half-open source exclusions against closed observed evidence intervals."""
    def __init__(self, spans=()):
        self.spans = []
        for a, b in sorted(spans):
            if b <= a:
                raise ValueError('Invalid source interval')
            if self.spans and a <= self.spans[-1][1]:
                self.spans[-1][1] = max(b, self.spans[-1][1])
            else:
                self.spans.append([a, b])
        self.starts = [a for a, b in self.spans]

    def hit(self, start, end):
        i = bisect_right(self.starts, end) - 1
        return i >= 0 and self.spans[i][1] > start


class Quality:
    def __init__(self, policy):
        if not isinstance(policy.get('common_union'), list) or not policy.get('source_metrics'):
            raise ValueError('Retained quality evidence required')
        self.masks = {k: Mask(v) for k, v in policy['exclusions'].items()}
        self.common = Mask(policy['common_union'])
        self.price = Mask([p for k, v in policy['exclusions'].items()
                           if k.endswith('_futures') for p in v])

    def reasons(self, start, end):
        return sorted(k for k, mask in self.masks.items() if mask.hit(start, end))


def clusters(events, day):
    """All events remain in accounting; admission is only a fixed clock window."""
    ordered = sorted(events, key=lambda e: tuple(e['order']))
    if len({e['id'] for e in ordered}) != len(ordered):
        raise ValueError('Duplicate retained event ID')
    active, grouped, outside = {}, [], []
    for row in ordered:
        event, order = row['event'], tuple(row['order'])
        if event['classification'] != 'ABSORPTION_CANDIDATE' or event['direction'] not in ('BUY', 'SELL'):
            raise ValueError('Unexpected retained event')
        if event['finalized_timestamp_ms'] != order[0] // MS:
            raise ValueError('Actual event availability mismatch')
        if not stamp(day, '09:20:00') <= order[0] < stamp(day, '15:15:00'):
            outside.append(row['id'])
            continue
        sign = 1 if event['direction'] == 'SELL' else -1
        cluster = active.get(sign)
        if cluster is None or order[0] >= cluster['end_ns']:
            cluster = dict(id=str(row['id']), sign=sign, start_ns=order[0],
                           end_ns=order[0]+CLUSTER_S*NS, members=[])
            grouped.append(cluster)
            active[sign] = cluster
        cluster['members'].append(row)
    for cluster in grouped:
        members = cluster['members']
        anchors = {r['event']['anchor_timestamp_ms'] for r in members}
        span = (members[-1]['order'][0]-cluster['start_ns']) / NS
        cluster.update(member_ids=[r['id'] for r in members], event_count=len(members),
                       distinct_anchors=len(anchors), availability_span_s=span,
                       evidence_start_ns=min(int(r['event']['anchor_timestamp_ms'])*MS for r in members)-32*NS,
                       complete=all(r['event'].get('causal_window_complete') is True for r in members),
                       stratum=('SINGLE' if len(anchors) == 1 else
                                'SUSTAINED_GE_60S' if span >= 60 else 'REPEATED_LT_60S'),
                       max_score=max(r['event']['absorption_score'] for r in members),
                       reported_flow_sum=sum(r['event']['flow_volume'] for r in members),
                       reported_flow_sum_semantics='OVERLAPPING_EVENT_QUANTITY_NOT_DEDUPLICATED_VOLUME',
                       median_flow_ratio=statistics.median(r['event']['flow_ratio'] for r in members),
                       held_books_sum=sum(r['event']['held_books'] for r in members),
                       replenishment_sum=sum(r['event']['replenishment_cycles'] for r in members),
                       anchor_context=deepcopy(members[0].get('context')),
                       retained_major_context=deepcopy(members[0].get('major_context')))
        del cluster['members']
    return grouped, outside


def project_quotes(records, day):
    """Price/flow bars only, through existing engines; never fake book quality."""
    from backend.engine import TradeEngine
    from backend.amt_context_engine import AMTContextConfig, AMTContextEngineV1
    from backend.feature_engine import UnifiedFeatureEngineV1
    from backend.execution_context_engine import ExecutionContextEngineV1
    trade, feature = TradeEngine(), UnifiedFeatureEngineV1()
    amt = AMTContextEngineV1(AMTContextConfig(tick_size=feature.config.tick_size), state_path=None)
    execution = ExecutionContextEngineV1()
    quotes, bars, seen = [], {1: [], 5: []}, {1: set(), 5: set()}
    identity, previous = None, None
    for rec in records:
        key = rec.sort_key()
        if previous is not None and key <= previous:
            raise ValueError('Strict original futures receive order required')
        previous = key
        if key[0] < stamp(day, '09:15:00'):
            continue
        if key[0] >= stamp(day, '15:30:00'):
            break
        ident = tuple(str(rec.payload.get(k)) for k in ('security_id', 'exchange_segment'))
        if any(v in ('None', '') for v in ident) or identity is not None and ident != identity:
            raise ValueError('Missing/changing recorded instrument identity')
        identity = ident
        payload = trade.apply(dict(rec.payload, __replay_timestamp_ms=rec.timestamp_ms))
        feature.on_trade(payload)
        context = amt.on_trade(payload)
        feature.update_context(amt_5m=context)
        ex = execution.on_market_state(feature.snapshot(rec.timestamp_ms, record=False), replay_order=key)
        if not finite(rec.payload.get('ltp')) or rec.payload['ltp'] <= 0:
            continue
        q = dict(key=key, ltp=rec.payload['ltp'], bid=rec.payload.get('best_bid_price'),
                 ask=rec.payload.get('best_ask_price'),
                 amt={k: deepcopy(context.get(k)) for k in
                      ('timestamp_ms', 'available', 'status', 'session_coverage', 'val', 'vpoc', 'vah',
                       'ib_available', 'ib_low', 'ib_high', 'auction_state', 'value_location')},
                 execution={k: deepcopy(ex.get(k)) for k in
                            ('last_completed_bar', 'current_bar', 'completed_bar_count', 'flow_window')})
        quotes.append(q)
        for arm, b in ((1, ex.get('last_completed_bar')), (5, context.get('last_completed_bar'))):
            if not b or not b.get('closed') or b['start_ts_ms'] in seen[arm]:
                continue
            seen[arm].add(b['start_ts_ms'])
            bars[arm].append(dict(start=b['start_ts_ms']*MS, end=b['end_ts_ms']*MS,
                                  open=b['open'], high=b['high'], low=b['low'], close=b['close'],
                                  gap_ms=b.get('largest_gap_ms', b.get('largest_packet_gap_ms')),
                                  available=key, quote_index=len(quotes)-1))
    return quotes, bars, identity


def reversal(prior, current):
    """Symmetric failed continuation + opposite completed body reclaim."""
    if prior['end'] != current['start'] or current['end'] > current['available'][0]:
        return 0
    for bar in (prior, current):
        if (not all(finite(bar.get(k)) and bar[k] > 0 for k in ('open', 'high', 'low', 'close'))
                or not finite(bar.get('gap_ms')) or bar['gap_ms'] > 15000
                or not bar['low'] <= min(bar['open'], bar['close']) <= max(bar['open'], bar['close']) <= bar['high']):
            return 0
    if current['available'][0]-current['end'] > 15*NS:
        return 0
    if (prior['close'] < prior['open'] and current['low'] < prior['low']
            and current['close'] > current['open'] and current['close'] > prior['open']):
        return 1
    if (prior['close'] > prior['open'] and current['high'] > prior['high']
            and current['close'] < current['open'] and current['close'] < prior['open']):
        return -1
    return 0


def patterns(bars):
    found = []
    for prior, current in zip(bars, bars[1:]):
        sign = reversal(prior, current)
        if sign:
            found.append(dict(sign=sign, prior=prior, bar=current,
                              order=current['available'], quote_index=current['quote_index']))
    return found


def geometry(pattern, quote):
    sign, bar = pattern['sign'], pattern['bar']
    out = dict(status='UNAVAILABLE', research_only=True, trade_eligible=False, targets=[],
               tick='UNVERIFIED', costs='NOT_MODELED', objective_pool='INCOMPLETE',
               omissions=['FRESH_OPPOSING_MAJOR', 'VERIFIED_PRIOR_CONTRACT_LEVELS'])
    bid, ask = quote['bid'], quote['ask']
    if not finite(bid) or not finite(ask) or not 0 < bid < ask:
        out['reason'] = 'EXECUTION_BBO_INVALID'
        return out
    entry = ask if sign == 1 else bid
    stop = bar['low']-.10 if sign == 1 else bar['high']+.10
    risk = sign*(entry-stop)
    out.update(entry_reference=entry, structural_sl=stop, risk_points=risk,
               execution_spread=ask-bid)
    if risk <= 0 or stop <= 0:
        out['reason'] = 'INVALID_GEOMETRY'
        return out
    pool = defaultdict(list)
    for key in ('high', 'low'):
        pool[pattern['prior'][key]].append('PRIOR_CANDLE_'+key.upper())
    ctx = quote['amt']
    if (ctx.get('available') is True and ctx.get('status') == 'AVAILABLE'
            and 0 <= quote['key'][0]//MS-ctx.get('timestamp_ms', -10**20) <= 15000):
        for key in ('val', 'vpoc', 'vah', 'ib_low', 'ib_high'):
            if key.startswith('ib_') and not ctx.get('ib_available'):
                continue
            if finite(ctx.get(key)):
                pool[ctx[key]].append('CAUSAL_AMT_'+key.upper())
    targets = sorted((p for p in pool if p > 0 and sign*(p-entry) > 0), reverse=sign == -1)[:2]
    out.update(status='UNROUNDED_RESEARCH_REFERENCES',
               targets=[dict(price=p, sources=pool[p], gross_rr=sign*(p-entry)/risk) for p in targets],
               amt_timestamp_ms=ctx.get('timestamp_ms'))
    return out


def qualify(episode, quality, end=None):
    end = episode['order'][0] if end is None else end
    begin = episode['evidence_start_ns']
    return dict(price_qualified=not quality.price.hit(begin, end),
                source_qualified=episode.get('complete', True) and not quality.common.hit(begin, end),
                source_reasons=quality.reasons(begin, end), cumulative_state='UNKNOWN')


def confirmations(grouped, pattern_rows, quotes, arm, quality):
    times = [q['key'][0] for q in quotes]
    linked, attempts = {}, []
    for cluster in grouped:
        i = bisect_left(times, cluster['end_ns'])
        if i == len(quotes) or times[i] > cluster['end_ns']+2500*MS:
            attempts.append(dict(cluster=cluster['id'], status='CLUSTER_CLOSE_QUOTE_MISSING'))
            continue
        freeze = quotes[i]['key']
        match = next((p for p in pattern_rows if p['sign'] == cluster['sign']
                      and p['bar']['start'] >= freeze[0]
                      and freeze[0] < p['order'][0] <= freeze[0]+CONFIRM_S*NS), None)
        if match is None:
            attempts.append(dict(cluster=cluster['id'], status='NO_CONFIRMATION_IN_WINDOW', freeze_order=freeze))
            continue
        token = (match['sign'], tuple(match['order']))
        attempts.append(dict(cluster=cluster['id'], status='CONFIRMED', order=match['order'], freeze_order=freeze))
        if token not in linked:
            linked[token] = dict(id=f'{arm}:{match["sign"]}:{match["quote_index"]}', arm=arm,
                                 sign=match['sign'], order=match['order'], quote_index=match['quote_index'],
                                 representative_cluster=cluster['id'], cluster_ids=[], strata=[],
                                 evidence_start_ns=min(cluster['evidence_start_ns'], match['prior']['start']),
                                 complete=cluster['complete'], cluster_start_ns=cluster['start_ns'],
                                 latency_s=(match['order'][0]-cluster['start_ns'])/NS,
                                 after_freeze_s=(match['order'][0]-freeze[0])/NS,
                                 pattern=deepcopy(match), geometry=geometry(match, quotes[match['quote_index']]))
        ep = linked[token]
        ep['cluster_ids'].append(cluster['id'])
        ep['strata'].append(cluster['stratum'])
        ep['evidence_start_ns'] = min(ep['evidence_start_ns'], cluster['evidence_start_ns'])
        ep['complete'] = ep['complete'] and cluster['complete']
    episodes = sorted(linked.values(), key=lambda e: tuple(e['order']))
    last_end, component_end, component = None, None, 0
    for ep in episodes:
        ep.update(qualify(ep, quality))
        ep['independent'] = last_end is None or ep['evidence_start_ns'] > last_end
        if ep['independent']:
            last_end = ep['order'][0]+(600+ENDPOINT_LATE_S)*NS
        if component_end is None or ep['order'][0] > component_end:
            component += 1
        component_end = max(component_end or 0, ep['order'][0]+610*NS)
        ep['response_component'] = component
        ep['stratum'] = ('SUSTAINED_GE_60S' if 'SUSTAINED_GE_60S' in ep['strata'] else
                         'REPEATED_LT_60S' if 'REPEATED_LT_60S' in ep['strata'] else 'SINGLE')
    return episodes, attempts


def controls(pattern_rows, events, quotes, day, arm, quality):
    available = sorted(e['order'][0] for e in events)
    pool = []
    for pattern in pattern_rows:
        c = pattern['order'][0]
        if c-720*NS < stamp(day, '09:15:00'):
            continue
        i = bisect_left(available, c-720*NS)
        if i < len(available) and available[i] <= c:
            continue
        control = dict(id=f'CONTROL:{arm}:{pattern["sign"]}:{pattern["quote_index"]}', arm=arm,
                       sign=pattern['sign'], order=pattern['order'], quote_index=pattern['quote_index'],
                       evidence_start_ns=c-752*NS, complete=True, pattern=pattern)
        control.update(qualify(control, quality))
        pool.append(control)
    return pool


def closed_overlap(a, b):
    return a[0] <= b[1] and b[0] <= a[1]


def stratum(episode):
    bar = episode['pattern']['prior']
    return (episode['sign'], episode['order'][0]//(1800*NS),
            math.floor((bar['high']-bar['low'])/5), episode['source_qualified'])


def match_controls(episodes, pool):
    independent = [e for e in episodes if e['independent']]
    reserved = [(e['evidence_start_ns'], e['order'][0]+610*NS) for e in independent]
    used, matches = set(), []
    for case in independent:
        candidates = []
        if case['price_qualified']:
            for control in pool:
                span = (control['evidence_start_ns'], control['order'][0]+610*NS)
                if (control['id'] not in used and control['price_qualified']
                        and stratum(case) == stratum(control)
                        and not any(closed_overlap(span, other) for other in reserved)):
                    candidates.append(control)
        if not candidates:
            matches.append(dict(case=case['id'], control=None, reason='NO_EXACT_DISJOINT_CONTROL'))
            continue
        control = min(candidates, key=lambda e: (abs(e['order'][0]-case['order'][0]), tuple(e['order'])))
        used.add(control['id'])
        reserved.append((control['evidence_start_ns'], control['order'][0]+610*NS))
        matches.append(dict(case=case['id'], control=control['id'], reason=None))
    return matches


def outcomes(episode, quotes, quality, day):
    times = [q['key'][0] for q in quotes]
    c, origin = episode['order'][0], quotes[episode['quote_index']]['ltp']
    rows = []
    for horizon in HORIZONS:
        end = c+horizon*NS
        i = bisect_left(times, end)
        endpoint = quotes[i] if i < len(quotes) else None
        reasons = []
        if (endpoint is None or endpoint['key'][0] > end+10*NS
                or endpoint['key'][0] >= stamp(day, '15:30:00') or end >= stamp(day, '15:30:00')):
            reasons.append('ENDPOINT_MISSING_LATE_OR_SESSION_TAIL')
        finish = endpoint['key'][0] if endpoint is not None else end
        q = qualify(episode, quality, finish)
        if not q['price_qualified']:
            reasons.append('FUTURES_PATH_EXCLUDED')
        path = [episode['sign']*(quote['ltp']-origin) for quote in quotes[episode['quote_index']+1:bisect_right(times, end)]]
        if not path:
            reasons.append('EXCURSIONS_MISSING')
        rows.append(dict(id=episode['id'], horizon_s=horizon, censor_reasons=reasons,
                         endpoint_ns=endpoint['key'][0] if endpoint else None,
                         price_qualified=not reasons,
                         full_source_qualified=not reasons and q['source_qualified'],
                         source_reasons=q['source_reasons'],
                         signed_points=None if reasons else episode['sign']*(endpoint['ltp']-origin),
                         mfe=None if reasons else max(0, max(path)),
                         mae=None if reasons else max(0, -min(path)), is_pnl=False))
    return rows


def describe(values):
    values = sorted(v for v in values if v is not None)
    if not values:
        return dict(n=0, median=None, p25=None, p75=None, positive_fraction=None)
    def quantile(p):
        index = (len(values)-1)*p
        lo, hi = math.floor(index), math.ceil(index)
        return values[lo]+(values[hi]-values[lo])*(index-lo)
    return dict(n=len(values), median=statistics.median(values), p25=quantile(.25), p75=quantile(.75),
                positive_fraction=sum(v > 0 for v in values)/len(values))


def aggregate(episodes, responses, matches, pool):
    by_id = {e['id']: e for e in episodes}
    response = {(r['id'], r['horizon_s']): r for r in responses}
    rows = []
    for arm in (1, 5):
        for sign in (1, -1):
            selected = [e for e in episodes if e['arm'] == arm and e['sign'] == sign]
            for cohort in ('ALL', 'INDEPENDENT', 'SUSTAINED_INDEPENDENT'):
                cohort_rows = [e for e in selected if cohort == 'ALL' or e['independent'] and
                               (cohort == 'INDEPENDENT' or e['stratum'] == 'SUSTAINED_GE_60S')]
                base = dict(arm=arm, side='LONG' if sign == 1 else 'SHORT', cohort=cohort,
                            confirmations=len(cohort_rows), source_qualified=sum(e['source_qualified'] for e in cohort_rows),
                            price_qualified=sum(e['price_qualified'] for e in cohort_rows),
                            latency=describe([e['latency_s'] for e in cohort_rows]),
                            stop_distance=describe([e['geometry'].get('risk_points') for e in cohort_rows]),
                            geometry=sum(e['geometry']['status'] == 'UNROUNDED_RESEARCH_REFERENCES' for e in cohort_rows),
                            two_targets=sum(len(e['geometry']['targets']) == 2 for e in cohort_rows), trade_eligible=0)
                for h in HORIZONS:
                    valid = [response[e['id'], h] for e in cohort_rows if response[e['id'], h]['price_qualified']]
                    strict = [r for r in valid if r['full_source_qualified']]
                    pairs, strict_pairs = [], []
                    for m in matches:
                        if m['case'] not in {e['id'] for e in cohort_rows} or m['control'] is None:
                            continue
                        a, b = response[m['case'], h], response[m['control'], h]
                        if a['price_qualified'] and b['price_qualified']:
                            pairs.append(a['signed_points']-b['signed_points'])
                            if a['full_source_qualified'] and b['full_source_qualified']:
                                strict_pairs.append(pairs[-1])
                    rows.append(dict(**base, horizon_s=h, response=describe([r['signed_points'] for r in valid]),
                                     mfe=describe([r['mfe'] for r in valid]), mae=describe([r['mae'] for r in valid]),
                                     full_source_response=describe([r['signed_points'] for r in strict]),
                                     paired_difference=describe(pairs), full_source_paired_difference=describe(strict_pairs)))
    return rows


def verify_inventory(manifest):
    inventory = manifest.get('source_inventory')
    if not inventory:
        raise ValueError('Original source inventory required')
    for file, expected in inventory.items():
        stat = Path(file).stat()
        if [stat.st_size, stat.st_mtime_ns] != expected:
            raise ValueError('Original source inventory mismatch')


def run_day(day, retained, origins_root, output):
    from backend.replay_engine import iter_futures_packets
    started = time.monotonic()
    base = retained/day
    paths = [base/'manifest.json', base/'quality-policy.json', origins_root/day/'origins.jsonl.gz']
    hashes = {str(p): sha(p) for p in paths}
    manifest = json.loads(paths[0].read_text())
    verify_inventory(manifest)
    quality = Quality(json.loads(paths[1].read_text()))
    with gzip.open(paths[2], 'rt', encoding='utf-8') as stream:
        events = [r for r in map(json.loads, stream) if r['origin'] == 'A']
    grouped, outside = clusters(events, day)
    stats = Counter()
    quotes, bars, identity = project_quotes(iter_futures_packets(
        [Path(p) for p in manifest['source_manifest']['futures_files']], stats), day)
    if not quotes or identity[0] != str(manifest['source_sid']):
        raise ValueError('Missing quotes or manifest identity mismatch')
    keys = [q['key'] for q in quotes]
    parity = Counter()
    for event in events:
        index = bisect_right(keys, tuple(event['order']))-1
        if index < 0 or event['order'][0] >= stamp(day, '15:30:00'):
            continue
        original = event['context']
        if tuple(original['source_order']) != keys[index]:
            raise ValueError('Retained context availability mismatch')
        for field in ('timestamp_ms', 'val', 'vpoc', 'vah', 'session_coverage'):
            if original['amt'].get(field) != quotes[index]['amt'].get(field):
                raise ValueError(f'AMT projection mismatch: {day}, {field}')
            parity['amt_fields'] += 1
        for field in ('last_completed_bar', 'current_bar', 'completed_bar_count'):
            if original['execution_price_projection'].get(field) != quotes[index]['execution'].get(field):
                raise ValueError(f'Execution projection mismatch: {day}, {field}')
            parity['execution_fields'] += 1
    episodes, attempts, references, matches, pattern_counts = [], [], [], [], {}
    for arm in (1, 5):
        pattern_rows = patterns(bars[arm])
        found, arm_attempts = confirmations(grouped, pattern_rows, quotes, arm, quality)
        pool = controls(pattern_rows, events, quotes, day, arm, quality)
        episodes.extend(found)
        attempts.extend(dict(arm=arm, **a) for a in arm_attempts)
        references.extend(pool)
        matches.extend(match_controls(found, pool))
        pattern_counts[arm] = dict(patterns=len(pattern_rows), controls=len(pool),
                                   control_source_qualified=sum(e['source_qualified'] for e in pool))
    responses = [r for e in episodes+references for r in outcomes(e, quotes, quality, day)]
    metrics = aggregate(episodes, responses, matches, references)
    verify_inventory(manifest)
    if any(sha(p) != digest for p, digest in hashes.items()):
        raise ValueError('Retained evidence changed')
    output.mkdir(parents=True, exist_ok=False)
    for name, rows in dict(clusters=grouped, attempts=attempts, episodes=episodes,
                           controls=references, matches=matches, outcomes=responses, metrics=metrics).items():
        with (output/(name+'.jsonl')).open('x', encoding='utf-8') as stream:
            for row in rows:
                stream.write(json.dumps(row)+'\n')
    summary = dict(day=day, absorption_events=len(events), outside_admission=len(outside),
                   admitted_events=sum(c['event_count'] for c in grouped), raw_clusters=len(grouped),
                   strata=dict(Counter(c['stratum'] for c in grouped)),
                   pattern_counts=pattern_counts, confirmations=len(episodes),
                   independent=sum(e['independent'] for e in episodes),
                   source_qualified=sum(e['source_qualified'] for e in episodes),
                   matched=sum(m['control'] is not None for m in matches),
                   source_reasons=dict(Counter(r for e in episodes for r in e['source_reasons'])),
                   attempt_status=dict(Counter(a['status'] for a in attempts)),
                   quotes=len(quotes), bars={k:len(v) for k, v in bars.items()},
                   projection_parity=dict(parity), source_inventory_unchanged=True,
                   input_hashes=hashes, runtime_s=round(time.monotonic()-started, 3),
                   futures_reader_stats=dict(stats), cumulative_state='UNKNOWN', trade_eligible=0)
    (output/'summary.json').write_text(json.dumps(summary, indent=2), encoding='utf-8')
    print(json.dumps(summary), flush=True)
    return summary


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--retained-root', type=Path, required=True)
    parser.add_argument('--origins-root', type=Path, required=True)
    parser.add_argument('--freeze-file', type=Path, required=True)
    parser.add_argument('--output-dir', type=Path, required=True)
    args = parser.parse_args(argv)
    freeze = json.loads(args.freeze_file.read_text())
    if sha(PROTOCOL) != freeze['protocol_sha256'] or tuple(freeze['exploratory']) != DAYS:
        raise ValueError('Frozen protocol/session mismatch')
    if args.output_dir.exists():
        raise ValueError('Use a fresh private output directory')
    args.output_dir.mkdir(parents=True)
    manifest = dict(version=VERSION, protocol_sha256=sha(PROTOCOL), freeze=freeze,
                    implementation_sha256=sha(__file__), runtime=sys.version, platform=platform.platform(),
                    engine_hashes={str(p):sha(p) for p in map(Path, (
                        'backend/engine.py', 'backend/feature_engine.py', 'backend/amt_context_engine.py',
                        'backend/execution_context_engine.py', 'backend/replay_engine.py'))})
    (args.output_dir/'manifest.json').write_text(json.dumps(manifest, indent=2), encoding='utf-8')
    summaries = [run_day(day, args.retained_root, args.origins_root, args.output_dir/day) for day in DAYS]
    (args.output_dir/'summary.json').write_text(json.dumps(summaries, indent=2), encoding='utf-8')


if __name__ == '__main__':
    main()
