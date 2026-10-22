"""Pure, optional PaperPlan V1 geometry. No fills, state, I/O or engine calls."""
from collections.abc import Mapping
from copy import deepcopy
from datetime import datetime
from decimal import Context, Decimal, InvalidOperation, ROUND_CEILING, ROUND_FLOOR, localcontext
import re

from .feature_engine import FeatureEngineConfig, MARKET_STATE_SCHEMA_VERSION
from .setup_engine import SetupConfig
from .paper_contract import RESULT_SCHEMA, IST, _contract, _day, _identity

SCHEMA = 'NIFTYFlow-PaperPlan-V1'
COST_SCHEMA = 'NIFTYFlow-IndicativeFuturesCosts-V1'


def _require(condition, reason):
    if not condition:
        raise ValueError(reason)


def _number(value, reason, *, positive=True):
    try:
        if isinstance(value, bool) or not isinstance(value, (str, int, float, Decimal)):
            raise ValueError
        n = Decimal(str(value))
        if not n.is_finite() or (n <= 0 if positive else n < 0):
            raise ValueError
        return n
    except (ValueError, InvalidOperation):
        raise ValueError(reason) from None


def _text(value):
    result = format(value, 'f')
    return result.rstrip('0').rstrip('.') if '.' in result else result


def _round(value, tick, upward):
    return (value / tick).to_integral_value(rounding=ROUND_CEILING if upward else ROUND_FLOOR) * tick


def _fresh(stamp, ts, age, reason):
    _require(type(stamp) is int and 0 <= ts-stamp <= age, reason)


def _net(policy, entry, stop, targets, sign, tick, units, ts, day):
    """Caller supplies an independently reviewed policy; never infer a tariff."""
    _require(isinstance(policy, Mapping) and policy.get('schema_version') == COST_SCHEMA and
             policy.get('status') == 'REVIEWED', 'COST_POLICY_NOT_REVIEWED')
    _require(isinstance(policy.get('policy_id'), str) and bool(policy['policy_id']) and
             isinstance(policy.get('review_reference'), str) and bool(policy['review_reference']), 'COST_POLICY_PROVENANCE_MISSING')
    try:
        start, end = _day(policy.get('effective_from')), _day(policy.get('effective_to'))
    except (TypeError, ValueError):
        raise ValueError('COST_POLICY_DATES_INVALID') from None
    _require(start <= day <= end, 'COST_POLICY_NOT_EFFECTIVE')
    sources = policy.get('sources')
    _require(isinstance(sources, list) and bool(sources), 'COST_POLICY_PROVENANCE_MISSING')
    for source in sources:
        _require(isinstance(source, Mapping) and isinstance(source.get('reference'), str) and bool(source['reference']) and
                 isinstance(source.get('sha256'), str) and re.fullmatch('[0-9a-f]{64}', source['sha256']), 'COST_POLICY_PROVENANCE_INVALID')
        available = source.get('available_at_ms')
        try:
            published = _day(source.get('source_date'))
        except (TypeError, ValueError):
            raise ValueError('COST_POLICY_SOURCE_DATE_INVALID') from None
        _require(type(available) is int and 0 < available <= ts and
                 published <= datetime.fromtimestamp(available/1000, IST).date(), 'COST_POLICY_NOT_CAUSAL')
    fields = ('brokerage_per_order', 'exchange_rate', 'ipft_rate', 'sebi_rate', 'stt_sell_rate', 'stamp_buy_rate', 'gst_rate')
    rates = {k:_number(policy.get(k), 'COST_POLICY_RATE_INVALID:'+k, positive=False) for k in fields}
    _require(all(rates[k] <= 1 for k in fields if k != 'brokerage_per_order'), 'COST_POLICY_RATE_UNIT_INVALID')
    for k in ('entry_slippage_ticks', 'exit_slippage_ticks'):
        _require(type(policy.get(k)) is int and policy[k] >= 0, 'COST_POLICY_SLIPPAGE_INVALID:'+k)
    modeled_entry = entry + sign*tick*policy['entry_slippage_ticks']
    modeled_stop = stop - sign*tick*policy['exit_slippage_ticks']
    modeled_targets = [target-sign*tick*policy['exit_slippage_ticks'] for target in targets]
    _require(min(modeled_entry, modeled_stop, *modeled_targets) > 0, 'COST_POLICY_PRICE_INVALID')

    def charge(q, exit_price):
        buy, sell = (modeled_entry, exit_price) if sign == 1 else (exit_price, modeled_entry)
        turnover = q*(buy+sell)
        # One entry order; allocate its fee by units. Each tranche has one exit.
        costs = dict(brokerage=(rates['brokerage_per_order']*(1+Decimal(q)/sum(units))).quantize(Decimal('.01'), rounding=ROUND_CEILING))
        for name in ('exchange', 'ipft', 'sebi'):
            costs[name] = (turnover*rates[name+'_rate']).quantize(Decimal('.01'), rounding=ROUND_CEILING)
        costs['stt'] = (q*sell*rates['stt_sell_rate']).quantize(Decimal('1'), rounding=ROUND_CEILING)
        costs['stamp'] = (q*buy*rates['stamp_buy_rate']).quantize(Decimal('1'), rounding=ROUND_CEILING)
        costs['gst'] = (sum(costs[k] for k in ('brokerage','exchange','ipft','sebi'))*rates['gst_rate']).quantize(Decimal('.01'), rounding=ROUND_CEILING)
        return sum(costs.values()), {k:_text(v) for k,v in costs.items()}

    tranches = []
    for q, target in zip(units, modeled_targets):
        loss_cost, loss_parts = charge(q, modeled_stop)
        reward_cost, reward_parts = charge(q, target)
        risk = sign*(modeled_entry-modeled_stop)+loss_cost/q
        reward = sign*(target-modeled_entry)-reward_cost/q
        tranches.append(dict(units=q, stop_path_charges=loss_parts, target_path_charges=reward_parts,
            risk_points=_text(risk), reward_points=_text(reward), reward_to_risk=_text(reward/risk)))
    frozen_policy = {k:policy[k] for k in ('schema_version','policy_id','review_reference','effective_from','effective_to','entry_slippage_ticks','exit_slippage_ticks')}
    frozen_policy.update({k:_text(v) for k,v in rates.items()})
    frozen_policy['sources'] = [{k:source[k] for k in ('reference','sha256','source_date','available_at_ms')} for source in sources]
    return dict(status='INDICATIVE', policy=frozen_policy,
        entry_assumption=_text(modeled_entry), stop_assumption=_text(modeled_stop),
        target_assumptions=[_text(v) for v in modeled_targets], tranches=tranches,
        interpretation='Cost scenarios only; no entry or exit fill has occurred')


def _calculate_paper_plan(verified_contract, signal_context, snapshot, *,
                         reviewed_cost_policy=None, tranche_lots=(1, 1), quality_config=None):
    """Return a detached plan beside the unchanged original PAPER_SIGNAL.

    Snapshot is a causal MarketState captured at signal time, not a later API
    response. Verified contract and reviewed cost policy are explicit trust
    inputs. A missing cost policy leaves net figures unavailable, not zero.
    """
    out = dict(schema_version=SCHEMA, status='NO_PLAN', reasons=[], signal_id=None,
        candidate_id=None, timestamp_ms=None, session_date=None, paper_only=True,
        execution_enabled=False, fill=None, plan=None)
    try:
        _require(isinstance(signal_context, Mapping) and signal_context.get('status') == 'PAPER_SIGNAL' and
                 signal_context.get('schema_version') == 'NIFTYFlow-Signal-V1', 'PAPER_SIGNAL_REQUIRED')
        paper = signal_context.get('paper_signal')
        _require(isinstance(paper, Mapping) and paper.get('paper_only') is True, 'PAPER_SIGNAL_REQUIRED')
        ts, sid = paper.get('observed_at_ms'), paper.get('signal_id')
        _require(type(ts) is int and ts > 0 and isinstance(sid, str) and bool(sid) and
                 sid == signal_context.get('signal_id') and ts == signal_context.get('timestamp_ms'), 'SIGNAL_BINDING_INVALID')
        day = datetime.fromtimestamp(ts/1000, IST).date()
        _require(signal_context.get('session_date') == day.isoformat(), 'SIGNAL_SESSION_INVALID')
        out.update(signal_id=sid, candidate_id=paper.get('candidate_id'), timestamp_ms=ts, session_date=day.isoformat())
        _require(isinstance(verified_contract, Mapping) and verified_contract.get('schema_version') == RESULT_SCHEMA and
                 verified_contract.get('status') == 'VERIFIED' and verified_contract.get('reasons') == [] and
                 verified_contract.get('signal_id') == sid and verified_contract.get('session_date') == day.isoformat(), 'VERIFIED_CONTRACT_REQUIRED')
        contract = _contract(verified_contract.get('contract'))
        _require(_day(contract['effective_from']) <= day <= _day(contract['effective_to']) and
                 day < _day(contract['expiry']) and contract['provenance']['available_at_ms'] <= ts,
                 'CONTRACT_NOT_APPLICABLE')
        tick = Decimal(contract['exchange_tick_size'])
        _require(isinstance(tranche_lots, (tuple,list)) and len(tranche_lots) == 2 and
                 all(type(n) is int and n > 0 for n in tranche_lots), 'TRANCHE_ALLOCATION_INVALID')
        units = [n*contract['lot_size'] for n in tranche_lots]
        sign = 1 if paper.get('hypothetical_side') == 'BUY' else -1 if paper.get('hypothetical_side') == 'SELL' else 0
        _require(sign != 0, 'SIGNAL_DIRECTION_INVALID')
        _require(isinstance(snapshot, Mapping) and snapshot.get('type') == 'market_state' and
                 snapshot.get('schema_version') == MARKET_STATE_SCHEMA_VERSION and type(snapshot.get('timestamp_ms')) is int and
                 snapshot['timestamp_ms'] == ts, 'SIGNAL_TIME_SNAPSHOT_REQUIRED')
        _require((snapshot.get('setup_v1') or {}).get('candidate_id') == paper.get('candidate_id') and
                 isinstance(paper.get('candidate_id'),str) and bool(paper['candidate_id']) and
                 paper['candidate_id'] == signal_context.get('candidate_id') and sid == 'PAPER:'+paper['candidate_id'], 'SNAPSHOT_CANDIDATE_MISMATCH')
        _require(round(float(_number(snapshot.get('futures'), 'SIGNAL_REFERENCE_MISMATCH')),4) ==
                 float(_number(paper.get('reference_futures_price'), 'SIGNAL_REFERENCE_MISMATCH')), 'SIGNAL_REFERENCE_MISMATCH')
        config = quality_config or FeatureEngineConfig()
        quality, stamps = snapshot.get('data_quality') or {}, snapshot.get('source_timestamps_ms') or {}
        for name, age in (('book',config.max_book_age_ms),('flow',config.max_flow_age_ms),('liquidity',config.max_liquidity_age_ms)):
            _require((quality.get('source_status') or {}).get(name) == 'FRESH', 'SOURCE_NOT_FRESH:'+name)
            _fresh(stamps.get(name), ts, age, 'SOURCE_TIMESTAMP_INVALID:'+name)
        _require(snapshot.get('spread_status') == quality.get('spread_status') == 'NORMAL' and
                 quality.get('book_crossed') is False, 'QUOTE_QUALITY_INVALID')
        bid = _number(snapshot.get('best_bid'), 'BID_UNAVAILABLE')
        ask = _number(snapshot.get('best_ask'), 'ASK_UNAVAILABLE')
        _require(bid < ask, 'BOOK_LOCKED_OR_CROSSED')
        entry = _round(ask if sign == 1 else bid, tick, sign == 1)
        invalidation = _number(paper.get('structural_invalidation_reference'), 'STRUCTURAL_STOP_UNAVAILABLE')
        _require(sign*(entry-invalidation) > 0, 'INVALID_STOP_GEOMETRY')
        stop = _round(invalidation, tick, sign == -1)
        _require(stop > 0 and sign*(entry-stop) > 0, 'INVALID_STOP_GEOMETRY')
        amt, major = snapshot.get('amt_5m') or {}, snapshot.get('major_liquidity') or {}
        _require(amt.get('available') is True and amt.get('status') == 'AVAILABLE' and
                 amt.get('session_coverage') == 'OPEN_ANCHORED' and amt.get('session_date') == day.isoformat(), 'AMT_CONTEXT_UNAVAILABLE')
        _fresh(amt.get('timestamp_ms'), ts, config.max_amt_context_age_ms, 'AMT_CONTEXT_NOT_CAUSAL_OR_FRESH')
        _require(major.get('available') is True and major.get('status') == 'AVAILABLE' and
                 (major.get('data_quality') or {}).get('source_complete') is True and
                 major.get('setup_candidates_complete') is True and not
                 {'INCOMPLETE_LIQUIDITY_SOURCE','SETUP_CANDIDATES_TRUNCATED'}.intersection((major.get('data_quality') or {}).get('flags') or []), 'MAJOR_OBJECTIVES_INCOMPLETE')
        _fresh(major.get('timestamp_ms'), ts, SetupConfig().max_major_age_ms, 'MAJOR_CONTEXT_NOT_CAUSAL_OR_FRESH')
        regions = major.get('setup_candidate_regions')
        _require(isinstance(regions, list) and len(regions) <= SetupConfig().max_regions_considered, 'MAJOR_OBJECTIVES_INCOMPLETE')
        pool, omissions = [], []

        def objective(price, source, field, context_ts, session, **extra):
            value = _number(price, 'OBJECTIVE_PRICE_INVALID:'+source+':'+field)
            pool.append(dict(price=value, source=source, field=field, context_timestamp_ms=context_ts,
                             session_date=session, **extra))

        for field in ('vpoc','vah','val'):
            objective(amt.get(field), 'developing_amt', field, amt['timestamp_ms'], day.isoformat())
        _require(Decimal(str(amt['val'])) <= Decimal(str(amt['vpoc'])) <= Decimal(str(amt['vah'])), 'AMT_VALUE_GEOMETRY_INVALID')
        if amt.get('ib_available') is True:
            for field in ('ib_high','ib_low'):
                objective(amt.get(field), 'developing_amt', field, amt['timestamp_ms'], day.isoformat())
            _require(Decimal(str(amt['ib_low'])) <= Decimal(str(amt['ib_high'])), 'IB_GEOMETRY_INVALID')
        else:
            omissions.append('IB_UNAVAILABLE')
        previous = amt.get('previous_session') or {}
        if amt.get('previous_session_usable') is True:
            try:
                prior_day = _day(previous.get('session_date'))
            except (ValueError,TypeError):
                raise ValueError('PREVIOUS_SESSION_INVALID') from None
            _require(previous.get('coverage_status') == 'COMPLETE' and prior_day < day, 'PREVIOUS_SESSION_INVALID')
            try:
                identity = _identity(previous.get('contract_identity') or {})
            except (ValueError,TypeError,AttributeError):
                identity = None
            if identity != _identity(contract):
                omissions.append('PREVIOUS_CONTRACT_UNVERIFIED')
            else:
                _require(_number(previous.get('val'),'PREVIOUS_VALUE_GEOMETRY_INVALID') <=
                         _number(previous.get('vpoc'),'PREVIOUS_VALUE_GEOMETRY_INVALID') <=
                         _number(previous.get('vah'),'PREVIOUS_VALUE_GEOMETRY_INVALID') and
                         _number(previous.get('session_low'),'PREVIOUS_VALUE_GEOMETRY_INVALID') <=
                         _number(previous.get('session_close'),'PREVIOUS_VALUE_GEOMETRY_INVALID') <=
                         _number(previous.get('session_high'),'PREVIOUS_VALUE_GEOMETRY_INVALID'), 'PREVIOUS_VALUE_GEOMETRY_INVALID')
                for field in ('vpoc','vah','val','session_high','session_low','session_close'):
                    objective(previous.get(field), 'previous_amt', field, amt['timestamp_ms'], previous['session_date'], contract_identity=deepcopy(identity))
        else:
            omissions.append('PREVIOUS_SESSION_UNUSABLE')
        for region in regions:
            _require(isinstance(region, Mapping) and region.get('major_candidate') is True and
                     region.get('side') in ('BID','ASK') and type(region.get('region_id')) is int and region['region_id'] > 0, 'MAJOR_REGION_INVALID')
            low = _number(region.get('lower_price'), 'MAJOR_REGION_INVALID')
            high = _number(region.get('upper_price'), 'MAJOR_REGION_INVALID')
            _require(low <= high, 'MAJOR_REGION_INVALID')
            if region['side'] == ('ASK' if sign == 1 else 'BID'):
                _require(not low <= entry <= high, 'OPPOSING_REGION_OVERLAPS_ENTRY')
                objective(low if sign == 1 else high, 'opposing_major', 'near_edge', major['timestamp_ms'],
                          day.isoformat(), region_id=region['region_id'], lower_price=_text(low), upper_price=_text(high))
        grouped = {}
        for item in pool:
            if sign*(item['price']-entry) <= 0:
                continue
            target = _round(item['price'], tick, sign == -1)-sign*tick
            _require(target > 0 and sign*(target-entry) > 0, 'OBJECTIVE_TOO_CLOSE_AFTER_ROUNDING')
            provenance = dict(item, price=_text(item['price']))
            grouped.setdefault(target, []).append(provenance)
        prices = sorted(grouped, reverse=sign == -1)
        _require(len(prices) >= 2, 'INSUFFICIENT_STRUCTURAL_OBJECTIVES')
        targets = prices[:2]
        risk = sign*(entry-stop)
        target_rows = [dict(label='TP'+str(i+1), price=_text(price), reward_points=_text(sign*(price-entry)),
            reward_to_risk=_text(sign*(price-entry)/risk),
            sources=sorted(grouped[price], key=lambda p:(p['source'],p['field'],p.get('region_id',0)))) for i,price in enumerate(targets)]
        try:
            net = _net(reviewed_cost_policy, entry, stop, targets, sign, tick, units, ts, day)
        except (ValueError, TypeError, KeyError, InvalidOperation, OverflowError, OSError) as exc:
            net = dict(status='COST_MODEL_UNAVAILABLE', reason=str(exc) if isinstance(exc,ValueError) else 'COST_POLICY_INVALID', tranches=None)
        out.update(status='PROVISIONAL_PLAN', plan=dict(contract=contract, side=paper['hypothetical_side'],
            entry_reference=dict(kind='PROVISIONAL_QUOTE_REFERENCE', price=_text(entry), best_bid=_text(bid), best_ask=_text(ask), observed_at_ms=stamps['book'], fill=None),
            stop=dict(price=_text(stop), structural_reference=_text(invalidation)),
            targets=target_rows, gross_risk_points=_text(risk), tranche_lots=list(tranche_lots),
            tranche_units=units, omissions=omissions, cost_model=net,
            quality_limits_ms=dict(book=config.max_book_age_ms,flow=config.max_flow_age_ms,liquidity=config.max_liquidity_age_ms,amt=config.max_amt_context_age_ms,major=SetupConfig().max_major_age_ms),
            interpretation='Signal-time geometry only; not a fill, executable liquidity or qualified trade'))
    except (ValueError, TypeError, KeyError, AttributeError, InvalidOperation, OverflowError, OSError) as exc:
        out['reasons'] = [str(exc) if isinstance(exc,ValueError) else 'INVALID_CALCULATION_INPUT']
    return out


def calculate_paper_plan(verified_contract, signal_context, snapshot, *,
                         reviewed_cost_policy=None, tranche_lots=(1, 1), quality_config=None):
    """Pure signal-time geometry; fixed decimal context, no fill or engine mutation.

    A VERIFIED PR #22 result and original PAPER_SIGNAL are required. Costs
    remain explicitly unavailable unless the caller supplies a reviewed policy.
    """
    with localcontext(Context(prec=50)):
        return _calculate_paper_plan(verified_contract, signal_context, snapshot,
            reviewed_cost_policy=reviewed_cost_policy, tranche_lots=tranche_lots,
            quality_config=quality_config)
