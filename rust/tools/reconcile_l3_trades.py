#!/usr/bin/env python3
"""Offline candidate attribution, not ground-truth fills or causal features.

Input reductions must come from the CRC-validating l3_reductions example.
Exact decimals, one-use capacities and explicit ambiguity prevent forced labels.
"""
import argparse
from bisect import bisect_left, bisect_right
from collections import defaultdict
from decimal import Decimal, localcontext
import json
from pathlib import Path

from replay_catalog import timestamp_ns
from replay_dataset import rows


def match(reductions, trades, tolerance_ns, shift_ns=0):
    # Rust wire decimals have at most 29 significant digits. The experiment's
    # bounded event counts need additional accumulation digits beyond default 28.
    with localcontext() as context:
        context.prec = 80
        return _match(reductions, trades, tolerance_ns, shift_ns)


def _match(reductions, trades, tolerance_ns, shift_ns):
    if tolerance_ns < 0:
        raise ValueError('Negative matching window')
    groups = defaultdict(list)
    for index, reduction in enumerate(reductions):
        quantity = Decimal(reduction['qty'])
        if not quantity.is_finite() or quantity <= 0:
            raise ValueError('Invalid reduction quantity')
        key = (reduction['symbol'], reduction['side'], Decimal(reduction['price']))
        groups[key].append((reduction['exchange_ns'], index))
    for group in groups.values():
        group.sort()
    times = {key: [t for t, _ in group] for key, group in groups.items()}
    candidates = []
    degrees = defaultdict(int)
    edges = 0
    for trade in trades:
        if trade['side'] not in ('buy', 'sell') or Decimal(trade['qty']) <= 0:
            raise ValueError('Invalid trade side/quantity')
        key = (trade['symbol'], 'ask' if trade['side'] == 'buy' else 'bid', Decimal(trade['price']))
        t = trade['exchange_ns'] + shift_ns
        stamps = times.get(key, [])
        group = groups.get(key, [])
        selected = [index for _, index in group[bisect_left(stamps, t-tolerance_ns):bisect_right(stamps, t+tolerance_ns)]]
        edges += len(selected)
        if edges > 2_000_000:
            raise ValueError('Candidate edge budget reached; use a smaller window')
        candidates.append(selected)
        for index in selected:
            degrees[index] += 1
    remaining = [Decimal(r['qty']) for r in reductions]
    # Connected candidate groups handle one-to-many/many-to-one quantities.
    # Balanced volume identifies a consistent group, not resting-order identity.
    reverse = defaultdict(list)
    for t, options in enumerate(candidates):
        for r in options:
            reverse[r].append(t)
    visited = set()
    balanced = Decimal(0)
    balanced_groups = 0
    for initial in range(len(trades)):
        if initial in visited or not candidates[initial]:
            continue
        pending, trade_group, reduction_group = [initial], set(), set()
        while pending:
            t = pending.pop()
            if t in trade_group:
                continue
            trade_group.add(t)
            for r in candidates[t]:
                if r not in reduction_group:
                    reduction_group.add(r)
                    pending.extend(reverse[r])
        visited.update(trade_group)
        traded = sum((Decimal(trades[t]['qty']) for t in trade_group), Decimal(0))
        reduced = sum((Decimal(reductions[r]['qty']) for r in reduction_group), Decimal(0))
        if traded == reduced:
            balanced += traded
            balanced_groups += 1
    explained = unique = total = Decimal(0)
    unmatched = ambiguous = 0
    residuals = []
    for trade_index in sorted(range(len(trades)), key=lambda i: (trades[i]['exchange_ns'], i)):
        trade = trades[trade_index]
        quantity = Decimal(trade['qty'])
        if not quantity.is_finite():
            raise ValueError('Nonfinite trade')
        total += quantity
        options = candidates[trade_index]
        if not options:
            unmatched += 1
        if len(options) == 1 and degrees[options[0]] == 1 and Decimal(reductions[options[0]]['qty']) == quantity:
            unique += quantity
            residuals.append(reductions[options[0]]['exchange_ns'] - (trade['exchange_ns']+shift_ns))
        elif options:
            ambiguous += 1
        # A feasible greedy allocation, NOT proof or a maximum-flow guarantee.
        # Never reuse trade volume or reduction capacity across allocations.
        for index in options:
            amount = min(quantity, remaining[index])
            explained += amount
            remaining[index] -= amount
            quantity -= amount
            if not quantity:
                break
    return {'trades': len(trades), 'reductions': len(reductions), 'trade_qty': str(total),
            'candidate_explained_qty': str(explained), 'isolated_equal_qty': str(unique),
            'trade_events_without_candidates': unmatched, 'ambiguous_trade_events': ambiguous,
            'unallocated_reduction_qty': str(sum(remaining, Decimal(0))),
            'isolated_timestamp_residual_ns': {'count': len(residuals),
                'min': min(residuals) if residuals else None, 'max': max(residuals) if residuals else None},
            'candidate_explained_fraction': str(explained/total) if total else None,
            'isolated_equal_fraction': str(unique/total) if total else None,
            'balanced_component_qty': str(balanced), 'balanced_components': balanced_groups,
            'balanced_component_fraction': str(balanced/total) if total else None}


def experiment(reduction_path, trade_path, symbol, start_ns, development_ns=60*10**9,
               evaluation_ns=120*10**9, max_events=500_000):
    """Fixed development/evaluation windows, four tolerances, +5s control.

    These frozen rules test whether exact automatic attribution is supportable,
    not whether all unmatched visible reductions are cancellations.
    """
    end_ns = start_ns + development_ns + evaluation_ns
    reductions, coverage = [], defaultdict(lambda: {'snapshot': None, 'last': None})
    for _, _, row in rows(reduction_path):
        if row.get('symbol') != symbol:
            continue
        state = coverage[row['generation']]
        if row['kind'] == 'snapshot':
            state['snapshot'] = row['exchange_ns']
        if row['kind'] in ('book', 'snapshot'):
            state['last'] = row['exchange_ns']
        if row['kind'] == 'reduction' and start_ns <= row['exchange_ns'] < end_ns:
            reductions.append(row)
            if len(reductions) > max_events:
                raise ValueError('Reduction event budget reached')
    # Do not silently score a window across a disconnect/snapshot reset.
    covering = [(generation, state) for generation, state in coverage.items() if state['snapshot'] is not None
                and state['snapshot'] <= start_ns and state['last'] >= end_ns]
    if len(covering) != 1:
        raise ValueError('Experiment requires one continuous generation covering both windows')
    reductions = [r for r in reductions if r['generation'] == covering[0][0]]
    trades, ids = [], {}
    trade_coverage = defaultdict(lambda: {'first': None, 'last': None})
    for _, _, row in rows(trade_path):
        message = row.get('message', {})
        if message.get('channel') != 'trade' or message.get('type') != 'update':
            continue
        for event in message['data']:
            t = timestamp_ns(event['timestamp'])
            if event['symbol'] != symbol:
                continue
            observed = trade_coverage[row['generation']]
            observed['first'] = t if observed['first'] is None else min(observed['first'], t)
            observed['last'] = t if observed['last'] is None else max(observed['last'], t)
            if not start_ns <= t < end_ns:
                continue
            event = dict(event, exchange_ns=t)
            key = event['trade_id']
            if key in ids:
                if ids[key] != event:
                    raise ValueError('Conflicting trade ID')
                continue
            ids[key] = event
            trades.append(event)
            if len(trades) > max_events:
                raise ValueError('Trade event budget reached')
    trade_covering = [generation for generation, state in trade_coverage.items()
                      if state['first'] <= start_ns and state['last'] >= end_ns]
    if len(trade_covering) != 1:
        raise ValueError('Trade observations must bracket both windows in one connection generation')
    output = {'schema_version': 1, 'symbol': symbol,
        'hypothesis': 'L3 reductions plus public trades permit near-exact isolated candidate attribution.',
        'rejection_rule': 'Reject near-exact attribution if isolated equal-volume fraction < 0.99 or shifted-control candidate fraction > 0.05; passing is not identity proof.',
        'method': 'Symmetric exchange-time candidate windows; greedy one-use capacity allocation, not execution truth or maximum matching.',
        'limitations': ['Cancellation/amendment reductions can match trades accidentally.',
                       'Public trades have no resting-order identity.',
                       'Offline matching uses future observations and is not a causal strategy feature.',
                       'Trade channel continuity must also be certified by the dataset; quiet intervals alone do not prove coverage.'],
        'coverage': dict(coverage), 'trade_observation_bounds': dict(trade_coverage),
        'windows': {}}
    for name, a, b in [('development', start_ns, start_ns+development_ns),
                        ('evaluation', start_ns+development_ns, end_ns)]:
        report = {'start_ns': a, 'end_ns': b, 'comparisons': []}
        for tolerance in (0, 100_000, 1_000_000, 10_000_000):
            # Identical trade population for actual/control, shifted observations
            # remain within the same evaluation period, with edge tolerance.
            selected = [t for t in trades if a+tolerance <= t['exchange_ns'] < b-5*10**9-tolerance]
            changes = [r for r in reductions if a <= r['exchange_ns'] < b]
            actual = match(changes, selected, tolerance)
            control = match(changes, selected, tolerance, 5*10**9)
            rejected = (actual['isolated_equal_fraction'] is None
                        or Decimal(actual['isolated_equal_fraction']) < Decimal('0.99')
                        or Decimal(control['candidate_explained_fraction'] or 0) > Decimal('0.05'))
            report['comparisons'].append({'tolerance_ns': tolerance, 'actual': actual,
                'shifted_5s_control': control, 'reject_near_exact_attribution': rejected})
        output['windows'][name] = report
    return output


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--reductions', type=Path, required=True)
    parser.add_argument('--trades', type=Path, required=True)
    parser.add_argument('--symbol', default='BTC/USD')
    parser.add_argument('--start', required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    report = experiment(args.reductions, args.trades, args.symbol, timestamp_ns(args.start))
    with args.output.open('x') as output:
        json.dump(report, output, indent=2)
        output.write('\n')


if __name__ == '__main__':
    main()
