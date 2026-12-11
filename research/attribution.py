"""Offline L3/trade candidate graph; never ground-truth execution labels.

A balanced component is only consistent with an execution explanation. Cancellations,
hidden liquidity and absent resting-maker IDs leave a zero lower execution bound.
The output intentionally cannot be passed directly to Simulator.schedule('trade').
"""
from bisect import bisect_left, bisect_right
from collections import defaultdict
from decimal import Decimal

from research.execution import decimal, exact


def _check(events, kind):
    seen = set()
    for event in events:
        identity = event['epoch'], event['symbol'], event['id']
        if identity in seen:
            raise ValueError(f'Duplicate {kind} identity; volume cannot be reused')
        seen.add(identity)
        if (any(not isinstance(event[k], str) or not event[k] for k in ('epoch', 'symbol', 'id'))
                or event['side'] not in ('buy', 'sell')
                or type(event['exchange_ns']) is not int or event['exchange_ns'] < 0
                or min(decimal(event['price']), decimal(event['quantity'])) <= 0):
            raise ValueError('Invalid exact attribution event')
        if kind == 'trade' and (type(event['available_ns']) is not int or event['available_ns'] < event['exchange_ns']):
            raise ValueError('Trade-frame availability must be causal and explicit')


@exact
def candidate_components(reductions, trades, tolerance_ns, *, max_events=100_000, max_edges=500_000):
    """Explicit epoch binds one continuous L3/trade coverage intersection.

    Reduction side is resting side; trade side is taker side. Caller must construct
    epochs from validated coverage, not assume generation numbers agree across feeds.
    Trade available_ns is preserved for later causal observations, never substituted
    for its exchange timestamp in this offline candidate matching.
    """
    if (type(tolerance_ns) is not int or tolerance_ns < 0 or type(max_events) is not int
            or type(max_edges) is not int or min(max_events, max_edges) <= 0
            or len(reductions)+len(trades) > max_events):
        raise ValueError('Invalid attribution window or resource budget')
    _check(reductions, 'reduction');_check(trades, 'trade')
    groups = defaultdict(list)
    for index, event in enumerate(reductions):
        if event.get('excluded_reason'):
            continue
        groups[(event['epoch'], event['symbol'], event['side'], decimal(event['price']))].append((event['exchange_ns'], index))
    for group in groups.values():group.sort()
    times = {key: [t for t, _ in group] for key, group in groups.items()}
    forward, reverse = {}, defaultdict(list)
    edge_count = 0
    for index, trade in enumerate(trades):
        side = 'sell' if trade['side'] == 'buy' else 'buy'
        key = trade['epoch'], trade['symbol'], side, decimal(trade['price'])
        group, stamps = groups.get(key, []), times.get(key, [])
        low, high = trade['exchange_ns']-tolerance_ns, trade['exchange_ns']+tolerance_ns
        candidates = [i for _, i in group[bisect_left(stamps, low):bisect_right(stamps, high)]]
        edge_count += len(candidates)
        if edge_count > max_edges:
            raise ValueError('Candidate graph edge budget reached; shrink the interval')
        forward[index] = candidates
        for reduction in candidates:reverse[reduction].append(index)
    components = [];visited = set()
    for initial in range(len(trades)):
        if initial in visited or not forward[initial]:continue
        pending=[initial];tset=set();rset=set()
        while pending:
            t = pending.pop()
            if t in tset:continue
            tset.add(t)
            for r in forward[t]:
                if r not in rset:
                    rset.add(r);pending.extend(reverse[r])
        visited.update(tset)
        quantity = sum((decimal(trades[i]['quantity']) for i in tset),Decimal(0))
        reduced = sum((decimal(reductions[i]['quantity']) for i in rset),Decimal(0))
        label = ('isolated_equal_candidate' if len(tset)==len(rset)==1 and quantity==reduced
                 else 'balanced_ambiguous_component' if quantity==reduced else 'unbalanced_component')
        components.append({'classification':label,'trade_indices':sorted(tset),'reduction_indices':sorted(rset),
                           'trade_quantity':str(quantity),'reduction_quantity':str(reduced),
                           'executed_quantity_lower_bound':'0',
                           'executed_quantity_upper_bound':str(min(quantity,reduced)),
                           'latest_trade_frame_available_ns':max(trades[t]['available_ns'] for t in tset),
                           'edges':[[t,r] for t in sorted(tset) for r in forward[t]]})
    return {'schema_version':1,'kind':'offline_candidate_graph_not_execution_labels',
            'tolerance_ns':tolerance_ns,'components':components,'candidate_edges':edge_count,
            'unmatched_trade_indices':[i for i in range(len(trades)) if not forward[i]],
            'unmatched_reduction_indices':[i for i in range(len(reductions)) if i not in reverse and not reductions[i].get('excluded_reason')],
            'excluded_reductions':{str(i):r['excluded_reason'] for i,r in enumerate(reductions) if r.get('excluded_reason')},
            'assumptions':['Caller-proven continuous coverage epoch per source and feed pair.',
                           'Candidate proximity and balanced volume do not identify resting makers.',
                           'No output event is a causal strategy feature or a guaranteed fill.']}
