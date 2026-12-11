"""Offline conditional scenarios, never guaranteed maker labels or features.

Conservative emits no resolutions. Isolated admits equal single candidates;
balanced also admits ambiguous balanced groups confined to one native frame,
price and side. Runtime additionally requires the entire frame to be explained
and its historical endpoint to equal FIFO volume removal. Other cases censor.
Matched flow is assumed to act at the native frame high-water time. This is a
declared counterfactual ordering assumption, not recovered exchange order flow.
"""
from research.attribution import candidate_components
from research.execution import decimal, exact

MODES = ('conservative', 'isolated_candidate', 'balanced_candidate')


@exact
def native_reductions(history, *, epoch, max_events=100_000):
    """Extract exact offline candidates from one already-native-validated epoch."""
    if not isinstance(epoch, str) or not epoch or type(max_events) is not int or max_events <= 0:
        raise ValueError('Explicit coverage epoch and reduction budget required')
    result = []
    segment = None
    for item in history:
        if segment is None:segment = item['segment']
        if item['segment'] != segment:raise ValueError('Independent reduction epochs required')
        if not item.get('active_data_indices'):continue
        for change in item['changes']:
            old, new = change['before'], change['after']
            if old is None:continue
            same_level = new is not None and new[0] == old[0] and decimal(new[2]) == decimal(old[2])
            quantity = decimal(old[3])-(decimal(new[3]) if same_level else 0)
            if quantity <= 0:continue
            if len(result) >= max_events:raise ValueError('Reduction extraction budget reached')
            row = dict(id=item['event_id']+':'+change['id'], frame_id=item['event_id'],
                order_id=change['id'], epoch=epoch, symbol=item['native']['symbol'],
                side=old[0], price=old[2], quantity=str(quantity),
                exchange_ns=item['native']['exchange_ns'])
            if change['removal_reason'] == 'depth_exit':row['excluded_reason'] = 'depth_exit'
            elif change['multiple_wire_edits']:row['excluded_reason'] = 'multiple_wire_edits'
            result.append(row)
    return result


@exact
def frame_scenarios(reductions, trades, tolerance_ns, *, mode, max_events=100_000,
                    max_edges=500_000):
    if mode not in MODES:raise ValueError('Explicit supported attribution scenario required')
    graph = candidate_components(reductions, trades, tolerance_ns,
                                 max_events=max_events, max_edges=max_edges)
    result = {}
    used = set()
    if mode == 'conservative':return result
    allowed = {'isolated_equal_candidate'}
    if mode == 'balanced_candidate':allowed.add('balanced_ambiguous_component')
    for component in graph['components']:
        if component['classification'] not in allowed:continue
        rs = [reductions[i] for i in component['reduction_indices']]
        ts = [trades[i] for i in component['trade_indices']]
        frames = {r['frame_id'] for r in rs}
        if len(frames) != 1:continue
        if len({(r['epoch'], r['symbol'], r['side'], decimal(r['price'])) for r in rs}) != 1:continue
        frame_id = next(iter(frames))
        entry = result.setdefault(frame_id, {'scenario': mode, 'tolerance_ns': tolerance_ns,
            'time_policy': 'native_frame_high_water_not_original_trade_time',
            'executions': [], 'reductions': []})
        for trade in ts:
            identity = (trade['epoch'], trade['symbol'], trade['id'])
            if identity in used:raise ValueError('Scenario attempted to reuse trade volume')
            used.add(identity)
            entry['executions'].append(dict(event_id='scenario:'+':'.join(identity),
                side=trade['side'], price=trade['price'], quantity=trade['quantity']))
        entry['reductions'].extend(dict(order_id=r['order_id'], side=r['side'],
                                       price=r['price'], quantity=r['quantity']) for r in rs)
    return result
