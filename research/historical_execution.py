"""Native-history bridge with conservative default and conditional FIFO scenarios.

Policy v1: bounded orders assume no market impact until the shadow diverges.
Unknown reductions censor every exposed order. Public trades are observations,
never a second execution stream. An aggressive fill consumes shadow liquidity
once; a later native frame detecting that divergence censors subsequent outcomes.
This intentionally supplies no positive historical passive-fill labels.
Optional offline resolutions admit conditional scenario fills only after their
whole-frame FIFO consistency check; they never establish resting-maker identity.
"""
from research.execution import decimal, exact
from research.market_replay import MarketReplay


class HistoricalExecution:
    def __init__(self, history, simulator, clock, *, stream, freshness_ns,
                 warmup_ns, end_ns, max_depth_fraction='0.01', trades=None,
                 frame_resolutions=None, **replay_options):
        if (simulator.clock is not clock or simulator.now != 0 or simulator.events
                or simulator.orders or simulator.external):
            raise ValueError('Fresh simulator and shared latency clock required')
        if (any(type(n) is not int or n < 0 for n in (freshness_ns, warmup_ns, end_ns))
                or freshness_ns == 0):
            raise ValueError('Explicit freshness, warmup and epoch end required')
        fraction = decimal(max_depth_fraction)
        if not 0 < fraction <= 1:
            raise ValueError('Small-order depth fraction must be in (0, 1]')
        self.sim = simulator;self.clock = clock
        if trades is not None and (trades.clock is not clock or trades.now != 0 or not trades.accepted):
            raise ValueError('Accepted fresh trade playback on shared clock required')
        self.trades = trades
        import copy
        self.resolutions = copy.deepcopy(frame_resolutions or {})
        if not isinstance(self.resolutions, dict) or len(self.resolutions) > simulator.max_events:
            raise ValueError('Bounded offline frame resolutions required')
        used = set()
        from research.attribution_scenarios import MODES
        for resolution in self.resolutions.values():
            if resolution['scenario'] not in MODES[1:]:
                raise ValueError('Named conditional attribution scenario required')
            for event in resolution['executions']:
                if event['event_id'] in used or len(used) >= simulator.max_events:
                    raise ValueError('Duplicate/oversized resolved trade volume')
                used.add(event['event_id'])
                if event['side'] not in ('buy', 'sell') or min(decimal(event['price']), decimal(event['quantity'])) <= 0:
                    raise ValueError('Invalid conditional execution event')
        self.replay = MarketReplay(history, clock, stream=stream, **replay_options)
        symbols = {e[4]['native']['symbol'] for e in self.replay.events if e[3] == 'truth'}
        if len(symbols) != 1:
            raise ValueError('One native instrument per execution epoch required')
        self.symbol = next(iter(symbols))
        for scenario in (simulator.instrument_rules, simulator.fee_scenario):
            if scenario is not None and scenario.symbol != self.symbol:
                raise ValueError('Native instrument differs from execution scenario')
        if trades is not None:
            for event in trades.events:
                notice = event[2]
                if any(t['symbol'] != self.symbol for t in notice['active_trades']+notice['warmup_trades']):
                    raise ValueError('Trade observations differ from native instrument')
        identities = {e[4].get('event_id') for e in self.replay.events if e[3] == 'truth'}
        if self.resolutions.keys()-identities:
            raise ValueError('Offline resolution references absent native frames')
        if any(e[0] > end_ns for e in self.replay.events if e[3] == 'truth'):
            raise ValueError('Epoch end precedes historical truth')
        self.freshness_ns = freshness_ns;self.warmup_ns = warmup_ns
        self.end_ns = end_ns;self.fraction = fraction
        self.last_observation = self.first_observation = None
        self.previous = None;self.ended = False
        self.last_market = None
        self.sim.strategy_fresh = False

    def configuration(self):
        import copy
        return {'schema_version': 1, 'symbol': self.symbol,
                'policy': ('conditional_fifo_censor_on_divergence_v1' if self.resolutions
                                              else 'strict_censor_on_unknown_or_shadow_divergence_v1'),
                'freshness_ns': self.freshness_ns, 'warmup_ns': self.warmup_ns,
                'end_ns': self.end_ns, 'max_depth_fraction': str(self.fraction),
                'passive_execution_lower_bound': '0',
                'offline_frame_resolutions': copy.deepcopy(self.resolutions),
                'trade_policy': 'observations_only_separate_offline_conditional_scenarios',
                'impact_assumption': 'small_order_no_impact_until_divergence_then_censor',
                'boundary_policy': 'censor_exposure_no_liquidation_no_future_price',
                'simulator': self.sim.configuration(), 'latency': self.clock.manifest()}

    def _exposed(self):
        return any(o.status in self.sim.LIVE for o in self.sim.orders.values())

    def _shadow_rows(self):
        return {entry.id: (side, price, entry.quantity, entry.priority_ns)
                for side, levels in self.sim.book.items() for price, queue in levels.items()
                for entry in queue if not entry.ours}

    @staticmethod
    def _rows(projection):
        return {r[1]: (r[0], decimal(r[2]), decimal(r[3]), r[4]) for r in projection}

    @exact
    def _truth(self, item, book):
        sim = self.sim;frame = item['native'];projection = book.projection()
        if self.previous is None:
            sim.seed_book([dict(id=r[1], side=r[0], price=r[2], quantity=r[3], priority_ns=r[4])
                           for r in projection])
        elif sim.market_valid:
            before = self._rows(self.previous);after = self._rows(projection)
            if self._shadow_rows() != before:
                # Never replenish liquidity consumed by our counterfactual orders.
                sim._gap('historical_shadow_divergence')
                sim.account_certain = False
            elif frame['kind'] == 'snapshot':
                sim._gap('native_snapshot_reset')
            else:
                changed = [(identity, old, after.get(identity)) for identity, old in before.items()
                           if old != after.get(identity)]
                from collections import Counter
                repeated = any(n > 1 for n in Counter(e['id'] for e in frame['edits']).values())
                unknown = repeated or any(new is None or old[:2] != new[:2] or new[2] < old[2]
                                         for _, old, new in changed)
                resolution = self.resolutions.get(item['event_id'])
                applied = False
                if resolution is not None and self._resolved_frame(before, after, frame, resolution):
                    applied = True
                    sim._record('conditional_resolution_applied', event_id=item['event_id'],
                                scenario=resolution['scenario'])
                    for event in resolution['executions']:
                        sim._trade(**event)
                    if self._shadow_rows() != after:
                        # Diverted historical volume cannot be spent again or reset.
                        sim._gap('conditional_execution_shadow_divergence')
                        sim.account_certain = False
                elif unknown and self._exposed():
                    # Includes depth loss: never interpret a disappearance as execution.
                    sim._gap('unresolved_native_reduction_or_depth_exit')
                else:
                    # Without exposed orders, endpoint replacement makes no fill claim.
                    # With exposure, only adds/increases/renewals reach this path.
                    for identity, old, new in changed:
                        sim._cancel_external(identity)
                    for row in projection:
                        if row[1] not in before or before[row[1]] != after[row[1]]:
                            sim._add_external(id=row[1], side=row[0], price=row[2],
                                              quantity=row[3], priority_ns=row[4])
                if resolution is not None and not applied:
                    sim._record('conditional_resolution_not_applied', event_id=item['event_id'],
                                scenario=resolution['scenario'])
        self.previous = projection

    @exact
    def _resolved_frame(self, before, after, frame, resolution):
        """Prove this declared scenario explains the whole historical endpoint.

        This verifies software consistency of a FIFO assumption, not maker identity.
        It does not expose matching results or later trade frames to the strategy.
        """
        if any(e['reason'] == 'depth_exit' for e in frame['removed']):return False
        from collections import Counter
        if any(n > 1 for n in Counter(e['id'] for e in frame['edits']).values()):return False
        if after.keys()-before.keys():return False
        actual = {}
        for identity, old in before.items():
            new = after.get(identity)
            if new is not None and (new[:2] != old[:2] or new[3] != old[3] or new[2] > old[2]):return False
            quantity = old[2]-(new[2] if new else 0)
            if quantity:actual[identity] = (old[0], old[1], quantity)
        declared = {}
        for r in resolution['reductions']:
            if r['order_id'] in declared:return False
            declared[r['order_id']] = (r['side'], decimal(r['price']), decimal(r['quantity']))
        if not actual or actual != declared:return False
        # Native projection retains price-time queue rank in its list ordering.
        remaining = {identity: old[2] for identity, old in before.items()}
        for event in resolution['executions']:
            quantity = decimal(event['quantity']);price = decimal(event['price'])
            side = 'sell' if event['side'] == 'buy' else 'buy'
            for row in self.previous:
                identity = row[1]
                if row[0] != side or decimal(row[2]) != price:continue
                amount = min(quantity, remaining[identity])
                quantity -= amount;remaining[identity] -= amount
            if quantity:return False
        return all(remaining[i] == (after[i][2] if i in after else 0) for i in before)

    def _fresh(self, at):
        self.sim.strategy_fresh = (self.last_observation is not None
            and at-self.last_observation <= self.freshness_ns
            and at-self.first_observation >= self.warmup_ns
            and at < self.end_ns)

    @exact
    def _delivery(self, notice, projection, strategy):
        # Exchange high-water time prevents a regressing feed stamp renewing freshness.
        stamp = notice['exchange_ns']
        self.last_observation = max(stamp, self.last_observation or 0)
        if self.first_observation is None:self.first_observation = notice['received_ns']
        self.last_market = notice
        self._fresh(self.sim.now)
        self._strategy(strategy, projection, 'book', None)

    @exact
    def _strategy(self, strategy, projection, observation_kind, trades):
        if strategy is None:return
        state = {'market': self.last_market, 'trades': trades,
                 'observation_kind': observation_kind,
                 'book': projection, 'fresh': self.sim.strategy_fresh,
                 'account': {'cash': str(self.sim.client_cash),
                             'inventory': str(self.sim.client_inventory),
                             'reserved': tuple(map(str, self.sim.client_reserved()))},
                 'reports': [dict(r) for r in self.sim.notifications]}
        import copy
        actions = strategy(copy.deepcopy(state)) or []
        if not isinstance(actions, (tuple, list)) or len(actions) > self.sim.max_orders:
            raise ValueError('Bounded strategy action list required')
        for action in actions:
            if action['kind'] == 'cancel':
                self.clock.enqueue_cancel(self.sim, action['id'])
            elif action['kind'] == 'submit':
                if not self.sim.strategy_fresh:
                    self.sim._record('strategy_risk_rejection',order_id=action['id'],reason='freshness_or_warmup')
                    self.sim._notify({'order_id':action['id'],'kind_report':'client_risk_rejection',
                                      'exchange_ns':None,'reason':'freshness_or_warmup'})
                    continue
                # Size gate uses delivered liquidity only; acceptance risk is rechecked.
                side = action['side'];price = decimal(action['price'])
                relevant = [decimal(r[3]) for r in projection
                            if (r[0] == side and decimal(r[2]) == price)
                            or (r[0] != side and (decimal(r[2]) <= price if side == 'buy'
                                                else decimal(r[2]) >= price))]
                if decimal(action['quantity']) > sum(relevant)*self.fraction:
                    raise ValueError('Declared small-order depth fraction exceeded')
                if 'decision_valid_until_ns' in action:
                    raise ValueError('Decision expiry is set by the causal driver')
                self.clock.enqueue_order(self.sim,
                    decision_valid_until_ns=min(self.end_ns-1,self.last_observation+self.freshness_ns),
                    **{k:v for k,v in action.items() if k != 'kind'})
            else:raise ValueError('Unknown strategy action')

    def advance(self, until, strategy=None):
        if self.ended or type(until) is not int or not self.sim.now <= until <= self.end_ns:
            raise ValueError('Invalid execution epoch time')
        try:
            while True:
                market_at = self.replay.events[0][0] if self.replay.events else self.end_ns+1
                sim_at = self.sim.events[0][0] if self.sim.events else self.end_ns+1
                trade_at = self.trades.events[0][0] if self.trades is not None and self.trades.events else self.end_ns+1
                at = min(market_at, sim_at, trade_at)
                if at > until:break
                self._fresh(at)
                # Native truth first, kernel actions/reports second, observations third.
                self.sim.now = at
                if market_at == at:
                    import heapq
                    deliveries = []
                    while self.replay.events and self.replay.events[0][0] == at:
                        event = heapq.heappop(self.replay.events)
                        if event[3] == 'delivery':
                            deliveries.append(event)
                        else:
                            item = event[4]
                            book = self.replay.truth
                            frame = item['native']
                            if book.generation is None:
                                book.generation = frame['generation']
                            book.apply(frame)
                            self._truth(item, book)
                    self.sim.advance(at)
                    for event in deliveries:
                        heapq.heappush(self.replay.events,event)
                    self.replay.advance(at, lambda n,b:self._delivery(n,b,strategy))
                else:self.sim.advance(at)
                if trade_at == at:
                    # Declared equal-time tie: L3 delivery precedes trade delivery.
                    self.trades.advance(at, lambda n:self._strategy(
                        strategy, self.replay.view.projection(), 'trades', n))
            self.sim.advance(until);self.replay.now=until;self._fresh(until)
            if until == self.end_ns:
                self.sim._gap('execution_epoch_end');self.sim.strategy_fresh=False;self.ended=True
        except Exception:
            self.sim._gap('historical_driver_failure');self.sim.strategy_fresh=False
            self.ended=True
            raise

    def run(self, strategy=None):
        self.advance(self.end_ns, strategy)
        return self.configuration()
