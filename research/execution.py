"""Deterministic single-instrument execution kernel for resolved market events.

This consumes explicit queue/execution/cancellation events, NOT raw L3 deletes.
An adapter must validate/reconcile captures before choosing those event types.
Historical replay assumes negligible impact; uncertain intervals are censored.
"""
from dataclasses import dataclass
from decimal import Decimal, localcontext
from functools import wraps
import heapq


def exact(method):
    @wraps(method)
    def wrapped(*args, **kwargs):
        with localcontext() as context:
            context.prec = 192
            return method(*args, **kwargs)
    return wrapped


def decimal(value):
    if isinstance(value, (float, bool)):
        raise ValueError('Use exact strings/Decimal, not floats')
    result = Decimal(value)
    if not result.is_finite() or len(result.as_tuple().digits) > 29 or abs(result.as_tuple().exponent) > 28:
        raise ValueError('Unsupported exact decimal')
    return result


@dataclass
class Order:
    id: str
    side: str
    price: Decimal
    quantity: Decimal
    remaining: Decimal
    status: str = 'pending'
    post_only: bool = False
    ioc: bool = False
    report_delay_ns: int = 0


@dataclass
class Resting:
    id: str
    quantity: Decimal
    ours: bool = False
    priority_ns: int = 0


class RiskRejection(ValueError):
    """Expected client-side risk rejection; no exchange order was sent."""


class Simulator:
    """Integer-ns scheduler, explicit fees, no leverage and cancel-new STP.

    Equal-time policy: market events, order acceptance, cancellation, delivery.
    Queue entries share historical flow; a trade's volume is consumed only once.
    Inspect `notifications` for strategy-visible reports, never `orders`/`ledger`
    (exchange-truth diagnostics). Market-data delivery is scheduled separately.
    """
    PRIORITY = {'add': 0, 'cancel_external': 0, 'scope_exit': 0, 'trade': 0, 'gap': 0,
                'accept': 1, 'cancel': 2, 'report': 3, 'market_delivery': 3,
                'client_submit': 4, 'client_cancel': 4}
    LIVE = {'pending', 'open', 'censored'}

    @exact
    def __init__(self, cash, inventory, maker_fee_bps, taker_fee_bps,
                 max_order_quantity, max_events=1_000_000, max_orders=10000, clock=None,
                 instrument_rules=None, fee_scenario=None):
        self.cash, self.inventory = decimal(cash), decimal(inventory)
        self.client_cash, self.client_inventory = self.cash, self.inventory
        self.maker_fee, self.taker_fee = decimal(maker_fee_bps)/10000, decimal(taker_fee_bps)/10000
        self.max_order_quantity = decimal(max_order_quantity)
        if min(self.cash, self.inventory) < 0 or self.max_order_quantity <= 0:
            raise ValueError('Invalid account/size limits')
        if max(abs(self.maker_fee), abs(self.taker_fee)) > 1:
            raise ValueError('Fee scenario outside supported bounds')
        # Import lazily: scenario definitions share this module's exact parser.
        from research.instruments import InstrumentRules, FeeScenario
        if instrument_rules is not None and not isinstance(instrument_rules, InstrumentRules):
            raise ValueError('Validated instrument rules scenario required')
        if fee_scenario is not None:
            if (not isinstance(fee_scenario, FeeScenario)
                    or decimal(fee_scenario.maker_bps) != decimal(maker_fee_bps)
                    or decimal(fee_scenario.taker_bps) != decimal(taker_fee_bps)):
                raise ValueError('Fee scenario differs from execution accounting')
            if instrument_rules is not None and (instrument_rules.venue, instrument_rules.symbol) != (fee_scenario.venue, fee_scenario.symbol):
                raise ValueError('Instrument and fee scenario identity mismatch')
        self.instrument_rules, self.fee_scenario = instrument_rules, fee_scenario
        self.max_events, self.max_orders = max_events, max_orders
        if min(max_events, max_orders) <= 0:
            raise ValueError('Positive resource limits required')
        self.now = 0
        self.events = []
        self.sequence = 0
        self.processed = 0
        self.orders = {}
        self.client_orders = {}
        self.client_seen_reports = {}
        self.client_fees = Decimal(0)
        self.book = {'buy': {}, 'sell': {}}
        self.external = {}
        self.market_ids = set()
        self.ledger = []
        self.notifications = []
        self.fees = Decimal(0)
        self.market_valid = False
        self.strategy_fresh = True
        self.account_certain = True
        self.clock = clock
        self.report_counts = {}

    def schedule(self, at, kind, **payload):
        if type(at) is not int or at < self.now or kind not in self.PRIORITY:
            raise ValueError('Invalid/past simulation event')
        if self.sequence >= self.max_events or len(self.events) >= self.max_events:
            raise ValueError('Event budget reached')
        self.sequence += 1
        heapq.heappush(self.events, (at, self.PRIORITY[kind], self.sequence, kind, payload))

    def _record(self, kind, **fields):
        if len(self.ledger) >= self.max_events:
            raise ValueError('Ledger budget reached')
        self.ledger.append(dict(time_ns=self.now, kind=kind, **fields))

    def _report(self, order, kind, **fields):
        key = (order.id, kind)
        count = self.report_counts.get(key, 0)
        self.report_counts[key] = count+1
        delay = order.report_delay_ns
        if self.clock is not None:
            delay = self.clock.sample('fill_in' if kind == 'fill' else 'ack_in',
                                      f'{order.id}:{kind}:{count}', self.now)
        self.schedule(self.now+delay, 'report', order_id=order.id, report_id=f'{order.id}:{kind}:{count}',
                      kind_report=kind, exchange_ns=self.now, **fields)

    @exact
    def seed_book(self, orders):
        if any(o.status in self.LIVE for o in self.orders.values()):
            raise ValueError('Cannot silently reset an exposed simulated account')
        self.market_valid = False
        self.book = {'buy': {}, 'sell': {}}
        self.external = {}
        for order in orders:
            self._add_external(**order)
        if (not self.book['buy'] or not self.book['sell']
                or max(self.book['buy']) >= min(self.book['sell'])):
            raise ValueError('Empty/crossed snapshot')
        self.market_valid = True

    def _add_external(self, id, side, price, quantity, priority_ns=None):
        price, quantity = decimal(price), decimal(quantity)
        if not isinstance(id, str) or not id or side not in self.book or min(price, quantity) <= 0 or id in self.external:
            raise ValueError('Invalid external order')
        if len(self.external) >= self.max_events:
            raise ValueError('External queue budget reached')
        opposite = 'sell' if side == 'buy' else 'buy'
        crossing = [entry for level, queue in self.book[opposite].items()
                    if (level <= price if side == 'buy' else level >= price) for entry in queue]
        if crossing:
            if any(not entry.ours for entry in crossing):
                raise ValueError('Resolved external event crosses historical resting liquidity')
            # The historical resting add would have interacted with our order,
            # which was absent historically. Do not invent a counterfactual fill.
            self._gap('counterfactual_crossing_external_add')
            return
        priority = self.now if priority_ns is None else priority_ns
        if type(priority) is not int or priority < 0 or priority > self.now:
            raise ValueError('Queue priority must use declared simulation-clock time')
        queue = self.book[side].setdefault(price, [])
        index = 0
        while index < len(queue) and queue[index].priority_ns <= priority:
            index += 1
        queue.insert(index, Resting(id, quantity, priority_ns=priority))
        self.external[id] = (side, price)

    @exact
    def reserved(self):
        cash = inventory = Decimal(0)
        rate = 1+max(Decimal(0), self.maker_fee, self.taker_fee)
        for order in self.orders.values():
            if order.status in self.LIVE:
                if order.side == 'buy':
                    cash += order.remaining*order.price*rate
                else:
                    inventory += order.remaining
        return cash, inventory

    @exact
    def client_reserved(self):
        """Keep unreported executions reserved even after a terminal ack."""
        cash = inventory = Decimal(0)
        rate = 1+max(Decimal(0), self.maker_fee, self.taker_fee)
        for id, known in self.client_orders.items():
            order = self.orders[id]
            quantity = order.quantity-known['filled']-known['cancelled']
            if quantity < 0:
                raise ValueError('Client reservation invariant failed')
            if order.side == 'buy':
                cash += quantity*order.price*rate
            else:
                inventory += quantity
        return cash, inventory

    @exact
    def send_order(self, id, side, price, quantity, outbound_ns, report_ns,
                   post_only=False, ioc=False, decision_valid_until_ns=None):
        price, quantity = decimal(price), decimal(quantity)
        if (not isinstance(id, str) or not id or side not in self.book or min(price, quantity) <= 0 or quantity > self.max_order_quantity
                or id in self.orders or len(self.orders) >= self.max_orders):
            raise ValueError('Invalid/duplicate order or size budget reached')
        if type(outbound_ns) is not int or type(report_ns) is not int or min(outbound_ns, report_ns) < 0:
            raise ValueError('Nonnegative integer delays required')
        if decision_valid_until_ns is not None:
            if type(decision_valid_until_ns) is not int or decision_valid_until_ns < 0:
                raise ValueError('Explicit nonnegative decision expiry required')
            if self.now > decision_valid_until_ns:
                raise RiskRejection('Decision expired before client submission')
        if self.instrument_rules is not None:
            from research.instruments import RuleViolation
            try:
                self.instrument_rules.validate(price, quantity)
            except RuleViolation as error:
                raise RiskRejection(str(error)) from error
        if not self.strategy_fresh or not self.account_certain or not self.market_valid:
            raise RiskRejection('New risk blocked by freshness/coverage/account uncertainty')
        reserved_cash, reserved_inventory = self.client_reserved()
        required = quantity*price*(1+max(Decimal(0), self.maker_fee, self.taker_fee))
        if ((side == 'buy' and self.client_cash-reserved_cash < required)
                or (side == 'sell' and self.client_inventory-reserved_inventory < quantity)):
            raise RiskRejection('Insufficient available funds/inventory')
        order = Order(id, side, price, quantity, quantity, post_only=post_only,
                      ioc=ioc, report_delay_ns=report_ns)
        self.orders[id] = order
        self.client_orders[id] = {'filled': Decimal(0), 'cancelled': Decimal(0)}
        self.schedule(self.now+outbound_ns, 'accept', id=id)
        self._record('submitted', order_id=id)

    @exact
    def configuration(self):
        return {'schema_version': 1,
                'instrument_rules': self.instrument_rules.manifest() if self.instrument_rules else None,
                'fee_scenario': self.fee_scenario.manifest() if self.fee_scenario else None,
                'maker_fee_bps': str(self.maker_fee*10000),
                'taker_fee_bps': str(self.taker_fee*10000),
                'max_order_quantity': str(self.max_order_quantity),
                'acceptance_scope': 'declared_rule_scenario' if self.instrument_rules else 'unfiltered_synthetic_kernel'}

    def send_cancel(self, id, outbound_ns):
        if id not in self.orders or type(outbound_ns) is not int or outbound_ns < 0:
            raise ValueError('Invalid cancel')
        self.schedule(self.now+outbound_ns, 'cancel', id=id)
        self._record('cancel_submitted', order_id=id)

    def _remove(self, order):
        queue = self.book[order.side].get(order.price, [])
        queue[:] = [entry for entry in queue if not (entry.ours and entry.id == order.id)]
        if not queue:
            self.book[order.side].pop(order.price, None)

    def _fill(self, order, quantity, price, maker):
        fee = quantity*price*(self.maker_fee if maker else self.taker_fee)
        order.remaining -= quantity
        if order.side == 'buy':
            self.cash -= quantity*price+fee
            self.inventory += quantity
        else:
            self.cash += quantity*price-fee
            self.inventory -= quantity
        self.fees += fee
        if order.remaining == 0:
            order.status = 'filled'
        self._record('fill', order_id=order.id, quantity=str(quantity), price=str(price), fee=str(fee), maker=maker)
        self._report(order, 'fill', quantity=str(quantity), price=str(price), fee=str(fee))
        if min(self.cash, self.inventory) < 0:
            raise ValueError('Accounting invariant failed')

    def _accept(self, order):
        if order.status != 'pending':
            return
        if not self.market_valid or not self.account_certain:
            order.status = 'censored'
            self.account_certain = False
            self._report(order, 'censored')
            return
        opposite = 'sell' if order.side == 'buy' else 'buy'
        prices = sorted(self.book[opposite], reverse=order.side == 'sell')
        eligible = [p for p in prices if (p <= order.price if order.side == 'buy' else p >= order.price)]
        if order.post_only and eligible:
            order.status = 'rejected'
            self._report(order, 'post_only_rejected')
            return
        stopped = False
        for price in eligible:
            queue = self.book[opposite][price]
            while queue and order.remaining:
                entry = queue[0]
                if entry.ours:
                    stopped = True  # explicit cancel-new self-trade policy
                    break
                amount = min(entry.quantity, order.remaining)
                entry.quantity -= amount
                self._fill(order, amount, price, maker=False)
                if entry.quantity == 0:
                    self.external.pop(entry.id)
                    queue.pop(0)
            if not queue:
                self.book[opposite].pop(price)
            if not order.remaining or stopped:
                break
        if order.remaining:
            if order.ioc or stopped:
                order.status = 'cancelled'
            else:
                order.status = 'open'
                self.book[order.side].setdefault(order.price, []).append(
                    Resting(order.id, order.remaining, True, self.now))
        self._report(order, 'accepted', remaining=str(order.remaining), status=order.status)

    def _trade(self, event_id, side, price, quantity, ambiguous=False):
        if event_id in self.market_ids:
            raise ValueError('Duplicate execution event; refusing reused volume')
        self.market_ids.add(event_id)
        if side not in ('buy', 'sell'):
            raise ValueError('Invalid taker side')
        price, quantity = decimal(price), decimal(quantity)
        if min(price, quantity) <= 0:
            raise ValueError('Invalid execution')
        if ambiguous or not self.market_valid:
            # Do not silently drop uncertain flow and then resume claiming exact fills.
            self._gap('ambiguous_execution' if ambiguous else 'missing_book')
            return
        opposite = 'sell' if side == 'buy' else 'buy'
        queue = self.book[opposite].get(price, [])
        while queue and quantity:
            entry = queue[0]
            amount = min(quantity, entry.quantity)
            entry.quantity -= amount
            quantity -= amount
            if entry.ours:
                self._fill(self.orders[entry.id], amount, price, maker=True)
            if entry.quantity == 0:
                if not entry.ours:
                    self.external.pop(entry.id)
                queue.pop(0)
        if not queue:
            self.book[opposite].pop(price, None)
        self._record('market_execution', event_id=event_id, unmodeled_qty=str(quantity))

    def _cancel_external(self, id, remaining='0', renew_priority=False):
        if id not in self.external:
            raise ValueError('Unknown external order; reconcile executions before applying cancels')
        remaining = decimal(remaining)
        side, price = self.external[id]
        queue = self.book[side][price]
        index = next(i for i, entry in enumerate(queue) if not entry.ours and entry.id == id)
        entry = queue[index]
        if remaining < 0 or (remaining > entry.quantity and not renew_priority):
            raise ValueError('Quantity increases require explicit priority renewal')
        entry.quantity = remaining
        if remaining == 0:
            queue.pop(index)
            self.external.pop(id)
        elif renew_priority:
            entry.priority_ns = self.now
            queue.append(queue.pop(index))
        if not queue:
            self.book[side].pop(price)

    def _gap(self, reason='capture_gap'):
        self.market_valid = False
        for order in self.orders.values():
            if order.status in self.LIVE:
                order.status = 'censored'
                self.account_certain = False
        self._record('censored_interval', reason=reason)

    def _notify(self, payload):
        if len(self.notifications) >= self.max_events:
            raise ValueError('Notification budget reached')
        self.notifications.append(dict(received_ns=self.now, **payload))

    def _receive_report(self, payload):
        identity = payload['report_id']
        if identity in self.client_seen_reports:
            if self.client_seen_reports[identity] != payload:
                raise ValueError('Conflicting execution report identity')
            return
        if len(self.client_seen_reports) >= self.max_events:
            raise ValueError('Client report budget reached')
        self.client_seen_reports[identity] = dict(payload)
        order = self.orders[payload['order_id']]
        known = self.client_orders[order.id]
        kind = payload['kind_report']
        if kind == 'fill':
            quantity, price = decimal(payload['quantity']), decimal(payload['price'])
            # Fees are derived exact products, not restricted to wire scale 28.
            fee = Decimal(payload['fee'])
            if not fee.is_finite() or quantity <= 0:
                raise ValueError('Invalid delivered execution report')
            known['filled'] += quantity
            if order.side == 'buy':
                self.client_cash -= quantity*price+fee
                self.client_inventory += quantity
            else:
                self.client_cash += quantity*price-fee
                self.client_inventory -= quantity
            self.client_fees += fee
        elif kind == 'post_only_rejected':
            known['cancelled'] = order.quantity
        elif kind == 'cancelled' or (kind == 'accepted' and payload['status'] == 'cancelled'):
            # A cancel ack may precede older fill reports. Release only confirmed
            # cancelled quantity; retain funding for executions not yet received.
            known['cancelled'] = max(known['cancelled'], decimal(payload['remaining']))
        if known['filled']+known['cancelled'] > order.quantity:
            raise ValueError('Delivered order quantities exceed submitted quantity')
        self._notify(payload)

    def _scope_exit(self, side, price):
        price = decimal(price)
        if side not in self.book:
            raise ValueError('Invalid depth-exit side')
        queue = self.book[side].pop(price, [])
        for entry in queue:
            if not entry.ours:
                self.external.pop(entry.id)
        if any(entry.ours for entry in queue):
            self._gap('own_order_outside_observed_depth')
        self._record('depth_scope_exit', side=side, price=str(price))

    @exact
    def advance(self, until):
        if type(until) is not int or until < self.now:
            raise ValueError('Cannot move simulation backwards')
        while self.events and self.events[0][0] <= until:
            at, _, _, kind, payload = heapq.heappop(self.events)
            self.now = at
            self.processed += 1
            if self.processed > self.max_events:
                raise ValueError('Processed event budget reached')
            if kind == 'accept':
                self._accept(self.orders[payload['id']])
            elif kind == 'cancel':
                order = self.orders[payload['id']]
                if order.status == 'open':
                    self._remove(order)
                    order.status = 'cancelled'
                    self._report(order, 'cancelled', remaining=str(order.remaining))
                else:
                    self._report(order, 'cancel_outcome_censored' if order.status == 'censored' else 'cancel_rejected')
            elif kind == 'report':
                self._receive_report(payload)
            elif kind == 'market_delivery':
                self._notify(payload)
            elif kind == 'add':
                self._add_external(**payload)
            elif kind == 'cancel_external':
                self._cancel_external(**payload)
            elif kind == 'scope_exit':
                self._scope_exit(**payload)
            elif kind == 'trade':
                self._trade(**payload)
            elif kind == 'gap':
                self._gap(**payload)
            elif kind == 'client_submit':
                try:
                    self.send_order(**payload)
                except RiskRejection as error:
                    self._record('client_risk_rejection', order_id=payload['id'], reason=str(error))
                    self._notify({'order_id': payload['id'], 'kind_report': 'client_risk_rejection',
                                  'exchange_ns': None, 'reason': str(error)})
            elif kind == 'client_cancel':
                self.send_cancel(**payload)
        self.now = until
