from decimal import Decimal
import unittest

from research.execution import Simulator


class ExecutionTests(unittest.TestCase):
    def simulator(self, maker='0', taker='0', cash='10000', inventory='10'):
        sim = Simulator(cash, inventory, maker, taker, max_order_quantity='5')
        sim.seed_book([dict(id='bid', side='buy', price='99', quantity='1'),
                       dict(id='ask', side='sell', price='101', quantity='1')])
        return sim

    def trade(self, sim, time, quantity, id='trade', side='sell', price='99', **kwargs):
        sim.schedule(time, 'trade', event_id=id, side=side, price=price, quantity=quantity, **kwargs)

    def test_arrival_and_fill_before_ack(self):
        sim = self.simulator()
        sim.send_order('ours', 'buy', '101', '0.5', outbound_ns=100, report_ns=100)
        sim.advance(99)
        self.assertEqual(sim.orders['ours'].status, 'pending')
        self.assertEqual(sim.inventory, Decimal(10))
        sim.advance(100)
        self.assertEqual(sim.orders['ours'].status, 'filled')
        self.assertEqual(sim.inventory, Decimal('10.5'))
        self.assertFalse(sim.notifications)
        sim.advance(200)
        self.assertEqual([n['kind_report'] for n in sim.notifications], ['fill', 'accepted'])

    def test_passive_queue_partial_and_cancel_race(self):
        sim = self.simulator()
        sim.send_order('ours', 'buy', '99', '1', 0, 0)
        sim.advance(0)
        sim.send_cancel('ours', 20)
        self.trade(sim, 10, '1.4')
        sim.advance(10)
        self.assertEqual(sim.orders['ours'].remaining, Decimal('0.6'))
        sim.advance(20)
        self.assertEqual(sim.orders['ours'].status, 'cancelled')
        self.assertEqual(sim.inventory, Decimal('10.4'))

    def test_cancel_ahead_advances_without_filling(self):
        sim = self.simulator()
        sim.send_order('ours', 'buy', '99', '1', 0, 0)
        sim.advance(0)
        sim.schedule(10, 'cancel_external', id='bid')
        sim.advance(10)
        self.assertEqual(sim.inventory, Decimal(10))
        self.trade(sim, 20, '0.5')
        sim.advance(20)
        self.assertEqual(sim.inventory, Decimal('10.5'))

    def test_two_own_orders_cannot_reuse_flow(self):
        sim = self.simulator()
        for id in ('first', 'second'):
            sim.send_order(id, 'buy', '99', '1', 0, 0)
        sim.advance(0)
        self.trade(sim, 10, '2.5')
        sim.advance(10)
        self.assertEqual(sim.orders['first'].remaining, 0)
        self.assertEqual(sim.orders['second'].remaining, Decimal('0.5'))
        self.assertEqual(sim.inventory, Decimal('11.5'))
        self.trade(sim, 20, '1', id='trade')
        with self.assertRaisesRegex(ValueError, 'Duplicate'):
            sim.advance(20)

    def test_depth_ioc_fees_and_funds(self):
        sim = self.simulator(taker='10')
        sim.schedule(0, 'add', id='ask2', side='sell', price='102', quantity='1')
        sim.advance(0)
        sim.send_order('ours', 'buy', '102', '3', 0, 0, ioc=True)
        sim.advance(0)
        self.assertEqual(sim.orders['ours'].status, 'cancelled')
        self.assertEqual(sim.orders['ours'].remaining, Decimal(1))
        self.assertEqual(sim.cash, Decimal('9796.797'))
        self.assertEqual(sim.fees, Decimal('0.203'))
        self.assertEqual(sim.reserved(), (0, 0))

    def test_post_only_rejection_and_reservations(self):
        sim = self.simulator(cash='101')
        sim.send_order('pending', 'buy', '101', '1', 10, 0, post_only=True)
        with self.assertRaisesRegex(ValueError, 'funds'):
            sim.send_order('double', 'buy', '99', '1', 0, 0)
        sim.advance(10)
        self.assertEqual(sim.orders['pending'].status, 'rejected')
        self.assertEqual(sim.cash, Decimal(101))
        self.assertEqual(sim.reserved(), (0, 0))

    def test_gap_censors_instead_of_freezing_market_or_inventing_fills(self):
        sim = self.simulator()
        sim.send_order('ours', 'buy', '99', '1', 0, 0)
        sim.advance(0)
        sim.schedule(10, 'gap', reason='disconnect')
        sim.advance(10)
        self.assertEqual(sim.orders['ours'].status, 'censored')
        self.assertFalse(sim.account_certain)
        with self.assertRaisesRegex(ValueError, 'uncertainty'):
            sim.send_order('new', 'buy', '99', '1', 0, 0)
        sim.send_cancel('ours', 10)
        sim.advance(20)
        self.assertEqual(sim.notifications[-1]['kind_report'], 'cancel_outcome_censored')

    def test_priority_renewal_moves_external_behind_us(self):
        sim = self.simulator(maker='-1')
        sim.send_order('ours', 'buy', '99', '1', 0, 0)
        sim.advance(0)
        sim.schedule(10, 'cancel_external', id='bid', remaining='2', renew_priority=True)
        self.trade(sim, 20, '1')
        sim.advance(20)
        self.assertEqual(sim.orders['ours'].status, 'filled')
        self.assertEqual(sim.fees, Decimal('-0.0099'))

    def test_client_stale_does_not_cancel_existing_order(self):
        sim = self.simulator()
        sim.send_order('ours', 'buy', '99', '1', 0, 0)
        sim.advance(0)
        sim.strategy_fresh = False
        self.trade(sim, 10, '2')
        sim.advance(10)
        self.assertEqual(sim.orders['ours'].status, 'filled')

    def test_exact_inputs_and_limits(self):
        sim = self.simulator()
        with self.assertRaisesRegex(ValueError, 'floats'):
            sim.send_order('ours', 'buy', 99.0, '1', 0, 0)
        with self.assertRaises(ValueError):
            sim.send_order('ours', 'buy', '99', '6', 0, 0)
        sim.advance(100)
        with self.assertRaises(ValueError):
            self.trade(sim, 99, '1')

    def test_tiny_exact_fees_are_not_rounded_away(self):
        from decimal import localcontext
        sim = Simulator('1', '0', '0', '0.0000000000000000000000000001', '1')
        sim.seed_book([dict(id='bid', side='buy', price='0.0000000000000000000000000001', quantity='1'),
                       dict(id='ask', side='sell', price='0.0000000000000000000000000002', quantity='1')])
        sim.send_order('ours', 'buy', '0.0000000000000000000000000002',
                       '0.0000000000000000000000000001', 0, 0)
        sim.advance(0)
        self.assertEqual(sim.fees, Decimal('2e-88'))
        with localcontext() as context:
            context.prec = 192
            self.assertEqual(sim.cash, Decimal(1)-Decimal('2e-56')-Decimal('2e-88'))

    def test_old_priority_add_can_precede_our_order(self):
        sim = self.simulator()
        sim.advance(10)
        sim.send_order('ours', 'buy', '99', '1', 0, 0)
        sim.advance(10)
        sim.schedule(20, 'add', id='older', side='buy', price='99', quantity='1', priority_ns=5)
        self.trade(sim, 30, '2')
        sim.advance(30)
        self.assertEqual(sim.orders['ours'].remaining, Decimal(1))

    def test_depth_exit_is_not_a_cancellation_or_fill(self):
        sim = self.simulator()
        sim.send_order('ours', 'buy', '99', '1', 0, 0)
        sim.advance(0)
        sim.schedule(10, 'scope_exit', side='buy', price='99')
        sim.advance(10)
        self.assertEqual(sim.orders['ours'].status, 'censored')
        self.assertEqual(sim.inventory, Decimal(10))

    def test_counterfactual_crossing_add_is_censored(self):
        sim = self.simulator()
        sim.send_order('ours', 'buy', '100', '1', 0, 0)
        sim.advance(0)
        sim.schedule(10, 'add', id='historical-ask', side='sell', price='100', quantity='1')
        sim.advance(10)
        self.assertEqual(sim.orders['ours'].status, 'censored')
        self.assertEqual(sim.inventory, Decimal(10))

    def test_cancel_does_not_free_client_funds_before_ack(self):
        sim = self.simulator(cash='99')
        sim.send_order('first', 'buy', '99', '1', 0, 100)
        sim.advance(0)
        sim.send_cancel('first', 10)
        sim.advance(10)
        self.assertEqual(sim.reserved(), (0, 0))
        self.assertEqual(sim.client_reserved(), (Decimal(99), 0))
        with self.assertRaisesRegex(ValueError, 'funds'):
            sim.send_order('too-early', 'buy', '99', '1', 0, 0)
        sim.advance(110)
        self.assertEqual(sim.client_reserved(), (0, 0))
        sim.send_order('later', 'buy', '99', '1', 0, 0)

    def test_unreported_sell_proceeds_are_not_spendable(self):
        sim = self.simulator(cash='0', inventory='1')
        sim.send_order('sell', 'sell', '99', '1', 0, 100)
        sim.advance(0)
        self.assertEqual(sim.cash, Decimal(99))
        self.assertEqual(sim.client_cash, Decimal(0))
        with self.assertRaisesRegex(ValueError, 'funds'):
            sim.send_order('too-early', 'buy', '99', '1', 0, 0)
        sim.advance(100)
        self.assertEqual(sim.client_cash, Decimal(99))
        sim.send_order('later', 'buy', '99', '1', 0, 0)

    def test_cancel_ack_before_fill_retains_unreported_execution_reserve(self):
        from research.latency import Clock, Distribution, Profile, STAGES
        stages = {stage: Distribution() for stage in STAGES}
        stages.update(ack_in=Distribution(10), fill_in=Distribution(100))
        clock = Clock(Profile('reordered-reports', stages), 1)
        sim = Simulator('1000', '1', '0', '0', '1', clock=clock)
        sim.seed_book([dict(id='bid', side='buy', price='99', quantity='1'),
                       dict(id='ask', side='sell', price='101', quantity='1')])
        sim.send_order('ours', 'buy', '99', '1', 0, 0)
        sim.advance(0)
        sim.send_cancel('ours', 20)
        self.trade(sim, 10, '1.4')
        sim.advance(30)
        self.assertEqual(sim.orders['ours'].status, 'cancelled')
        self.assertEqual(sim.client_reserved(), (Decimal('39.6'), 0))
        self.assertEqual(sim.client_inventory, Decimal(1))
        sim.advance(110)
        self.assertEqual(sim.client_reserved(), (0, 0))
        self.assertEqual(sim.client_inventory, Decimal('1.4'))
        self.assertEqual(sim.client_cash, sim.cash)

    def test_delivered_fill_deduplication_and_conflict_detection(self):
        sim = self.simulator()
        sim.send_order('ours', 'buy', '101', '0.5', 0, 0)
        sim.advance(0)
        fill = dict(next(n for n in sim.notifications if n['kind_report'] == 'fill'))
        fill.pop('received_ns')
        previous = sim.client_inventory
        sim.schedule(1, 'report', **fill)
        sim.advance(1)
        self.assertEqual(sim.client_inventory, previous)
        fill['quantity'] = '0.25'
        sim.schedule(2, 'report', **fill)
        with self.assertRaisesRegex(ValueError, 'Conflicting'):
            sim.advance(2)


if __name__ == '__main__':
    unittest.main()
