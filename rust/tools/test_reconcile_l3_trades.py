import unittest

from reconcile_l3_trades import match


class ReconciliationTests(unittest.TestCase):
    def reduction(self, time=10, qty='1', side='ask'):
        return dict(symbol='BTC/USD', side=side, price='100.000', qty=qty, exchange_ns=time)

    def trade(self, time=10, qty='1', side='buy'):
        return dict(symbol='BTC/USD', side=side, price='100', qty=qty, exchange_ns=time)

    def test_isolated_exact_match(self):
        result = match([self.reduction()], [self.trade()], 0)
        self.assertEqual(result['isolated_equal_qty'], '1')
        self.assertEqual(result['candidate_explained_qty'], '1')

    def test_capacity_cannot_be_reused(self):
        result = match([self.reduction()], [self.trade(), self.trade()], 0)
        self.assertEqual(result['candidate_explained_qty'], '1')
        self.assertEqual(result['isolated_equal_qty'], '0')
        self.assertEqual(result['ambiguous_trade_events'], 2)

    def test_cancellation_ambiguity_and_partial_volume(self):
        result = match([self.reduction(qty='0.6'), self.reduction(qty='0.5')], [self.trade()], 0)
        self.assertEqual(result['candidate_explained_qty'], '1.0')
        self.assertEqual(result['isolated_equal_qty'], '0')
        self.assertEqual(result['unallocated_reduction_qty'], '0.1')
        self.assertEqual(result['balanced_component_qty'], '0')

    def test_balanced_one_to_many_and_many_to_one(self):
        result = match([self.reduction(qty='0.6'), self.reduction(qty='0.4')], [self.trade()], 0)
        self.assertEqual(result['balanced_component_qty'], '1')
        self.assertEqual(result['isolated_equal_qty'], '0')
        result = match([self.reduction()], [self.trade(qty='0.6'), self.trade(qty='0.4')], 0)
        self.assertEqual(result['balanced_component_qty'], '1.0')

    def test_side_time_and_shift_control(self):
        self.assertEqual(match([self.reduction(side='bid')], [self.trade()], 1)['candidate_explained_qty'], '0')
        self.assertEqual(match([self.reduction(time=12)], [self.trade()], 1)['candidate_explained_qty'], '0')
        self.assertEqual(match([self.reduction()], [self.trade()], 0, 100)['candidate_explained_qty'], '0')


if __name__ == '__main__':
    unittest.main()
