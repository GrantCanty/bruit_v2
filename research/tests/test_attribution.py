import unittest
from decimal import Decimal

from research.attribution import candidate_components


def reduction(identity, quantity='1.0', stamp=1000, **kw):
    return dict(dict(id=identity,epoch='source0:l3g1:tradeg2',symbol='TEST/USD',side='sell',
                     price='101.00',quantity=quantity,exchange_ns=stamp),**kw)


def trade(identity,quantity='1.0',stamp=1001,**kw):
    return dict(dict(id=identity,epoch='source0:l3g1:tradeg2',symbol='TEST/USD',side='buy',
                     price='101.0',quantity=quantity,exchange_ns=stamp,available_ns=2000),**kw)


class AttributionTests(unittest.TestCase):
    def test_isolated_equal_is_candidate_with_zero_guaranteed_execution(self):
        report=candidate_components([reduction('r')],[trade('t')],10)
        component=report['components'][0]
        self.assertEqual(component['classification'],'isolated_equal_candidate')
        self.assertEqual(component['executed_quantity_lower_bound'],'0')
        self.assertEqual(Decimal(component['executed_quantity_upper_bound']),Decimal(1))
        self.assertEqual(component['latest_trade_frame_available_ns'],2000)

    def test_balanced_many_to_many_preserves_uncertainty_and_one_use_graph(self):
        report=candidate_components([reduction('r1','0.4'),reduction('r2','0.6')],
                                    [trade('t1','0.7'),trade('t2','0.3')],10)
        self.assertEqual(len(report['components']),1)
        group=report['components'][0]
        self.assertEqual(group['classification'],'balanced_ambiguous_component')
        self.assertEqual(len(group['edges']),4)
        self.assertEqual(group['trade_indices'],[0,1])

    def test_epoch_and_side_isolation_shifted_control_and_exclusions(self):
        reductions=[reduction('r'),reduction('exit',excluded_reason='depth_exit')]
        report=candidate_components(reductions,[trade('t',epoch='other-source')],10)
        self.assertFalse(report['components']);self.assertEqual(report['excluded_reductions'],{'1':'depth_exit'})
        report=candidate_components([reduction('r')],[trade('t',side='sell')],10)
        self.assertFalse(report['components'])
        report=candidate_components([reduction('r')],[trade('t',stamp=1001001,available_ns=2000000)],10)
        self.assertFalse(report['components'])

    def test_duplicates_invalid_availability_and_edge_limits_fail_closed(self):
        for reductions,trades,kwargs in [([reduction('r'),reduction('r')],[trade('t')],{}),
                                         ([reduction('r')],[trade('t'),trade('t')],{}),
                                         ([reduction('r')],[trade('t',available_ns=0)],{}),
                                         ([reduction('r1'),reduction('r2')],[trade('t')],{'max_edges':1})]:
            with self.assertRaises(ValueError):candidate_components(reductions,trades,10,**kwargs)

    def test_small_quantities_remain_exact_and_unbalanced_volume_is_not_forced(self):
        quantity='0.1234567890123456789012345678'
        report=candidate_components([reduction('r1',quantity),reduction('r2',quantity)],
                                    [trade('t',quantity)],10)
        group=report['components'][0]
        self.assertEqual(group['classification'],'unbalanced_component')
        self.assertEqual(Decimal(group['reduction_quantity']),Decimal('0.2469135780246913578024691356'))
        self.assertEqual(Decimal(group['executed_quantity_upper_bound']),Decimal(quantity))


if __name__ == '__main__':unittest.main()
