import unittest

from research.attribution import candidate_components
from research.reconciliation_evaluation import metrics, utc
from rust.tools.replay_catalog import timestamp_ns


class ReconciliationEvaluationTests(unittest.TestCase):
    def test_exact_denominators_keep_unmatched_and_excluded_events(self):
        reductions = [dict(id='r',epoch='e',symbol='S',side='buy',price='1',quantity='0.1',exchange_ns=1),
                      dict(id='depth',epoch='e',symbol='S',side='buy',price='1',quantity='100',exchange_ns=1,
                           excluded_reason='depth_exit')]
        trades = [dict(id='t',epoch='e',symbol='S',side='sell',price='1',quantity='0.1',exchange_ns=1,available_ns=1),
                  dict(id='u',epoch='e',symbol='S',side='sell',price='2',quantity='0.3',exchange_ns=1,available_ns=1)]
        result = metrics(reductions, trades, candidate_components(reductions, trades, 0))
        self.assertEqual(result['trade_quantity'], '0.4')
        self.assertEqual(result['candidate_fraction'], '0.25')
        self.assertEqual(result['balanced_quantity'], '0.1')
        self.assertEqual(result['guaranteed_executed_quantity'], '0')
        self.assertEqual(result['unmatched_trades'], 1)
        self.assertEqual(result['excluded_reductions'], {'depth_exit':1})
        empty = metrics([], [], candidate_components([], [], 0))
        self.assertIsNone(empty['candidate_fraction'])

    def test_utc_range_construction_keeps_nanos(self):
        original = '2026-12-10T11:37:14.644157632Z'
        self.assertEqual(utc(timestamp_ns(original)), original)


if __name__ == '__main__':unittest.main()
