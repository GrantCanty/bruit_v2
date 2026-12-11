import copy
import json
import unittest
import zlib

from research.execution import Simulator
from research.historical_execution import HistoricalExecution
from research.latency import Clock, Distribution, Profile, STAGES


def history(states, times=None, reasons=None):
    times = times or [10+10*i for i in range(len(states))]
    result = []
    previous = {}
    for i, (rows, stamp) in enumerate(zip(states, times)):
        current = {r[1]: r for r in rows}
        frame = dict(schema_version=1, kind='snapshot' if i == 0 else 'update',
                     exchange_ns=stamp, generation=1, symbol='TEST/USD',
                     upserts=rows, removed=[dict(id=k, reason=(reasons or {}).get(k, 'reduction_unknown'))
                                            for k in previous if k not in current], edits=[],
                     visible_orders=len(rows), state_crc32=zlib.crc32(
                         json.dumps(rows, separators=(',', ':')).encode()))
        result.append(dict(segment=0, native=frame, derived_checkpoint=False,
                           event_id=f'fixture:{i}', wire_index=i, role='observation',
                           active_data_indices=[0], warmup_data_indices=[]))
        previous = current
    result.append(dict(segment=0, native={'kind': 'validated_end'}))
    return result


BASE = [['buy', 'bid', '99', '10', 0, 0], ['sell', 'ask', '101', '10', 0, 0]]


class HistoricalExecutionTests(unittest.TestCase):
    def driver(self, rows, end=50, stages=None, **options):
        clock = Clock(Profile('test', stages or {s: Distribution() for s in STAGES}), 1)
        sim = Simulator('10000', '10', '0', '0', '1', clock=clock)
        driver = HistoricalExecution(rows, sim, clock, stream='fixture',
                                     freshness_ns=options.pop('freshness_ns', 100),
                                     warmup_ns=options.pop('warmup_ns', 0), end_ns=end, **options)
        return driver, sim

    def once(self, **action):
        sent = []
        def strategy(state):
            if sent:return []
            sent.append(state)
            return [dict(kind='submit', id='ours', side='buy', price='99', quantity='0.1', **action)]
        return strategy

    def test_unknown_reduction_censors_passive_without_fabricating_fill(self):
        updated = copy.deepcopy(BASE);updated[0][3] = '9'
        driver, sim = self.driver(history([BASE, updated]))
        driver.run(self.once())
        self.assertEqual(sim.orders['ours'].status, 'censored')
        self.assertEqual(sim.orders['ours'].remaining, sim.orders['ours'].quantity)
        self.assertFalse(sim.account_certain)
        self.assertEqual(driver.replay.truth.orders['bid'][3], '9')
        self.assertFalse(any(r['kind'] == 'market_execution' for r in sim.ledger))

    def test_aggressive_consumption_is_never_replenished(self):
        driver, sim = self.driver(history([BASE, BASE]))
        sent = []
        def strategy(state):
            if sent:return []
            sent.append(1)
            return [dict(kind='submit', id='take', side='buy', price='101', quantity='0.1', ioc=True)]
        driver.run(strategy)
        self.assertEqual(sim.orders['take'].remaining, 0)
        self.assertEqual(str(sim.cash), '9989.9')
        self.assertEqual(str(sim.client_cash), '9989.9')
        self.assertEqual(driver.replay.truth.orders['ask'][3], '10')
        self.assertEqual(str(sim.book['sell'][next(iter(sim.book['sell']))][0].quantity), '9.9')
        self.assertFalse(sim.account_certain)
        self.assertIn('historical_shadow_divergence', [r.get('reason') for r in sim.ledger])

    def test_old_priority_entry_precedes_ours_and_renewal_follows(self):
        entered = copy.deepcopy(BASE)
        entered.insert(1, ['buy', 'old', '99', '1', 5, 1])
        renewed = copy.deepcopy(entered)
        renewed[0][3] = '11';renewed[0][4] = 30;renewed[0][5] = 1
        renewed[1][5] = 0
        renewed = [renewed[1], renewed[0], renewed[2]]
        driver, sim = self.driver(history([BASE, entered, renewed]))
        driver.advance(30, self.once())
        queue = sim.book['buy'][next(iter(sim.book['buy']))]
        self.assertEqual([r.id for r in queue], ['old', 'ours', 'bid'])
        self.assertEqual(sim.orders['ours'].status, 'open')

    def test_depth_exit_censors_and_never_acts_as_cancellation(self):
        changed = [['buy', 'new', '100', '10', 20, 0], BASE[1]]
        driver, sim = self.driver(history([BASE, changed], reasons={'bid': 'depth_exit'}))
        driver.run(self.once())
        self.assertEqual(sim.orders['ours'].status, 'censored')
        self.assertEqual(sim.orders['ours'].remaining, sim.orders['ours'].quantity)

    def test_stale_compute_completion_blocks_submission(self):
        stages = {s: Distribution() for s in STAGES};stages['compute'] = Distribution(6)
        driver, sim = self.driver(history([BASE]), stages=stages, freshness_ns=5)
        driver.run(self.once())
        self.assertFalse(sim.orders)
        self.assertTrue(any(r['kind'] == 'client_risk_rejection' for r in sim.ledger))

    def test_new_market_arrival_does_not_make_old_computation_fresh(self):
        stages = {s: Distribution() for s in STAGES};stages['compute'] = Distribution(6)
        driver, sim = self.driver(history([BASE,BASE],times=[10,14]),stages=stages,freshness_ns=5)
        driver.run(self.once())
        self.assertFalse(sim.orders)
        rejections=[r for r in sim.notifications if r['kind_report']=='client_risk_rejection']
        self.assertEqual(len(rejections),1)
        self.assertIn('expired',rejections[0]['reason'])

    def test_warmup_decision_cannot_wait_until_ready_and_then_send(self):
        stages = {s: Distribution() for s in STAGES};stages['compute'] = Distribution(20)
        driver, sim = self.driver(history([BASE,BASE]),stages=stages,warmup_ns=10)
        driver.run(self.once())
        self.assertFalse(sim.orders)
        self.assertTrue(any(r.get('reason')=='freshness_or_warmup' for r in sim.notifications))

    def test_warmup_and_delayed_market_do_not_expose_truth(self):
        changed = copy.deepcopy(BASE);changed[0][3] = '9'
        stages = {s: Distribution() for s in STAGES};stages['market_data'] = Distribution(5)
        driver, sim = self.driver(history([BASE, changed]), stages=stages, warmup_ns=10)
        seen = []
        driver.run(lambda state: seen.append(state))
        self.assertEqual([s['market']['received_ns'] for s in seen], [15, 25])
        self.assertEqual([s['fresh'] for s in seen], [False, True])
        self.assertEqual(seen[0]['book'][0][3], '10')
        self.assertEqual(seen[1]['book'][0][3], '9')
        self.assertNotIn('orders', seen[0])

    def test_boundary_does_not_close_at_future_price(self):
        driver, sim = self.driver(history([BASE]), end=15)
        driver.run(self.once())
        self.assertEqual(sim.orders['ours'].status, 'censored')
        self.assertEqual(str(sim.cash), '10000')
        self.assertEqual(str(sim.inventory), '10')
        with self.assertRaises(ValueError):driver.advance(16)

    def test_size_budget_and_corruption_fail_closed(self):
        driver, sim = self.driver(history([BASE]))
        with self.assertRaisesRegex(ValueError, 'depth fraction'):
            driver.run(lambda s:[dict(kind='submit', id='big', side='buy', price='99', quantity='1')])
        self.assertFalse(sim.market_valid)
        rows = history([BASE, BASE]);rows[1]['native']['state_crc32'] = 1
        driver, sim = self.driver(rows)
        with self.assertRaisesRegex(ValueError, 'integrity'):driver.run(self.once())
        self.assertEqual(sim.orders['ours'].status, 'censored')

    def test_truth_precedes_same_time_cancel(self):
        updated = copy.deepcopy(BASE);updated[0][3] = '9'
        stages = {s: Distribution() for s in STAGES};stages['cancel_out'] = Distribution(10)
        driver, sim = self.driver(history([BASE, updated]), stages=stages)
        driver.advance(10, self.once())
        driver.clock.enqueue_cancel(sim, 'ours')
        driver.run()
        self.assertEqual(sim.orders['ours'].status, 'censored')
        self.assertTrue(any(r['kind_report'] == 'cancel_outcome_censored' for r in sim.notifications))

    def test_partial_aggressive_ioc_shares_one_use_native_liquidity(self):
        small = copy.deepcopy(BASE);small[1][3] = '1'
        driver, sim = self.driver(history([small]), max_depth_fraction='1')
        sent = []
        def strategy(state):
            if sent:return []
            sent.append(1)
            return [dict(kind='submit', id=name, side='buy', price='101', quantity='0.75', ioc=True)
                    for name in ('one', 'two')]
        driver.run(strategy)
        self.assertEqual(sim.orders['one'].remaining, 0)
        self.assertEqual(str(sim.orders['two'].remaining), '0.50')
        self.assertEqual(str(sim.cash), '9899.00')
        self.assertEqual(str(sim.inventory), '11.00')

    def test_joint_trade_observations_never_execute_or_renew_book_freshness(self):
        from research.trade_replay import TradeReplay
        from test_trade_replay import items
        driver, sim = self.driver(history([BASE]), freshness_ns=5)
        driver.trades = TradeReplay(items(later=30), driver.clock, stream='independent-trades')
        seen = []
        driver.run(lambda state:seen.append(state))
        self.assertEqual([s['observation_kind'] for s in seen], ['book', 'trades'])
        self.assertFalse(seen[-1]['fresh'])
        self.assertEqual(len(seen[-1]['trades']['active_trades']), 1)
        self.assertFalse(sim.market_ids)
        self.assertEqual(driver.replay.truth.orders['ask'][3], '10')

    def test_strategy_mutation_cannot_rewrite_delivered_history(self):
        driver, sim = self.driver(history([BASE, BASE]))
        def strategy(state):
            state['market']['active_data_indices'].clear()
            state['market']['exchange_ns'] = 999999
            state['book'][0][3] = '999'
        driver.run(strategy)
        self.assertEqual([n['active_data_indices'] for n in driver.replay.notifications], [[0], [0]])
        self.assertEqual([n['exchange_ns'] for n in driver.replay.notifications], [10, 20])
        self.assertEqual(driver.last_market['exchange_ns'], 20)
        self.assertEqual(driver.replay.view.orders['bid'][3], '10')

    def test_native_instrument_must_match_execution_rule_scenario(self):
        from research.instruments import InstrumentRules
        clock = Clock(Profile.idealized(), 0)
        rules = InstrumentRules('test','kraken','BTC/USD','2026-12-11T00:00:00Z',
                                 'synthetic identity guard','1','0.1','0.1','1')
        sim = Simulator('1000','1','0','0','1',clock=clock,instrument_rules=rules)
        with self.assertRaisesRegex(ValueError, 'instrument differs'):
            HistoricalExecution(history([BASE]),sim,clock,stream='fixture',
                                freshness_ns=10,warmup_ns=0,end_ns=20)

    def test_native_roundtrip_uses_captured_priority_regression(self):
        from test_native_replay import BINARY, ROOT, capture
        from research.native_replay import validated_history
        if not BINARY.exists():self.skipTest('build l3_frames first')
        messages = (ROOT/'rust/fixtures/l3_quantity_increase.jsonl').read_text().splitlines()
        rows = list(validated_history(capture(messages), BINARY, 10, symbol='BTC/USD'))
        end = max(r['native'].get('exchange_ns', 0) for r in rows)+1000
        driver, sim = self.driver(rows, end=end)
        driver.run()
        self.assertEqual(driver.replay.truth.fingerprint(), driver.replay.view.fingerprint())
        self.assertEqual(driver._shadow_rows(), driver._rows(driver.replay.truth.projection()))


if __name__ == '__main__':unittest.main()
