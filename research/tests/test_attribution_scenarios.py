import copy
import unittest

from research.attribution_scenarios import frame_scenarios
from test_historical_execution import BASE, history
import test_historical_execution as fixtures


def reduction(order, quantity, frame, stamp):
    return dict(id=frame+':'+order, order_id=order, frame_id=frame, epoch='fixture',
                symbol='TEST/USD', side='buy', price='99', quantity=quantity, exchange_ns=stamp)


def trade(identity, quantity, stamp):
    return dict(id=identity, epoch='fixture', symbol='TEST/USD', side='sell',
                price='99', quantity=quantity, exchange_ns=stamp, available_ns=stamp)


class AttributionScenarioTests(unittest.TestCase):
    def test_isolated_and_balanced_remain_explicit_alternative_assumptions(self):
        rs = [reduction('a', '0.1', 'frame', 10), reduction('b', '0.1', 'frame', 10)]
        ts = [trade('one', '0.15', 10), trade('two', '0.05', 10)]
        self.assertEqual(frame_scenarios(rs, ts, 0, mode='conservative'), {})
        self.assertEqual(frame_scenarios(rs, ts, 0, mode='isolated_candidate'), {})
        result = frame_scenarios(rs, ts, 0, mode='balanced_candidate')
        self.assertEqual(len(result['frame']['executions']), 2)
        self.assertEqual(result['frame']['scenario'], 'balanced_candidate')
        rs[1]['frame_id'] = 'another-frame'
        self.assertEqual(frame_scenarios(rs, ts, 0, mode='balanced_candidate'), {})

    def states(self, final_quantity='0.05'):
        initial = copy.deepcopy(BASE);initial[0][3] = '0.1'
        added = copy.deepcopy(initial);added.insert(1, ['buy', 'back', '99', '0.2', 20, 1])
        ahead_gone = [copy.deepcopy(added[1]), copy.deepcopy(added[2])];ahead_gone[0][5] = 0
        last = copy.deepcopy(ahead_gone);last[0][3] = final_quantity
        return [initial, added, ahead_gone, last]

    def test_conditional_partial_passive_fill_then_divergence_censors_remaining(self):
        rs = [reduction('bid', '0.1', 'fixture:2', 30), reduction('back', '0.05', 'fixture:3', 40)]
        ts = [trade('one', '0.1', 30), trade('two', '0.05', 40)]
        resolutions = frame_scenarios(rs, ts, 0, mode='isolated_candidate')
        helpers = fixtures.HistoricalExecutionTests()
        driver, sim = helpers.driver(history(self.states('0.15')), max_depth_fraction='1',
                                     frame_resolutions=resolutions)
        driver.advance(40, helpers.once())
        self.assertEqual(str(sim.orders['ours'].remaining), '0.05')
        self.assertEqual(sim.orders['ours'].status, 'censored')
        self.assertEqual(str(sim.cash), '9995.05')
        self.assertEqual(str(sim.inventory), '10.05')
        self.assertEqual(str(driver.replay.truth.orders['back'][3]), '0.15')
        self.assertEqual(str(sim.book['buy'][next(iter(sim.book['buy']))][-1].quantity), '0.2')
        self.assertFalse(sim.account_certain)
        self.assertEqual(len(sim.market_ids), 2)
        self.assertEqual(len([r for r in sim.ledger if r['kind']=='conditional_resolution_applied']), 2)

    def test_conservative_same_native_states_infer_no_passive_fills(self):
        helpers = fixtures.HistoricalExecutionTests()
        driver, sim = helpers.driver(history(self.states()), max_depth_fraction='1')
        driver.run(helpers.once())
        self.assertFalse(any(r['kind'] == 'fill' for r in sim.ledger))
        self.assertEqual(str(sim.orders['ours'].remaining), '0.1')

    def test_non_fifo_reduction_is_not_force_assigned_to_trades(self):
        rs = [reduction('back', '0.1', 'fixture:2', 30)]
        resolutions = frame_scenarios(rs, [trade('one', '0.1', 30)], 0, mode='isolated_candidate')
        states = self.states()[:2]
        changed = copy.deepcopy(states[-1]);changed[1][3] = '0.1';states.append(changed)
        helpers = fixtures.HistoricalExecutionTests()
        driver, sim = helpers.driver(history(states), max_depth_fraction='1', frame_resolutions=resolutions)
        driver.run(helpers.once())
        self.assertFalse(sim.market_ids)
        self.assertFalse(any(r['kind'] == 'fill' for r in sim.ledger))
        self.assertEqual(sim.orders['ours'].status, 'censored')

    def test_duplicate_trade_resolutions_fail_before_replay(self):
        rs = [reduction('bid', '0.1', 'fixture:2', 30)]
        resolutions = frame_scenarios(rs, [trade('one', '0.1', 30)], 0, mode='isolated_candidate')
        resolutions['fixture:3'] = copy.deepcopy(resolutions['fixture:2'])
        with self.assertRaisesRegex(ValueError, 'Duplicate'):
            fixtures.HistoricalExecutionTests().driver(history(self.states()), frame_resolutions=resolutions)


if __name__ == '__main__':unittest.main()
