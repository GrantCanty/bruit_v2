import unittest

from research.execution import Simulator
from research.latency import Clock, Distribution, Profile, STAGES


class LatencyTests(unittest.TestCase):
    def profile(self, distribution):
        stages = {stage: Distribution() for stage in STAGES}
        stages['market_data'] = distribution
        return Profile('custom', stages)

    def test_seeded_jitter_below_and_above_nominal(self):
        clock = Clock(self.profile(Distribution(200_000, 50_000)), 42)
        delays = [clock.sample('market_data', str(i), i) for i in range(100)]
        self.assertLess(min(delays), 200_000)
        self.assertGreater(max(delays), 200_000)
        again = Clock(clock.profile, 42)
        self.assertEqual(delays, [again.sample('market_data', str(i), i) for i in range(100)])
        self.assertNotEqual(delays, [Clock(clock.profile, 43).sample('market_data', str(i), i) for i in range(100)])

    def test_strategy_action_count_cannot_shift_market_schedule(self):
        profile = Profile.colocation()
        a, b = Clock(profile, 42), Clock(profile, 42)
        for i in range(50):
            a.sample('order_out', 'strategy-order-'+str(i), i)
        self.assertEqual(a.delivery('l3:g1', 0, 'event', 100), b.delivery('l3:g1', 0, 'event', 100))

    def test_transport_ordering_and_independent_streams(self):
        clock = Clock(self.profile(Distribution(trace_ns=(1000, 0))), 1)
        self.assertEqual(clock.delivery('l3:g1', 0, 'a', 100, trace_index=0), 1100)
        self.assertEqual(clock.delivery('l3:g1', 1, 'b', 200, trace_index=1), 1100)
        self.assertEqual(clock.delivery('trade:g1', 0, 'c', 200, trace_index=1), 200)
        with self.assertRaises(ValueError):
            clock.delivery('l3:g1', 1, 'again', 201, trace_index=1)

    def test_correlated_burst_and_bounded_tail(self):
        distribution = Distribution(100, 10, 1_000_000, 100, 1000,
                                    burst_group='shared', burst_probability_ppm=1_000_000,
                                    burst_delay_ns=5000)
        values = [distribution.sample(1, 'market_data', str(i), i) for i in range(100)]
        self.assertGreaterEqual(min(values), 5190)
        self.assertLessEqual(max(values), 6110)
        self.assertGreater(len(set(values)), 1)

    def test_observed_mode_does_not_double_count(self):
        profile = Profile('observed-market-only', market_mode='observed')
        clock = Clock(profile, 1)
        self.assertEqual(clock.delivery('l3:g1', 0, 'a', 100, observed_ns=500), 500)
        with self.assertRaisesRegex(ValueError, 'calibration'):
            clock.delivery('l3:g1', 1, 'b', 1000, observed_ns=900)
        stages = dict(profile.stages, market_data=Distribution(100))
        with self.assertRaises(ValueError):
            Profile('bad', stages, 'observed')

    def test_trace_exhaustion_and_no_implicit_repeat(self):
        distribution = Distribution(trace_ns=(10, 20))
        self.assertEqual(distribution.sample(1, 'order_out', 'a', 0, 1), 20)
        with self.assertRaises(ValueError):
            distribution.sample(1, 'order_out', 'a', 0, 2)

    def test_profile_roundtrip_is_immutable_and_hash_checked(self):
        import json
        profile = Profile.colocation()
        configuration = json.loads(json.dumps(profile.manifest()))
        restored = Profile.from_manifest(configuration)
        self.assertEqual(restored.manifest(), profile.manifest())
        with self.assertRaises(TypeError):
            restored.stages['market_data'] = Distribution()
        configuration['stages']['market_data']['nominal_ns'] += 1
        with self.assertRaisesRegex(ValueError, 'hash'):
            Profile.from_manifest(configuration)

    def test_execution_uses_profile_arrival_and_delayed_reports(self):
        stages = {stage: Distribution() for stage in STAGES}
        stages.update(order_out=Distribution(100), exchange=Distribution(20), ack_in=Distribution(50))
        clock = Clock(Profile('custom', stages), 1)
        sim = Simulator('1000', '1', '0', '0', '1')
        sim.seed_book([dict(id='bid', side='buy', price='99', quantity='1'),
                       dict(id='ask', side='sell', price='101', quantity='1')])
        arrival = clock.sample('order_out', 'order:1', 0)+clock.sample('exchange', 'order:1', 0)
        sim.send_order('ours', 'buy', '101', '1', arrival, clock.sample('ack_in', 'order:1', 0))
        sim.advance(119)
        self.assertEqual(sim.orders['ours'].status, 'pending')
        sim.advance(120)
        self.assertEqual(sim.orders['ours'].status, 'filled')
        self.assertFalse(sim.notifications)
        sim.advance(170)
        self.assertTrue(sim.notifications)

    def test_compute_order_ack_and_fill_paths_are_separate(self):
        stages = {stage: Distribution() for stage in STAGES}
        stages.update(compute=Distribution(50), order_out=Distribution(100),
                      exchange=Distribution(20), ack_in=Distribution(100), fill_in=Distribution(10))
        clock = Clock(Profile('custom', stages), 1)
        sim = Simulator('1000', '1', '0', '0', '1', clock=clock)
        sim.seed_book([dict(id='bid', side='buy', price='99', quantity='1'),
                       dict(id='ask', side='sell', price='101', quantity='1')])
        path = clock.enqueue_order(sim, 'ours', 'buy', '101', '1')
        self.assertEqual(path['exchange_action_ns'], 170)
        sim.advance(49)
        self.assertNotIn('ours', sim.orders)
        sim.advance(50)
        self.assertEqual(sim.orders['ours'].status, 'pending')
        sim.advance(170)
        self.assertEqual(sim.orders['ours'].status, 'filled')
        sim.advance(180)
        self.assertEqual([n['kind_report'] for n in sim.notifications], ['fill'])
        sim.advance(270)
        self.assertEqual([n['kind_report'] for n in sim.notifications], ['fill', 'accepted'])


if __name__ == '__main__':
    unittest.main()
