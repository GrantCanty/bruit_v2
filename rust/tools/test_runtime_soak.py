import copy
import io
import unittest
from validate_runtime_soak import assess, resource_samples


class SoakAcceptanceTests(unittest.TestCase):
    def setUp(self):
        self.report = {'mode': 'paper', 'events': 9, 'events_by_symbol': {'BTC/USD': 4, 'ETH/USD': 5},
                       'portfolio': {'fills': 2, 'cash': '100'},
                       'metrics': {'book_updates': 10, 'shutdown_events': 1, 'stale_events': 0,
                                   'queue_overflows': 0, 'messages': 12, 'recorded': 14, 'fills': 2}}
        self.inventory = {'records': 14, 'messages': 12, 'books': 10}
        self.replays = [{'events': 10, 'events_by_symbol': {'BTC/USD': 5, 'ETH/USD': 5},
                         'portfolio': {'fills': 3, 'cash': '90'}}] * 2

    def test_explicit_shutdown_discards_account_for_replay_extra_event(self):
        checks = assess(self.report, self.inventory, self.replays)
        self.assertTrue(all(checks.values()))
        self.assertNotIn('live_replay_financials', checks)

    def test_silent_gaps_and_overflow_cannot_pass(self):
        for field in ['recorded', 'messages', 'book_updates', 'queue_overflows', 'stale_events']:
            with self.subTest(field=field):
                report = copy.deepcopy(self.report)
                report['metrics'][field] += 1
                self.assertFalse(all(assess(report, self.inventory, self.replays).values()))

    def test_paper_financial_mismatch_without_discards_fails(self):
        self.report['events'] = 10
        self.report['metrics']['shutdown_events'] = 0
        self.assertFalse(assess(self.report, self.inventory, self.replays)['live_replay_financials'])

    def test_partial_log_line_waits_for_completion(self):
        reader = io.StringIO('{"fields":')
        self.assertEqual(resource_samples(reader, 5), [])
        self.assertEqual(reader.tell(), 0)
        reader.seek(0, 2)
        reader.write('{"message":"runtime metrics","peak_rss_bytes":2048,"user_cpu_us":1,"system_cpu_us":2,"messages":3,"reconnects":0}}\n')
        reader.seek(0)
        samples = resource_samples(reader, 6)
        self.assertEqual(samples[0]['peak_rss_kib'], 2)
        self.assertEqual(samples[0]['messages'], 3)


if __name__ == '__main__':
    unittest.main()
