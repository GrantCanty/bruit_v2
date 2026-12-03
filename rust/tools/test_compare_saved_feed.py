"""Offline checks for acceptance and timing-report semantics (no sockets)."""
import unittest
from compare_saved_feed import phase_summary, stage_comparison, stage_summary


class ComparisonTests(unittest.TestCase):
    def test_tail_failure_is_not_hidden_by_matching_median(self):
        live = {'decode_ns': {'p50': 1000, 'p95': 2000, 'p99': 3000}}
        replay = {'decode_ns': {'p50': 1000, 'p95': 2000, 'p99': 30000}}
        checks = stage_comparison(live, replay, .25, 25000)
        self.assertTrue(checks['decode_ns/p50']['accepted'])
        self.assertFalse(checks['decode_ns/p99']['accepted'])

    def test_centering_removes_offset_but_keeps_drift(self):
        summary = phase_summary([100, 200, 300], [0, 100, 200])
        self.assertEqual(summary['first_frame_abs_ns']['p99'], 100)
        self.assertEqual(summary['median_centered_abs_ns']['p99'], 0)
        summary = phase_summary([0, 150, 300], [0, 100, 200])
        self.assertEqual(summary['median_centered_abs_ns']['p99'], 50)
        self.assertEqual(summary['interarrival_abs_ns']['p99'], 50)

    def test_stale_dequeues_are_accounted_for_and_duplicates_fail(self):
        fields = ['preparation_ns', 'decode_ns', 'book_view_ns', 'publish_preparation_ns', 'handoff_ns', 'total_ns']
        samples = [dict.fromkeys(fields, 10) | {'generation': 1, 'sequence': i, 'frame_id': i} for i in [1, 2]]
        report = {'events': 1, 'metrics': {'stale_events': 1}, 'stage_trace': samples}
        self.assertEqual(stage_summary(report)['total_ns']['p99'], 10)
        samples[1]['frame_id'] = 1
        with self.assertRaises(RuntimeError):
            stage_summary(report)
        report['stage_trace'] = []
        with self.assertRaises(RuntimeError):
            stage_summary(report)


if __name__ == '__main__':
    unittest.main()
