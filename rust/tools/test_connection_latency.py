import unittest
from analyze_connection_latency import offset_interval, timestamp_ms


class ClockCalibrationTests(unittest.TestCase):
    def test_known_offset_is_inside_nonnegative_delay_interval(self):
        lower, upper = offset_interval(1000, 1042, 1120, 1122)
        self.assertEqual((lower, upper), (79, 121))
        self.assertLessEqual(lower, 100)
        self.assertGreaterEqual(upper, 100)

    def test_asymmetric_paths_do_not_force_half_rtt(self):
        lower, upper = offset_interval(1000, 1103, 1101, 1103)
        self.assertLessEqual(lower, 100)
        self.assertGreaterEqual(upper, 100)
        self.assertNotEqual((lower + upper) / 2, 100)
        # A negative corrected age remains visible rather than being clipped.
        self.assertLess(-200 + upper, 0)

    def test_invalid_server_interval_fails(self):
        with self.assertRaises(ValueError):
            offset_interval(1000, 1042, 1122, 1120)

    def test_timestamp_precision_and_timezone(self):
        self.assertEqual(timestamp_ms('1970-01-01T00:00:00.001234Z'), 1.234)
        self.assertEqual(timestamp_ms('1970-01-01T01:00:00+01:00'), 0)


if __name__ == '__main__': unittest.main()
