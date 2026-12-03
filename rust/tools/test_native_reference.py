import json
from pathlib import Path
import sys
import tempfile
import unittest
from native_reference import NativeReference, book_timeline, run_pair
from compare_saved_feed import distribution


def tape(path, offsets, price='1.00'):
    lines = []
    for i, offset in enumerate(offsets):
        payload = '{"channel":"book","data":[{"symbol":"BTC/USD","price":' + price + ',"marker":' + str(i) + '}]}'
        lines.append('{"kind":"message","generation":1,"received_ms":0,"message":' + payload + ',"received_offset_ns":' + str(offset) + '}\n')
    path.write_text(''.join(lines))


class NativeReferenceTests(unittest.TestCase):
    def test_constant_clock_offsets_do_not_become_network_latency(self):
        with tempfile.TemporaryDirectory() as directory:
            a, b = [Path(directory) / name for name in ['a', 'b']]
            tape(a, [0, 1000000, 2000000]); tape(b, [10000, 1010000, 2010000])
            reference = NativeReference(a, b, distribution)
            result = reference.compare([{'received_offset_ns': v} for v in [500000, 1500000, 2500000]], 0)
            self.assertTrue(result['accepted'])
            self.assertEqual(reference.summary['per_symbol']['BTC/USD']['timing']['median_centered_phase_abs_ns']['p99'], 0)

    def test_replay_tail_larger_than_native_variation_fails(self):
        with tempfile.TemporaryDirectory() as directory:
            a, b = [Path(directory) / name for name in ['a', 'b']]
            tape(a, [0, 1000000, 2000000]); tape(b, [10000, 1010000, 2010000])
            reference = NativeReference(a, b, distribution)
            result = reference.compare([{'received_offset_ns': v} for v in [500000, 1500000, 10500000]])
            self.assertFalse(result['accepted'])

    def test_exact_numeric_tokens_are_preserved_for_payload_matching(self):
        with tempfile.TemporaryDirectory() as directory:
            a, b = [Path(directory) / name for name in ['a', 'b']]
            tape(a, [0, 1, 2], '1.00'); tape(b, [0, 1, 2], '1.0')
            self.assertNotEqual(book_timeline(a)[0]['payload_sha256'], book_timeline(b)[0]['payload_sha256'])
            with self.assertRaises(RuntimeError):
                NativeReference(a, b, distribution)

    def test_missing_native_payloads_cannot_silently_reduce_coverage(self):
        with tempfile.TemporaryDirectory() as directory:
            a, b = [Path(directory) / name for name in ['a', 'b']]
            tape(a, [0, 1, 2]); tape(b, [0, 1])
            with self.assertRaises(RuntimeError):
                NativeReference(a, b, distribution)

    def test_two_process_outputs_are_retained_and_parsed(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            commands = [[sys.executable, '-c', f'print({json.dumps(json.dumps({"id": i}))})'] for i in [1, 2]]
            reports = run_pair(commands, root, ['a', 'b'], 5)
            self.assertEqual(reports, [{'id': 1}, {'id': 2}])
            self.assertTrue((root / 'a.log').exists())
            self.assertTrue((root / 'b.json').exists())


if __name__ == '__main__':
    unittest.main()
