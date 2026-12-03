import json
from pathlib import Path
import tempfile
import unittest
from validate_streaming_capacity import repeat_capture


class ExtendedWorkloadTests(unittest.TestCase):
    def test_exact_numeric_tokens_survive_repetition_and_clocks_are_monotonic(self):
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / 'source.jsonl'
            destination = Path(directory) / 'repeated.jsonl'
            payload = '{"channel":"book","data":[{"price":1.2300,"qty":1e-8}]}'
            source.write_text('{"kind":"connected","generation":7,"received_ms":123}\n'
                              + '{"kind":"message","generation":7,"received_ms":124,"message":' + payload
                              + ',"received_offset_ns":1000}\n'
                              + '{"kind":"disconnected","generation":7,"received_ms":125}\n')
            repeat_capture(source, destination, 3)
            lines = destination.read_text().splitlines()
            self.assertEqual(len(lines), 5)
            for line in lines[1:-1]:
                self.assertIn('"message":' + payload, line)
            records = [json.loads(line) for line in lines]
            self.assertEqual([r['received_ms'] for r in records], [1, 2, 3, 4, 5])
            self.assertEqual([r['received_offset_ns'] for r in records[1:-1]], [0, 1000000, 2000000])
            with self.assertRaises(FileExistsError):
                repeat_capture(source, destination, 3)


if __name__ == '__main__':
    unittest.main()
