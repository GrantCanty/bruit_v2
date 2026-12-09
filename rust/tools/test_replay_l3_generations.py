import contextlib
import io
import json
from pathlib import Path
import tempfile
import unittest

from replay_l3_generations import replay_generations


class GenerationReplayTests(unittest.TestCase):
    def run_capture(self, rows):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            # A subprocess consuming the real FIFO: exit early on a marked
            # message to exercise broken-pipe recovery and later generations.
            binary = root / 'replay'
            binary.write_text('''#!/usr/bin/env python3
import json, sys
records = 0
with open(sys.argv[-1]) as source:
    for line in source:
        row = json.loads(line)
        records += 1
        if row.get('fail'):
            print('synthetic checksum rejection', file=sys.stderr)
            sys.exit(1)
print(json.dumps({'records': records}))
''')
            binary.chmod(0o700)
            config = root / 'config.toml'
            config.write_text('depth = 100\n')
            capture = root / 'capture.jsonl'
            original = ''.join(json.dumps(row) + '\n' for row in rows).encode()
            capture.write_bytes(original)
            with contextlib.redirect_stdout(io.StringIO()):
                result = replay_generations(binary, config, capture, root / 'output')
            self.assertEqual(capture.read_bytes(), original)
            self.assertEqual(list((root / 'output').glob('*.fifo')), [])
            self.assertEqual(json.loads((root / 'output/results.json').read_text()), result)
            return result

    def test_early_failure_does_not_skip_later_generation(self):
        rows = [{'kind': 'connected', 'generation': 1},
                {'kind': 'message', 'generation': 1, 'fail': True}]
        # Exceed the pipe capacity after child exit, guaranteeing the broken
        # writer path is exercised rather than just fitting all input in a pipe.
        rows += [{'kind': 'message', 'generation': 1, 'padding': 'x' * 100000} for _ in range(3)]
        rows += [{'kind': 'disconnected', 'generation': 1},
                 {'kind': 'connected', 'generation': 2},
                 {'kind': 'message', 'generation': 2},
                 {'kind': 'disconnected', 'generation': 2}]
        result = self.run_capture(rows)
        self.assertEqual(result['status'], 'completed')
        self.assertFalse(result['accepted'])
        self.assertEqual((result['passed'], result['failed']), (1, 1))
        self.assertIn('synthetic checksum rejection', result['generations'][0]['error_tail'])
        self.assertEqual(result['generations'][1]['report']['records'], 3)
        self.assertEqual(result['generations'][1]['first_record'], 7)

    def test_unclosed_last_generation_is_not_accepted(self):
        result = self.run_capture([{'kind': 'connected', 'generation': 1},
                                   {'kind': 'message', 'generation': 1}])
        self.assertFalse(result['accepted'])
        self.assertFalse(result['generations'][0]['closed'])


if __name__ == '__main__':
    unittest.main()
