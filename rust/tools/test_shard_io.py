import tempfile
import unittest
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))

from replay_checkpoints import resume_location
from replay_dataset import rows
from replay_hub import needed_files
from shard_io import compress_file_zstd, open_shard, uncompressed_bytes


class ShardIoZstdTests(unittest.TestCase):
    def test_compress_and_seek_matches_uncompressed_rows(self):
        sample_lines = [
            b'{"kind":"connected","generation":1,"received_ms":1000}\n',
            b'{"kind":"message","generation":1,"received_ms":1001,"message":{"channel":"trade"}}\n',
            b'{"kind":"disconnected","generation":1,"received_ms":1002}\n',
        ]
        with tempfile.TemporaryDirectory() as td:
            raw = Path(td) / '000000.jsonl'
            zst = Path(td) / '000000.jsonl.zst'
            raw.write_bytes(b''.join(sample_lines))
            comp_bytes, comp_sha = compress_file_zstd(raw, zst)
            self.assertGreater(comp_bytes, 0)
            self.assertEqual(len(comp_sha), 64)

            # Full read parity
            raw_rows = list(rows(raw))
            zst_rows = list(rows(zst))
            self.assertEqual(raw_rows, zst_rows)

            # Seeking to exact start of 2nd record (uncompressed offset)
            off2 = len(sample_lines[0])
            self.assertEqual(list(rows(raw, start=off2)), list(rows(zst, start=off2)))
            with open_shard(zst, start_byte=off2) as fh:
                self.assertEqual(fh.readline(), sample_lines[1])

    def test_resume_location_uses_uncompressed_bytes(self):
        entries = [
            {'path': 'level3/000000.jsonl.zst', 'bytes': 200, 'uncompressed_bytes': 1000},
            {'path': 'level3/000001.jsonl.zst', 'bytes': 210, 'uncompressed_bytes': 1000},
        ]
        self.assertEqual(uncompressed_bytes(entries[0]), 1000)
        self.assertEqual(resume_location(entries, 1250), (1, 250))

    def test_needed_files_accepts_zst_shards(self):
        sha = 'a' * 64
        manifest = {
            'schema_version': 1,
            'status': 'completed',
            'accepted': True,
            'signature': {'symbols': ['BTC/USD']},
            'segments': [{'feed': 'trades', 'generation': 1, 'active_start_ns': 1000, 'active_end_ns': 2000}],
            'shards': [{
                'path': 'trades/000000.jsonl.zst',
                'segment': 0,
                'bytes': 120,
                'uncompressed_bytes': 800,
                'sha256': sha,
                'compression': 'zstd',
                'exchange_min_ns': 1000,
                'exchange_max_ns': 1900,
            }],
            'checkpoints': [],
        }
        selected = needed_files(
            manifest,
            '1970-01-01T00:00:00.000001000Z',
            '1970-01-01T00:00:00.000002000Z',
            'trades',
            'BTC/USD',
        )
        self.assertEqual(len(selected), 1)
        self.assertEqual(selected[0]['path'], 'trades/000000.jsonl.zst')


if __name__ == '__main__':
    unittest.main()
