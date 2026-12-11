import json
import os
from pathlib import Path
import subprocess
import shutil
import tempfile
import unittest

import test_replay_dataset as fixtures
from replay_checkpoints import attach, fork_dataset
from replay_dataset import build, iter_range
from replay_hub import needed_files
from stitch_l3 import sha256

ROOT = Path(__file__).resolve().parents[2]
BINARY = Path(os.environ.get('BRUIT_TEST_BINARY', ROOT/'rust/target/debug/bruit'))
EXPORTER = Path(os.environ.get('BRUIT_CHECKPOINT_BINARY', ROOT/'rust/target/debug/examples/l3_checkpoints'))


@unittest.skipUnless(BINARY.exists() and EXPORTER.exists(), 'build bruit and l3_checkpoints first')
class CheckpointDatasetTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        run = fixtures.DatasetTests.run_folder(self, 'run', 0)
        self.original = self.root/'original'
        self.manifest = build([run], self.original, BINARY, shard_bytes=300,
                              max_output_bytes=10**7, reserve_bytes=1024)

    def observations(self, root):
        return [(item['raw'], item['event_id'], item['wire_index'])
                for item in iter_range(root, '2026-12-10T12:00:01Z', '2026-12-10T12:00:03Z',
                                       'level3', 'BTC/USD') if item['active_data_indices']]

    def test_native_checkpoint_fork_range_and_stable_event_identity(self):
        parent_hash = sha256(self.original/'manifest.json')
        enriched = self.root/'enriched'
        fork_dataset(self.original, enriched)
        result = attach(enriched, EXPORTER, interval_records=1,
                        max_checkpoint_bytes=1024**2, reserve_bytes=1024)
        self.assertEqual(self.observations(enriched), self.observations(self.original))
        self.assertEqual(sha256(self.original/'manifest.json'), parent_hash)
        self.assertEqual((self.original/self.manifest['shards'][0]['path']).stat().st_ino,
                         (enriched/self.manifest['shards'][0]['path']).stat().st_ino)
        selected = needed_files(result, '2026-12-10T12:00:01Z', '2026-12-10T12:00:03Z',
                                'level3', 'BTC/USD')
        self.assertTrue(any(e['path'].startswith('checkpoints/') for e in selected))
        self.assertNotIn('level3/000000.jsonl', [e['path'] for e in selected])
        quiet = list(iter_range(enriched, '2026-12-10T12:00:01.1Z', '2026-12-10T12:00:01.2Z',
                                 'level3', 'BTC/USD'))
        self.assertTrue(any(item['derived_checkpoint'] for item in quiet))
        self.assertFalse(any(item['active_data_indices'] for item in quiet))
        warmup = list(iter_range(enriched, '2026-12-10T12:00:02Z', '2026-12-10T12:00:03Z',
                                  'level3', 'BTC/USD', warmup_start='2026-12-10T12:00:01Z'))
        self.assertEqual(sum(bool(x['warmup_data_indices']) for x in warmup), 1)
        self.assertEqual(sum(bool(x['active_data_indices']) for x in warmup), 1)
        items = list(iter_range(enriched, '2026-12-10T12:00:01Z', '2026-12-10T12:00:03Z', 'level3', 'BTC/USD'))
        replay = self.root/'resumed.jsonl'
        with replay.open('wb') as output:
            for item in items:
                output.write(item['raw'])
            last = json.loads(items[-1]['raw'])
            output.write((json.dumps(dict(kind='disconnected', generation=last['generation'],
                                          received_ms=last['received_ms']))+'\n').encode())
        check = subprocess.run([str(BINARY), '--config', str(enriched/'config.toml'), 'replay-l3', str(replay)],
                               capture_output=True, timeout=30)
        self.assertEqual(check.returncode, 0, check.stderr.decode())
        point = next(e for e in selected if e['path'].startswith('checkpoints/'))
        path = enriched/point['path']
        path.write_bytes(path.read_bytes()+b' ')
        with self.assertRaisesRegex(ValueError, 'Checkpoint integrity'):
            self.observations(enriched)

    def test_export_failure_preserves_accepted_parent(self):
        enriched = self.root/'failed'
        fork_dataset(self.original, enriched)
        original_hash = sha256(enriched/'manifest.json')
        with self.assertRaisesRegex(ValueError, 'export failed'):
            attach(enriched, Path(shutil.which('false')), max_checkpoint_bytes=1024**2, reserve_bytes=1024)
        self.assertEqual(sha256(enriched/'manifest.json'), original_hash)
        status = json.loads((enriched/'checkpoint-work/status.json').read_text())
        self.assertEqual(status['status'], 'failed')


if __name__ == '__main__':
    unittest.main()
