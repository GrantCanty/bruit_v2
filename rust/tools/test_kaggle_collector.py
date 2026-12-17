import hashlib
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
import run_kaggle_collector as rkc


class KaggleCollectorTests(unittest.TestCase):
    def test_required_rust_tuple_reads_workspace_cargo_toml(self):
        rust_toml = Path(__file__).resolve().parents[1] / 'Cargo.toml'
        self.assertGreaterEqual(rkc.required_rust_tuple(rust_toml), (1, 100, 0))

    def test_build_upload_manifest_includes_zst_and_excludes_partials(self):
        with tempfile.TemporaryDirectory() as tmp:
            run_dir = Path(tmp) / '20261217T000000Z-deadbeef'
            (run_dir / 'raw').mkdir(parents=True)
            (run_dir / 'config.toml').write_text('depth = 100\n')
            (run_dir / 'raw/level3.jsonl.zst').write_bytes(b'zst-l3')
            (run_dir / 'raw/trades.jsonl.zst').write_bytes(b'zst-trades')
            (run_dir / 'raw/level3.jsonl.zst.partial').write_bytes(b'ignore-me')
            (run_dir / 'results.json').write_text(json.dumps({
                'status': 'completed',
                'accepted': True,
                'integrity_accepted': True,
                'freshness_accepted': True,
                'seconds_requested': 60,
                'limits': {'total_disk_mib': 20480},
                'raw_compression': {'codec': 'zstd'},
            }))

            manifest = rkc.build_upload_manifest(run_dir, '20261217T000000Z-deadbeef')
            self.assertEqual(manifest['schema_version'], 1)
            self.assertTrue(manifest['accepted'])
            self.assertEqual(manifest['raw_compression'], {'codec': 'zstd'})
            self.assertIn('raw/level3.jsonl.zst', manifest['files'])
            self.assertIn('raw/trades.jsonl.zst', manifest['files'])
            self.assertNotIn('raw/level3.jsonl.zst.partial', manifest['files'])
            self.assertEqual(
                manifest['files']['raw/level3.jsonl.zst'],
                {
                    'bytes': 6,
                    'sha256': hashlib.sha256(b'zst-l3').hexdigest(),
                },
            )

    def test_upload_run_writes_manifest_and_passes_allow_patterns(self):
        with tempfile.TemporaryDirectory() as tmp:
            run_dir = Path(tmp) / 'run-1'
            (run_dir / 'raw').mkdir(parents=True)
            (run_dir / 'config.toml').write_text('depth = 100\n')
            (run_dir / 'results.json').write_text(json.dumps({'status': 'completed'}))
            (run_dir / 'raw/level3.jsonl.zst').write_bytes(b'l3')
            (run_dir / 'raw/trades.jsonl.zst').write_bytes(b'tr')

            calls = []

            class FakeResult:
                oid = 'abc123'

            class FakeApi:
                def upload_folder(self, **kwargs):
                    calls.append(kwargs)
                    return FakeResult()

            info = rkc.upload_run(run_dir, 'run-1', repo_id='cheoso/kraken_trading', api=FakeApi())
            self.assertEqual(info['revision'], 'abc123')
            self.assertTrue((run_dir / 'upload-manifest.json').is_file())
            self.assertEqual(len(calls), 1)
            self.assertEqual(calls[0]['path_in_repo'], 'runs/run-1')
            self.assertIn('raw/level3.jsonl.zst', calls[0]['allow_patterns'])
            self.assertIn('upload-manifest.json', calls[0]['allow_patterns'])

    def test_main_requires_env_credentials_without_leaking(self):
        with patch.dict(os.environ, {}, clear=True):
            with self.assertRaises(SystemExit) as ctx:
                rkc.main(['--skip-build', '--skip-upload'])
            self.assertEqual(ctx.exception.code, 2)

        with patch.dict(os.environ, {'KRAKEN_API_KEY': 'k', 'KRAKEN_API_SECRET': 's'}, clear=True):
            with self.assertRaises(SystemExit) as ctx:
                rkc.main(['--skip-build'])
            self.assertEqual(ctx.exception.code, 2)


if __name__ == '__main__':
    unittest.main()
