"""Verify the fresh-capture gate without exchange access."""
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch
import verify_kraken_replay


class VerificationTests(unittest.TestCase):
    def run_verification(self, root, accepted, exit_code=0):
        def capture(command, check):
            destination = Path(command[command.index('--output') + 1])
            destination.mkdir()
            (destination / 'results.json').write_text(json.dumps({'live_replay_comparable': accepted}))
            return SimpleNamespace(returncode=exit_code)
        with patch('sys.argv', ['verify', '--output', str(root)]), patch('verify_kraken_replay.subprocess.run', side_effect=capture) as run:
            if accepted and not exit_code:
                verify_kraken_replay.main()
            else:
                with self.assertRaises(SystemExit):
                    verify_kraken_replay.main()
            return run.call_count

    def test_two_additional_fresh_captures_follow_successful_initial_capture(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / 'verification'
            self.assertEqual(self.run_verification(root, True), 3)
            self.assertEqual(json.loads((root / 'verification.json').read_text())['status'], 'passed')

    def test_failure_retains_evidence_and_prevents_additional_captures(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / 'verification'
            self.assertEqual(self.run_verification(root, False), 1)
            self.assertEqual(json.loads((root / 'verification.json').read_text())['status'], 'failed')

    def test_process_failure_cannot_be_overridden_by_positive_report(self):
        with tempfile.TemporaryDirectory() as directory:
            self.assertEqual(self.run_verification(Path(directory) / 'verification', True, 1), 1)


if __name__ == '__main__':
    unittest.main()
