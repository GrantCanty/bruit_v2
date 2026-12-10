import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from collector_environment import observe_egress, process_pressure, identity
from trace_tcp_control import capture, command


class CollectorEnvironmentTests(unittest.TestCase):
    def test_egress_keeps_only_valid_ip_and_colo(self):
        with patch('urllib.request.urlopen', return_value=io.BytesIO(b'ip=192.0.2.1\ncolo=ORD\ntoken=secret-marker\n')):
            result = observe_egress()
        self.assertEqual(result['public_ip'], '192.0.2.1')
        self.assertNotIn('secret-marker', json.dumps(result))
        with patch('urllib.request.urlopen', return_value=io.BytesIO(b'ip=secret-marker\n')):
            self.assertTrue(observe_egress()['unavailable'])

    def test_linux_pressure_is_process_scoped_and_rejects_cgroup_escape(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            process = root / 'proc/123'
            group = root / 'cgroup/job'
            process.mkdir(parents=True)
            group.mkdir(parents=True)
            (process / 'status').write_text('VmRSS: 123 kB\nThreads: 4\nName: secret-marker\n')
            (process / 'io').write_text('write_bytes: 555\n')
            (process / 'cgroup').write_text('0::/job\n')
            (group / 'cpu.stat').write_text('nr_throttled 7\nthrottled_usec 123\n')
            result = process_pressure(123, root / 'proc', root / 'cgroup')
            self.assertEqual(result['cgroup_cpu']['nr_throttled'], 7)
            self.assertNotIn('secret-marker', json.dumps(result))
            (process / 'cgroup').write_text('0::/../../outside\n')
            self.assertNotIn('cgroup_cpu', process_pressure(123, root / 'proc', root / 'cgroup'))

    def test_identity_changes_when_binary_or_local_sources_change(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'crates/test/src').mkdir(parents=True)
            (root / 'crates/test/src/lib.rs').write_text('initial')
            binary = root / 'binary'
            binary.write_bytes(b'one')
            with patch('subprocess.run', side_effect=OSError):
                first = identity(binary, root)
                binary.write_bytes(b'two')
                (root / 'crates/test/src/lib.rs').write_text('updated')
                second = identity(binary, root)
            self.assertNotEqual(first['binary_sha256'], second['binary_sha256'])
            self.assertNotEqual(first['source_files_sha256'], second['source_files_sha256'])

    def test_packet_command_is_numeric_control_filter_without_payload_output(self):
        args = command(['104.16.14.28', '104.16.15.28'], 12345)
        self.assertIn('tcp-fin|tcp-rst', args[-1])
        self.assertIn('port 12345', args[-1])
        self.assertFalse(any(flag in args for flag in ('-A', '-X', '-XX', '-w')))
        for peers in (['::1'], ['example.com'], ['1.2.3.4;echo secret']):
            with self.assertRaises(ValueError):
                command(peers)

    def test_packet_trace_caps_output_and_retains_partial_evidence(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            writer = root / 'fake-tcpdump'
            writer.write_text('#!/usr/bin/env python3\nimport os\nos.write(1,b"x"*100000)\n')
            writer.chmod(0o700)
            result = capture([str(writer)], root / 'out', 5, 8192)
            self.assertEqual(result['status'], 'limit_reached')
            self.assertLessEqual(sum(path.stat().st_size for path in (root / 'out').iterdir()), 8192)
            with self.assertRaises(FileExistsError):
                capture([str(writer)], root / 'out', 5, 8192)

    def test_packet_child_exit_race_preserves_manifest(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            writer = root / 'fake-tcpdump'
            # Fits in the pipe even on small-buffer Linux systems, so the child
            # can really exit while killpg reports that its group is gone.
            writer.write_text('#!/usr/bin/env python3\nimport os\nos.write(1,b"x"*5000)\n')
            writer.chmod(0o700)
            with patch('trace_tcp_control.os.killpg', side_effect=ProcessLookupError):
                result = capture([str(writer)], root / 'out', 5, 8192)
            self.assertEqual(result['status'], 'limit_reached')
            self.assertTrue((root / 'out/manifest.json').is_file())
