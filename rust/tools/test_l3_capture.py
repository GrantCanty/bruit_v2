import copy
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from capture_l3 import assess, progress_counts, storage_error, storage_observation


class L3CaptureTests(unittest.TestCase):
    def test_shared_budget_counts_builds_both_feeds_and_temporary_files(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            for name,size in [('target/binary',13),('run/raw/level3.jsonl',17),('run/raw/trades.jsonl',19),('upload.tmp',23)]:
                path=root/name;path.parent.mkdir(parents=True,exist_ok=True);path.write_bytes(b'x'*size)
            # A directory symlink must not cause recursive scanning or double counting.
            (root/'loop').symlink_to(root,target_is_directory=True)
            observation=storage_observation(root)
            self.assertEqual(observation['file_bytes'],72+(root/'loop').lstat().st_size)
            self.assertGreater(observation['filesystem_free_bytes'],0)

    def test_shared_budget_reserves_headroom_and_checks_actual_free_space(self):
        observation={'file_bytes':18*1024**3,'filesystem_free_bytes':30*1024**3}
        self.assertIsNone(storage_error(observation,20480,512))
        observation['file_bytes']=19968*1024**2
        self.assertIn('total storage budget',storage_error(observation,20480,512))
        observation['file_bytes']=1;observation['filesystem_free_bytes']=512*1024**2
        self.assertIn('filesystem free space',storage_error(observation,20480,512))

    def test_shared_budget_stops_process_and_retains_partial_capture(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory);binary=root/'bin';binary.mkdir();fake=binary/'bruit'
            fake.write_text('''#!/usr/bin/env python3
import json, signal, sys, time
from pathlib import Path
raw=Path(sys.argv[sys.argv.index('--record')+1]);raw.mkdir()
def stop(*unused):
    (raw/'stopped').write_text('graceful');sys.exit(0)
signal.signal(signal.SIGINT,stop)
(raw/'level3.jsonl').write_bytes(b'x'*(2200*1024))
(raw/'trades.jsonl').write_text('trade evidence')
time.sleep(30)
''');fake.chmod(0o755)
            env=os.environ.copy();env.update(KRAKEN_API_KEY='local-test',KRAKEN_API_SECRET='local-test')
            output=root/'capture'
            result=subprocess.run([sys.executable,str(Path(__file__).with_name('capture_l3.py')),'--output',str(output),'--bin-dir',str(binary),'--seconds','30','--max-capture-mib','0','--max-total-disk-mib','3','--disk-headroom-mib','1','--storage-root',str(root)],env=env,capture_output=True,timeout=15)
            self.assertNotEqual(result.returncode,0)
            manifest=json.loads((output/'results.json').read_text())
            self.assertEqual(manifest['status'],'failed')
            self.assertIn('total storage budget',manifest['error'])
            self.assertEqual(manifest['limits']['capture_mib_per_feed'],0)
            self.assertGreater(manifest['storage']['file_bytes'],2*1024**2)
            self.assertEqual((output/'raw/stopped').read_text(),'graceful')
            self.assertEqual((output/'raw/trades.jsonl').read_text(),'trade evidence')

    def test_disabled_per_feed_cap_requires_a_shared_budget(self):
        with tempfile.TemporaryDirectory() as directory:
            output=Path(directory)/'capture'
            result=subprocess.run([sys.executable,str(Path(__file__).with_name('capture_l3.py')),'--output',str(output),'--max-capture-mib','0'],capture_output=True,timeout=10)
            self.assertEqual(result.returncode,2)
            self.assertIn(b'requires --max-total-disk-mib',result.stderr)
            self.assertFalse(output.exists())

    def test_shared_budget_remains_active_during_replay(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory);binary=root/'bin';binary.mkdir();fake=binary/'bruit'
            fake.write_text('''#!/usr/bin/env python3
import json, signal, sys, time
from pathlib import Path
metrics={'market_sessions_ready':1,'book_updates':1,'trades':1,'queue_overflows':0,'market_failures':{},'reconnects':0,'stale_events':0,'recorded':1,'messages':1}
report={'events':1,'metrics':metrics}
if 'collect-l3' in sys.argv:
    raw=Path(sys.argv[sys.argv.index('--record')+1]);raw.mkdir()
    for name in ['level3','trades']:(raw/(name+'.jsonl')).write_text('evidence')
    print(json.dumps({'level3':report,'trades':report}))
else:
    raw=Path(sys.argv[sys.argv.index('replay-l3')+1]).parent
    def stop(*unused):
        (raw/'replay-stopped').write_text('graceful');sys.exit(0)
    signal.signal(signal.SIGINT,stop)
    (raw/'replay-temporary').write_bytes(b'x'*(2200*1024))
    time.sleep(30)
''');fake.chmod(0o755)
            env=os.environ.copy();env.update(KRAKEN_API_KEY='local-test',KRAKEN_API_SECRET='local-test')
            output=root/'capture'
            result=subprocess.run([sys.executable,str(Path(__file__).with_name('capture_l3.py')),'--output',str(output),'--bin-dir',str(binary),'--seconds','30','--max-capture-mib','0','--max-total-disk-mib','3','--disk-headroom-mib','1','--storage-root',str(root)],env=env,capture_output=True,timeout=15)
            self.assertNotEqual(result.returncode,0)
            manifest=json.loads((output/'results.json').read_text())
            self.assertIn('total storage budget',manifest['error'])
            self.assertEqual((output/'raw/replay-stopped').read_text(),'graceful')
            self.assertEqual((output/'raw/level3.jsonl').read_text(),'evidence')

    def test_progress_preserves_stale_reasons_and_unknown_counters(self):
        counters=progress_counts({'messages':123,'stale_events':4,'stale_exchange_events':3,'stale_local_events':1,'stale_generation_events':0,'reconnects':2,'queue_overflows':5})
        self.assertEqual(counters['stale_events'],4)
        self.assertEqual(counters['stale_exchange_events']+counters['stale_local_events']+counters['stale_generation_events'],4)
        self.assertEqual(counters['queue_overflows'],5)
        self.assertIsNone(progress_counts({'messages':1})['queue_overflows'])

    def test_missing_credentials_fail_before_creating_output(self):
        with tempfile.TemporaryDirectory() as directory:
            output=Path(directory)/'capture';env=os.environ.copy()
            env.pop('KRAKEN_API_KEY',None);env.pop('KRAKEN_API_SECRET',None)
            result=subprocess.run([sys.executable,str(Path(__file__).with_name('capture_l3.py')),'--output',str(output)],env=env,capture_output=True,timeout=10)
            self.assertEqual(result.returncode,2);self.assertFalse(output.exists())

    def test_unready_process_stops_early_and_retains_failed_manifest(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory);binary=root/'bin';binary.mkdir();fake=binary/'bruit'
            fake.write_text('#!/usr/bin/env python3\nimport time\ntime.sleep(30)\n');fake.chmod(0o755)
            env=os.environ.copy();env.update(KRAKEN_API_KEY='local-test',KRAKEN_API_SECRET='local-test')
            output=root/'parent'/'capture'
            result=subprocess.run([sys.executable,str(Path(__file__).with_name('capture_l3.py')),'--output',str(output),'--bin-dir',str(binary),'--seconds','30','--startup-timeout-secs','1'],env=env,capture_output=True,timeout=10)
            self.assertNotEqual(result.returncode,0)
            manifest=json.loads((output/'results.json').read_text())
            self.assertEqual(manifest['status'],'failed');self.assertIn('startup readiness timeout',manifest['error']);self.assertLess(manifest['elapsed_seconds'],5)

    def fixture(self):
        metrics={'market_sessions_ready':1,'book_updates':10,'trades':10,'queue_overflows':0,'market_failures':{},'reconnects':0,'stale_events':0,'recorded':14,'messages':12}
        report={name:{'events':10,'metrics':copy.deepcopy(metrics)} for name in ['level3','trades']}
        return report,copy.deepcopy(report)

    def test_complete_replay_and_freshness_acceptance(self):
        report,replay=self.fixture()
        self.assertTrue(assess(report,replay)['accepted'])

    def test_stale_data_is_retained_and_never_relabeled_as_fresh(self):
        report,replay=self.fixture();report['level3']['events']=9;report['level3']['metrics']['stale_events']=1
        result=assess(report,replay)
        self.assertTrue(result['integrity_accepted']);self.assertFalse(result['freshness_accepted']);self.assertFalse(result['accepted'])

    def test_lost_record_missing_payload_and_reconnect_cannot_pass(self):
        for field,value in [('recorded',13),('messages',11),('reconnects',1),('market_sessions_ready',0),('market_failures',{'checksum_failure':1})]:
            with self.subTest(field=field):
                report,replay=self.fixture();report['level3']['metrics'][field]=value
                self.assertFalse(assess(report,replay)['integrity_accepted'])

    def test_post_replay_zstd_compression_replaces_raw_jsonl_after_verification(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory);binary=root/'bin';binary.mkdir();fake=binary/'bruit'
            fake.write_text('''#!/usr/bin/env python3
import json, sys
from pathlib import Path
metrics={'market_sessions_ready':1,'book_updates':1,'trades':1,'queue_overflows':0,'market_failures':{},'reconnects':0,'stale_events':0,'recorded':1,'messages':1}
report={'events':1,'metrics':metrics}
if 'collect-l3' in sys.argv:
    raw=Path(sys.argv[sys.argv.index('--record')+1]);raw.mkdir()
    for name in ['level3','trades']:(raw/(name+'.jsonl')).write_text('{"kind":"connected","generation":0,"received_ms":1}\\n')
    print(json.dumps({'level3':report,'trades':report}))
else:
    target=Path(sys.argv[sys.argv.index('replay-l3')+1])
    assert target.suffix=='.jsonl' and target.exists()
    print(json.dumps(report))
''');fake.chmod(0o755)
            env=os.environ.copy();env.update(KRAKEN_API_KEY='local-test',KRAKEN_API_SECRET='local-test')
            output=root/'capture'
            result=subprocess.run([sys.executable,str(Path(__file__).with_name('capture_l3.py')),'--output',str(output),'--bin-dir',str(binary),'--seconds','10','--compress','zstd'],env=env,capture_output=True,timeout=15)
            self.assertEqual(result.returncode,0,result.stderr.decode())
            manifest=json.loads((output/'results.json').read_text())
            self.assertEqual(manifest['status'],'completed')
            self.assertEqual(manifest['raw_compression']['codec'],'zstd')
            for name in ['level3','trades']:
                self.assertFalse((output/'raw'/(name+'.jsonl')).exists())
                zst=output/'raw'/(name+'.jsonl.zst')
                self.assertTrue(zst.exists())
                entry=manifest['raw_compression']['files']['raw/'+name+'.jsonl.zst']
                self.assertEqual(entry['bytes'],zst.stat().st_size)
                self.assertGreater(entry['uncompressed_bytes'],0)


if __name__=='__main__':unittest.main()
