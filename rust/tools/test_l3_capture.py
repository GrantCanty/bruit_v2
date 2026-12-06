import copy
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from capture_l3 import assess, progress_counts


class L3CaptureTests(unittest.TestCase):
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


if __name__=='__main__':unittest.main()
