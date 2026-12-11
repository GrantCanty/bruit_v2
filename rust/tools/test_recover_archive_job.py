from pathlib import Path
import json
import os
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from recover_archive_job import serial_api,rate_limit_delay,worker,RUN
from replay_checkpoints import attach
from stitch_l3 import sha256

ROOT=Path(__file__).resolve().parents[2]
BINARY=Path(os.environ.get('BRUIT_TEST_BINARY',ROOT/'rust/target/debug/bruit'))
EXPORTER=Path(os.environ.get('BRUIT_CHECKPOINT_BINARY',ROOT/'rust/target/debug/examples/l3_checkpoints'))


class RecoveryTests(unittest.TestCase):
    @unittest.skipUnless(BINARY.exists() and EXPORTER.exists(),'build native replay/checkpoint tools')
    def test_worker_converts_into_fresh_jobs_parent_with_native_acceptance(self):
        import test_replay_dataset as fixtures
        with tempfile.TemporaryDirectory() as temporary:
            root=Path(temporary);original=fixtures.DatasetTests.run_folder(SimpleNamespace(root=root),'original',0)
            source=root/'source';release=source/'rust/target/release';(release/'examples').mkdir(parents=True)
            (release/'bruit').symlink_to(BINARY);(release/'examples/l3_checkpoints').symlink_to(EXPORTER)
            folder=root/'catalog';folder.mkdir();config=(original/'config.toml').read_bytes();(folder/'config.toml').write_bytes(config)
            objects={f'raw/{f}.jsonl':dict(path=f'runs/{RUN}/raw/{f}.jsonl',bytes=(original/f'raw/{f}.jsonl').stat().st_size,
                sha256=sha256(original/f'raw/{f}.jsonl')) for f in ('level3','trades')}
            catalog=dict(accepted=True,kind='immutable_source_ownership_catalog',revision='a'*40,
                sources=[dict(run=RUN,ownership=dict(start_ns=1796904000000000000,end_ns=None),
                    readiness=dict(ready_ns=1796904000000000000),objects=objects,config_path='config.toml',config_sha256=sha256(original/'config.toml'))])
            (folder/'catalog.json').write_text(json.dumps(catalog))
            def copied(address,entry,destination,budget):
                destination.write_bytes((original/'raw'/destination.name).read_bytes())
                return dict(bytes=entry['bytes'],sha256=entry['sha256'],full_hash_verified=True,reused=False)
            def checkpoints(path,binary,**kwargs):
                return attach(path,binary,interval_records=1,max_checkpoint_bytes=2*1024**2,reserve_bytes=1024)
            self.assertFalse((root/'jobs').exists())
            with patch('archive_replay.download',copied),patch('archive_replay.attach',checkpoints):worker(root,source,'convert')
            report=json.loads((root/'jobs'/RUN/'job.json').read_text())
            self.assertTrue(report['accepted']);self.assertGreater(report['checkpoints'],0)

    def test_nested_rate_limit_and_excessive_wait(self):
        error=RuntimeError('wrapped');cause=RuntimeError('rate limit')
        cause.response=SimpleNamespace(status_code=429,headers={'Retry-After':'90'})
        error.__cause__=cause;self.assertEqual(rate_limit_delay(error),90)
        cause.response.headers['Retry-After']='900'
        with self.assertRaises(ValueError):rate_limit_delay(error)
        cause.response.status_code=403;self.assertIsNone(rate_limit_delay(error))

    def test_serial_retry_is_bounded_and_charges_extra_payload(self):
        class Fake:
            def __init__(self,token):self.calls=0;self.threads=[]
            def create_commit(self,*,num_threads=5):self.threads.append(num_threads)
            def upload_folder(self,**kwargs):
                self.calls+=1;self.create_commit(num_threads=5)
                if self.calls==1:
                    error=RuntimeError('429');error.response=SimpleNamespace(status_code=429,headers={'Retry-After':'1'})
                    raise error
                return 'accepted'
        with tempfile.TemporaryDirectory() as temporary:
            root=Path(temporary);(root/'manifest.json').write_bytes(b'{}');charges=[];waits=[]
            budget=SimpleNamespace(reserve_publication=charges.append,check=lambda:None)
            api=serial_api('unused-test',budget,base=Fake,sleep=waits.append)
            result=api.upload_folder(folder_path=root,path_in_repo='derived/replay/new',allow_patterns=['manifest.json'])
            self.assertEqual(result,'accepted');self.assertEqual(api.threads,[1,1])
            self.assertEqual(charges,[2]);self.assertEqual(waits,[1])

    def test_other_failures_and_second_rate_limit_propagate(self):
        for status in (403,429):
            class Fake:
                def __init__(self,token):self.calls=0
                def create_commit(self,*,num_threads=5):pass
                def upload_folder(self,**kwargs):
                    self.calls+=1;error=RuntimeError('upload failed')
                    error.response=SimpleNamespace(status_code=status,headers={'Retry-After':'1'});raise error
            with tempfile.TemporaryDirectory() as temporary:
                root=Path(temporary);(root/'manifest.json').write_bytes(b'{}')
                api=serial_api('unused-test',SimpleNamespace(reserve_publication=lambda n:None,check=lambda:None),base=Fake,sleep=lambda n:None)
                with self.assertRaises(RuntimeError):api.upload_folder(folder_path=root,path_in_repo='derived/replay/new',allow_patterns=['manifest.json'])
                self.assertEqual(api.calls,2 if status==429 else 1)


if __name__=='__main__':unittest.main()
