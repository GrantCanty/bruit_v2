import copy
import hashlib
import json
import os
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from archive_acceptance import accept
from archive_replay import Budget,Limits,run_job
from replay_archive_registry import iter_registry_range
from replay_checkpoints import attach
from replay_dataset import iter_range

ROOT=Path(__file__).resolve().parents[2]
BINARY=Path(os.environ.get('BRUIT_TEST_BINARY',ROOT/'rust/target/debug/bruit'))
EXPORTER=Path(os.environ.get('BRUIT_CHECKPOINT_BINARY',ROOT/'rust/target/debug/examples/l3_checkpoints'))


@unittest.skipUnless(BINARY.exists() and EXPORTER.exists(),'build native replay and checkpoint tools')
class ArchiveAcceptanceTests(unittest.TestCase):
    def test_native_job_audit_public_range_and_registry_share_exact_wire_identities(self):
        import test_replay_dataset as fixtures
        with tempfile.TemporaryDirectory() as temporary:
            self.root=Path(temporary);original=fixtures.DatasetTests.run_folder(self,'original',0)
            for feed in ('level3','trades'):
                path=original/f'raw/{feed}.jsonl';rows=[json.loads(line) for line in path.read_text().splitlines()]
                messages=[]
                for second in range(60):
                    row=copy.deepcopy(rows[1]);row.update(received_ms=101+second,received_offset_ns=second+1)
                    row['message']['data'][0]['timestamp']=f'2026-12-10T12:00:{second:02d}Z'
                    if feed=='trades':row['message']['data'][0]['trade_id']=second
                    messages.append(row)
                rows[-1]['received_ms']=161
                path.write_text(''.join(json.dumps(row)+'\n' for row in [rows[0]]+messages+[rows[-1]]))
            config=self.root/'config.toml';config.write_bytes((original/'config.toml').read_bytes())
            objects={f'raw/{f}.jsonl':dict(path=f'runs/run/raw/{f}.jsonl',
                bytes=(original/f'raw/{f}.jsonl').stat().st_size,
                sha256=hashlib.sha256((original/f'raw/{f}.jsonl').read_bytes()).hexdigest()) for f in ('level3','trades')}
            low=1796904000000000000
            catalog=dict(schema_version=1,kind='immutable_source_ownership_catalog',accepted=True,
                revision='a'*40,repo='test/dataset',signature=dict(symbols=['BTC/USD'],depth=10,
                    l3_websocket_url=None,websocket_url=None),sources=[dict(run='run',objects=objects,
                    config_path='config.toml',config_sha256=hashlib.sha256(config.read_bytes()).hexdigest(),
                    readiness=dict(ready_ns=low),ownership=dict(start_ns=low,end_ns=None))])
            catalog_path=self.root/'catalog.json';catalog_path.write_text(json.dumps(catalog))
            budget=Budget(self.root,self.root/'budget.json',Limits(disk_bytes=256*1024**2,
                reserve_bytes=1024,download_bytes=1024**2,publication_bytes=1024**2,checkpoint_bytes=2*1024**2))
            def copied(address,entry,destination,budget):
                destination.write_bytes((original/'raw'/Path(destination).name).read_bytes())
                return dict(bytes=entry['bytes'],sha256=entry['sha256'],full_hash_verified=True,reused=False)
            def checkpoints(root,binary,**kwargs):
                return attach(root,binary,interval_records=1,max_checkpoint_bytes=2*1024**2,reserve_bytes=1024)
            job=self.root/'job'
            with patch('archive_replay.download',copied),patch('archive_replay.attach',checkpoints):
                run_job(catalog_path,'run',job,BINARY,EXPORTER,budget)
            dataset=job/'dataset';prefix='derived/replay/test-job'
            class API:
                def list_repo_tree(self,*args,**kwargs):
                    result=[]
                    for path in dataset.rglob('*'):
                        if not path.is_file():continue
                        data=path.read_bytes()
                        result.append(SimpleNamespace(path=prefix+'/'+str(path.relative_to(dataset)),size=len(data),
                            lfs=SimpleNamespace(sha256=hashlib.sha256(data).hexdigest()) if path.suffix=='.jsonl' else None,
                            blob_id=hashlib.sha1(f'blob {len(data)}\0'.encode()+data).hexdigest()))
                    return result
            publication=dict(revision='c'*40,prefix=prefix)
            with patch('archive_acceptance.publish',lambda *a,**k:publication),patch('archive_acceptance.fetch_range',lambda *a,**k:dataset):
                report,registry=accept(job,catalog_path,BINARY,budget,API(),prefix)
            self.assertTrue(report['publication_accepted']);self.assertTrue(registry['all_owned_intervals_converted'])
            roundtrip=json.loads((job/'acceptance/public-roundtrip.json').read_text())
            self.assertTrue(roundtrip['accepted']);self.assertEqual(len(roundtrip['ranges']),6)
            with patch('replay_archive_registry.fetch_range',lambda *a,**k:dataset):
                actual=list(iter_registry_range(registry,self.root/'cache','2026-12-10T12:00:30Z',
                    '2026-12-10T12:00:30.000000001Z','level3','BTC/USD'))
            expected=list(iter_range(dataset,'2026-12-10T12:00:30Z',
                '2026-12-10T12:00:30.000000001Z','level3','BTC/USD'))
            self.assertEqual([r['raw'] for r in actual],[r['raw'] for r in expected])
            self.assertEqual([r['source_event_id'] for r in actual],[r['event_id'] for r in expected])
            self.assertTrue(all(str(r['segment']).startswith('archive:') for r in actual))
            from archive_batch import release_published
            with self.assertRaisesRegex(ValueError,'Unpublished'):
                release_published(self.root,job,dict(report,publication_accepted=False),registry)
            receipt=release_published(self.root,job,report,registry,release_inputs=True)
            self.assertTrue(receipt['original_HF_runs_unchanged'])
            self.assertFalse((dataset/'level3').exists())
            self.assertFalse((self.root/'inputs/run/raw').exists())
            self.assertTrue((dataset/'manifest.json').exists())
            self.assertTrue((original/'raw/level3.jsonl').exists())
