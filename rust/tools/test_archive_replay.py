import hashlib
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import os
import shutil

from archive_replay import Budget,Limits,download,discover_prefix
from archive_replay import run_job


class Response(io.BytesIO):
    def __init__(self,data,status=200,headers=None):
        super().__init__(data);self.status=status;self.headers=headers or {}


class ArchiveReplayTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory();self.addCleanup(self.temp.cleanup)
        self.root=Path(self.temp.name)
        self.budget=Budget(self.root,self.root/'budget.json',Limits(
            disk_bytes=1024**2,reserve_bytes=1024,download_bytes=100,publication_bytes=100,checkpoint_bytes=1024))

    def test_resumed_range_reconstructs_complete_hash_and_keeps_wire_bytes(self):
        data=b'one\ntwo\n';path=self.root/'source.jsonl'
        path.with_name(path.name+'.partial').write_bytes(data[:4])
        requests=[]
        def opener(request,**kwargs):
            requests.append(request)
            return Response(data[4:],206,{'Content-Range':'bytes 4-7/8'})
        result=download('https://example.test/source',dict(bytes=8,sha256=hashlib.sha256(data).hexdigest()),path,self.budget,opener)
        self.assertTrue(result['full_hash_verified']);self.assertEqual(path.read_bytes(),data)
        self.assertEqual(self.budget.value['download_bytes'],4)
        self.assertEqual(requests[0].get_header('Range'),'bytes=4-7')

    def test_wrong_resume_response_and_hash_fail_closed_with_partial_retained(self):
        path=self.root/'bad.jsonl';partial=path.with_name(path.name+'.partial');partial.write_bytes(b'ab')
        with self.assertRaisesRegex(ValueError,'honor resumed'):
            download('https://example.test/s',dict(bytes=4,sha256='a'*64),path,self.budget,
                     lambda *a,**k:Response(b'abcd'))
        self.assertEqual(partial.read_bytes(),b'ab');self.assertFalse(path.exists())
        with self.assertRaisesRegex(ValueError,'hash/size mismatch'):
            download('https://example.test/s',dict(bytes=4,sha256='a'*64),path,self.budget,
                     lambda *a,**k:Response(b'cd',206,{'Content-Range':'bytes 2-3/4'}))
        self.assertEqual(partial.read_bytes(),b'abcd');self.assertFalse(path.exists())

    def test_download_accounting_persists_failed_budget_and_limits_cannot_change(self):
        with self.assertRaisesRegex(ValueError,'payload budget'):self.budget.charge_download(101)
        self.assertEqual(json.loads((self.root/'budget.json').read_text())['download_bytes'],101)
        with self.assertRaisesRegex(ValueError,'limits changed'):
            Budget(self.root,self.root/'budget.json',Limits())
        self.budget.reserve_publication(100)
        with self.assertRaisesRegex(ValueError,'Publication'):self.budget.reserve_publication(1)

    def test_readiness_uses_message_time_all_symbols_and_preserves_probe_hash(self):
        rows=[dict(kind='connected',generation=1,received_ms=0)]
        for symbol,stamp in [('BTC/USD',1),('ETH/USD',2)]:
            rows.append(dict(kind='message',generation=1,received_ms=stamp,
                message=dict(channel='level3',type='snapshot',data=[dict(symbol=symbol,
                    timestamp=f'1970-01-01T00:00:0{stamp}Z',bids=[],asks=[])])))
        data=b''.join((json.dumps(r)+'\n').encode() for r in rows)
        result,probe=discover_prefix(data+b'partial',['BTC/USD','ETH/USD'])
        self.assertEqual(result['ready_ns'],2*10**9)
        self.assertEqual(result['prefix_sha256'],hashlib.sha256(data).hexdigest())
        self.assertTrue(probe.startswith(data));self.assertEqual(json.loads(probe.splitlines()[-1])['kind'],'disconnected')
        with self.assertRaisesRegex(ValueError,'lacks configured'):
            discover_prefix(data.splitlines(keepends=True)[0],['BTC/USD'])


ROOT=Path(__file__).resolve().parents[2]
BINARY=Path(os.environ.get('BRUIT_TEST_BINARY',ROOT/'rust/target/debug/bruit'))
EXPORTER=Path(os.environ.get('BRUIT_CHECKPOINT_BINARY',ROOT/'rust/target/debug/examples/l3_checkpoints'))


@unittest.skipUnless(BINARY.exists() and EXPORTER.exists(),'build native replay and checkpoint tools')
class ArchiveJobIntegrationTests(unittest.TestCase):
    def test_independent_owned_observation_audit_detects_duplicated_delta(self):
        import test_replay_dataset as fixtures
        from replay_dataset import build
        from audit_archive_job import audit
        with tempfile.TemporaryDirectory() as temporary:
            self.root=Path(temporary);run=fixtures.DatasetTests.run_folder(self,'audit-original',0)
            output=self.root/'audit-dataset'
            manifest=build([run],output,BINARY,max_output_bytes=10**7,reserve_bytes=1024)
            report=audit(output)
            self.assertTrue(report['accepted']);self.assertEqual(report['unique_trade_events'],3)
            self.assertEqual(report['l3_messages_by_symbol'],{'BTC/USD':3})
            shard=output/next(e['path'] for e in manifest['shards'] if e['path'].startswith('level3/'))
            line=next(line for line in shard.read_bytes().splitlines(keepends=True)
                      if json.loads(line).get('message',{}).get('channel')=='level3')
            with shard.open('ab') as target:target.write(line)
            with self.assertRaisesRegex(ValueError,'ownership audit disagrees'):audit(output)

    def test_checkpoint_failure_can_resume_without_rewriting_source_or_hiding_failed_work(self):
        import test_replay_dataset as fixtures
        from replay_checkpoints import attach
        with tempfile.TemporaryDirectory() as temporary:
            self.root=Path(temporary)
            run=fixtures.DatasetTests.run_folder(self,'original',0)
            objects={f'raw/{feed}.jsonl':dict(path=f'runs/run/raw/{feed}.jsonl',
                bytes=(run/f'raw/{feed}.jsonl').stat().st_size,
                sha256=hashlib.sha256((run/f'raw/{feed}.jsonl').read_bytes()).hexdigest())
                for feed in ('level3','trades')}
            (self.root/'config.toml').write_bytes((run/'config.toml').read_bytes())
            catalog=dict(accepted=True,kind='immutable_source_ownership_catalog',revision='a'*40,
                sources=[dict(run='run',objects=objects,config_path='config.toml',
                    config_sha256=hashlib.sha256((self.root/'config.toml').read_bytes()).hexdigest(),
                    ownership=dict(start_ns=1796904000000000000,end_ns=None))])
            path=self.root/'catalog.json';path.write_text(json.dumps(catalog))
            budget=Budget(self.root,self.root/'budget.json',Limits(disk_bytes=256*1024**2,
                reserve_bytes=1024,download_bytes=1024**2,publication_bytes=1024**2,checkpoint_bytes=2*1024**2))
            def copied(address,entry,destination,budget):
                source=run/'raw'/Path(destination).name
                if not destination.exists():destination.write_bytes(source.read_bytes())
                return dict(bytes=entry['bytes'],sha256=entry['sha256'],full_hash_verified=True,
                            reused=(self.root/'job/dataset').exists())
            def failed(root,exporter,**kwargs):
                return attach(root,Path(shutil.which('false')),interval_records=1,
                              max_checkpoint_bytes=2*1024**2,reserve_bytes=1024)
            def completed(root,exporter,**kwargs):
                return attach(root,exporter,interval_records=1,max_checkpoint_bytes=2*1024**2,reserve_bytes=1024)
            with patch('archive_replay.download',copied),patch('archive_replay.attach',failed):
                with self.assertRaisesRegex(ValueError,'export failed'):
                    run_job(path,'run',self.root/'job',BINARY,EXPORTER,budget)
            parent=(self.root/'job/dataset/manifest.json').read_bytes()
            self.assertEqual(json.loads((self.root/'job/job.json').read_text())['status'],'failed_retained')
            with patch('archive_replay.download',copied),patch('archive_replay.attach',completed):
                report=run_job(path,'run',self.root/'job',BINARY,EXPORTER,budget,resume=True)
            self.assertTrue(report['accepted'])
            self.assertNotEqual(report['dataset_path'],'dataset')
            self.assertEqual((self.root/'job/dataset/manifest.json').read_bytes(),parent)
            self.assertEqual(json.loads((self.root/'job/dataset/checkpoint-work/status.json').read_text())['status'],'failed')


if __name__=='__main__':unittest.main()
