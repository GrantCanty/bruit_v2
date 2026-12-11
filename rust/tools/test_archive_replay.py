import hashlib
import io
import json
from pathlib import Path
import tempfile
import unittest

from archive_replay import Budget,Limits,download,discover_prefix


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


if __name__=='__main__':unittest.main()
