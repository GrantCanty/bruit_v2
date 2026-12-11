import hashlib
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from audit_archive_trades import audit


class ArchiveTradeAuditTests(unittest.TestCase):
    def run_audit(self,root,*,duplicate=False,wrong_manifest=False,max_trades=10):
        jobs=[];data={}
        for i in range(2):
            folder=root/f'public-{i}';folder.mkdir();(folder/'manifest.json').write_bytes(b'{}')
            jobs.append(dict(id=f'job{i}',revision='a'*40,prefix=str(i),
                manifest_sha256='0'*64 if wrong_manifest else hashlib.sha256(b'{}').hexdigest(),
                ownership=dict(start_ns=i*10**9,end_ns=(i+1)*10**9),
                observation_support={'trades':{'BTC/USD':[[i*10**9,(i+1)*10**9]]}}))
            event=dict(symbol='BTC/USD',trade_id=1 if duplicate else i,side='buy',price='1.0000',qty='0.0100',
                timestamp=f'1970-01-01T00:00:0{i}Z')
            data[folder]=[dict(raw=(json.dumps({'message':{'channel':'trade','type':'update','data':[event]}})+'\n').encode(),
                active_data_indices=[0])]
        registry=dict(kind='immutable_replay_archive_registry',all_owned_intervals_converted=True,jobs=jobs,
            catalog=dict(repo='test/dataset',signature=dict(symbols=['BTC/USD'])))
        budget=SimpleNamespace(check=lambda:None,limits=SimpleNamespace(reserve_bytes=1024),read_remote=lambda s,n:s.read(n))
        with patch('audit_archive_trades.fetch_range',lambda repo,rev,prefix,*a,**k:root/f'public-{prefix}'),\
             patch('audit_archive_trades.iter_range',lambda folder,*a,**k:iter(data[folder])):
            return audit(registry,root,budget,max_trades=max_trades)

    def test_global_identity_audit_accepts_exact_owned_distinct_trades(self):
        with tempfile.TemporaryDirectory() as temporary:
            report=self.run_audit(Path(temporary))
            self.assertTrue(report['accepted']);self.assertEqual(report['trades'],2)
            self.assertEqual(len(report['jobs']),2)

    def test_repeated_identity_with_changed_timestamp_fails_and_retains_evidence(self):
        with tempfile.TemporaryDirectory() as temporary:
            root=Path(temporary)
            with self.assertRaisesRegex(ValueError,'Duplicate selected'):self.run_audit(root,duplicate=True)
            report=json.loads((root/'trade-audit.json').read_text())
            self.assertFalse(report['accepted']);self.assertFalse(report['duplicate']['identical'])
            self.assertTrue((root/'trade-identities.sqlite').exists())

    def test_manifest_and_event_limits_fail_closed(self):
        for kwargs in (dict(wrong_manifest=True),dict(max_trades=1)):
            with self.subTest(kwargs=kwargs),tempfile.TemporaryDirectory() as temporary:
                root=Path(temporary)
                with self.assertRaises(ValueError):self.run_audit(root,**kwargs)
                self.assertEqual(json.loads((root/'trade-audit.json').read_text())['status'],'failed_retained')


if __name__=='__main__':unittest.main()
