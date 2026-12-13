import io
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from replay_hub import fetch_range, needed_shards, publish, safe_path
from stitch_l3 import sha256


class HubTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        (self.root/'config.toml').write_text('depth = 100\n')
        self.manifest = {'schema_version': 1, 'accepted': True, 'status': 'completed',
            'sources': [{'config_sha256': sha256(self.root/'config.toml')}],
            'signature': {'symbols': ['BTC/USD']}, 'segments': [], 'shards': [], 'replay': {}}
        for i, feed in enumerate(('level3', 'trades')):
            (self.root/feed).mkdir()
            shard = self.root/feed/'000000.jsonl'
            shard.write_bytes(b'{"kind":"connected"}\n')
            self.manifest['segments'].append(dict(feed=feed, active_start_ns=0, active_end_ns=None))
            self.manifest['shards'].append(dict(path=f'{feed}/000000.jsonl', segment=i,
                bytes=shard.stat().st_size, sha256=sha256(shard), exchange_min_ns=0, exchange_max_ns=10**9))
            report = {'events': 1}
            self.manifest['replay'][feed] = [{'segment': i, 'report': report}]
            (self.root/f'{feed}-{i:06d}-replay.json').write_text(json.dumps(report))
        (self.root/'manifest.json').write_text(json.dumps(self.manifest))

    def test_publish_atomic_allowlist_and_no_overwrite(self):
        class Api:
            def repo_info(self, **kw):
                return SimpleNamespace(sha='a'*40)
            def list_repo_files(self, *args, **kw):
                return ['runs/original/raw/level3.jsonl']
            def upload_folder(self, **kw):
                self.kw = kw
                return SimpleNamespace(oid='b'*40)
        api = Api()
        result = publish(self.root, 'owner/data', 'derived/replay/pilot-v1', api)
        self.assertEqual(result['revision'], 'b'*40)
        self.assertEqual(api.kw['parent_commit'], 'a'*40)
        self.assertNotIn('delete_patterns', api.kw)
        self.assertNotIn('trade-ids.sqlite', api.kw['allow_patterns'])
        api.list_repo_files = lambda *a, **k: ['derived/replay/pilot-v1/manifest.json']
        with self.assertRaisesRegex(ValueError, 'overwrite'):
            publish(self.root, 'owner/data', 'derived/replay/pilot-v1', api)

    def test_range_only_downloads_needed_feed(self):
        start, end = '1970-01-01T00:00:00Z', '1970-01-01T00:00:01Z'
        selected = needed_shards(self.manifest, start, end, 'level3', 'BTC/USD')
        self.assertEqual([e['path'] for e in selected], ['level3/000000.jsonl'])
        calls = []
        def remote(request, timeout):
            name = request.full_url.rsplit('/pilot/', 1)[1]
            calls.append(name)
            return io.BytesIO((self.root/name).read_bytes())
        with patch('urllib.request.urlopen', remote):
            cache = fetch_range('owner/data', 'a'*40, 'derived/replay/pilot', self.root/'cache',
                                start, end, 'level3', 'BTC/USD', max_cache_bytes=100000, reserve_bytes=1024)
        self.assertEqual(calls, ['manifest.json', 'level3/000000.jsonl'])
        self.assertFalse((cache/'trades').exists())

    def test_publication_retries_only_head_conflict_and_rechecks_no_overwrite(self):
        class Conflict(Exception):response=SimpleNamespace(status_code=409)
        class Api:
            def __init__(self):self.calls=[]
            def repo_info(self,**kw):return SimpleNamespace(sha=('a' if not self.calls else 'b')*40)
            def list_repo_files(self,*args,**kw):return []
            def upload_folder(self,**kw):
                self.calls.append(kw['parent_commit'])
                if len(self.calls)==1:raise Conflict()
                return SimpleNamespace(oid='c'*40)
        api=Api();result=publish(self.root,'owner/data','derived/replay/new',api)
        self.assertEqual(api.calls,['a'*40,'b'*40]);self.assertEqual(result['conflict_retries'],1)
        api=Api()
        api.list_repo_files=lambda *a,**k: ['derived/replay/new/manifest.json'] if api.calls else []
        with self.assertRaisesRegex(ValueError,'overwrite'):publish(self.root,'owner/data','derived/replay/new',api)
        self.assertEqual(len(api.calls),1)

    def test_cache_limit_spans_versions_and_download_hook_accounts_for_metadata(self):
        maximum=(self.root/'manifest.json').stat().st_size+(self.root/'level3/000000.jsonl').stat().st_size+1
        transferred=[]
        def remote(request,timeout):
            name=request.full_url.rsplit('/pilot/',1)[1]
            return io.BytesIO((self.root/name).read_bytes())
        def read(source,count):
            data=source.read(count);transferred.append(len(data));return data
        with patch('urllib.request.urlopen',remote):
            fetch_range('owner/data','a'*40,'derived/replay/pilot',self.root/'cache',
                '1970-01-01T00:00:00Z','1970-01-01T00:00:01Z','level3','BTC/USD',
                max_cache_bytes=maximum,reserve_bytes=1024,read_remote=read)
            with self.assertRaisesRegex(ValueError,'budget'):
                fetch_range('owner/data','b'*40,'derived/replay/pilot',self.root/'cache',
                    '1970-01-01T00:00:00Z','1970-01-01T00:00:01Z','level3','BTC/USD',
                    max_cache_bytes=maximum,reserve_bytes=1024,read_remote=read)
        self.assertEqual(sum(transferred),2*(self.root/'manifest.json').stat().st_size+
                         (self.root/'level3/000000.jsonl').stat().st_size)

    def test_reject_unsafe_paths_and_cache_budget(self):
        for name in ('../secret', '/absolute', 'folder/../../secret', 'a\\b'):
            with self.assertRaises(ValueError):
                safe_path(name)
        with patch('urllib.request.urlopen', return_value=io.BytesIO((self.root/'manifest.json').read_bytes())):
            with self.assertRaisesRegex(ValueError, 'budget'):
                fetch_range('owner/data', 'a'*40, 'derived/replay/pilot', self.root/'cache',
                            '1970-01-01T00:00:00Z', '1970-01-01T00:00:01Z', 'level3', 'BTC/USD',
                            max_cache_bytes=1, reserve_bytes=1024)

    def test_quiet_range_fetches_starting_book(self):
        import copy
        manifest = copy.deepcopy(self.manifest)
        first = manifest['shards'][0]
        first['exchange_max_ns'] = 0
        later = dict(first, path='level3/000001.jsonl', exchange_min_ns=10**9, exchange_max_ns=10**9)
        manifest['shards'].append(later)
        selected = needed_shards(manifest, '1970-01-01T00:00:00.2Z',
                                 '1970-01-01T00:00:00.4Z', 'level3', 'BTC/USD')
        self.assertEqual([e['path'] for e in selected], ['level3/000000.jsonl'])

    def test_publish_retries_http_412_parent_commit_conflict(self):
        class PreconditionError(RuntimeError):
            code = 412
        class MovingHeadApi:
            def __init__(self):
                self.revisions = ['1'*40, '2'*40]
                self.calls = 0
            def repo_info(self, **kwargs):
                return type('Info', (), {'sha': self.revisions[min(self.calls, 1)]})()
            def list_repo_files(self, *args, **kwargs):
                return []
            def upload_folder(self, **kwargs):
                self.calls += 1
                if self.calls == 1:
                    raise PreconditionError('412 Precondition Failed')
                return type('Result', (), {'oid': '3'*40})()
        api = MovingHeadApi()
        published = publish(self.root, 'test/repo', 'derived/replay/v2/test-412', api)
        self.assertEqual(published['revision'], '3'*40)
        self.assertEqual(published['parent_revision'], '2'*40)
        self.assertEqual(published['conflict_retries'], 1)


if __name__ == '__main__':
    unittest.main()
