import copy
import json
import unittest

from replay_archive_registry import add,create
from replay_release_plan import plan,card,part_id,sha


def encoded(value):return json.dumps(value,sort_keys=True).encode()


def fixture(unsafe=False):
    import test_replay_archive_registry as fixtures
    original=fixtures.ArchiveRegistryTests();original.setUp()
    config=b'symbols = ["BTC/USD"]\ndepth = 10\n'
    for source in original.catalog['sources']:source['config_sha256']=sha(config)
    catalog=encoded(original.catalog);original.registry=create(catalog);registry=create(catalog);metadata={}
    for index in range(2):
        report_bytes,manifest_bytes=original.job(index)
        report=json.loads(report_bytes);manifest=json.loads(manifest_bytes)
        manifest['sources'][0]['config_sha256']=sha(config)
        manifest['shards']=[dict(path='level3/../escape' if unsafe else 'level3/000000.jsonl',bytes=20,sha256='f'*64),
                            dict(path='trades/000000.jsonl',bytes=30,sha256='d'*64)]
        manifest['checkpoints']=[dict(path='checkpoints/000000/000000.jsonl',bytes=40,sha256='c'*64)]
        manifest['replay']={feed:[dict(segment=i,report=dict(events=1,metrics={'invalidations':0}))]
                            for i,feed in enumerate(('level3','trades'))}
        manifest_bytes=encoded(manifest);report['manifest_sha256']=sha(manifest_bytes);report_bytes=encoded(report)
        prefix=f'derived/replay/job{index}';revision='c'*40
        roundtrip=encoded(dict(accepted=True,revision=revision,prefix=prefix))
        registry=add(registry,report_bytes,manifest_bytes,revision=revision,prefix=prefix,roundtrip_sha256=sha(roundtrip))
        files={'manifest.json':manifest_bytes,'job.json':report_bytes,'public-roundtrip.json':roundtrip,'config.toml':config}
        for feed,reports in manifest['replay'].items():
            for item in reports:files[f'{feed}-{item["segment"]:06d}-replay.json']=encoded(item['report'])
        metadata[part_id(registry['jobs'][-1])]=files
    return encoded(registry),catalog,metadata


class ReleasePlanTests(unittest.TestCase):
    def build(self,registry,catalog,metadata,**kwargs):
        return plan(registry,catalog,metadata,registry_sha256=sha(registry),
                    destination='test/replay',version='v1',**kwargs)

    def test_inventory_preserves_hashes_and_never_promotes_draft_to_published(self):
        registry,catalog,metadata=fixture();draft=self.build(registry,catalog,metadata)
        self.assertEqual(len(draft['objects']),14)
        self.assertEqual(draft['payload']['source_read_bytes'],sum(o['bytes'] for o in draft['objects']))
        self.assertFalse(draft['ready_to_publish']);self.assertEqual(draft['status'],'draft_unpublished')
        self.assertTrue(all(o['destination_path'].startswith('releases/v1/parts/') for o in draft['objects']))
        source_hashes=[o['sha256'] for o in draft['objects'] if o['source']['path'].endswith('level3/000000.jsonl')]
        self.assertEqual(source_hashes,['f'*64]*2)
        text=card(draft)
        self.assertIn('short download/replay validation samples',text)
        self.assertIn('Separate support spans',text);self.assertIn('not future coverage',text)
        self.assertIn('No working new-repository example is claimed',text)

    def test_partial_archive_is_an_explicit_draft(self):
        registry,catalog,metadata=fixture();value=json.loads(registry)
        value['jobs']=value['jobs'][:1];value['all_owned_intervals_converted']=False
        registry=encoded(value);metadata={part_id(value['jobs'][0]):metadata[part_id(value['jobs'][0])]}
        with self.assertRaisesRegex(ValueError,'partial draft'):self.build(registry,catalog,metadata)
        draft=self.build(registry,catalog,metadata,allow_partial=True)
        self.assertIn('**Partial archive:**',card(draft));self.assertFalse(draft['ready_to_publish'])

    def test_changed_evidence_config_reports_and_support_are_rejected(self):
        for filename in ('job.json','public-roundtrip.json','config.toml','level3-000000-replay.json'):
            registry,catalog,metadata=fixture();changed=copy.deepcopy(metadata)
            files=next(iter(changed.values()));files[filename]=b'{}'
            with self.subTest(file=filename),self.assertRaises(ValueError):self.build(registry,catalog,changed)
        registry,catalog,metadata=fixture();value=json.loads(registry)
        value['jobs'][0]['observation_support']['level3']['BTC/USD'][0][1]+=1
        with self.assertRaisesRegex(ValueError,'coverage differs'):self.build(encoded(value),catalog,metadata)

    def test_pin_unsafe_paths_and_in_place_destination_fail_closed(self):
        registry,catalog,metadata=fixture()
        with self.assertRaises(ValueError):plan(registry,catalog,metadata,registry_sha256='0'*64,
            destination='test/replay',version='v1')
        with self.assertRaisesRegex(ValueError,'Separate destination'):plan(registry,catalog,metadata,
            registry_sha256=sha(registry),destination='test/dataset',version='v1')
        registry,catalog,metadata=fixture(unsafe=True)
        with self.assertRaises(ValueError):self.build(registry,catalog,metadata)


if __name__=='__main__':unittest.main()
