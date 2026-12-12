import copy
import hashlib
import json
import unittest

from replay_archive_registry import create,add,expand,plan_range,iter_registry_range


def encoded(value):return json.dumps(value,sort_keys=True).encode()


class ArchiveRegistryTests(unittest.TestCase):
    def setUp(self):
        self.catalog=dict(schema_version=1,kind='immutable_source_ownership_catalog',accepted=True,
            repo='test/dataset',revision='a'*40,signature=dict(symbols=['BTC/USD'],depth=10),sources=[])
        for i in range(2):
            self.catalog['sources'].append(dict(run=f'run{i}',readiness=dict(ready_ns=i*10**9),
                config_sha256='e'*64,
                ownership=dict(start_ns=i*10**9,end_ns=(i+1)*10**9 if i==0 else None),
                objects={f'raw/{f}.jsonl':dict(bytes=10,sha256='b'*64) for f in ('level3','trades')}))
        self.registry=create(encoded(self.catalog))

    def job(self,index=0,start=None,end='default',support_end=None):
        source=self.catalog['sources'][index]
        bounds=dict(source['ownership'])
        if start is not None:bounds['start_ns']=start
        if end!='default':bounds['end_ns']=end
        hashes={k:dict(v,full_hash_verified=True) for k,v in source['objects'].items()}
        generation=dict(symbol_exchange_bounds={'BTC/USD':dict(exchange_min_ns=bounds['start_ns'],
            exchange_max_ns=support_end if support_end is not None else (bounds['end_ns'] or 2*10**9)-1)})
        manifest=dict(accepted=True,status='completed',replay=dict(level3=[{}],trades=[{}]),checkpoints=[{}],
            source_selection={'/input':bounds},signature=self.catalog['signature'],
            provenance=dict(run=source['run'],catalog_sha256=self.registry['catalog_sha256'],ownership=bounds,complete_source_hashes=hashes),
            sources=[dict(config_sha256='e'*64,ready_ns=source['readiness']['ready_ns'],
                selection_start_ns=bounds['start_ns'],end_exclusive_ns=bounds['end_ns'],
                catalogs={f:dict(bytes=10,sha256='b'*64,generations=[generation]) for f in ('level3','trades')})],
            boundaries=[],unavailable_intervals=[])
        body=encoded(manifest)
        report=dict(accepted=True,status='completed',run=source['run'],catalog_sha256=self.registry['catalog_sha256'],
            manifest_sha256=hashlib.sha256(body).hexdigest(),ownership=bounds,source_hashes=hashes)
        return encoded(report),body

    def register(self,registry,index=0,**kwargs):
        report,manifest=self.job(index,**kwargs)
        return add(registry,report,manifest,revision='c'*40,prefix=f'derived/replay/job{index}',roundtrip_sha256='d'*64)

    def test_partial_registry_exposes_missing_jobs_and_fails_closed_by_default(self):
        registry=self.register(self.registry)
        plan=plan_range(registry,'1970-01-01T00:00:00Z','1970-01-01T00:00:02Z','level3','BTC/USD')
        self.assertEqual(plan['unconverted_intervals_ns'],[[10**9,2*10**9]])
        self.assertFalse(registry['all_owned_intervals_converted'])
        with self.assertRaisesRegex(ValueError,'partial policy'):
            next(iter_registry_range(registry,'/not-used','1970-01-01T00:00:00Z','1970-01-01T00:00:02Z','level3','BTC/USD'))

    def test_eof_source_completes_logical_conversion_without_claiming_future_support(self):
        registry=self.register(self.register(self.registry),1)
        self.assertTrue(registry['all_owned_intervals_converted'])
        plan=plan_range(registry,'1970-01-01T00:00:01Z','1970-01-01T00:00:03Z','trades','BTC/USD')
        self.assertEqual(plan['unconverted_intervals_ns'],[])
        self.assertEqual(plan['outside_recorded_support_ns'],[[2*10**9,3*10**9]])
        across=plan_range(registry,'1970-01-01T00:00:00Z','1970-01-01T00:00:02Z','level3','BTC/USD')
        self.assertTrue(all(p['excluded_cross_job_warmup_ns'] is None for p in across['parts']))

    def test_overlapping_job_or_corrupt_hash_cannot_be_registered(self):
        registry=self.register(self.registry,end=500_000_000)
        with self.assertRaisesRegex(ValueError,'Overlapping'):
            self.register(registry,start=400_000_000)
        report,manifest=self.job();changed=json.loads(report);changed['source_hashes']['raw/trades.jsonl']['full_hash_verified']=False
        with self.assertRaisesRegex(ValueError,'Complete original-source'):
            add(self.registry,encoded(changed),manifest,revision='c'*40,prefix='derived/replay/x',roundtrip_sha256='d'*64)

    def test_recorded_tail_gap_and_cross_job_warmup_are_explicit(self):
        registry=self.register(self.registry,support_end=800_000_000)
        registry=self.register(registry,1)
        plan=plan_range(registry,'1970-01-01T00:00:00.5Z','1970-01-01T00:00:01.5Z','level3','BTC/USD',warmup_start='1970-01-01T00:00:00Z')
        self.assertEqual(plan['outside_recorded_support_ns'],[[800_000_001,10**9]])
        self.assertEqual(plan['parts'][1]['excluded_cross_job_warmup_ns'],[0,10**9])

    def test_expand_carries_unchanged_jobs_and_rejects_changed_ownership(self):
        parent=self.register(self.registry,0)
        expanded_catalog=copy.deepcopy(self.catalog)
        expanded_catalog['revision']='f'*40
        expanded_catalog['sources'][1]['ownership']['end_ns']=2*10**9
        expanded_catalog['sources'].append(dict(run='run2',readiness=dict(ready_ns=2*10**9),
            config_sha256='e'*64,ownership=dict(start_ns=2*10**9,end_ns=None),
            objects={f'raw/{f}.jsonl':dict(bytes=10,sha256='b'*64) for f in ('level3','trades')}))
        expanded=expand(encoded(parent),encoded(expanded_catalog))
        self.assertEqual(len(expanded['jobs']),1)
        self.assertEqual(expanded['jobs'][0]['run'],'run0')
        self.assertEqual(expanded['adopted_catalog_sha256s'],[parent['catalog_sha256']])
        self.assertFalse(expanded['all_owned_intervals_converted'])
        # Re-adding the carried-forward job (as release planner does) succeeds under adopted lineage.
        r0,m0=self.job(0)
        rebuilt=create(encoded(expanded_catalog))
        rebuilt['adopted_catalog_sha256s']=expanded['adopted_catalog_sha256s']
        rebuilt=add(rebuilt,r0,m0,revision='c'*40,prefix='derived/replay/job0',roundtrip_sha256='d'*64)
        self.assertEqual(rebuilt['jobs'],expanded['jobs'])
        # If the previously open-ended run1 had already been registered, expanding with a new run2 fails closed.
        parent_with_eof=self.register(parent,1)
        with self.assertRaisesRegex(ValueError,'source or ownership changed'):
            expand(encoded(parent_with_eof),encoded(expanded_catalog))


if __name__=='__main__':unittest.main()
