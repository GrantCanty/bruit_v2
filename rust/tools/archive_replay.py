#!/usr/bin/env python3
"""Bounded remote archive jobs. Never run raw-capture downloads on the Mac.

Catalog acceptance proves initial snapshot readiness only. A converted job also
requires complete source hashes, strict native replay and checkpoint export.
Original HF objects and failed local attempts are never rewritten or removed.
"""
import argparse
from dataclasses import dataclass
import hashlib
import json
from pathlib import Path
import re
import shutil
import subprocess
import time
import tomllib
import urllib.request

from replay_catalog import timestamp_ns
from replay_catalog import index_capture
from replay_dataset import build
from replay_checkpoints import attach
from replay_hub import safe_path
from shard_io import decompress_prefix_zstd, is_zstd_path, raw_feed_path
from stitch_l3 import sha256

REPO = 'cheoso/kraken_trading'
MAX_RECORD = 16*1024**2


def save(path, value):
    temporary = path.with_name(path.name+'.partial')
    temporary.write_text(json.dumps(value,indent=2,sort_keys=True)+'\n')
    temporary.replace(path)


@dataclass(frozen=True)
class Limits:
    disk_bytes: int = 16*1024**3
    reserve_bytes: int = 1024**3
    download_bytes: int = 8*1024**3
    publication_bytes: int = 9*1024**3
    checkpoint_bytes: int = 512*1024**2

    def __post_init__(self):
        if any(type(n) is not int or n <= 0 for n in self.__dict__.values()):
            raise ValueError('Positive explicit integer job limits required')


class Budget:
    def __init__(self, root, state, limits):
        self.root=Path(root).resolve();self.state=Path(state);self.limits=limits
        if not self.state.resolve().is_relative_to(self.root):raise ValueError('Budget state outside working root')
        if self.state.exists():
            self.value=json.loads(self.state.read_text())
            if self.value['limits'] != limits.__dict__:raise ValueError('Resume limits changed')
        else:self.value=dict(limits=limits.__dict__,download_bytes=0,publication_payload_bytes=0)
        self.check();self.persist()

    def persist(self):save(self.state,self.value)

    def check(self, extra=0):
        inodes={}
        for p in self.root.rglob('*'):
            if p.is_file():
                stat=p.stat();inodes[(stat.st_dev,stat.st_ino)]=stat.st_size
        used=sum(inodes.values())
        free=shutil.disk_usage(self.root).free
        if used+extra+65536 > self.limits.disk_bytes or free-extra < self.limits.reserve_bytes:
            raise ValueError('Total working disk budget/reserve reached; retain partial evidence')
        return dict(working_bytes=used,free_bytes=free,total_bytes=shutil.disk_usage(self.root).total)

    def charge_download(self, count):
        self.value['download_bytes']+=count;self.persist()
        if self.value['download_bytes'] > self.limits.download_bytes:
            raise ValueError('Download payload budget reached')

    def read_remote(self, source, maximum):
        count=min(maximum,max(1,self.limits.download_bytes-self.value['download_bytes']+1))
        data=source.read(count);self.charge_download(len(data));return data

    def reserve_publication(self, count):
        if self.value['publication_payload_bytes']+count > self.limits.publication_bytes:
            raise ValueError('Publication payload budget reached')
        self.value['publication_payload_bytes']+=count;self.persist()


def url(revision, path, repo=REPO):
    if not re.fullmatch('[0-9a-f]{40}',revision):raise ValueError('Pinned HF revision required')
    return f'https://huggingface.co/datasets/{repo}/resolve/{revision}/{safe_path(path)}'


def small_read(address, maximum, budget, opener=urllib.request.urlopen):
    request=urllib.request.Request(address,headers={'Accept-Encoding':'identity','Range':f'bytes=0-{maximum-1}'})
    with opener(request,timeout=60) as response:
        data=response.read(maximum+1)
    budget.charge_download(len(data))
    if len(data)>maximum:raise ValueError('Bounded metadata/prefix response exceeded limit')
    return data


def download(address, entry, path, budget, opener=urllib.request.urlopen):
    """Resume a task-owned partial file; final full-object SHA is mandatory."""
    if (type(entry['bytes']) is not int or entry['bytes'] <= 0
            or not re.fullmatch('[0-9a-f]{64}',entry['sha256'])):
        raise ValueError('Exact source bytes/hash required')
    path=Path(path)
    if not path.resolve().is_relative_to(budget.root):raise ValueError('Download outside working root')
    if path.exists():
        if path.stat().st_size!=entry['bytes'] or sha256(path)!=entry['sha256']:
            raise ValueError('Existing completed source failed integrity')
        return dict(bytes=entry['bytes'],sha256=entry['sha256'],full_hash_verified=True,reused=True)
    path.parent.mkdir(parents=True,exist_ok=True)
    partial=path.with_name(path.name+'.partial')
    offset=partial.stat().st_size if partial.exists() else 0
    if offset>entry['bytes']:raise ValueError('Partial source exceeds pinned size')
    digest=hashlib.sha256()
    if offset:
        with partial.open('rb') as previous:
            while block:=previous.read(8*1024**2):digest.update(block)
    if offset<entry['bytes']:
        request=urllib.request.Request(address,headers={'Accept-Encoding':'identity',
            'Range':f'bytes={offset}-{entry["bytes"]-1}'})
        with opener(request,timeout=60) as response:
            status=response.status
            content_range=response.headers.get('Content-Range')
            if status==206:
                if content_range!=f'bytes {offset}-{entry["bytes"]-1}/{entry["bytes"]}':
                    raise ValueError('Unexpected HTTP range; refusing wrong-byte resume')
            elif status!=200 or offset:
                raise ValueError('Server did not honor resumed immutable range')
            with partial.open('ab') as target:
                progress=time.monotonic()
                while True:
                    block=response.read(min(8*1024**2,entry['bytes']-offset+1,
                        max(1,budget.limits.download_bytes-budget.value['download_bytes']+1)))
                    if not block:break
                    budget.charge_download(len(block))
                    if offset+len(block)>entry['bytes']:raise ValueError('Source exceeds pinned size')
                    budget.check(len(block));target.write(block);digest.update(block);offset+=len(block)
                    if time.monotonic()-progress>=30:
                        target.flush();print(json.dumps(dict(phase='source_download',file=path.name,bytes=offset,total=entry['bytes'])),flush=True)
                        progress=time.monotonic()
    if offset!=entry['bytes'] or digest.hexdigest()!=entry['sha256']:
        raise ValueError('Complete original source hash/size mismatch; partial retained')
    partial.replace(path)
    return dict(bytes=offset,sha256=digest.hexdigest(),full_hash_verified=True,reused=False)


def discover_prefix(data, symbols):
    """First-generation, all-symbol readiness; priority timestamps are not clocks."""
    active=None;snapshots={};lines=[];last_ms=None
    for line in data.splitlines(keepends=True):
        if not line.endswith(b'\n'):break
        if len(line)>MAX_RECORD:raise ValueError('Oversized readiness probe record')
        row=json.loads(line,parse_float=str);lines.append(line);last_ms=row['received_ms']
        if row['kind']=='connected':
            if active is not None or snapshots:raise ValueError('Initial generation readiness is incomplete')
            active=row['generation']
        elif row['kind']=='disconnected':raise ValueError('Initial generation closed before all snapshots')
        elif row['generation']!=active:raise ValueError('Readiness probe generation mismatch')
        message=row.get('message',{})
        if message.get('channel')=='level3' and message.get('type')=='snapshot':
            for event in message['data']:
                if event['symbol'] not in symbols:raise ValueError('Unexpected readiness symbol')
                snapshots.setdefault(event['symbol'],timestamp_ns(event['timestamp']))
            if set(snapshots)==set(symbols):
                original=b''.join(lines)
                close=(json.dumps(dict(kind='disconnected',generation=active,received_ms=last_ms))+'\n').encode()
                return dict(ready_ns=max(snapshots.values()),snapshots=snapshots,generation=active,
                            prefix_bytes=len(original),prefix_sha256=hashlib.sha256(original).hexdigest()),original+close
    raise ValueError('Bounded first-generation probe lacks configured snapshots')


def catalog(inventory, root, output, binary, budget):
    output.mkdir(exist_ok=False)
    revision=inventory['revision'];sources=[];signature=None
    result=dict(schema_version=1,kind='immutable_source_ownership_catalog',accepted=False,
                revision=revision,repo=REPO,sources=sources,
                scope='CRC-validated initial readiness and expected object identities; not full-source verification')
    save(output/'catalog.json',result)
    try:
        for job in inventory['jobs']:
            run=job['run']
            if not re.fullmatch('[A-Za-z0-9_-]+',run):raise ValueError('Unsafe original run identity')
            folder=output/run;folder.mkdir()
            upload=json.loads(small_read(url(revision,f'runs/{run}/upload-manifest.json'),65536,budget))
            specs=upload['files']
            config=small_read(url(revision,f'runs/{run}/config.toml'),65536,budget)
            if len(config)!=specs['config.toml']['bytes'] or hashlib.sha256(config).hexdigest()!=specs['config.toml']['sha256']:
                raise ValueError('Original config hash mismatch')
            settings=tomllib.loads(config.decode())
            current={k:settings.get(k) for k in ('symbols','depth','l3_websocket_url','websocket_url')}
            if not current['symbols'] or not current['depth'] or signature is not None and current!=signature:
                raise ValueError('Incompatible archive instrument/venue settings')
            signature=current;(folder/'config.toml').write_bytes(config)
            objects={};feed_keys={}
            for entry in job['sources']:
                relative=entry['path'].split(f'runs/{run}/',1)[-1]
                if relative in ('raw/level3.jsonl','raw/level3.jsonl.zst'):feed='level3'
                elif relative in ('raw/trades.jsonl','raw/trades.jsonl.zst'):feed='trades'
                else:raise ValueError('Pinned inventory disagrees with original upload manifest')
                if feed in feed_keys or relative not in specs or any(
                        specs[relative].get(k)!=entry[k] for k in ('bytes','sha256')):
                    raise ValueError('Pinned inventory disagrees with original upload manifest')
                objects[relative]=entry;feed_keys[feed]=relative
            if set(feed_keys)!={'level3','trades'}:raise ValueError('Both feeds required')
            l3_rel=feed_keys['level3']
            data=small_read(url(revision,f'runs/{run}/{l3_rel}'),1024**2,budget)
            if is_zstd_path(l3_rel):data=decompress_prefix_zstd(data)
            readiness,probe=discover_prefix(data,current['symbols'])
            path=folder/'readiness-probe.jsonl';path.write_bytes(probe)
            with (folder/'native.json').open('wb') as stdout,(folder/'native.log').open('wb') as stderr:
                subprocess.run([str(binary),'--config',str(folder/'config.toml'),'replay-l3',str(path)],
                               stdout=stdout,stderr=stderr,check=True,timeout=60)
            source=dict(run=run,objects=objects,config_path=f'{run}/config.toml',
                config_sha256=hashlib.sha256(config).hexdigest(),readiness=readiness,
                native_readiness_report=json.loads((folder/'native.json').read_text()),
                full_source_hash_verified=False)
            sources.append(source);save(output/'catalog.json',result);budget.check()
            print(json.dumps(dict(phase='readiness',run=run,ready_ns=readiness['ready_ns'])),flush=True)
        sources.sort(key=lambda s:s['readiness']['ready_ns'])
        if len({s['readiness']['ready_ns'] for s in sources})!=len(sources):raise ValueError('Equal archive readiness is ambiguous')
        for index,source in enumerate(sources):
            source['ownership']=dict(start_ns=source['readiness']['ready_ns'],
                end_ns=sources[index+1]['readiness']['ready_ns'] if index+1<len(sources) else None)
        result.update(accepted=True,signature=signature)
        save(output/'catalog.json',result)
        return result
    except BaseException as error:
        result.update(accepted=False,failure=type(error).__name__+': '+str(error));save(output/'catalog.json',result);raise


def run_job(catalog_path, run, output, binary, exporter, budget, *, resume=False,
            selection_start_ns=None, selection_end_ns=None, compress='none'):
    """One owned interval; complete immutable source objects remain available locally."""
    catalog_path=Path(catalog_path);spec=json.loads(catalog_path.read_text())
    if not spec.get('accepted') or spec.get('kind')!='immutable_source_ownership_catalog':raise ValueError('Accepted ownership catalog required')
    matches=[s for s in spec['sources'] if s['run']==run]
    if len(matches)!=1:raise ValueError('Unique catalog source required')
    source=matches[0];bounds=dict(source['ownership'])
    if selection_start_ns is not None:bounds['start_ns']=selection_start_ns
    if selection_end_ns is not None:bounds['end_ns']=selection_end_ns
    if (type(bounds['start_ns']) is not int or bounds['start_ns']<source['ownership']['start_ns']
            or bounds['end_ns'] is not None and (type(bounds['end_ns']) is not int or bounds['end_ns']<=bounds['start_ns'])
            or source['ownership']['end_ns'] is not None and (bounds['end_ns'] is None or bounds['end_ns']>source['ownership']['end_ns'])):
        raise ValueError('Job exceeds catalog ownership')
    output=Path(output).resolve()
    if not output.is_relative_to(budget.root):raise ValueError('Job outside working budget root')
    if resume:
        old=json.loads((output/'job.json').read_text())
        if old['run']!=run or old['catalog_sha256']!=sha256(catalog_path) or old['ownership']!=bounds or old.get('accepted'):
            raise ValueError('Resume job identity/settings changed or already accepted')
    else:output.mkdir(exist_ok=False)
    report=dict(schema_version=1,accepted=False,status='running',run=run,
        catalog_sha256=sha256(catalog_path),revision=spec['revision'],ownership=bounds,source_hashes={})
    save(output/'job.json',report)
    try:
        inputs=budget.root/'inputs'/run;(inputs/'raw').mkdir(parents=True,exist_ok=True)
        config=(catalog_path.parent/source['config_path']).read_bytes()
        if hashlib.sha256(config).hexdigest()!=source['config_sha256']:raise ValueError('Catalog config changed')
        config_path=inputs/'config.toml'
        if config_path.exists() and config_path.read_bytes()!=config:raise ValueError('Existing input config changed')
        config_path.write_bytes(config)
        for relative,entry in source['objects'].items():
            report['source_hashes'][relative]=download(url(spec['revision'],entry['path']),entry,inputs/relative,budget)
            save(output/'job.json',report)
        storage=budget.check()
        allowance=budget.limits.disk_bytes-storage['working_bytes']-budget.limits.checkpoint_bytes-128*1024**2
        if allowance<=0:raise ValueError('No safe sharding allowance after original inputs')
        provenance=dict(kind='archive_owned_interval',repo=REPO,revision=spec['revision'],run=run,
            catalog_sha256=report['catalog_sha256'],ownership=bounds,
            complete_source_hashes={k:{field:v[field] for field in ('bytes','sha256','full_hash_verified')}
                                    for k,v in report['source_hashes'].items()})
        report['status']='indexing_and_sharding';save(output/'job.json',report)
        dataset=output/'dataset'
        selection={str(inputs.resolve()):bounds}
        existing=json.loads((dataset/'manifest.json').read_text()) if (dataset/'manifest.json').exists() else None
        if existing and existing.get('accepted'):
            if existing.get('source_selection')!=selection or existing.get('provenance')!=provenance:
                raise ValueError('Accepted resumed dataset identity changed')
            for entry in existing['shards']:
                path=dataset/entry['path']
                if path.stat().st_size!=entry['bytes'] or sha256(path)!=entry['sha256']:
                    raise ValueError('Resumed shard failed integrity')
            manifest=existing
        else:
            if dataset.exists():allowance+=sum(p.stat().st_size for p in dataset.rglob('*') if p.is_file())
            cache_path=inputs/'source-catalogs.json'
            if not cache_path.exists():
                cache={str(inputs.resolve()):dict(run=str(inputs.resolve()),config_sha256=source['config_sha256'],
                    catalogs={feed:index_capture(raw_feed_path(inputs,feed),feed) for feed in ('level3','trades')})}
                save(cache_path,cache)
            cache=json.loads(cache_path.read_text())
            manifest=build([inputs],dataset,binary,max_output_bytes=allowance,
                reserve_bytes=budget.limits.reserve_bytes,provenance=provenance,
                resume=resume and dataset.exists(),source_selection=selection,source_catalogs=cache,
                compress=compress)
        report['status']='native_replay_passed';save(output/'job.json',report);budget.check()
        if not manifest.get('checkpoints'):
            if (dataset/'checkpoint-work').exists():
                from replay_checkpoints import fork_dataset
                retry=output/f'dataset-checkpoint-retry-{len(list(output.glob("dataset-checkpoint-retry-*"))):03d}'
                fork_dataset(dataset,retry);dataset=retry
            manifest=attach(dataset,exporter,interval_records=100_000,
                max_checkpoint_bytes=budget.limits.checkpoint_bytes,reserve_bytes=budget.limits.reserve_bytes)
        report.update(status='completed',accepted=True,manifest_sha256=sha256(dataset/'manifest.json'),
            dataset_path=str(dataset.relative_to(output)),
            shards=len(manifest['shards']),checkpoints=len(manifest['checkpoints']),
            segments=len(manifest['segments']),storage=budget.check(),transfer=dict(budget.value),
            source_support={feed:[dict(generation=g['generation'],connected_ms=g['connected_ms'],
                disconnected_ms=g['disconnected_ms'],exchange_min_ns=g['exchange_min_ns'],
                exchange_max_ns=g['exchange_max_ns'],symbol_exchange_bounds=g.get('symbol_exchange_bounds'),
                initial_snapshots=g['snapshots'],exclude_crossing_labels=True)
                for g in c['generations']] for feed,c in manifest['sources'][0]['catalogs'].items()},
            scope='One catalog-owned interval; publication and public range acceptance are separate')
        save(output/'job.json',report)
        return report
    except BaseException as error:
        report.update(status='failed_retained',accepted=False,failure=type(error).__name__+': '+str(error))
        save(output/'job.json',report);raise


def prepare_source(catalog_path,run,budget):
    """Download/hash/index once so resource-safe generation jobs can be planned."""
    spec=json.loads(Path(catalog_path).read_text())
    if not spec.get('accepted') or spec.get('kind')!='immutable_source_ownership_catalog':raise ValueError('Accepted ownership catalog required')
    sources=[s for s in spec['sources'] if s['run']==run]
    if len(sources)!=1:raise ValueError('Unique catalog source required')
    source=sources[0];inputs=budget.root/'inputs'/run;(inputs/'raw').mkdir(parents=True,exist_ok=True)
    config=(Path(catalog_path).parent/source['config_path']).read_bytes()
    if hashlib.sha256(config).hexdigest()!=source['config_sha256']:raise ValueError('Original source config changed')
    (inputs/'config.toml').write_bytes(config)
    receipts={relative:download(url(spec['revision'],e['path']),e,inputs/relative,budget) for relative,e in source['objects'].items()}
    cache_path=inputs/'source-catalogs.json'
    if not cache_path.exists():
        cache={str(inputs.resolve()):dict(run=str(inputs.resolve()),config_sha256=source['config_sha256'],
            catalogs={feed:index_capture(raw_feed_path(inputs,feed),feed) for feed in ('level3','trades')})}
        save(cache_path,cache)
    cached=json.loads(cache_path.read_text())[str(inputs.resolve())]
    for feed,index in cached['catalogs'].items():
        rel=next((k for k in (f'raw/{feed}.jsonl',f'raw/{feed}.jsonl.zst') if k in source['objects']),f'raw/{feed}.jsonl')
        if any(index[k]!=source['objects'][rel][k] for k in ('bytes','sha256')):
            raise ValueError('Prepared source catalog identity mismatch')
    result=dict(run=run,source_hashes=receipts,catalog_sha256=sha256(catalog_path),ownership=source['ownership'],
                source_catalogs_path=str(cache_path),storage=budget.check(),status='prepared_not_native_validated')
    save(inputs/'prepared.json',result)
    return result


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--working-root',type=Path,required=True)
    parser.add_argument('--budget-state',type=Path,required=True)
    parser.add_argument('--disk-gib',type=int,default=16)
    parser.add_argument('--download-gib',type=int,default=8)
    parser.add_argument('--publication-gib',type=int,default=9)
    sub=parser.add_subparsers(dest='command',required=True)
    c=sub.add_parser('catalog');c.add_argument('--inventory',type=Path,required=True)
    c.add_argument('--output',type=Path,required=True);c.add_argument('--binary',type=Path,required=True)
    j=sub.add_parser('job');j.add_argument('--catalog',type=Path,required=True);j.add_argument('--run',required=True)
    j.add_argument('--output',type=Path,required=True);j.add_argument('--binary',type=Path,required=True)
    j.add_argument('--exporter',type=Path,required=True);j.add_argument('--resume',action='store_true')
    j.add_argument('--start-ns',type=int);j.add_argument('--end-ns',type=int)
    j.add_argument('--compress',choices=('none','zstd'),default='none')
    p=sub.add_parser('prepare');p.add_argument('--catalog',type=Path,required=True);p.add_argument('--run',required=True)
    args=parser.parse_args()
    limits=Limits(disk_bytes=args.disk_gib*1024**3,download_bytes=args.download_gib*1024**3,
                  publication_bytes=args.publication_gib*1024**3)
    budget=Budget(args.working_root,args.budget_state,limits)
    if args.command=='catalog':result=catalog(json.loads(args.inventory.read_text()),args.working_root,args.output,args.binary,budget)
    elif args.command=='prepare':
        result=prepare_source(args.catalog,args.run,budget);result['accepted']=False
    else:result=run_job(args.catalog,args.run,args.output,args.binary,args.exporter,budget,
                       resume=args.resume,selection_start_ns=args.start_ns,selection_end_ns=args.end_ns,
                       compress=args.compress)
    print(json.dumps(dict(accepted=result['accepted'],command=args.command)),flush=True)
