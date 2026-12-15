#!/usr/bin/env python3
"""Offline metadata-only inventory for a separate, unpublished replay release.

No market-data reads, uploads, repository creation or collector changes. Inputs
must be metadata from pinned accepted publications, never an unaccepted worker.
"""
import argparse
import hashlib
import json
from pathlib import Path
import re

from replay_archive_registry import add,create,utc
from replay_hub import safe_path


def sha(data):return hashlib.sha256(data).hexdigest()


def part_id(job):
    if not re.fullmatch(r'[A-Za-z0-9_-]+',job['run']):raise ValueError('Safe source run ID required')
    return job['run']+'-'+sha(job['id'].encode())[:12]


def plan(registry_bytes,catalog_bytes,metadata,*,registry_sha256,destination,version,allow_partial=False):
    if (len(registry_bytes)>8*1024**2 or len(catalog_bytes)>8*1024**2
            or sha(registry_bytes)!=registry_sha256
            or not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_.-]*/[A-Za-z0-9][A-Za-z0-9_.-]*',destination)
            or not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9._-]{0,63}',version)):
        raise ValueError('Pinned bounded registry and safe destination/version required')
    registry=json.loads(registry_bytes);rebuilt=create(catalog_bytes)
    if registry.get('adopted_catalog_sha256s'):
        if (not isinstance(registry['adopted_catalog_sha256s'],list)
                or any(not isinstance(h,str) or not re.fullmatch('[0-9a-f]{64}',h) for h in registry['adopted_catalog_sha256s'])):
            raise ValueError('Invalid adopted catalog lineage in registry')
        rebuilt['adopted_catalog_sha256s']=list(registry['adopted_catalog_sha256s'])
    if (registry.get('schema_version')!=1 or registry.get('kind')!=rebuilt['kind']
            or registry.get('catalog')!=rebuilt['catalog'] or registry.get('catalog_sha256')!=rebuilt['catalog_sha256']
            or not registry.get('jobs') or len(registry['jobs'])>1000):
        raise ValueError('Matching ownership catalog and nonempty accepted registry required')
    if destination==registry['catalog']['repo']:raise ValueError('Separate destination repository required')
    if not allow_partial and not registry['all_owned_intervals_converted']:
        raise ValueError('Incomplete archive requires explicit partial draft policy')
    objects=[];parts=[];seen=set();metadata_bytes=0
    for job in registry['jobs']:
        identity=part_id(job);files=metadata[identity]
        if any(not isinstance(v,bytes) or len(v)>8*1024**2 for v in files.values()):
            raise ValueError('Bounded exact metadata bytes required')
        metadata_bytes+=sum(map(len,files.values()))
        if metadata_bytes>64*1024**2:raise ValueError('Total metadata budget reached')
        manifest_bytes=files['manifest.json'];manifest=json.loads(manifest_bytes)
        if sha(files['job.json'])!=job['report_sha256'] or sha(files['public-roundtrip.json'])!=job['roundtrip_sha256']:
            raise ValueError('Pinned acceptance evidence changed')
        roundtrip=json.loads(files['public-roundtrip.json'])
        if (not roundtrip.get('accepted') or roundtrip['revision']!=job['revision'] or roundtrip['prefix']!=job['prefix']):
            raise ValueError('Accepted public roundtrip must bind this immutable dataset')
        rebuilt=add(rebuilt,files['job.json'],manifest_bytes,revision=job['revision'],prefix=job['prefix'],
                    roundtrip_sha256=job['roundtrip_sha256'],repo=job.get('repo'))
        if sha(files['config.toml'])!=manifest['sources'][0]['config_sha256']:
            raise ValueError('Original source configuration changed')
        entries=[dict(path='manifest.json',bytes=len(manifest_bytes),sha256=sha(manifest_bytes)),
                 dict(path='config.toml',bytes=len(files['config.toml']),sha256=sha(files['config.toml']))]
        for entry in manifest['shards']+manifest['checkpoints']:
            relative=safe_path(entry['path'])
            if (not re.fullmatch(r'(?:level3|trades)/[0-9]{6,}\.jsonl(?:\.zst)?|checkpoints/[0-9]{6,}/[0-9]{6,}\.jsonl',relative)
                    or type(entry['bytes']) is not int or entry['bytes']<=0
                    or not re.fullmatch('[0-9a-f]{64}',entry['sha256'])):
                raise ValueError('Strict immutable replay object identity required')
            entries.append({k:entry[k] for k in ('path','bytes','sha256')})
        for feed,reports in manifest['replay'].items():
            for report in reports:
                name=f'{feed}-{report["segment"]:06d}-replay.json';data=files[name]
                if json.loads(data)!=report['report']:raise ValueError('Native replay report changed')
                entries.append(dict(path=name,bytes=len(data),sha256=sha(data)))
        job_repo=job.get('repo') or registry['catalog']['repo']
        for entry in entries:
            target=f'releases/{version}/parts/{identity}/'+entry['path']
            if target in seen:raise ValueError('Repeated destination object')
            seen.add(target)
            objects.append(dict(source=dict(repo=job_repo,revision=job['revision'],
                path=job['prefix']+'/'+entry['path']),destination_path=target,
                bytes=entry['bytes'],sha256=entry['sha256']))
        parts.append(dict(id=identity,parent_job_id=job['id'],ownership=job['ownership'],
            observation_support=job['observation_support'],boundaries=job['boundaries'],
            unavailable_intervals=job['unavailable_intervals'],parent_manifest_sha256=job['manifest_sha256'],
            parent_publication=dict(repo=job_repo,revision=job['revision'],prefix=job['prefix']),
            provenance=manifest['provenance'],raw_objects=next(s['objects'] for s in registry['catalog']['sources'] if s['run']==job['run']),
            acceptance=dict(job_sha256=job['report_sha256'],public_roundtrip_sha256=job['roundtrip_sha256'])))
    if rebuilt['jobs']!=registry['jobs'] or rebuilt['all_owned_intervals_converted']!=registry['all_owned_intervals_converted']:
        raise ValueError('Registry support/coverage differs from pinned acceptance evidence')
    if set(metadata)!={p['id'] for p in parts}:raise ValueError('Metadata for unknown/missing part')
    total=sum(e['bytes'] for e in objects)
    return dict(schema_version=1,kind='unpublished_replay_release_plan',status='draft_unpublished',
        ready_to_publish=False,destination_repo=destination,release_version=version,
        registry_sha256=registry_sha256,ownership_catalog_sha256=rebuilt['catalog_sha256'],
        raw_source=dict(repo=registry['catalog']['repo'],revision=registry['catalog']['revision']),
        all_owned_intervals_converted=rebuilt['all_owned_intervals_converted'],
        signature=registry['catalog']['signature'],parts=parts,objects=objects,
        payload=dict(source_read_bytes=total,destination_write_bytes=total,
            accounting='Logical artifact payload only; exclude validation rereads, generated release metadata and HTTP/SDK overhead'),
        pending_gates=['archive-wide acceptance review','licensing/source information review',
            'explicit migration resource limits','byte-preserving remote publication',
            'destination hash and native range/boundary checks','fresh-consumer loader acceptance',
            'published code/evidence provenance links and immutable release index'],
        integrity_scope='Metadata identities and acceptance references checked; shard/checkpoint bytes have not been downloaded or reverified by this planner')


def card(draft):
    lines=['# Kraken replay dataset — release draft','',
        '**Unpublished draft.** '+('All source ownership intervals converted; release acceptance remains pending.'
            if draft['all_owned_intervals_converted'] else '**Partial archive:** some source intervals are not converted.'),'',
        'This dataset will contain replayable Kraken L3 order-book and trade recordings.',
        'It is historical market data, not a trained model or evidence of trading profitability.','',
        f'Release: `{draft["release_version"]}`. Instruments: '+', '.join(draft['signature']['symbols'])+'.',
        f'L3 subscription depth: {draft["signature"]["depth"]} price levels. All times below are UTC.','',
        '| Part | Assigned interval start | Assigned interval end (exclusive) |',
        '| --- | --- | --- |']
    for part in draft['parts']:
        bounds=part['ownership']
        lines.append(f'| `{part["id"]}` | {utc(bounds["start_ns"])} | '+
            (utc(bounds['end_ns']) if bounds['end_ns'] is not None else 'Recorded EOF; not future coverage')+' |')
    lines+=['','| Feed | Instrument | Support start | Last support end (exclusive) | Separate support spans |',
        '| --- | --- | --- | --- | --- |']
    for feed in ('level3','trades'):
        for symbol in draft['signature']['symbols']:
            spans=sorted(p for part in draft['parts'] for p in part['observation_support'].get(feed,{}).get(symbol,[]))
            merged=[]
            for a,b in spans:
                if merged and a<=merged[-1][1]:merged[-1][1]=max(b,merged[-1][1])
                else:merged.append([a,b])
            if merged:lines.append(f'| {feed} | {symbol} | {utc(merged[0][0])} | {utc(merged[-1][1])} | {len(merged)} |')
            else:lines.append(f'| {feed} | {symbol} | No recorded support | No recorded support | 0 |')
    lines+=['','Assigned intervals and support envelopes do not prove continuous observations. Per-feed/instrument spans,',
        'reconnect boundaries and unavailable intervals are retained in the release plan.',
        'The full coverage catalog and a tested loading example are required before publication.','',
        '## What the files mean','',
        '- **Shards:** the actual ordered market updates, split into bounded files.',
        '- **Checkpoints:** earlier complete visible-book states used to initialize replay.',
        '- **Manifests/catalog:** hashes, time coverage, source ownership and replay inputs.',
        '- **Validation evidence:** checks of the data; not additional market observations.','',
        '`range-0/1/2` evidence folders are short download/replay validation samples.',
        'They are not shards or three-hour partitions. Empty `.log` files mean no stderr;',
        'the adjacent JSON reports and successful exit establish the test outcome.','',
        '## Access contract','',
        'Ordinary replay must use the checkpoint-aware loader with a pinned release,',
        'instrument, UTC time window and explicit cache/download bounds. It applies',
        'all required updates and treats feed generations and gaps independently.',
        'Generic row streaming does not reconstruct the order book automatically.',
        'No working new-repository example is claimed by this draft.','',
        '## Provenance and release status','',
        'Original captures and existing derived publications remain unchanged.',
        'The release plan pins their repositories, revisions, hashes and acceptance',
        'references. Licensing/source terms and code/evidence navigation must be',
        'completed before publishing this card. No license is inferred here.','']
    return '\n'.join(lines)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    for name in ('registry','catalog','metadata','output'):parser.add_argument('--'+name,type=Path,required=True)
    for name in ('registry-sha256','destination','version'):parser.add_argument('--'+name,required=True)
    parser.add_argument('--allow-partial',action='store_true');args=parser.parse_args()
    if args.registry.stat().st_size>8*1024**2 or args.catalog.stat().st_size>8*1024**2:
        raise ValueError('Bounded registry/catalog inputs required')
    registry=args.registry.read_bytes();metadata={};total=0
    for job in json.loads(registry)['jobs']:
        identity=part_id(job);folder=args.metadata/identity;files={}
        for path in folder.iterdir():
            if not path.is_file():continue
            size=path.stat().st_size;total+=size
            if size>8*1024**2 or total>64*1024**2:raise ValueError('Metadata input budget reached')
            if path.suffix=='.jsonl':raise ValueError('Planner accepts metadata only, not market data')
            files[path.name]=path.read_bytes()
        metadata[identity]=files
    draft=plan(registry,args.catalog.read_bytes(),metadata,registry_sha256=args.registry_sha256,
        destination=args.destination,version=args.version,allow_partial=args.allow_partial)
    args.output.mkdir(parents=True,exist_ok=False)
    (args.output/'release-plan.json').write_text(json.dumps(draft,indent=2)+'\n')
    (args.output/'README.md').write_text(card(draft))
    print(json.dumps(dict(status=draft['status'],parts=len(draft['parts']),objects=len(draft['objects']),payload=draft['payload'])))


if __name__=='__main__':main()
