"""Independent audit, immutable publication and public range acceptance per job."""
import hashlib
from itertools import groupby,zip_longest
import json
from pathlib import Path
import subprocess
import threading

from archive_replay import save
from audit_archive_job import audit
from replay_catalog import index_capture
from replay_dataset import iter_range,save_manifest
from replay_hub import fetch_range,publish
from replay_archive_registry import add,create,utc
from stitch_l3 import sha256


def native_range(items,binary,config,folder,feed):
    reports=[]
    for segment,group in groupby(items,key=lambda i:i['segment']):
        prefix=folder/f'{feed}-{len(reports):03d}'
        command=[str(binary),'--config',str(config),'replay-l3','/dev/stdin']
        if feed=='trades':command.append('--trades')
        errors=[];counter={'records':0,'bytes':0,'active':0}
        with prefix.with_suffix('.json').open('wb') as stdout,prefix.with_suffix('.log').open('wb') as stderr:
            process=subprocess.Popen(command,stdin=subprocess.PIPE,stdout=stdout,stderr=stderr)
            def pump():
                try:
                    last=None
                    with process.stdin as target:
                        for item in group:
                            counter['records']+=1;counter['bytes']+=len(item['raw'])
                            counter['active']+=len(item['active_data_indices'])
                            if counter['records']>250_000 or counter['bytes']>128*1024**2:
                                raise ValueError('Public native range input budget reached')
                            target.write(item['raw']);last=json.loads(item['raw'])
                        if last is not None and last['kind']!='disconnected':
                            target.write((json.dumps(dict(kind='disconnected',generation=last['generation'],
                                                         received_ms=last['received_ms']))+'\n').encode())
                except BaseException as error:errors.append(error)
            thread=threading.Thread(target=pump,daemon=True);thread.start()
            try:result=process.wait(timeout=180)
            finally:
                if process.poll() is None:process.kill();process.wait()
                thread.join(timeout=5)
            if result or errors or thread.is_alive():raise ValueError('Public native range failed; evidence retained')
        reports.append(dict(segment=segment,input=counter,report=json.loads(prefix.with_suffix('.json').read_text())))
    return reports


def checked_items(expected,actual,receipt):
    digest=hashlib.sha256();count=0
    keys=('raw','segment','event_id','wire_index','active_data_indices','warmup_data_indices','derived_checkpoint','frame_exchange_ns')
    for local,remote in zip_longest(expected,actual):
        if local is None or remote is None or any(local.get(k)!=remote.get(k) for k in keys):
            raise ValueError('Public range differs from local bytes/masks/identities/availability')
        digest.update(remote['raw']);count+=1
        yield remote
    receipt.update(records=count,input_sha256=digest.hexdigest())


def accept(job,catalog_path,binary,budget,api,prefix,*,registry=None,dest_repo='cheoso/kraken_trading'):
    job=Path(job);report=json.loads((job/'job.json').read_text())
    if not report.get('accepted') or report['status']!='completed':raise ValueError('Complete unpublished job required')
    dataset=job/report['dataset_path'];manifest=json.loads((dataset/'manifest.json').read_text())
    if sha256(dataset/'manifest.json')!=report['manifest_sha256']:raise ValueError('Job manifest changed before acceptance')
    evidence=job/'acceptance';evidence.mkdir(exist_ok=False)
    # Enrich only metadata before publication. Preserve the prior accepted artifact.
    save(evidence/'pre-enrichment-job.json',report)
    (evidence/'pre-enrichment-manifest.json').write_bytes((dataset/'manifest.json').read_bytes())
    original=manifest['sources'][0]['catalogs']['trades']
    updated=index_capture(original['source'],'trades')
    if any(updated[k]!=original[k] for k in ('bytes','sha256','records')):raise ValueError('Original trades changed')
    manifest['sources'][0]['catalogs']['trades']=updated
    manifest['source_support_metadata']=dict(schema_version=1,
        trade_policy='Only update executions contribute to symbol support; historical trade snapshots excluded',
        parent_manifest_sha256=report['manifest_sha256'])
    save_manifest(dataset,manifest)
    report['manifest_sha256']=sha256(dataset/'manifest.json');save(job/'job.json',report)
    independent=audit(dataset,guard=budget.check);save(evidence/'independent-audit.json',independent)
    budget.check()
    names=['manifest.json','config.toml']+[e['path'] for e in manifest['shards']+manifest['checkpoints']]
    names += [f'{s["feed"]}-{i:06d}-replay.json' for i,s in enumerate(manifest['segments'])]
    budget.reserve_publication(sum((dataset/name).stat().st_size for name in names))
    publication=publish(dataset,dest_repo,prefix,api)
    save(evidence/'publication.json',publication)
    # Verify server-reported immutable object identity/size for every data object.
    remote={entry.path:entry for entry in api.list_repo_tree(dest_repo,repo_type='dataset',
            revision=publication['revision'],path_in_repo=prefix,recursive=True) if hasattr(entry,'size')}
    expected_objects={e['path']:e for e in manifest['shards']+manifest['checkpoints']}
    for relative in names:
        entry=expected_objects.get(relative) or dict(path=relative,bytes=(dataset/relative).stat().st_size,
                                                    sha256=sha256(dataset/relative))
        item=remote[prefix+'/'+entry['path']]
        if item.size!=entry['bytes']:raise ValueError('Published object byte count mismatch')
        lfs=getattr(item,'lfs',None)
        if lfs is not None and getattr(lfs,'sha256',None)!=entry['sha256']:
            raise ValueError('Published LFS object hash mismatch')
        if lfs is None:
            path=dataset/entry['path'];blob=hashlib.sha1(f'blob {path.stat().st_size}\0'.encode())
            with path.open('rb') as source:
                while block:=source.read(1024**2):blob.update(block)
            if getattr(item,'blob_id',None)!=blob.hexdigest():raise ValueError('Published Git object identity mismatch')
    low,high=report['ownership']['start_ns'],report['ownership']['end_ns']
    l3=manifest['sources'][0]['catalogs']['level3']
    last=max(g['exchange_max_ns'] for g in l3['generations'] if g['exchange_max_ns'] is not None)
    edge=min(high,last+1) if high is not None else last+1
    starts=[low+10*10**9,(low+edge)//2,max(low,edge-5*10**9)]
    roundtrip=dict(schema_version=1,accepted=False,revision=publication['revision'],prefix=prefix,ranges=[],
        scope='Three fixed positions, both symbols/feeds; reconstruction CRC and exact delivery, not full remote re-download')
    save(evidence/'public-roundtrip.json',roundtrip)
    for number,start in enumerate(starts):
        end=min(start+2*10**9,edge)
        if start>=end:raise ValueError('Owned range too short for declared public samples')
        for feed in ('level3','trades'):
            for symbol in manifest['signature']['symbols']:
                a,b=utc(start),utc(end)
                cache=fetch_range(dest_repo,publication['revision'],prefix,
                    budget.root/'public-cache',a,b,feed,symbol,max_cache_bytes=512*1024**2,
                    reserve_bytes=budget.limits.reserve_bytes,read_remote=budget.read_remote)
                if sha256(cache/'manifest.json')!=report['manifest_sha256']:raise ValueError('Public manifest hash mismatch')
                folder=evidence/f'range-{number}-{feed}-{symbol.replace("/","-")}';folder.mkdir()
                receipt=dict(start=a,end=b,feed=feed,symbol=symbol)
                items=checked_items(iter_range(dataset,a,b,feed,symbol),iter_range(cache,a,b,feed,symbol),receipt)
                receipt['native']=native_range(items,binary,dataset/'config.toml',folder,feed)
                receipt['status']=('excluded_no_reconstructable_input' if not receipt['native'] else
                    'active_observations_verified' if any(r['input']['active'] for r in receipt['native']) else
                    'reconstruction_only_verified')
                roundtrip['ranges'].append(receipt);save(evidence/'public-roundtrip.json',roundtrip);budget.check()
                print(json.dumps(dict(phase='public_roundtrip',position=number,feed=feed,symbol=symbol,
                                      records=receipt.get('records'))),flush=True)
    roundtrip['accepted']=True;save(evidence/'public-roundtrip.json',roundtrip)
    registry=create(Path(catalog_path).read_bytes()) if registry is None else registry
    registry=add(registry,(job/'job.json').read_bytes(),(dataset/'manifest.json').read_bytes(),
        revision=publication['revision'],prefix=prefix,roundtrip_sha256=sha256(evidence/'public-roundtrip.json'),
        repo=dest_repo if dest_repo!='cheoso/kraken_trading' else None)
    save(evidence/'archive-registry.json',registry)
    report.update(publication=publication,independent_audit_sha256=sha256(evidence/'independent-audit.json'),
        public_roundtrip_sha256=sha256(evidence/'public-roundtrip.json'),publication_accepted=True,storage=budget.check())
    save(job/'published-job.json',report)
    return report,registry


if __name__=='__main__':
    import argparse
    import os
    from archive_replay import Budget,Limits
    parser=argparse.ArgumentParser(description=__doc__)
    for name in ('working-root','budget-state','job','catalog','binary'):
        parser.add_argument('--'+name,type=Path,required=True)
    parser.add_argument('--prefix',required=True)
    parser.add_argument('--dest-repo',default='cheoso/kraken-replay')
    parser.add_argument('--registry',type=Path,required=True)
    parser.add_argument('--publication-gib',type=int,default=18)
    args=parser.parse_args()
    from recover_archive_job import serial_api
    if not os.environ.get('HF_TOKEN'):raise ValueError('HF_TOKEN must be supplied through the remote process environment')
    prior=json.loads(args.registry.read_text()) if args.registry.exists() else None
    budget=Budget(args.working_root,args.budget_state,Limits(publication_bytes=args.publication_gib*1024**3))
    report,registry=accept(args.job,args.catalog,args.binary,budget,
        serial_api(os.environ['HF_TOKEN'],budget),args.prefix,registry=prior,dest_repo=args.dest_repo)
    save(args.registry,registry)
    print(json.dumps(dict(publication_accepted=report['publication_accepted'],
        publication=report['publication'],registry_jobs=len(registry['jobs']))),flush=True)
