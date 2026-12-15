#!/usr/bin/env python3
"""Remote sequential archive controller: publish evidence before the next job.

Only verified, immutably published task-owned scratch copies are released.
Failures retain their local evidence and stop the batch. Original HF runs are
never changed. Logical payload budgets exclude HTTP/TLS and SDK retry overhead.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import signal
import shutil
import subprocess
import sys
import time

from archive_replay import Budget,Limits,save,small_read,url
from archive_partitions import partition
from replay_archive_registry import create,expand
from stitch_l3 import sha256

CATALOG_REVISION='dca9fece294d14bfcc3a9e224af62dc0ebcd3c11'
CATALOG_PREFIX='derived/replay/v1/archive-ownership-catalog-20261211T0521Z'
CATALOG_SHA256='7f64151455088f0a81a0564cee965cf37ea367c70efe832d545a58a7098d5226'


def load_catalog(root,budget,*,revision=CATALOG_REVISION,prefix=CATALOG_PREFIX,sha256_hex=CATALOG_SHA256,repo='cheoso/kraken_trading'):
    folder=root/'catalog';folder.mkdir(exist_ok=True)
    data=small_read(url(revision,prefix+'/catalog.json',repo=repo),1024**2,budget)
    if hashlib.sha256(data).hexdigest()!=sha256_hex:raise ValueError('Pinned readiness catalog changed')
    create(data)  # Validate the ownership chain before downloading any source.
    path=folder/'catalog.json'
    if path.exists() and path.read_bytes()!=data:raise ValueError('Local ownership catalog changed')
    path.write_bytes(data);catalog=json.loads(data)
    for source in catalog['sources']:
        config=small_read(url(revision,prefix+'/'+source['config_path'],repo=repo),65536,budget)
        if hashlib.sha256(config).hexdigest()!=source['config_sha256']:raise ValueError('Pinned original config mismatch')
        target=folder/source['config_path'];target.parent.mkdir(exist_ok=True)
        if target.exists() and target.read_bytes()!=config:raise ValueError('Existing original config changed')
        target.write_bytes(config)
    return path,catalog


def phase(root,command,log,budget,timeout,deadline):
    started=time.monotonic();last=0
    with log.open('xb') as stdout:
        process=subprocess.Popen(command,stdout=stdout,stderr=subprocess.STDOUT,start_new_session=True)
        try:
            while process.poll() is None:
                now=time.monotonic();storage=budget.check()
                if now>=deadline or now-started>timeout:raise TimeoutError('Declared archive controller phase deadline reached')
                if now-started-last>=30:
                    last=now-started
                    print(json.dumps(dict(phase='controller_progress',log=log.name,
                        elapsed_seconds=round(last),storage=storage,log_bytes=log.stat().st_size)),flush=True)
                time.sleep(5)
            if process.returncode:raise RuntimeError('Archive phase failed; partial outputs and bounded log retained: '+log.name)
        finally:
            if process.poll() is None:
                os.killpg(process.pid,signal.SIGTERM)
                try:process.wait(timeout=10)
                except subprocess.TimeoutExpired:os.killpg(process.pid,signal.SIGKILL);process.wait()


def upload_metadata(api,folder,names,prefix,budget,max_conflict_retries=2,dest_repo='cheoso/kraken_trading'):
    budget.reserve_publication(sum((folder/name).stat().st_size for name in names))
    for attempt in range(max_conflict_retries+1):
        revision=api.repo_info(dest_repo,repo_type='dataset').sha
        if any(p==prefix or p.startswith(prefix+'/') for p in api.list_repo_files(dest_repo,repo_type='dataset',revision=revision)):
            raise ValueError('Immutable evidence prefix already exists; inspect before recovery')
        try:
            result=api.upload_folder(repo_id=dest_repo,repo_type='dataset',folder_path=str(folder),
                path_in_repo=prefix,allow_patterns=names,parent_commit=revision,commit_message='Preserve archive job acceptance and explicit conversion coverage')
            break
        except Exception as error:
            status=getattr(getattr(error,'response',None),'status_code',getattr(error,'code',None))
            if status not in (409,412) or attempt==max_conflict_retries:raise
    return dict(revision=result.oid,prefix=prefix,repo=dest_repo)


def release_published(root,job,report,registry,*,release_inputs=False):
    """Explicit scratch policy: all evidence is retained locally/HF; no failed data."""
    root=Path(root).resolve();job=Path(job).resolve()
    if not report.get('publication_accepted'):raise ValueError('Unpublished scratch cannot be released')
    dataset=(job/report['dataset_path']).resolve()
    if not dataset.is_relative_to(job.resolve()) or not job.resolve().is_relative_to(root.resolve()):
        raise ValueError('Unsafe task-owned scratch path')
    manifest=json.loads((dataset/'manifest.json').read_text())
    if sha256(dataset/'manifest.json')!=report['manifest_sha256']:raise ValueError('Published manifest changed')
    if not any(j['manifest_sha256']==report['manifest_sha256'] and j['revision']==report['publication']['revision'] for j in registry['jobs']):
        raise ValueError('Published job not in verified registry')
    paths=[];released=0
    for name in ('level3','trades','checkpoints'):
        folder=dataset/name
        if not folder.exists():continue
        expected={e['path']:e for e in manifest['shards']+manifest['checkpoints'] if e['path'].startswith(name+'/')}
        actual={str(p.relative_to(dataset)):p for p in folder.rglob('*') if p.is_file()}
        if set(actual)!=set(expected):raise ValueError('Unexpected scratch files; retain for investigation')
        for relative,path in actual.items():
            entry=expected[relative]
            if path.stat().st_size!=entry['bytes'] or sha256(path)!=entry['sha256']:raise ValueError('Scratch integrity changed')
            released+=entry['bytes']
        paths.append(folder)
    # Exporter streams are disposable duplicate checkpoint output. Retain status,
    # parent manifests and logs; keep failed attempts unchanged.
    work=dataset/'checkpoint-work'
    if work.exists():
        status=json.loads((work/'status.json').read_text())
        if status['status']!='completed':raise ValueError('Failed checkpoint work must be retained')
        for path in work.glob('*.jsonl'):
            released+=path.stat().st_size;paths.append(path)
    if release_inputs:
        inputs=root/'inputs'/report['run']/'raw'
        expected=report['source_hashes']
        for relative,entry in expected.items():
            path=root/'inputs'/report['run']/relative
            if not entry['full_hash_verified'] or path.stat().st_size!=entry['bytes'] or sha256(path)!=entry['sha256']:
                raise ValueError('Original scratch copy not independently hash verified')
            released+=entry['bytes']
        if {p.name for p in inputs.iterdir()}!={Path(k).name for k in expected}:raise ValueError('Unexpected original scratch files')
        paths.append(inputs)
    receipt=dict(policy='Release only independently verified and immutably published task-owned scratch copies',
                 bytes=released,paths=[str(p.relative_to(root)) for p in paths],original_HF_runs_unchanged=True)
    save(job/'scratch-release.json',receipt)
    for path in paths:
        if path.is_dir():shutil.rmtree(path)
        else:path.unlink()
    print(json.dumps(dict(phase='verified_scratch_release',run=report['run'],bytes=released)),flush=True)
    return receipt


def release_cache(root,registry):
    cache=root/'public-cache'
    for job in registry['jobs']:
        job_repo=job.get('repo') or registry['catalog']['repo']
        key=hashlib.sha256(f'{job_repo}/{job["revision"]}/{job["prefix"]}'.encode()).hexdigest()[:20]
        folder=cache/key
        if not folder.exists():continue
        if list(folder.rglob('*.partial')):raise ValueError('Partial public cache evidence must be retained')
        if sha256(folder/'manifest.json')!=job['manifest_sha256']:raise ValueError('Cached manifest identity changed')
        manifest=json.loads((folder/'manifest.json').read_text())
        expected={e['path']:e for e in manifest['shards']+manifest.get('checkpoints',[])}
        for path in folder.rglob('*'):
            if not path.is_file() or path.name=='manifest.json':continue
            relative=str(path.relative_to(folder));entry=expected.get(relative)
            if entry is None or path.stat().st_size!=entry['bytes'] or sha256(path)!=entry['sha256']:
                raise ValueError('Unexpected/invalid public cache evidence retained')
        shutil.rmtree(folder)


def run(root,source,binary,exporter,api,*,prefix='derived/replay/v2/archive-20261211',max_seconds=18000,
        catalog_revision=CATALOG_REVISION,catalog_prefix=CATALOG_PREFIX,catalog_sha256=CATALOG_SHA256,
        catalog_repo=None,parent_registry_revision=None,parent_registry_path=None,parent_registry_sha256=None,
        parent_registry_repo=None,dest_repo='cheoso/kraken-replay',
        runs=None,publication_gib=18,compress='none'):
    if type(max_seconds) is not int or max_seconds<=0:raise ValueError('Positive controller duration required')
    root=Path(root).resolve();source=Path(source).resolve();started=time.monotonic();deadline=started+max_seconds
    job_limits=Limits(publication_bytes=publication_gib*1024**3)
    control=Budget(root,root/'control-budget.json',job_limits)
    cat_repo=catalog_repo or 'cheoso/kraken_trading'
    preg_repo=parent_registry_repo or cat_repo
    catalog_path,catalog=load_catalog(root,control,revision=catalog_revision,prefix=catalog_prefix,sha256_hex=catalog_sha256,repo=cat_repo)
    registry_path=root/'archive-registry-current.json'
    if registry_path.exists():
        registry=json.loads(registry_path.read_text())
    elif parent_registry_revision is not None:
        if not parent_registry_path or not parent_registry_sha256:
            raise ValueError('Pinned parent registry path and SHA-256 required')
        parent_bytes=small_read(url(parent_registry_revision,parent_registry_path,repo=preg_repo),4*1024**2,control)
        if hashlib.sha256(parent_bytes).hexdigest()!=parent_registry_sha256:
            raise ValueError('Pinned parent registry SHA-256 mismatch')
        parent_parsed=json.loads(parent_bytes)
        if parent_parsed.get('catalog_sha256')==catalog_sha256:
            registry=parent_parsed
        else:
            registry=expand(parent_bytes,catalog_path.read_bytes())
        save(registry_path,registry)
    else:
        registry=create(catalog_path.read_bytes())
    journal_path=root/'batch-journal.json'
    journal=dict(schema_version=1,status='running',completed=[],source_catalog_sha256=catalog_sha256,
        parent_registry_sha256=parent_registry_sha256,
        max_seconds=max_seconds,scratch_policy='Only verified published task-owned copies are released; failures retained')
    if journal_path.exists():raise ValueError('Existing batch journal requires explicit recovery, not a blind restart')
    save(journal_path,journal)
    original=list(catalog['sources'])
    by_run={s['run']:s for s in original}
    converted_runs={j['run'] for j in registry['jobs']}
    if runs is not None:
        order=[]
        for run_id in runs:
            if run_id not in by_run:raise ValueError('Unknown requested run: '+run_id)
            if run_id in converted_runs:raise ValueError('Requested run already converted in parent registry: '+run_id)
            order.append(by_run[run_id])
    elif catalog_sha256==CATALOG_SHA256 and len(original)==7 and not converted_runs:
        order=[original[i] for i in (4,3,5,0,1,2,6)]
    else:
        order=[s for s in original if s['run'] not in converted_runs]
    try:
        for source_entry in order:
            if time.monotonic()>=deadline:raise TimeoutError('Declared archive batch duration reached')
            run_id=source_entry['run'];state=root/f'budget-{run_id}.json'
            budget=Budget(root,state,job_limits)
            common=[sys.executable,'-u',str(source/'rust/tools/archive_replay.py'),
                    '--working-root',str(root),'--budget-state',str(state),
                    '--publication-gib',str(publication_gib)]
            phase(root,common+['prepare','--catalog',str(catalog_path),'--run',run_id],
                  root/f'prepare-{run_id}.log',budget,1800,deadline)
            budget=Budget(root,state,job_limits)
            inputs=root/'inputs'/run_id
            cached=json.loads((inputs/'source-catalogs.json').read_text())[str(inputs.resolve())]['catalogs']
            allowance=budget.limits.disk_bytes-budget.check()['working_bytes']-budget.limits.checkpoint_bytes-128*1024**2
            pieces=partition(cached,source_entry['ownership'],allowance)
            save(inputs/'partition-plan.json',dict(ownership=source_entry['ownership'],max_dataset_bytes=allowance,parts=pieces))
            for number,piece in enumerate(pieces):
                suffix=run_id if len(pieces)==1 else f'{run_id}-part-{number:03d}'
                job=root/'jobs'/suffix;job.parent.mkdir(exist_ok=True)
                command=common+['job','--catalog',str(catalog_path),'--run',run_id,'--output',str(job),
                    '--binary',str(binary),'--exporter',str(exporter),'--start-ns',str(piece['start_ns']),
                    '--compress',compress]
                if piece['end_ns'] is not None:command+=['--end-ns',str(piece['end_ns'])]
                phase(root,command,root/f'convert-{suffix}.log',budget,3600,deadline)
                accept_command=[sys.executable,'-u',str(source/'rust/tools/archive_acceptance.py'),
                    '--working-root',str(root),'--budget-state',str(state),'--job',str(job),'--catalog',str(catalog_path),
                    '--binary',str(binary),'--prefix',prefix+'/run-'+suffix,'--dest-repo',dest_repo,'--registry',str(registry_path),
                    '--publication-gib',str(publication_gib)]
                phase(root,accept_command,root/f'accept-{suffix}.log',budget,1800,deadline)
                budget=Budget(root,state,job_limits);registry=json.loads(registry_path.read_text())
                report=json.loads((job/'published-job.json').read_text())
                snap_tar=root/'source-snapshot.tar.gz'
                if not snap_tar.exists():
                    import tarfile
                    with tarfile.open(snap_tar,'w:gz') as tf:
                        for sub in ('rust/Cargo.toml','rust/Cargo.lock','rust/tools'):
                            p=source/sub
                            if p.exists():tf.add(p,arcname=sub)
                shutil.copyfile(snap_tar,job/'source-snapshot.tar.gz')
                names=['job.json','published-job.json','source-snapshot.tar.gz']
                names += [str(p.relative_to(job)) for p in (job/'acceptance').rglob('*') if p.is_file()]
                dataset=job/report['dataset_path']
                names += [str(p.relative_to(job)) for p in dataset.iterdir() if p.is_file() and
                          (p.name in ('manifest.json','config.toml') or p.name.endswith(('-replay.json','-replay.log')))]
                names += [str(p.relative_to(job)) for p in (dataset/'checkpoint-work').glob('*.json')]
                evidence=upload_metadata(api,job,names,prefix+'/evidence-'+suffix,budget,dest_repo=dest_repo)
                completed=dict(run=run_id,ownership=report['ownership'],publication=report['publication'],evidence=evidence,
                               independent_audit_sha256=report['independent_audit_sha256'],public_roundtrip_sha256=report['public_roundtrip_sha256'])
                journal['completed'].append(completed);save(journal_path,journal)
                registry_version=upload_metadata(api,root,['archive-registry-current.json','batch-journal.json'],
                    prefix+f'/registry-step-{len(registry["jobs"]):03d}',budget,dest_repo=dest_repo)
                completed['registry_publication']=registry_version;save(journal_path,journal)
                print(json.dumps(dict(phase='archive_job_published',completed=completed,
                    converted_jobs=len(registry['jobs']),all_owned_intervals_converted=registry['all_owned_intervals_converted'])),flush=True)
                release_cache(root,registry)
                release_published(root,job,report,registry,release_inputs=number==len(pieces)-1)
        journal.update(status='completed',all_owned_intervals_converted=registry['all_owned_intervals_converted'],
                       elapsed_seconds=round(time.monotonic()-started),storage=control.check())
        save(journal_path,journal)
        journal['final_publication']=upload_metadata(api,root,['archive-registry-current.json','batch-journal.json'],prefix+'/registry-final',control,dest_repo=dest_repo)
        save(journal_path,journal)
        return journal
    except BaseException as error:
        journal.update(status='failed_retained',failure_type=type(error).__name__,failure=str(error)[:1000],
                       elapsed_seconds=round(time.monotonic()-started))
        save(journal_path,journal)
        raise


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    for name in ('working-root','source','binary','exporter'):parser.add_argument('--'+name,type=Path,required=True)
    parser.add_argument('--max-seconds',type=int,default=18000)
    parser.add_argument('--prefix',default='derived/replay/v2/archive-20261211')
    parser.add_argument('--catalog-revision',default=CATALOG_REVISION)
    parser.add_argument('--catalog-prefix',default=CATALOG_PREFIX)
    parser.add_argument('--catalog-sha256',default=CATALOG_SHA256)
    parser.add_argument('--catalog-repo',default='cheoso/kraken-replay')
    parser.add_argument('--parent-registry-revision')
    parser.add_argument('--parent-registry-path')
    parser.add_argument('--parent-registry-sha256')
    parser.add_argument('--parent-registry-repo')
    parser.add_argument('--dest-repo',default='cheoso/kraken-replay')
    parser.add_argument('--runs',nargs='+')
    parser.add_argument('--publication-gib',type=int,default=18)
    parser.add_argument('--compress',choices=('none','zstd'),default='none')
    args=parser.parse_args()
    from recover_archive_job import serial_api
    if not os.environ.get('HF_TOKEN'):raise ValueError('Remote process HF_TOKEN required')
    control=Budget(args.working_root,args.working_root/'control-budget.json',Limits(publication_bytes=args.publication_gib*1024**3))
    result=run(args.working_root,args.source,args.binary,args.exporter,
               serial_api(os.environ['HF_TOKEN'],control),
               prefix=args.prefix,max_seconds=args.max_seconds,
               catalog_revision=args.catalog_revision,catalog_prefix=args.catalog_prefix,catalog_sha256=args.catalog_sha256,
               catalog_repo=args.catalog_repo,
               parent_registry_revision=args.parent_registry_revision,parent_registry_path=args.parent_registry_path,
               parent_registry_sha256=args.parent_registry_sha256,parent_registry_repo=args.parent_registry_repo,
               dest_repo=args.dest_repo,runs=args.runs,publication_gib=args.publication_gib,
               compress=args.compress)
    print(json.dumps(dict(status=result['status'],completed_jobs=len(result['completed']))),flush=True)
