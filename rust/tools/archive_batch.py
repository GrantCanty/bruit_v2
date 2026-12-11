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
from replay_archive_registry import create
from stitch_l3 import sha256

CATALOG_REVISION='dca9fece294d14bfcc3a9e224af62dc0ebcd3c11'
CATALOG_PREFIX='derived/replay/v1/archive-ownership-catalog-20261211T0521Z'
CATALOG_SHA256='7f64151455088f0a81a0564cee965cf37ea367c70efe832d545a58a7098d5226'


def load_catalog(root,budget):
    folder=root/'catalog';folder.mkdir(exist_ok=True)
    data=small_read(url(CATALOG_REVISION,CATALOG_PREFIX+'/catalog.json'),1024**2,budget)
    if hashlib.sha256(data).hexdigest()!=CATALOG_SHA256:raise ValueError('Pinned readiness catalog changed')
    create(data)  # Validate the ownership chain before downloading any source.
    path=folder/'catalog.json'
    if path.exists() and path.read_bytes()!=data:raise ValueError('Local ownership catalog changed')
    path.write_bytes(data);catalog=json.loads(data)
    for source in catalog['sources']:
        config=small_read(url(CATALOG_REVISION,CATALOG_PREFIX+'/'+source['config_path']),65536,budget)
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


def upload_metadata(api,folder,names,prefix,budget):
    budget.reserve_publication(sum((folder/name).stat().st_size for name in names))
    revision=api.repo_info('cheoso/kraken_trading',repo_type='dataset').sha
    if any(p==prefix or p.startswith(prefix+'/') for p in api.list_repo_files('cheoso/kraken_trading',repo_type='dataset',revision=revision)):
        raise ValueError('Immutable evidence prefix already exists; inspect before recovery')
    result=api.upload_folder(repo_id='cheoso/kraken_trading',repo_type='dataset',folder_path=str(folder),
        path_in_repo=prefix,allow_patterns=names,parent_commit=revision,commit_message='Preserve archive job acceptance and explicit conversion coverage')
    return dict(revision=result.oid,prefix=prefix)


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
        key=hashlib.sha256(f'{registry["catalog"]["repo"]}/{job["revision"]}/{job["prefix"]}'.encode()).hexdigest()[:20]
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


def run(root,source,binary,exporter,api,*,prefix='derived/replay/v2/archive-20261211',max_seconds=18000):
    if type(max_seconds) is not int or max_seconds<=0:raise ValueError('Positive controller duration required')
    root=Path(root).resolve();source=Path(source).resolve();started=time.monotonic();deadline=started+max_seconds
    control=Budget(root,root/'control-budget.json',Limits())
    catalog_path,catalog=load_catalog(root,control)
    registry_path=root/'archive-registry-current.json'
    registry=json.loads(registry_path.read_text()) if registry_path.exists() else create(catalog_path.read_bytes())
    journal_path=root/'batch-journal.json'
    journal=dict(schema_version=1,status='running',completed=[],source_catalog_sha256=CATALOG_SHA256,
        max_seconds=max_seconds,scratch_policy='Only verified published task-owned copies are released; failures retained')
    if journal_path.exists():raise ValueError('Existing batch journal requires explicit recovery, not a blind restart')
    save(journal_path,journal)
    original=list(catalog['sources'])
    order=[original[i] for i in (4,3,5,0,1,2,6)]
    try:
        for source_entry in order:
            if time.monotonic()>=deadline:raise TimeoutError('Declared archive batch duration reached')
            run_id=source_entry['run'];state=root/f'budget-{run_id}.json'
            budget=Budget(root,state,Limits())
            common=[sys.executable,'-u',str(source/'rust/tools/archive_replay.py'),
                    '--working-root',str(root),'--budget-state',str(state)]
            phase(root,common+['prepare','--catalog',str(catalog_path),'--run',run_id],
                  root/f'prepare-{run_id}.log',budget,1800,deadline)
            budget=Budget(root,state,Limits())
            inputs=root/'inputs'/run_id
            cached=json.loads((inputs/'source-catalogs.json').read_text())[str(inputs.resolve())]['catalogs']
            allowance=budget.limits.disk_bytes-budget.check()['working_bytes']-budget.limits.checkpoint_bytes-128*1024**2
            pieces=partition(cached,source_entry['ownership'],allowance)
            save(inputs/'partition-plan.json',dict(ownership=source_entry['ownership'],max_dataset_bytes=allowance,parts=pieces))
            for number,piece in enumerate(pieces):
                suffix=run_id if len(pieces)==1 else f'{run_id}-part-{number:03d}'
                job=root/'jobs'/suffix;job.parent.mkdir(exist_ok=True)
                command=common+['job','--catalog',str(catalog_path),'--run',run_id,'--output',str(job),
                    '--binary',str(binary),'--exporter',str(exporter),'--start-ns',str(piece['start_ns'])]
                if piece['end_ns'] is not None:command+=['--end-ns',str(piece['end_ns'])]
                phase(root,command,root/f'convert-{suffix}.log',budget,3600,deadline)
                accept_command=[sys.executable,'-u',str(source/'rust/tools/archive_acceptance.py'),
                    '--working-root',str(root),'--budget-state',str(state),'--job',str(job),'--catalog',str(catalog_path),
                    '--binary',str(binary),'--prefix',prefix+'/run-'+suffix,'--registry',str(registry_path)]
                phase(root,accept_command,root/f'accept-{suffix}.log',budget,1800,deadline)
                budget=Budget(root,state,Limits());registry=json.loads(registry_path.read_text())
                report=json.loads((job/'published-job.json').read_text())
                shutil.copyfile(root/'source-snapshot.tar.gz',job/'source-snapshot.tar.gz')
                names=['job.json','published-job.json','source-snapshot.tar.gz']
                names += [str(p.relative_to(job)) for p in (job/'acceptance').rglob('*') if p.is_file()]
                dataset=job/report['dataset_path']
                names += [str(p.relative_to(job)) for p in dataset.iterdir() if p.is_file() and
                          (p.name in ('manifest.json','config.toml') or p.name.endswith(('-replay.json','-replay.log')))]
                names += [str(p.relative_to(job)) for p in (dataset/'checkpoint-work').glob('*.json')]
                evidence=upload_metadata(api,job,names,prefix+'/evidence-'+suffix,budget)
                completed=dict(run=run_id,ownership=report['ownership'],publication=report['publication'],evidence=evidence,
                               independent_audit_sha256=report['independent_audit_sha256'],public_roundtrip_sha256=report['public_roundtrip_sha256'])
                journal['completed'].append(completed);save(journal_path,journal)
                registry_version=upload_metadata(api,root,['archive-registry-current.json','batch-journal.json'],
                    prefix+f'/registry-step-{len(journal["completed"]):03d}',budget)
                completed['registry_publication']=registry_version;save(journal_path,journal)
                print(json.dumps(dict(phase='archive_job_published',completed=completed,
                    converted_jobs=len(registry['jobs']),all_owned_intervals_converted=registry['all_owned_intervals_converted'])),flush=True)
                release_cache(root,registry)
                release_published(root,job,report,registry,release_inputs=number==len(pieces)-1)
        journal.update(status='completed',all_owned_intervals_converted=registry['all_owned_intervals_converted'],
                       elapsed_seconds=round(time.monotonic()-started),storage=control.check())
        save(journal_path,journal)
        journal['final_publication']=upload_metadata(api,root,['archive-registry-current.json','batch-journal.json'],prefix+'/registry-final',control)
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
    args=parser.parse_args()
    from huggingface_hub import HfApi
    if not os.environ.get('HF_TOKEN'):raise ValueError('Remote process HF_TOKEN required')
    result=run(args.working_root,args.source,args.binary,args.exporter,HfApi(token=os.environ['HF_TOKEN']),
               prefix=args.prefix,max_seconds=args.max_seconds)
    print(json.dumps(dict(status=result['status'],completed_jobs=len(result['completed']))),flush=True)
