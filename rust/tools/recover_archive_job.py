"""Bounded rebuild/publication recovery for one pinned archive source.

Original publications and failed attempts remain unchanged. The controller runs
prepare/conversion/acceptance as supervised owned subprocesses.
"""
import argparse
from datetime import datetime,timezone
from email.utils import parsedate_to_datetime
import inspect
import json
import os
from pathlib import Path
import sys
import time

from archive_replay import Budget,Limits,prepare_source,run_job,save,small_read,url
from archive_batch import load_catalog,phase,upload_metadata
from archive_acceptance import accept

PARENT_REVISION='82b24e409aeabeed3622952986402eff35844c87'
PARENT_PATH='derived/replay/v2/archive-20261211/registry-step-005/archive-registry-current.json'
RUN='20261209T173449Z-35c5d76c'
PREFIX='derived/replay/v2/archive-recovery-20261211/run-'+RUN
LIMITS=Limits(download_bytes=8*1024**3,publication_bytes=18*1024**3)


def rate_limit_delay(error):
    seen=set()
    for _ in range(8):
        if error is None or id(error) in seen:return None
        seen.add(id(error));response=getattr(error,'response',None)
        status=getattr(response,'status_code',getattr(error,'code',None))
        if status is not None:
            if status!=429:return None
            value=getattr(response,'headers',{}).get('Retry-After')
            if value is None:return 60
            try:delay=float(value)
            except (TypeError,ValueError):
                try:delay=(parsedate_to_datetime(value)-datetime.now(timezone.utc)).total_seconds()
                except (TypeError,ValueError):raise ValueError('Unrecognized Retry-After; retain attempt') from None
            if not 0<=delay<=300:raise ValueError('Retry-After exceeds bounded recovery wait; retain attempt')
            return max(1,delay)
        error=error.__cause__ or error.__context__
    return None


def serial_api(token,budget,*,base=None,sleep=time.sleep):
    if base is None:
        from huggingface_hub import HfApi
        base=HfApi
    if 'num_threads' not in inspect.signature(base.create_commit).parameters:
        raise ValueError('Installed HF client lacks bounded commit worker control')
    class SerialApi(base):
        def create_commit(self,*args,num_threads=1,**kwargs):
            return super().create_commit(*args,num_threads=1,**kwargs)
        def upload_folder(self,*args,**kwargs):
            root=Path(kwargs['folder_path']);names=kwargs['allow_patterns']
            if any('*' in n or not (root/n).is_file() for n in names):raise ValueError('Exact publication allowlist required')
            key=(str(root.resolve()),kwargs['path_in_repo']);counts=getattr(self,'_recovery_counts',{})
            self._recovery_counts=counts
            for attempt in range(2):
                if counts.get(key,0):budget.reserve_publication(sum((root/name).stat().st_size for name in names))
                counts[key]=counts.get(key,0)+1
                try:return super().upload_folder(*args,**kwargs)
                except Exception as error:
                    delay=rate_limit_delay(error)
                    if delay is None or attempt:raise
                    print(json.dumps(dict(phase='upload_rate_limit_backoff',seconds=delay,retry=1,max_retries=1)),flush=True)
                    while delay>0:
                        budget.check();chunk=min(30,delay);sleep(chunk);delay-=chunk
    return SerialApi(token=token)


def worker(root,source,mode):
    budget=Budget(root,root/'recovery-budget.json',LIMITS)
    catalog=root/'catalog/catalog.json';job=root/'jobs'/RUN
    if mode=='prepare':prepare_source(catalog,RUN,budget)
    elif mode=='convert':
        job.parent.mkdir(parents=True,exist_ok=True)
        run_job(catalog,RUN,job,source/'rust/target/release/bruit',
                source/'rust/target/release/examples/l3_checkpoints',budget)
    elif mode=='accept':
        report,registry=accept(job,catalog,source/'rust/target/release/bruit',budget,
            serial_api(os.environ['HF_TOKEN'],budget),PREFIX,
            registry=json.loads((root/'archive-registry-current.json').read_text()))
        save(root/'archive-registry-current.json',registry)
        print(json.dumps(dict(publication_accepted=report['publication_accepted'],publication=report['publication'],jobs=len(registry['jobs']))),flush=True)
    elif mode=='evidence':
        receipt=json.loads((root/'recovery-receipt.json').read_text())
        api=serial_api(os.environ['HF_TOKEN'],budget)
        names=['job.json','published-job.json']+[str(p.relative_to(job)) for p in (job/'acceptance').rglob('*') if p.is_file()]
        receipt['evidence']=upload_metadata(api,job,names,'derived/replay/v2/archive-recovery-20261211/evidence-'+RUN,budget)
        save(root/'recovery-receipt.json',receipt)
        receipt['registry']=upload_metadata(api,root,['archive-registry-current.json','recovery-receipt.json','source-snapshot.tar.gz'],
            'derived/replay/v2/archive-recovery-20261211/registry-step-006',budget)
        receipt['status']='completed';save(root/'recovery-receipt.json',receipt)


def run(root,source):
    started=time.monotonic();deadline=started+3600
    budget=Budget(root,root/'recovery-budget.json',LIMITS)
    catalog_path,catalog=load_catalog(root,budget)
    parent=small_read(url(PARENT_REVISION,PARENT_PATH),1024**2,budget)
    registry=json.loads(parent)
    if (registry['catalog']!=catalog or len(registry['jobs'])!=5
            or any(j['run']==RUN for j in registry['jobs'])):raise ValueError('Pinned five-job recovery parent required')
    save(root/'archive-registry-current.json',registry)
    receipt=dict(status='running',run=RUN,parent_registry_revision=PARENT_REVISION,
        max_seconds=3600,limits=LIMITS.__dict__,source_rebuilt_after_environment_retirement=True,
        preserved_failed_attempt='Original environment retired; compact journal and acceptance failure log retained locally',
        source_bundle_sha256=__import__('hashlib').sha256((root/'source-snapshot.tar.gz').read_bytes()).hexdigest())
    save(root/'recovery-receipt.json',receipt)
    try:
        for mode,timeout in [('prepare',900),('convert',1800),('accept',1500)]:
            command=[sys.executable,'-u',str(source/'rust/tools/recover_archive_job.py'),
                '--root',str(root),'--source',str(source),'--worker',mode]
            phase(root,command,root/f'recovery-{mode}.log',budget,timeout,deadline)
        registry=json.loads((root/'archive-registry-current.json').read_text())
        report=json.loads((root/'jobs'/RUN/'published-job.json').read_text())
        receipt.update(status='publication_accepted_evidence_pending',publication=report['publication'],jobs=len(registry['jobs']),
            elapsed_seconds=round(time.monotonic()-started),storage=budget.check())
        save(root/'recovery-receipt.json',receipt)
        phase(root,[sys.executable,'-u',str(source/'rust/tools/recover_archive_job.py'),'--root',str(root),
            '--source',str(source),'--worker','evidence'],root/'recovery-evidence.log',budget,300,deadline)
        receipt=json.loads((root/'recovery-receipt.json').read_text())
        print(json.dumps(receipt),flush=True)
    except BaseException as error:
        receipt.update(status='failed_retained',failure_type=type(error).__name__,failure=str(error)[:1000],elapsed_seconds=round(time.monotonic()-started))
        save(root/'recovery-receipt.json',receipt)
        raise


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root',type=Path,required=True);parser.add_argument('--source',type=Path,required=True)
    parser.add_argument('--worker',choices=['prepare','convert','accept','evidence']);args=parser.parse_args()
    if args.worker:worker(args.root,args.source,args.worker)
    else:run(args.root,args.source)
