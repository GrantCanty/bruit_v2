#!/usr/bin/env python3
"""Bounded public-derived trade-ID audit across immutable archive ownership jobs.

This verifies selected observations, not execution attribution or gap-free feeds.
Run remotely only; public derived trade bytes are market data too.
"""
import hashlib
import json
from pathlib import Path
import shutil
import sqlite3
import time

from archive_replay import save
from replay_archive_registry import utc
from replay_catalog import timestamp_ns
from replay_dataset import iter_range
from replay_hub import fetch_range


def audit(registry,root,budget,*,max_trades=20_000_000,max_seconds=3600,max_sqlite_bytes=2*1024**3):
    root=Path(root)
    if (registry.get('kind')!='immutable_replay_archive_registry'
            or not registry.get('all_owned_intervals_converted') or not registry.get('jobs')
            or type(max_trades) is not int or max_trades<=0
            or type(max_seconds) is not int or max_seconds<=0
            or type(max_sqlite_bytes) is not int or max_sqlite_bytes<4096):
        raise ValueError('Complete conversion registry and explicit positive audit limits required')
    if (root/'trade-identities.sqlite').exists() or (root/'trade-audit.json').exists():
        raise ValueError('New audit paths required; retain earlier evidence')
    started=time.monotonic();count=0
    result=dict(schema_version=1,accepted=False,status='running',jobs=[],trades=0,
        registry_canonical_sha256=hashlib.sha256(json.dumps(registry,sort_keys=True,separators=(',',':')).encode()).hexdigest(),
        scope='Global selected trade identity/ownership audit; no native fill or continuity claim',
        limits=dict(max_trades=max_trades,max_seconds=max_seconds,sqlite_bytes=max_sqlite_bytes))
    save(root/'trade-audit.json',result)
    database=sqlite3.connect(root/'trade-identities.sqlite')
    try:
        def guarded_read(source,maximum):
            if time.monotonic()-started>max_seconds:raise ValueError('Global trade audit time limit reached')
            data=budget.read_remote(source,maximum)
            if time.monotonic()-started>max_seconds:raise ValueError('Global trade audit time limit reached')
            return data
        database.execute('PRAGMA page_size=4096')
        database.execute(f'PRAGMA max_page_count={max_sqlite_bytes // 4096}')
        database.execute('PRAGMA temp_store=MEMORY')
        database.execute('CREATE TABLE trades(symbol TEXT, identity INTEGER, body_sha256 BLOB, job_idx INTEGER, PRIMARY KEY(symbol,identity)) WITHOUT ROWID')
        for job_idx,job in enumerate(registry['jobs']):
            if time.monotonic()-started>max_seconds:raise ValueError('Global trade audit time limit reached')
            receipt=dict(id=job['id'],revision=job['revision'],manifest_sha256=job['manifest_sha256'],trades=0)
            digest=hashlib.sha256()
            for symbol in registry['catalog']['signature']['symbols']:
                support=job['observation_support'].get('trades',{}).get(symbol,[])
                if not support:continue
                low=job['ownership']['start_ns'];high=max(b for a,b in support)
                if job['ownership']['end_ns'] is not None:high=min(high,job['ownership']['end_ns'])
                if low>=high:continue
                cache=fetch_range(job.get('repo') or registry['catalog']['repo'],job['revision'],job['prefix'],root/'cache',
                    utc(low),utc(high),'trades',symbol,max_cache_bytes=512*1024**2,
                    reserve_bytes=budget.limits.reserve_bytes,read_remote=guarded_read)
                if hashlib.sha256((cache/'manifest.json').read_bytes()).hexdigest()!=job['manifest_sha256']:
                    raise ValueError('Public archive manifest identity changed')
                for item in iter_range(cache,utc(low),utc(high),'trades',symbol):
                    message=json.loads(item['raw'],parse_float=str).get('message',{})
                    if not item['active_data_indices']:continue
                    if message.get('channel')!='trade' or message.get('type')!='update':
                        raise ValueError('Selected trade must be an update observation')
                    for index in item['active_data_indices']:
                        event=message['data'][index];identity=event['trade_id']
                        if (event['symbol']!=symbol or type(identity) is not int or identity<0
                                or not low<=timestamp_ns(event['timestamp'])<high):
                            raise ValueError('Selected trade violates instrument/ownership contract')
                        if count>=max_trades or time.monotonic()-started>max_seconds:
                            raise ValueError('Global trade audit event/time limit reached')
                        body=json.dumps(event,sort_keys=True,separators=(',',':')).encode()
                        body_hash=hashlib.sha256(body).digest()
                        previous=database.execute('SELECT body_sha256,job_idx FROM trades WHERE symbol=? AND identity=?',
                            (symbol,identity)).fetchone()
                        if previous is not None:
                            result['duplicate']=dict(symbol=symbol,trade_id=identity,first_job=registry['jobs'][previous[1]]['id'],
                                repeated_job=job['id'],identical=bytes(previous[0])==body_hash)
                            raise ValueError('Duplicate selected trade identity across archive observations')
                        database.execute('INSERT INTO trades VALUES (?,?,?,?)',(symbol,identity,body_hash,job_idx))
                        digest.update(body+b'\n');count+=1;receipt['trades']+=1
                        if count%1000==0:database.commit();budget.check()
            database.commit();budget.check()
            shutil.rmtree(root/'cache',ignore_errors=True)
            receipt['selected_trades_sha256']=digest.hexdigest();result['jobs'].append(receipt)
            result['trades']=count;save(root/'trade-audit.json',result)
        result.update(accepted=True,status='completed',trades=count,elapsed_seconds=round(time.monotonic()-started))
    except BaseException as error:
        database.commit()
        result.update(status='failed_retained',trades=count,failure_type=type(error).__name__,failure=str(error)[:1000])
        raise
    finally:
        database.close();save(root/'trade-audit.json',result)
    return result


if __name__=='__main__':
    import argparse
    from archive_replay import Budget,Limits
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--registry',type=Path,required=True)
    parser.add_argument('--output',type=Path,required=True)
    args=parser.parse_args()
    args.output.mkdir(parents=True,exist_ok=False)
    registry_bytes=args.registry.read_bytes();(args.output/'registry.json').write_bytes(registry_bytes)
    limits=Limits(disk_bytes=2*1024**3,download_bytes=512*1024**2,
        publication_bytes=16*1024**2,reserve_bytes=1024**3,checkpoint_bytes=1024**2)
    result=audit(json.loads(registry_bytes),args.output,Budget(args.output,args.output/'budget.json',limits))
    print(json.dumps(result))
