"""Immutable archive job registry and fail-closed range federation.

Conversion coverage is distinct from market continuity. Epochs never join across
jobs/generations, and requests outside recorded per-symbol support are explicit.
"""
import copy
import hashlib
import json
import re

from replay_catalog import timestamp_ns
from replay_dataset import iter_range
from replay_hub import fetch_range, safe_path


def _revision(value):
    if not isinstance(value,str) or not re.fullmatch('[0-9a-f]{40}',value):
        raise ValueError('Pinned immutable revision required')


def _hash(value):
    if not isinstance(value,str) or not re.fullmatch('[0-9a-f]{64}',value):
        raise ValueError('SHA-256 required')


def _overlap(a,b):
    return (a['end_ns'] is None or b['start_ns']<a['end_ns']) and (b['end_ns'] is None or a['start_ns']<b['end_ns'])


def _missing(low,high,intervals):
    cursor=low;missing=[]
    for a,b in sorted(intervals):
        if a>cursor:missing.append([cursor,min(a,high)])
        cursor=max(cursor,b)
    if cursor<high:missing.append([cursor,high])
    return [p for p in missing if p[0]<p[1]]


def create(catalog_bytes):
    catalog=json.loads(catalog_bytes)
    if (catalog.get('schema_version')!=1 or not catalog.get('accepted')
            or catalog.get('kind')!='immutable_source_ownership_catalog'):
        raise ValueError('Accepted pinned source catalog required')
    _revision(catalog['revision'])
    seen=set();previous_end=None
    for index,source in enumerate(catalog['sources']):
        bounds=source['ownership']
        if (source['run'] in seen or type(bounds['start_ns']) is not int
                or bounds['start_ns']<0 or source['readiness']['ready_ns']!=bounds['start_ns']
                or index and previous_end!=bounds['start_ns']
                or bounds['end_ns'] is not None and (type(bounds['end_ns']) is not int or bounds['end_ns']<=bounds['start_ns'])
                or bounds['end_ns'] is None and index!=len(catalog['sources'])-1):
            raise ValueError('Invalid source catalog ownership chain')
        seen.add(source['run']);previous_end=bounds['end_ns']
    if not seen:raise ValueError('Empty ownership catalog')
    return dict(schema_version=1,kind='immutable_replay_archive_registry',
        catalog_sha256=hashlib.sha256(catalog_bytes).hexdigest(),catalog=catalog,jobs=[],
        all_owned_intervals_converted=False,
        continuity='Not inferred from conversion; consult per-feed generations, snapshots and unavailable intervals.')


def _complete(catalog,jobs):
    for s in catalog['sources']:
        intervals=[j['ownership'] for j in jobs if j['run']==s['run']]
        cursor=s['ownership']['start_ns'];end=s['ownership']['end_ns']
        for part in intervals:
            if part['start_ns']!=cursor:break
            cursor=part['end_ns']
        if cursor!=end:return False
    return True


def expand(parent_registry_bytes,new_catalog_bytes):
    """Carry forward immutably accepted jobs whose source/ownership did not change."""
    result=create(new_catalog_bytes)
    parent=json.loads(parent_registry_bytes)
    if (parent.get('schema_version')!=1 or parent.get('kind')!=result['kind']
            or not isinstance(parent.get('catalog'),dict) or not isinstance(parent.get('jobs'),list)):
        raise ValueError('Valid parent archive registry required')
    _hash(parent.get('catalog_sha256'))
    if (parent['catalog'].get('repo')!=result['catalog']['repo']
            or parent['catalog'].get('signature')!=result['catalog']['signature']):
        raise ValueError('Parent registry repo/signature differs from expanded catalog')
    old_sources={s['run']:s for s in parent['catalog'].get('sources',[])}
    new_sources={s['run']:s for s in result['catalog']['sources']}
    adopted=[]
    for digest in list(parent.get('adopted_catalog_sha256s',[]))+[parent['catalog_sha256']]:
        _hash(digest)
        if digest!=result['catalog_sha256'] and digest not in adopted:adopted.append(digest)
    carried=[]
    for job in parent['jobs']:
        run=job['run']
        if run not in old_sources or run not in new_sources:
            raise ValueError('Parent job source missing from expanded catalog: '+run)
        old_s,new_s=old_sources[run],new_sources[run]
        if any(old_s[k]!=new_s[k] for k in ('config_sha256','objects','readiness','ownership')):
            raise ValueError('Parent job source or ownership changed in expanded catalog: '+run)
        bounds=job['ownership'];owner=new_s['ownership']
        if (type(bounds['start_ns']) is not int or bounds['start_ns']<owner['start_ns']
                or bounds['end_ns'] is not None and (type(bounds['end_ns']) is not int or bounds['end_ns']<=bounds['start_ns'])
                or owner['end_ns'] is not None and (bounds['end_ns'] is None or bounds['end_ns']>owner['end_ns'])):
            raise ValueError('Parent job exceeds expanded catalog ownership: '+run)
        for existing in carried:
            if _overlap(existing['ownership'],bounds):raise ValueError('Overlapping carried-forward archive jobs')
        carried.append(copy.deepcopy(job))
    carried.sort(key=lambda j:j['ownership']['start_ns'])
    result['jobs']=carried
    if adopted:result['adopted_catalog_sha256s']=adopted
    result['parent_registry_sha256']=hashlib.sha256(parent_registry_bytes).hexdigest()
    result['all_owned_intervals_converted']=_complete(result['catalog'],carried)
    return result


def add(registry,report_bytes,manifest_bytes,*,revision,prefix,roundtrip_sha256,repo=None):
    """Caller has verified public publication and range evidence, not just upload."""
    _revision(revision);safe_path(prefix);_hash(roundtrip_sha256)
    if not prefix.startswith('derived/replay/'):raise ValueError('Derived replay job prefix required')
    result=copy.deepcopy(registry)
    report=json.loads(report_bytes);manifest=json.loads(manifest_bytes)
    allowed_catalogs={result['catalog_sha256'],*result.get('adopted_catalog_sha256s',[])}
    if (not report.get('accepted') or report.get('status')!='completed'
            or not manifest.get('accepted') or manifest.get('status')!='completed'
            or set(manifest.get('replay',{}))!={'level3','trades'}
            or not manifest.get('checkpoints')
            or report['catalog_sha256'] not in allowed_catalogs
            or report['manifest_sha256']!=hashlib.sha256(manifest_bytes).hexdigest()):
        raise ValueError('Job lacks complete native/checkpoint/integrity acceptance')
    sources=[s for s in result['catalog']['sources'] if s['run']==report['run']]
    if len(sources)!=1:raise ValueError('Unknown job source')
    source=sources[0];bounds=report['ownership'];owner=source['ownership']
    if (type(bounds['start_ns']) is not int or bounds['start_ns']<owner['start_ns']
            or bounds['end_ns'] is not None and (type(bounds['end_ns']) is not int or bounds['end_ns']<=bounds['start_ns'])
            or owner['end_ns'] is not None and (bounds['end_ns'] is None or bounds['end_ns']>owner['end_ns'])):
        raise ValueError('Job exceeds catalog ownership')
    provenance=manifest['provenance']
    if (provenance['catalog_sha256']!=report['catalog_sha256'] or provenance['ownership']!=bounds
            or provenance.get('run')!=report['run']
            or len(manifest['sources'])!=1 or manifest['signature']!=result['catalog']['signature']
            or list(manifest.get('source_selection',{}).values())!=[bounds]
            or manifest['sources'][0]['config_sha256']!=source['config_sha256']
            or manifest['sources'][0].get('selection_start_ns',manifest['sources'][0]['ready_ns'])!=bounds['start_ns']
            or manifest['sources'][0]['end_exclusive_ns']!=bounds['end_ns']):
        raise ValueError('Dataset identity/selection differs from job report')
    for relative,entry in source['objects'].items():
        verified=report['source_hashes'][relative]
        actual_source=manifest['sources'][0]['catalogs'][relative.split('/')[1].split('.')[0]]
        if (not verified.get('full_hash_verified') or any(verified[k]!=entry[k] for k in ('bytes','sha256'))
                or any(actual_source[k]!=entry[k] for k in ('bytes','sha256'))
                or any(provenance['complete_source_hashes'][relative][k]!=verified[k]
                       for k in ('bytes','sha256','full_hash_verified'))):
            raise ValueError('Complete original-source hash evidence required')
    support={}
    for feed,catalog in manifest['sources'][0]['catalogs'].items():
        for generation in catalog['generations']:
            if generation.get('symbol_exchange_bounds') is None:
                raise ValueError('Per-symbol support evidence required')
            for symbol,b in generation['symbol_exchange_bounds'].items():
                low=max(bounds['start_ns'],b['exchange_min_ns'])
                high=b['exchange_max_ns']+1
                if bounds['end_ns'] is not None:high=min(high,bounds['end_ns'])
                if low<high:support.setdefault(feed,{}).setdefault(symbol,[]).append([low,high])
    identity=f'{report["run"]}:{bounds["start_ns"]}:{bounds["end_ns"] if bounds["end_ns"] is not None else "eof"}'
    entry=dict(id=identity,run=report['run'],ownership=bounds,revision=revision,prefix=prefix,
        report_sha256=hashlib.sha256(report_bytes).hexdigest(),manifest_sha256=report['manifest_sha256'],
        roundtrip_sha256=roundtrip_sha256,observation_support=support,
        boundaries=manifest['boundaries'],unavailable_intervals=manifest['unavailable_intervals'])
    if repo is not None:
        entry['repo']=repo
    for old in result['jobs']:
        if old['id']==identity:
            if old!=entry:raise ValueError('Immutable job identity already registered differently')
            return result
        if _overlap(old['ownership'],bounds):raise ValueError('Overlapping archive jobs would reuse observations')
    result['jobs'].append(entry);result['jobs'].sort(key=lambda j:j['ownership']['start_ns'])
    complete=True
    for s in result['catalog']['sources']:
        intervals=[j['ownership'] for j in result['jobs'] if j['run']==s['run']]
        cursor=s['ownership']['start_ns'];end=s['ownership']['end_ns']
        for part in intervals:
            if part['start_ns']!=cursor:break
            cursor=part['end_ns']
        if cursor!=end:complete=False
    result['all_owned_intervals_converted']=complete
    return result


def plan_range(registry,start,end,feed,symbol,*,warmup_start=None):
    low,high=timestamp_ns(start),timestamp_ns(end)
    warm=timestamp_ns(warmup_start) if warmup_start is not None else low
    if (registry.get('kind')!='immutable_replay_archive_registry' or low>=high or warm>low
            or feed not in ('level3','trades') or symbol not in registry['catalog']['signature']['symbols']):
        raise ValueError('Invalid archive range request')
    parts=[];converted=[];observed=[]
    for job in registry['jobs']:
        bounds=job['ownership'];a=max(low,bounds['start_ns']);b=min(high,bounds['end_ns']) if bounds['end_ns'] is not None else high
        if a>=b:continue
        converted.append([a,b])
        for support_low,support_high in job['observation_support'].get(feed,{}).get(symbol,[]):
            c,d=max(a,support_low),min(b,support_high)
            if c<d:observed.append([c,d])
        parts.append(dict(job=job,start_ns=a,end_ns=b,
            warmup_start_ns=max(warm,bounds['start_ns']) if warmup_start is not None else a,
            excluded_cross_job_warmup_ns=[warm,bounds['start_ns']] if warmup_start is not None and warm<bounds['start_ns'] else None,
            epoch_policy='Independent job/generation epoch; no synthetic boundary continuity'))
    return dict(schema_version=1,feed=feed,symbol=symbol,start_ns=low,end_ns=high,parts=parts,
        unconverted_intervals_ns=_missing(low,high,converted),
        outside_recorded_support_ns=_missing(low,high,observed),
        continuity='Support is observed message span per generation, not a proof of gap-free delivery.')


def utc(stamp):
    from datetime import datetime,timezone
    seconds,nanos=divmod(stamp,10**9)
    return datetime.fromtimestamp(seconds,timezone.utc).strftime('%Y-%m-%dT%H:%M:%S')+f'.{nanos:09d}Z'


def iter_registry_range(registry,cache,start,end,feed,symbol,*,warmup_start=None,
                        allow_partial=False,max_cache_bytes=512*1024**2,reserve_bytes=1024**3):
    plan=plan_range(registry,start,end,feed,symbol,warmup_start=warmup_start)
    if not allow_partial and (plan['unconverted_intervals_ns'] or plan['outside_recorded_support_ns']
                            or any(p['excluded_cross_job_warmup_ns'] for p in plan['parts'])):
        raise ValueError('Unconverted/unsupported range or cross-job warm-up requires explicit partial policy')
    for part in plan['parts']:
        job=part['job'];a,b,warm=map(utc,(part['start_ns'],part['end_ns'],part['warmup_start_ns']))
        root=fetch_range(registry['catalog']['repo'],job['revision'],job['prefix'],cache,a,b,feed,symbol,
                         max_cache_bytes=max_cache_bytes,reserve_bytes=reserve_bytes,warmup_start=warm)
        if hashlib.sha256((root/'manifest.json').read_bytes()).hexdigest()!=job['manifest_sha256']:
            raise ValueError('Published archive manifest changed')
        for item in iter_range(root,a,b,feed,symbol,warmup_start=warm):
            item=dict(item,archive_job_id=job['id'],source_event_id=item.get('event_id'))
            item['segment']=f'archive:{job["id"]}:segment:{item["segment"]}'
            if item.get('event_id') is not None:item['event_id']=f'archive:{job["id"]}:{item["event_id"]}'
            yield item
