"""Pin archive object identities and resource requirements without raw downloads."""
from collections import defaultdict
import re


def plan(entries, *, revision, workspace_bytes, disk_budget_bytes,
         reserve_bytes, checkpoint_allowance_bytes):
    values = (workspace_bytes, disk_budget_bytes, reserve_bytes, checkpoint_allowance_bytes)
    if (any(type(n) is not int or n < 0 for n in values)
            or not disk_budget_bytes or not reserve_bytes
            or not re.fullmatch('[0-9a-f]{40}', revision)):
        raise ValueError('Pinned revision and explicit integer resource budgets required')
    runs = defaultdict(list);seen = set()
    for number, entry in enumerate(entries):
        if number >= 10000:raise ValueError('Archive inventory object budget reached')
        path = entry['path']
        if not re.fullmatch(r'runs/[^/]+/raw/(level3|trades)\.jsonl', path):continue
        if (path in seen or type(entry['bytes']) is not int or entry['bytes'] <= 0
                or not re.fullmatch('[0-9a-f]{64}', entry.get('sha256') or '')):
            raise ValueError('Duplicate/invalid raw archive object or missing immutable hash')
        seen.add(path);runs[path.split('/')[1]].append(dict(entry))
    jobs = []
    for run, files in sorted(runs.items()):
        if {p['path'].rsplit('/',1)[1] for p in files} != {'level3.jsonl','trades.jsonl'}:
            raise ValueError('Both original feed objects required per run')
        raw = sum(p['bytes'] for p in files)
        estimated = workspace_bytes+2*raw+checkpoint_allowance_bytes
        jobs.append(dict(run=run, sources=files, raw_bytes=raw,
            naive_staging_estimate_bytes=estimated,
            fits_declared_working_budget=estimated <= disk_budget_bytes,
            source_integrity='expected_HF_object_hash_not_independent_download_verification',
            coverage='not_converted_no_exchange_time_readiness_or_gap_claim',
            transfer_allowance_estimate_bytes=2*raw+checkpoint_allowance_bytes,
            next_requirement='validate readiness and gaps; use streaming or generation jobs when staging does not fit'))
    if not jobs:raise ValueError('No complete original runs in inventory')
    return dict(schema_version=1, revision=revision, jobs=jobs, runs=len(jobs),
        raw_bytes=sum(j['raw_bytes'] for j in jobs),
        limits=dict(workspace_bytes=workspace_bytes, disk_budget_bytes=disk_budget_bytes,
                    reserve_bytes=reserve_bytes, checkpoint_allowance_bytes=checkpoint_allowance_bytes),
        acceptance='inventory_and_feasibility_only_not_whole_archive_conversion',
        estimate_caveat='Raw plus same-size shards is an estimate; indexes, checkpoints, logs and temporary copies must be charged at runtime.')


def from_hub(api, revision, **budgets):
    def entries():
        for item in api.list_repo_tree('cheoso/kraken_trading',repo_type='dataset',revision=revision,
                                       path_in_repo='runs',recursive=True):
            if not hasattr(item,'size'):continue
            yield dict(path=item.path, bytes=item.size,
                       sha256=getattr(getattr(item,'lfs',None),'sha256',None))
    return plan(entries(),revision=revision,**budgets)
