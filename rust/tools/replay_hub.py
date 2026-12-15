#!/usr/bin/env python3
"""Publish accepted replay shards; fetch only a range's reconstruction inputs."""
import argparse
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import shutil
import urllib.request

from replay_catalog import timestamp_ns
from replay_dataset import range_prefix_index, segment_support_max
from replay_checkpoints import checkpoint_for, resume_location
from stitch_l3 import sha256


def safe_path(name):
    path = PurePosixPath(name)
    if path.is_absolute() or '..' in path.parts or not path.parts or '\\' in name:
        raise ValueError('Unsafe repository-relative path')
    return str(path)


def publish(root, repo, prefix, api=None, max_conflict_retries=2):
    root = Path(root)
    prefix = safe_path(prefix)
    if not prefix.startswith('derived/replay/'):
        raise ValueError('Publish only under derived/replay/')
    manifest = json.loads((root/'manifest.json').read_text())
    if not manifest.get('accepted') or manifest['status'] != 'completed':
        raise ValueError('Cannot publish an unaccepted dataset')
    for entry in manifest['shards']+manifest.get('checkpoints', []):
        path = root/safe_path(entry['path'])
        if path.stat().st_size != entry['bytes'] or sha256(path) != entry['sha256']:
            raise ValueError('Changed/corrupt shard')
    if set(manifest['replay']) != {'level3', 'trades'}:
        raise ValueError('Both feeds require native replay evidence')
    for feed, reports in manifest['replay'].items():
        for item in reports:
            path = root/f'{feed}-{item["segment"]:06d}-replay.json'
            if json.loads(path.read_text()) != item['report']:
                raise ValueError('Replay evidence changed')
    if sha256(root/'config.toml') != manifest['sources'][0]['config_sha256']:
        raise ValueError('Changed source configuration')
    if api is None:
        from huggingface_hub import HfApi
        api = HfApi(token=os.environ.get('HF_TOKEN'))
    if type(max_conflict_retries) is not int or not 0<=max_conflict_retries<=2:
        raise ValueError('Bounded publication conflict retry count required')
    names = ['manifest.json', 'config.toml'] + [e['path'] for e in manifest['shards']]
    names += [e['path'] for e in manifest.get('checkpoints', [])]
    names += [f'{segment["feed"]}-{i:06d}-replay.json'
              for i, segment in enumerate(manifest['segments'])]
    if (root/'README.md').exists():
        names.append('README.md')
    # One atomic commit. Exclude source archives, SQLite, logs, partials and secrets.
    for attempt in range(max_conflict_retries+1):
        revision=api.repo_info(repo_id=repo,repo_type='dataset').sha
        if any(path==prefix or path.startswith(prefix+'/')
               for path in api.list_repo_files(repo,repo_type='dataset',revision=revision)):
            raise ValueError('Refusing to overwrite an existing dataset version')
        try:
            result=api.upload_folder(repo_id=repo,repo_type='dataset',folder_path=str(root),
                path_in_repo=prefix,allow_patterns=names,parent_commit=revision,
                commit_message=f'Publish validated replay pilot: {prefix}')
            break
        except Exception as error:
            status=getattr(getattr(error,'response',None),'status_code',getattr(error,'code',None))
            if status not in (409,412) or attempt==max_conflict_retries:raise
    return {'repo': repo, 'prefix': prefix, 'parent_revision': revision,
            'revision': result.oid, 'manifest_sha256': sha256(root/'manifest.json'),
            'conflict_retries':attempt}


def needed_files(manifest, start, end, feed, symbol, warmup_start=None):
    active_low, high = timestamp_ns(start), timestamp_ns(end)
    low = timestamp_ns(warmup_start) if warmup_start is not None else active_low
    if low > active_low or active_low >= high or feed not in ('level3', 'trades') or symbol not in manifest['signature']['symbols']:
        raise ValueError('Invalid range/feed/symbol')
    if not manifest.get('accepted') or manifest['status'] != 'completed':
        raise ValueError('Dataset is not accepted')
    if manifest.get('schema_version') != 1:
        raise ValueError('Unsupported replay dataset schema')
    for entry in manifest['shards']:
        if (type(entry.get('bytes')) is not int or entry['bytes'] <= 0
                or not re.fullmatch(r'[0-9a-f]{64}', entry.get('sha256', ''))
                or not re.fullmatch(r'(?:level3|trades)/[0-9]{6,}\.jsonl(?:\.zst)?', entry.get('path', ''))):
            raise ValueError('Invalid shard entry')
    for entry in manifest.get('checkpoints', []):
        if (type(entry.get('bytes')) is not int or entry['bytes'] <= 0
                or not re.fullmatch(r'[0-9a-f]{64}', entry.get('sha256', ''))
                or not re.fullmatch(r'checkpoints/[0-9]{6,}/[0-9]{6,}\.jsonl', entry.get('path', ''))):
            raise ValueError('Invalid checkpoint entry')
    selected = []
    for segment_id, segment in enumerate(manifest['segments']):
        if segment['feed'] != feed:
            continue
        a = max(low, segment['active_start_ns'])
        b = min(high, segment['active_end_ns']) if segment['active_end_ns'] is not None else high
        if a >= b:
            continue
        entries = [e for e in manifest['shards'] if e['segment'] == segment_id]
        prefix_end = range_prefix_index(entries, a, b, feed, segment_support_max(manifest, segment))
        if prefix_end is not None:
            checkpoint = checkpoint_for(manifest, segment_id, a) if feed == 'level3' else None
            resume_index = 0
            if checkpoint is not None:
                selected.append(checkpoint)
                resume_index, _ = resume_location(entries, checkpoint['source_end_byte'])
            selected.extend(entries[resume_index:prefix_end+1])
    return selected


def needed_shards(manifest, start, end, feed, symbol, warmup_start=None):
    return [entry for entry in needed_files(manifest, start, end, feed, symbol, warmup_start)
            if entry['path'].startswith(feed+'/')]


def fetch_range(repo, revision, prefix, cache, start, end, feed, symbol,
                max_cache_bytes=2*1024**3, reserve_bytes=512*1024**2, warmup_start=None,
                read_remote=None):
    """Immutable revision + shard hashes. Range size includes required pre-roll."""
    if not re.fullmatch(r'[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+', repo):
        raise ValueError('Invalid dataset repository')
    if not re.fullmatch(r'[0-9a-f]{40}', revision):
        raise ValueError('Pin a full immutable HF commit revision')
    if min(max_cache_bytes, reserve_bytes) <= 0:
        raise ValueError('Positive resource limits required')
    prefix = safe_path(prefix)
    base = f'https://huggingface.co/datasets/{repo}/resolve/{revision}/{prefix}'
    headers = {'Accept-Encoding': 'identity'}
    read_remote=read_remote or (lambda source,count:source.read(count))
    def open_remote(name):
        return urllib.request.urlopen(urllib.request.Request(base+'/'+safe_path(name), headers=headers), timeout=60)
    with open_remote('manifest.json') as response:
        raw = read_remote(response,16*1024**2+1)
    if len(raw) > 16*1024**2:
        raise ValueError('Manifest exceeds metadata budget')
    manifest = json.loads(raw)
    selected = needed_files(manifest, start, end, feed, symbol, warmup_start)
    key = hashlib.sha256(f'{repo}/{revision}/{prefix}'.encode()).hexdigest()[:20]
    root = Path(cache)/key
    root.mkdir(parents=True, exist_ok=True)
    local = root/'manifest.json'
    if local.exists() and local.read_bytes() != raw:
        raise ValueError('Pinned manifest cache differs')
    expected = len(raw) + sum(e['bytes'] for e in selected)
    used = sum(p.stat().st_size for p in Path(cache).rglob('*') if p.is_file())
    missing = sum(e['bytes'] for e in selected if not (root/safe_path(e['path'])).exists())
    metadata_missing=0 if local.exists() else len(raw)
    if expected > max_cache_bytes or used+missing+metadata_missing > max_cache_bytes or shutil.disk_usage(root).free < reserve_bytes+missing+metadata_missing:
        raise ValueError('Requested range plus reconstruction exceeds cache/disk budget')
    if not local.exists():
        with local.open('xb') as output:
            output.write(raw)
    for entry in selected:
        path = root/safe_path(entry['path'])
        if path.exists():
            if path.stat().st_size != entry['bytes'] or sha256(path) != entry['sha256']:
                raise ValueError('Cached shard integrity failure')
            continue
        path.parent.mkdir(parents=True, exist_ok=True)
        temporary = path.with_suffix('.partial')
        count = 0
        digest = hashlib.sha256()
        with open_remote(entry['path']) as source, temporary.open('xb') as output:
            while block := read_remote(source,min(1024**2, entry['bytes']-count+1)):
                count += len(block)
                if count > entry['bytes'] or shutil.disk_usage(root).free < reserve_bytes+len(block):
                    raise ValueError('Shard size/disk bound reached; partial retained')
                output.write(block)
                digest.update(block)
        if count != entry['bytes'] or digest.hexdigest() != entry['sha256']:
            raise ValueError('Downloaded shard integrity failure; partial retained')
        temporary.rename(path)
    return root


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('dataset', type=Path)
    parser.add_argument('--repo', default='cheoso/kraken_trading')
    parser.add_argument('--prefix', required=True)
    args = parser.parse_args()
    print(json.dumps(publish(args.dataset, args.repo, args.prefix), indent=2))


if __name__ == '__main__':
    main()
