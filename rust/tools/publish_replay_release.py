#!/usr/bin/env python3
"""Byte-preserving server-side publisher for a consumer replay release on HF.

Validates every part's metadata through replay_release_plan.plan(), copies LFS
shards/checkpoints server-side via CommitOperationCopy, verifies every destination
object hash/size, publishes the release catalog and validation summary, runs
fresh-consumer native CRC verification from the destination repo alone, and only
then publishes the root releases.json index and consumer README.md.
"""
import argparse
import copy
import hashlib
import json
import os
from pathlib import Path
import time
import urllib.request

from archive_acceptance import native_range
from archive_replay import save
from recover_archive_job import rate_limit_delay
from replay_archive_registry import iter_registry_range, utc
from replay_release_plan import part_id, plan as build_plan


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def git_blob_sha1(data: bytes) -> str:
    return hashlib.sha1(f'blob {len(data)}\0'.encode() + data).hexdigest()


def fetch_small(repo: str, revision: str, path: str, max_bytes: int = 8 * 1024**2) -> bytes:
    url = f'https://huggingface.co/datasets/{repo}/resolve/{revision}/{path}'
    req = urllib.request.Request(url, headers={'Accept-Encoding': 'identity'})
    with urllib.request.urlopen(req, timeout=60) as resp:
        data = resp.read(max_bytes + 1)
    if len(data) > max_bytes:
        raise ValueError(f'Metadata file exceeded {max_bytes} bytes: {path}')
    return data


def commit_with_retry(api, *, repo_id, operations, commit_message, max_retries=3):
    for attempt in range(max_retries + 1):
        parent = api.repo_info(repo_id=repo_id, repo_type='dataset').sha
        try:
            res = api.create_commit(
                repo_id=repo_id,
                repo_type='dataset',
                operations=operations,
                commit_message=commit_message,
                parent_commit=parent,
                num_threads=1,
            )
            return res.oid
        except Exception as error:
            delay = rate_limit_delay(error)
            if delay is not None and attempt < max_retries:
                print(json.dumps({'phase': 'commit_rate_limit_backoff', 'seconds': delay, 'attempt': attempt + 1}), flush=True)
                time.sleep(delay)
                continue
            status = getattr(getattr(error, 'response', None), 'status_code', getattr(error, 'code', None))
            if status in (409, 412) and attempt < max_retries:
                print(json.dumps({'phase': 'commit_conflict_retry', 'status': status, 'attempt': attempt + 1}), flush=True)
                time.sleep(2)
                continue
            raise


def verify_destination_part(api, source_repo: str, dest_repo: str, revision: str, part_prefix: str, expected_objects: list, small_files: dict):
    remote = {
        entry.path: entry
        for entry in api.list_repo_tree(dest_repo, repo_type='dataset', revision=revision, path_in_repo=part_prefix, recursive=True)
        if hasattr(entry, 'size')
    }
    source_cache = {}
    for obj in expected_objects:
        dest_path = obj['destination_path']
        item = remote.get(dest_path)
        if item is None:
            raise ValueError(f'Missing destination object after copy: {dest_path}')
        if item.size != obj['bytes']:
            raise ValueError(f'Destination size mismatch for {dest_path}: {item.size} != {obj["bytes"]}')
        lfs = getattr(item, 'lfs', None)
        if lfs is not None:
            if getattr(lfs, 'sha256', None) != obj['sha256']:
                raise ValueError(f'Destination LFS SHA-256 mismatch for {dest_path}')
        else:
            rel = dest_path[len(part_prefix) + 1:]
            raw = small_files.get(rel)
            if raw is not None:
                if getattr(item, 'blob_id', None) != git_blob_sha1(raw):
                    raise ValueError(f'Destination Git blob identity mismatch for {dest_path}')
            else:
                src_repo = obj['source'].get('repo', source_repo)
                src_rev = obj['source']['revision']
                src_prefix = obj['source']['path'].rsplit('/', 2)[0]
                key = (src_repo, src_rev, src_prefix)
                if key not in source_cache:
                    source_cache[key] = {
                        e.path: e
                        for e in api.list_repo_tree(src_repo, repo_type='dataset', revision=src_rev, path_in_repo=src_prefix, recursive=True)
                        if hasattr(e, 'size')
                    }
                src_item = source_cache[key].get(obj['source']['path'])
                if src_item is None or getattr(item, 'blob_id', None) != getattr(src_item, 'blob_id', None):
                    raise ValueError(f'Destination Git blob identity mismatch for {dest_path}')


def consumer_readme(release_plan: dict, dest_repo: str, version: str, catalog_rev: str, catalog_sha: str,
                    trade_audit: dict, trade_audit_ref: dict, fresh_checks: list) -> str:
    lines = [
        '---',
        'pretty_name: Kraken L3 & Trades Deterministic Replay Dataset',
        'tags:',
        '  - finance',
        '  - cryptocurrency',
        '  - orderbook',
        '  - market-data',
        '  - kraken',
        'configs:',
        '  - config_name: trades',
        '    default: true',
        '    data_files:',
        '      - split: train',
        f'        path: releases/{version}/parts/*/trades/*.jsonl',
        '  - config_name: level3',
        '    data_files:',
        '      - split: train',
        f'        path: releases/{version}/parts/*/level3/*.jsonl',
        '---',
        '',
        '# Kraken Replay Dataset',
        '',
        'Deterministic, non-overlapping Kraken L3 order-book and trade replay shards with native CRC-validated',
        'full-book checkpoints. This repository contains **accepted, ready-to-replay derived releases**; raw',
        'exchange captures and per-job diagnostic logs remain unchanged in',
        f'[`{release_plan["raw_source"]["repo"]}`](https://huggingface.co/datasets/{release_plan["raw_source"]["repo"]}).',
        '',
        'This is historical market data, not a trained model or evidence of trading profitability.',
        '',
        '## Current release',
        '',
        f'- **Release version:** `{version}`',
        f'- **Instruments:** {", ".join(release_plan["signature"]["symbols"])}',
        f'- **L3 subscription depth:** {release_plan["signature"]["depth"]} price levels',
        f'- **Accepted parts:** {len(release_plan["parts"])} (all owned intervals converted: `{release_plan["all_owned_intervals_converted"]}`)',
        f'- **Total logical payload:** {release_plan["payload"]["destination_write_bytes"] / 1e9:.2f} GB across {len(release_plan["objects"])} verified objects',
        f'- **Release catalog:** `releases/{version}/catalog.json` (pinned revision `{catalog_rev}`, SHA-256 `{catalog_sha}`)',
        f'- **Global trade uniqueness audit:** {trade_audit["trades"]:,} unique selected trades verified across all {len(trade_audit["jobs"])} parts (0 duplicates, 0 ownership violations)',
        '',
        '## Coverage by part (UTC)',
        '',
        '| # | Part ID | Assigned interval start (UTC) | Assigned interval end (exclusive, UTC) |',
        '| --- | --- | --- | --- |',
    ]
    for idx, part in enumerate(release_plan['parts'], 1):
        b = part['ownership']
        end_str = utc(b['end_ns']) if b['end_ns'] is not None else 'Recorded EOF (not future coverage)'
        lines.append(f'| {idx} | `{part["id"]}` | {utc(b["start_ns"])} | {end_str} |')

    lines += [
        '',
        '### Observed support summary (UTC)',
        '',
        '| Feed | Instrument | First support (UTC) | Last support end (exclusive, UTC) | Separate support spans |',
        '| --- | --- | --- | --- | --- |',
    ]
    for feed in ('level3', 'trades'):
        for symbol in release_plan['signature']['symbols']:
            spans = sorted(p for part in release_plan['parts'] for p in part['observation_support'].get(feed, {}).get(symbol, []))
            merged = []
            for a, b in spans:
                if merged and a <= merged[-1][1]:
                    merged[-1][1] = max(b, merged[-1][1])
                else:
                    merged.append([a, b])
            if merged:
                lines.append(f'| {feed} | {symbol} | {utc(merged[0][0])} | {utc(merged[-1][1])} | {len(merged)} |')
            else:
                lines.append(f'| {feed} | {symbol} | No recorded support | No recorded support | 0 |')

    lines += [
        '',
        '> **Coverage caveat:** Assigned intervals and support envelopes do not claim gap-free markets.',
        '> Per-feed connection generations, reconnect boundaries, and unavailable intervals are preserved',
        f'> explicitly in `releases/{version}/catalog.json` and each part\'s `manifest.json`.',
        '',
        '## Repository layout',
        '',
        '```text',
        'README.md                       This overview',
        'releases.json                   Verified immutable release index',
        f'releases/{version}/',
        '  catalog.json                  Checkpoint-aware replay registry (all parts, coverage & provenance)',
        '  validation-summary.json       Acceptance scope, trade audit & pinned raw/evidence references',
        '  parts/<part-id>/',
        '    manifest.json               Exact per-shard/checkpoint hashes, time bounds & gaps',
        '    config.toml                 Exact collector configuration for this source run',
        '    level3/*.jsonl              Ordered wire-exact L3 book updates',
        '    trades/*.jsonl              Ordered wire-exact trade updates',
        '    checkpoints/*/*.jsonl       Native CRC-validated full-book checkpoints',
        '    <feed>-<segment>-replay.json Native Rust replay validation reports',
        '```',
        '',
        '## Minimal loading example',
        '',
        'Ordinary L3 replay must use the checkpoint-aware loader (`rust/tools/replay_archive_registry.py` in',
        '`bruit_v2`) so required pre-roll updates, exact wire decimals, independent feed generations, and',
        'gaps are preserved. Generic row streaming does not reconstruct the L3 order book automatically.',
        '',
        '```python',
        'import json, urllib.request',
        'from pathlib import Path',
        'from replay_archive_registry import iter_registry_range',
        '',
        f'REVISION = "{catalog_rev}"',
        f'CATALOG_URL = f"https://huggingface.co/datasets/{dest_repo}/resolve/{{REVISION}}/releases/{version}/catalog.json"',
        'registry = json.loads(urllib.request.urlopen(CATALOG_URL, timeout=60).read())',
        '',
        'for item in iter_registry_range(',
        '    registry,',
        '    cache=Path("/tmp/kraken-replay-cache"),',
        '    start="2026-12-10T06:00:00Z",',
        '    end="2026-12-10T06:00:10Z",',
        '    feed="level3",',
        '    symbol="BTC/USD",',
        '    max_cache_bytes=512 * 1024**2,',
        '    reserve_bytes=1024**3,',
        '):',
        '    # item["raw"] contains exact wire JSONL bytes; item["active_data_indices"] marks active observations',
        '    pass',
        '```',
        '',
        '## Verification & provenance',
        '',
        '- Every shard and checkpoint was copied byte-for-byte from accepted immutable publications in',
        f'  `{release_plan["raw_source"]["repo"]}` and verified against its SHA-256 hash and byte length.',
        f'- Global selected trade audit: `{trade_audit_ref["repo"]}` rev `{trade_audit_ref["revision"]}`,',
        f'  `{trade_audit_ref["prefix"]}/trade-audit.json` ({trade_audit["trades"]:,} unique trades, 0 duplicates).',
        f'- Fresh-consumer native CRC verification from `{dest_repo}` alone passed {len(fresh_checks)} checks',
        '  (including cross-part boundary replay for BTC/USD and ETH/USD).',
        '- Original raw captures and per-job evidence remain unchanged in '
        f'[`{release_plan["raw_source"]["repo"]}`](https://huggingface.co/datasets/{release_plan["raw_source"]["repo"]}).',
        '- Licensing/source redistribution terms are not inferred by this dataset card; consult venue/provider terms.',
        '',
    ]
    return '\n'.join(lines)


def publish_release(
    *,
    source_repo: str,
    dest_repo: str,
    version: str,
    registry_revision: str,
    registry_path: str,
    registry_sha256: str,
    catalog_revision: str,
    catalog_path: str,
    catalog_sha256: str,
    catalog_repo: str | None = None,
    trade_audit_revision: str,
    trade_audit_prefix: str,
    trade_audit_repo: str | None = None,
    work_dir: Path,
    binary: Path,
    token: str,
):
    from huggingface_hub import CommitOperationAdd, CommitOperationCopy, HfApi

    work_dir.mkdir(parents=True, exist_ok=True)
    api = HfApi(token=token)
    cat_repo = catalog_repo or source_repo
    audit_repo = trade_audit_repo or source_repo

    # 1. Fetch pinned registry, catalog, and trade audit metadata
    reg_bytes = fetch_small(source_repo, registry_revision, registry_path)
    if sha256_bytes(reg_bytes) != registry_sha256:
        raise ValueError('Pinned registry SHA-256 mismatch')
    registry = json.loads(reg_bytes)

    cat_bytes = fetch_small(cat_repo, catalog_revision, catalog_path)
    if sha256_bytes(cat_bytes) != catalog_sha256:
        raise ValueError('Pinned ownership catalog SHA-256 mismatch')

    trade_audit_bytes = fetch_small(audit_repo, trade_audit_revision, trade_audit_prefix + '/trade-audit.json')
    trade_audit = json.loads(trade_audit_bytes)
    if not trade_audit.get('accepted'):
        raise ValueError('Pinned trade audit is not accepted')

    # 2. Fetch small metadata for every part and verify through replay_release_plan.plan()
    metadata = {}
    small_by_part = {}
    repo_heads = {}
    for idx, job in enumerate(registry['jobs'], 1):
        pid = part_id(job)
        job_repo = job.get('repo') or registry['catalog']['repo']
        if job_repo not in repo_heads:
            repo_heads[job_repo] = registry_revision if job_repo == source_repo else api.repo_info(repo_id=job_repo, repo_type='dataset').sha
        ev_rev = repo_heads[job_repo]
        prefix = job['prefix']
        rev = job['revision']
        parent_dir, leaf = prefix.rsplit('/', 1)
        if not leaf.startswith('run-'):
            raise ValueError(f'Unexpected job prefix layout: {prefix}')
        ev_prefix = parent_dir + '/evidence-' + leaf[len('run-'):]

        manifest_bytes = fetch_small(job_repo, rev, prefix + '/manifest.json')
        config_bytes = fetch_small(job_repo, rev, prefix + '/config.toml')
        job_bytes = fetch_small(job_repo, ev_rev, ev_prefix + '/job.json')
        roundtrip_bytes = fetch_small(job_repo, ev_rev, ev_prefix + '/acceptance/public-roundtrip.json')
        manifest = json.loads(manifest_bytes)
        files = {
            'manifest.json': manifest_bytes,
            'config.toml': config_bytes,
            'job.json': job_bytes,
            'public-roundtrip.json': roundtrip_bytes,
        }
        small_files = {'manifest.json': manifest_bytes, 'config.toml': config_bytes}
        for feed, reports in manifest['replay'].items():
            for rep in reports:
                name = f'{feed}-{rep["segment"]:06d}-replay.json'
                rep_bytes = fetch_small(job_repo, rev, prefix + '/' + name)
                files[name] = rep_bytes
                small_files[name] = rep_bytes
        metadata[pid] = files
        small_by_part[pid] = small_files
        print(json.dumps({'phase': 'metadata_fetched', 'part': idx, 'total': len(registry['jobs']), 'part_id': pid}), flush=True)

    release_plan = build_plan(
        reg_bytes, cat_bytes, metadata,
        registry_sha256=registry_sha256,
        destination=dest_repo,
        version=version,
        allow_partial=False,
    )
    save(work_dir / 'release-plan.json', release_plan)
    print(json.dumps({
        'phase': 'release_plan_verified',
        'parts': len(release_plan['parts']),
        'objects': len(release_plan['objects']),
        'payload_bytes': release_plan['payload']['destination_write_bytes'],
    }), flush=True)

    # 3. Copy each part server-side into dest_repo and verify every destination object
    objs_by_part = {}
    for obj in release_plan['objects']:
        pid = obj['destination_path'].split('/')[3]
        objs_by_part.setdefault(pid, []).append(obj)

    dest_part_revisions = {}
    dest_head = api.repo_info(repo_id=dest_repo, repo_type='dataset').sha
    existing_files = set(api.list_repo_files(dest_repo, repo_type='dataset', revision=dest_head))

    for idx, part in enumerate(release_plan['parts'], 1):
        pid = part['id']
        part_prefix = f'releases/{version}/parts/{pid}'
        part_objs = objs_by_part[pid]
        if (part_prefix + '/manifest.json') in existing_files:
            verify_destination_part(api, source_repo, dest_repo, dest_head, part_prefix, part_objs, small_by_part[pid])
            dest_part_revisions[pid] = dest_head
            print(json.dumps({'phase': 'part_already_present_verified', 'part': idx, 'part_id': pid, 'revision': dest_head}), flush=True)
            continue

        operations = []
        for obj in part_objs:
            dest_path = obj['destination_path']
            rel = dest_path[len(part_prefix) + 1:]
            if rel in small_by_part[pid]:
                operations.append(CommitOperationAdd(path_in_repo=dest_path, path_or_fileobj=small_by_part[pid][rel]))
            else:
                copy_kwargs = {
                    'src_path_in_repo': obj['source']['path'],
                    'path_in_repo': dest_path,
                    'src_revision': obj['source']['revision'],
                }
                if obj['source']['repo'] != dest_repo:
                    copy_kwargs['src_repo_id'] = obj['source']['repo']
                    copy_kwargs['src_repo_type'] = 'dataset'
                operations.append(CommitOperationCopy(**copy_kwargs))

        part_rev = commit_with_retry(
            api,
            repo_id=dest_repo,
            operations=operations,
            commit_message=f'Release {version}: publish verified part {idx}/{len(release_plan["parts"])} ({pid})',
        )
        verify_destination_part(api, source_repo, dest_repo, part_rev, part_prefix, part_objs, small_by_part[pid])
        dest_part_revisions[pid] = part_rev
        print(json.dumps({
            'phase': 'part_copied_and_verified',
            'part': idx,
            'total': len(release_plan['parts']),
            'part_id': pid,
            'objects': len(part_objs),
            'revision': part_rev,
        }), flush=True)

    # 4. Build and publish releases/<version>/catalog.json and validation-summary.json
    dest_registry = copy.deepcopy(registry)
    dest_registry['catalog'] = copy.deepcopy(registry['catalog'])
    dest_registry['catalog']['repo'] = dest_repo
    dest_registry['release_version'] = version
    dest_registry['parent_archive'] = {
        'repo': source_repo,
        'registry_revision': registry_revision,
        'registry_path': registry_path,
        'registry_sha256': registry_sha256,
        'ownership_catalog_revision': catalog_revision,
        'ownership_catalog_path': catalog_path,
        'ownership_catalog_sha256': catalog_sha256,
    }
    for job in dest_registry['jobs']:
        pid = part_id(job)
        job['parent_publication'] = {'repo': job.get('repo') or registry['catalog']['repo'], 'revision': job['revision'], 'prefix': job['prefix']}
        job['repo'] = dest_repo
        job['part_id'] = pid
        job['revision'] = dest_part_revisions[pid]
        job['prefix'] = f'releases/{version}/parts/{pid}'

    catalog_json_bytes = (json.dumps(dest_registry, indent=2, sort_keys=True) + '\n').encode()
    dest_catalog_sha = sha256_bytes(catalog_json_bytes)

    validation_summary = {
        'schema_version': 1,
        'kind': 'replay_release_validation_summary',
        'release_version': version,
        'destination_repo': dest_repo,
        'parts': len(dest_registry['jobs']),
        'objects': len(release_plan['objects']),
        'payload_bytes': release_plan['payload']['destination_write_bytes'],
        'all_owned_intervals_converted': dest_registry['all_owned_intervals_converted'],
        'release_catalog_sha256': dest_catalog_sha,
        'raw_source': release_plan['raw_source'],
        'parent_archive': dest_registry['parent_archive'],
        'trade_audit': {
            'repo': source_repo,
            'revision': trade_audit_revision,
            'prefix': trade_audit_prefix,
            'accepted': trade_audit['accepted'],
            'trades': trade_audit['trades'],
            'jobs': len(trade_audit['jobs']),
            'sha256': sha256_bytes(trade_audit_bytes),
        },
        'part_revisions': dest_part_revisions,
        'caveats': [
            'Assigned intervals and support envelopes do not claim gap-free markets.',
            'Historical passive-fill accuracy and market impact remain separate research gates.',
            'Original raw captures and per-job diagnostic logs remain unchanged in the source archive.',
        ],
    }
    summary_bytes = (json.dumps(validation_summary, indent=2, sort_keys=True) + '\n').encode()

    meta_rev = commit_with_retry(
        api,
        repo_id=dest_repo,
        operations=[
            CommitOperationAdd(path_in_repo=f'releases/{version}/catalog.json', path_or_fileobj=catalog_json_bytes),
            CommitOperationAdd(path_in_repo=f'releases/{version}/validation-summary.json', path_or_fileobj=summary_bytes),
        ],
        commit_message=f'Release {version}: publish verified release catalog and validation summary',
    )
    print(json.dumps({'phase': 'catalog_and_summary_published', 'revision': meta_rev, 'catalog_sha256': dest_catalog_sha}), flush=True)

    # 5. Fresh-consumer native CRC verification using ONLY dest_repo (including cross-part boundary)
    fresh_reg_bytes = fetch_small(dest_repo, meta_rev, f'releases/{version}/catalog.json')
    if sha256_bytes(fresh_reg_bytes) != dest_catalog_sha:
        raise ValueError('Fresh consumer catalog SHA-256 mismatch')
    fresh_reg = json.loads(fresh_reg_bytes)

    # Test a cross-part boundary between part 16 and part 17 (2 seconds before to 2 seconds after handoff)
    handoff_ns = fresh_reg['jobs'][-1]['ownership']['start_ns']
    check_start = utc(handoff_ns - 2 * 10**9)
    check_end = utc(handoff_ns + 2 * 10**9)
    consumer_cache = work_dir / 'fresh-consumer-cache'
    consumer_checks = []
    # Fetch config.toml from destination repo (not raw repo!)
    dest_config_path = work_dir / 'fresh-config.toml'
    dest_config_path.write_bytes(fetch_small(dest_repo, dest_part_revisions[part_id(registry['jobs'][-1])],
                                             f'releases/{version}/parts/{part_id(registry["jobs"][-1])}/config.toml'))

    for feed in ('level3', 'trades'):
        for symbol in fresh_reg['catalog']['signature']['symbols']:
            folder = work_dir / f'fresh-check-{feed}-{symbol.replace("/", "-")}'
            folder.mkdir(parents=True, exist_ok=True)
            items = list(iter_registry_range(
                fresh_reg, consumer_cache, check_start, check_end, feed, symbol,
                allow_partial=True, max_cache_bytes=512 * 1024**2, reserve_bytes=1024**3,
            ))
            reports = native_range(items, binary, dest_config_path, folder, feed)
            job_ids = sorted({it['archive_job_id'] for it in items})
            consumer_checks.append({
                'feed': feed,
                'symbol': symbol,
                'start': check_start,
                'end': check_end,
                'records': len(items),
                'segments': len(reports),
                'job_ids': job_ids,
                'native_passed': True,
            })
            print(json.dumps({'phase': 'fresh_consumer_check_passed', **consumer_checks[-1]}), flush=True)

    # 6. Publish root releases.json and README.md ONLY after all checks pass
    releases_index = {
        'schema_version': 1,
        'kind': 'replay_dataset_release_index',
        'repo': dest_repo,
        'latest': version,
        'releases': [
            {
                'version': version,
                'status': 'accepted',
                'parts': len(dest_registry['jobs']),
                'all_owned_intervals_converted': True,
                'catalog_revision': meta_rev,
                'catalog_path': f'releases/{version}/catalog.json',
                'catalog_sha256': dest_catalog_sha,
                'validation_summary_path': f'releases/{version}/validation-summary.json',
                'payload_bytes': release_plan['payload']['destination_write_bytes'],
                'unique_trades_audited': trade_audit['trades'],
                'fresh_consumer_checks': consumer_checks,
            }
        ],
    }
    releases_bytes = (json.dumps(releases_index, indent=2, sort_keys=True) + '\n').encode()
    readme_text = consumer_readme(
        release_plan, dest_repo, version, meta_rev, dest_catalog_sha,
        trade_audit,
        {'repo': source_repo, 'revision': trade_audit_revision, 'prefix': trade_audit_prefix},
        consumer_checks,
    )
    readme_bytes = readme_text.encode()

    final_rev = commit_with_retry(
        api,
        repo_id=dest_repo,
        operations=[
            CommitOperationAdd(path_in_repo='releases.json', path_or_fileobj=releases_bytes),
            CommitOperationAdd(path_in_repo='README.md', path_or_fileobj=readme_bytes),
        ],
        commit_message=f'Release {version}: publish verified release index and dataset card',
    )
    receipt = {
        'status': 'published_and_verified',
        'destination_repo': dest_repo,
        'version': version,
        'parts': len(dest_registry['jobs']),
        'objects': len(release_plan['objects']),
        'payload_bytes': release_plan['payload']['destination_write_bytes'],
        'catalog_revision': meta_rev,
        'catalog_sha256': dest_catalog_sha,
        'final_revision': final_rev,
        'fresh_consumer_checks': consumer_checks,
    }
    save(work_dir / 'release-publication-receipt.json', receipt)
    print(json.dumps({'phase': 'release_published', **receipt}), flush=True)
    return receipt


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source-repo', default='cheoso/kraken_trading')
    parser.add_argument('--dest-repo', default='cheoso/kraken-replay')
    parser.add_argument('--version', default='v1-20261213')
    parser.add_argument('--registry-revision', required=True)
    parser.add_argument('--registry-path', required=True)
    parser.add_argument('--registry-sha256', required=True)
    parser.add_argument('--catalog-revision', required=True)
    parser.add_argument('--catalog-path', required=True)
    parser.add_argument('--catalog-sha256', required=True)
    parser.add_argument('--catalog-repo')
    parser.add_argument('--trade-audit-revision', required=True)
    parser.add_argument('--trade-audit-prefix', required=True)
    parser.add_argument('--trade-audit-repo')
    parser.add_argument('--work-dir', type=Path, required=True)
    parser.add_argument('--binary', type=Path, required=True)
    args = parser.parse_args()
    token = os.environ.get('HF_TOKEN')
    if not token:
        raise ValueError('HF_TOKEN environment variable required')
    publish_release(
        source_repo=args.source_repo,
        dest_repo=args.dest_repo,
        version=args.version,
        registry_revision=args.registry_revision,
        registry_path=args.registry_path,
        registry_sha256=args.registry_sha256,
        catalog_revision=args.catalog_revision,
        catalog_path=args.catalog_path,
        catalog_sha256=args.catalog_sha256,
        catalog_repo=args.catalog_repo,
        trade_audit_revision=args.trade_audit_revision,
        trade_audit_prefix=args.trade_audit_prefix,
        trade_audit_repo=args.trade_audit_repo,
        work_dir=args.work_dir,
        binary=args.binary,
        token=token,
    )
