#!/usr/bin/env python3
"""Attach native, byte-addressed checkpoint groups without rewriting raw shards."""
import argparse
import hashlib
import json
from pathlib import Path
import shutil
import subprocess
import threading

from replay_dataset import rows, save_manifest
from stitch_l3 import sha256, value_span


def fork_dataset(source, destination):
    """Local immutable-data fork: hardlink shards, copy small mutable metadata."""
    source, destination = Path(source), Path(destination)
    manifest = json.loads((source/'manifest.json').read_text())
    if not manifest.get('accepted') or manifest['status'] != 'completed':
        raise ValueError('Cannot fork an unaccepted dataset')
    destination.mkdir(parents=True, exist_ok=False)
    files = [entry['path'] for entry in manifest['shards']+manifest.get('checkpoints', [])]
    for name in files:
        path = destination/name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.hardlink_to(source/name)
    for name in ['config.toml']+[f'{s["feed"]}-{i:06d}-replay.json' for i, s in enumerate(manifest['segments'])]:
        shutil.copyfile(source/name, destination/name)
    manifest['derived_parent'] = {'manifest_sha256': sha256(source/'manifest.json'),
                                  'raw_shards_reused': True}
    save_manifest(destination, manifest)
    return manifest


def checkpoint_for(manifest, segment_id, start_ns):
    if not manifest.get('checkpoints'):
        return None
    if manifest.get('checkpoint_schema_version') != 1:
        raise ValueError('Unsupported checkpoint index schema')
    required = set(manifest['signature']['symbols'])
    eligible = [entry for entry in manifest['checkpoints']
                if entry['segment'] == segment_id and required <= set(entry['symbols'])
                # Strictly earlier: a point at start can swallow an observation.
                and entry['exchange_high_water_ns'] < start_ns]
    return max(eligible, key=lambda e: e['source_end_byte']) if eligible else None


def resume_location(entries, position):
    if type(position) is not int or position <= 0:
        raise ValueError('Invalid checkpoint resume position')
    total = 0
    for index, entry in enumerate(entries):
        if position < total+entry['bytes']:
            return index, position-total
        total += entry['bytes']
    if position == total:
        return len(entries), 0
    raise ValueError('Checkpoint resume position exceeds segment')


def seed_records(root, checkpoint, segment):
    path = Path(root)/checkpoint['path']
    if path.stat().st_size != checkpoint['bytes'] or sha256(path) != checkpoint['sha256']:
        raise ValueError('Checkpoint integrity failure')
    generation, received = checkpoint['generation'], checkpoint['received_ms']
    if generation != segment['generation']:
        raise ValueError('Checkpoint generation mismatch')
    connected = (json.dumps({'kind': 'connected', 'generation': generation, 'received_ms': received})+'\n').encode()
    yield connected
    symbols = set()
    for _, line, row in rows(path):
        for key in ('generation', 'source_end_byte', 'exchange_high_water_ns', 'received_ms', 'received_offset_ns'):
            if row[key] != checkpoint[key]:
                raise ValueError('Checkpoint group metadata mismatch')
        symbol = row['snapshot']['data'][0]['symbol']
        if symbol in symbols:
            raise ValueError('Duplicate checkpoint symbol')
        symbols.add(symbol)
        text = line.decode()
        start, end = value_span(text, 'snapshot')
        envelope = {'kind': 'message', 'generation': generation, 'received_ms': received}
        if row['received_offset_ns'] is not None:
            envelope['received_offset_ns'] = row['received_offset_ns']
        yield (json.dumps(envelope)[:-1]+',"message":'+text[start:end]+'}\n').encode()
    if symbols != set(checkpoint['symbols']):
        raise ValueError('Incomplete checkpoint group')


def _export(root, entries, command, output, log):
    """Bounded pipe input; verify every immutable source shard as it is read."""
    errors = []
    combined = hashlib.sha256()
    with output.open('xb') as stdout, log.open('wb') as stderr:
        process = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=stdout, stderr=stderr)
        def pump():
            try:
                with process.stdin as target:
                    for entry in entries:
                        digest, count = hashlib.sha256(), 0
                        with (root/entry['path']).open('rb') as source:
                            while block := source.read(1024**2):
                                digest.update(block)
                                combined.update(block)
                                count += len(block)
                                target.write(block)
                        if count != entry['bytes'] or digest.hexdigest() != entry['sha256']:
                            raise ValueError('Checkpoint source shard changed')
            except BaseException as error:
                errors.append(error)
        thread = threading.Thread(target=pump, daemon=True)
        thread.start()
        try:
            status = process.wait(timeout=1800)
        finally:
            if process.poll() is None:
                process.kill()
                process.wait()
            thread.join(timeout=5)
        if status or errors or thread.is_alive():
            raise ValueError('Native checkpoint export failed; partial evidence retained')
    return combined.hexdigest()


def attach(root, binary, interval_records=100_000, max_checkpoint_bytes=128*1024**2,
           reserve_bytes=1024**3):
    """Enrich an unpublished local dataset or a new fork, never an HF version."""
    root, binary = Path(root), Path(binary).resolve()
    manifest = json.loads((root/'manifest.json').read_text())
    if not manifest.get('accepted') or manifest['status'] != 'completed' or manifest.get('checkpoints'):
        raise ValueError('Need an accepted dataset without attached checkpoints')
    if min(interval_records, max_checkpoint_bytes, reserve_bytes) <= 0:
        raise ValueError('Positive checkpoint/resource limits required')
    if shutil.disk_usage(root).free < reserve_bytes+max_checkpoint_bytes:
        raise ValueError('Insufficient checkpoint disk reserve')
    work = root/'checkpoint-work'
    work.mkdir(exist_ok=False)
    original_hash = sha256(root/'manifest.json')
    result = {'status': 'incomplete', 'parent_manifest_sha256': original_hash,
              'binary_sha256': sha256(binary), 'interval_records': interval_records}
    (work/'status.json').write_text(json.dumps(result, indent=2))
    points = []
    inputs = {}
    try:
        for segment_id, segment in enumerate(manifest['segments']):
            if segment['feed'] != 'level3':
                continue
            used = sum(p.stat().st_size for p in work.rglob('*') if p.is_file())
            used += sum(p.stat().st_size for p in (root/'checkpoints').rglob('*') if p.is_file())
            allowance = (max_checkpoint_bytes-used-65536)//2
            if allowance <= 0 or shutil.disk_usage(root).free < reserve_bytes+2*allowance:
                raise ValueError('Checkpoint budget reached')
            entries = [e for e in manifest['shards'] if e['segment'] == segment_id]
            stream = work/f'{segment_id:06d}.jsonl'
            command = [str(binary), str(manifest['signature']['depth']), str(interval_records),
                       '1000000', str(allowance)]
            input_sha = _export(root, entries, command, stream, work/f'{segment_id:06d}.log')
            total = sum(e['bytes'] for e in entries)
            inputs[str(segment_id)] = {'sha256': input_sha, 'bytes': total,
                                      'address_space': 'concatenated_segment_shards'}
            group, group_position = [], None
            def finish_group():
                if not group:
                    return
                first = group[0][1]
                position = first['source_end_byte']
                if (type(position) is not int or not 0 < position < total
                        or first['generation'] != segment['generation']
                        or type(first.get('exchange_high_water_ns')) is not int):
                    raise ValueError('Exporter lacks valid causal checkpoint metadata')
                symbols = [row['snapshot']['data'][0]['symbol'] for _, row in group]
                if len(set(symbols)) != len(symbols):
                    raise ValueError('Duplicate symbol at checkpoint position')
                for _, row in group:
                    if any(row[key] != first[key] for key in ('generation', 'source_end_byte',
                            'source_record', 'received_ms', 'received_offset_ns', 'exchange_high_water_ns')):
                        raise ValueError('Inconsistent checkpoint group')
                index, offset = resume_location(entries, position)
                if offset:
                    with (root/entries[index]['path']).open('rb') as source:
                        source.seek(offset-1)
                        if source.read(1) != b'\n':
                            raise ValueError('Checkpoint position is not a record boundary')
                name = f'checkpoints/{segment_id:06d}/{len(points):06d}.jsonl'
                path = root/name
                path.parent.mkdir(parents=True, exist_ok=True)
                with path.open('xb') as target:
                    for line, _ in group:
                        target.write(line)
                point = {key: first[key] for key in ('generation', 'source_end_byte',
                          'source_record', 'received_ms', 'received_offset_ns', 'exchange_high_water_ns')}
                point.update(path=name, bytes=path.stat().st_size, sha256=sha256(path),
                             segment=segment_id, symbols=sorted(symbols))
                points.append(point)
            for _, line, row in rows(stream):
                if row.get('kind') != 'derived_checkpoint' or row.get('schema_version') != 1:
                    raise ValueError('Unknown native checkpoint schema')
                if group_position is not None and row['source_end_byte'] != group_position:
                    finish_group()
                    group = []
                group_position = row['source_end_byte']
                group.append((line, row))
            finish_group()
        if not points:
            raise ValueError('No native checkpoints produced')
        if sha256(root/'manifest.json') != original_hash:
            raise ValueError('Dataset manifest changed during checkpoint export')
        candidate = dict(manifest, checkpoint_schema_version=1, checkpoints=points,
                         checkpoint_build=dict(result, status='completed', inputs=inputs))
        metadata_bytes = len(json.dumps(candidate, indent=2, sort_keys=True).encode())
        used = sum(p.stat().st_size for p in work.rglob('*') if p.is_file())
        used += sum(p.stat().st_size for p in (root/'checkpoints').rglob('*') if p.is_file())
        if (metadata_bytes > 16*1024**2 or used+2*metadata_bytes+65536 > max_checkpoint_bytes
                or shutil.disk_usage(root).free < reserve_bytes+2*metadata_bytes):
            raise ValueError('Checkpoint metadata/storage budget reached')
        with (work/'parent-manifest.json').open('xb') as backup:
            backup.write((root/'manifest.json').read_bytes())
        manifest = candidate
        save_manifest(root, manifest)
        result['status'] = 'completed'
        (work/'status.json').write_text(json.dumps(result, indent=2))
        return manifest
    except BaseException as error:
        result.update(status='failed', error=str(error))
        (work/'status.json').write_text(json.dumps(result, indent=2))
        raise


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('dataset', type=Path)
    parser.add_argument('--binary', type=Path, required=True)
    parser.add_argument('--fork', type=Path, help='New local version; hardlinks require the same filesystem')
    parser.add_argument('--interval-records', type=int, default=100_000)
    parser.add_argument('--max-checkpoint-mib', type=int, default=128)
    args = parser.parse_args()
    target = args.dataset
    if args.fork is not None:
        fork_dataset(target, args.fork)
        target = args.fork
    attach(target, args.binary, args.interval_records, args.max_checkpoint_mib*1024**2)


if __name__ == '__main__':
    main()
