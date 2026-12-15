#!/usr/bin/env python3
"""Build bounded sharded replay datasets; original runs are never changed.

Source ownership changes at the newer run's all-symbol L3 snapshot readiness
in exchange message time. Each handoff resets reconstruction. Required L3
pre-roll remains physical input, but is never an active overlapping observation.
"""
import argparse
import hashlib
import json
from pathlib import Path
import shutil
import subprocess
import tomllib

from replay_catalog import event_times, index_capture, timestamp_ns
from shard_io import compress_file_zstd, find_fast_tools, open_shard, raw_feed_path, uncompressed_bytes
from stitch_l3 import TradeDeduplicator, remap_generation, sha256, value_span

MAX_RECORD = 16 * 1024**2


def rows(path, start=0, end=None):
    with open_shard(path, start_byte=start) as source:
        offset = start
        while end is None or offset < end:
            line = source.readline(MAX_RECORD + 1)
            if not line:
                break
            if len(line) > MAX_RECORD or not line.endswith(b'\n'):
                raise ValueError('Oversized or unterminated record')
            yield offset, line, json.loads(line, parse_float=str)
            offset += len(line)


def _scan_meta_fast(fast, path, feed, start=0, end=None):
    cmd = [str(fast), 'scan-meta', str(path), '--feed', feed, '--start-byte', str(start)]
    if end is not None:
        cmd += ['--end-byte', str(end)]
    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    try:
        for raw_meta in proc.stdout:
            parts = raw_meta.rstrip(b'\n').split(b'\t')
            offset = int(parts[0])
            length = int(parts[1])
            kind = parts[2].decode()
            received_ms = int(parts[4])
            times_field = parts[7]
            times = []
            if times_field:
                for item in times_field.split(b','):
                    sym_b, ts_b = item.split(b'=', 1)
                    times.append((sym_b.decode(), int(ts_b)))
            yield offset, length, kind, received_ms, times
    finally:
        proc.stdout.close()
        stderr = proc.stderr.read().decode(errors='replace').strip()
        proc.stderr.close()
        rc = proc.wait()
        if rc != 0:
            raise ValueError(stderr or 'l3_fast_tools scan-meta failed')


def filter_trades(line, low, high):
    """Keep exact raw event substrings; no float round trip or batch-time guess."""
    text = line.decode()
    row = json.loads(text, parse_float=str)
    message = row.get('message', {})
    if message.get('channel') != 'trade':
        return line
    if message.get('type') != 'update':
        return None  # subscription snapshots are historical executions
    original_bound = max((timestamp_ns(event['timestamp']) for event in message['data']), default=None)
    if row.get('source_frame_exchange_ns') is not None:
        original_bound = max(original_bound, row['source_frame_exchange_ns'])
    begin, finish = value_span(text, 'message')
    raw_message = text[begin:finish]
    a, b = value_span(raw_message, 'data')
    data = raw_message[a:b]
    decoder = json.JSONDecoder(parse_float=str)
    position, kept, kept_times = 1, [], []
    while True:
        while data[position].isspace() or data[position] == ',':
            position += 1
        if data[position] == ']':
            break
        event, end = decoder.raw_decode(data, position)
        stamp = timestamp_ns(event['timestamp'])
        if stamp >= low and (high is None or stamp < high):
            kept.append(data[position:end])
            kept_times.append(stamp)
        position = end
    if not kept:
        return None
    raw_message = raw_message[:a] + '[' + ','.join(kept) + ']' + raw_message[b:]
    result = text[:begin] + raw_message + text[finish:]
    if original_bound > max(kept_times):
        # A retained old execution cannot become available before a removed,
        # later constituent from the same original network frame.
        if 'source_frame_exchange_ns' in row:
            a, b = value_span(result, 'source_frame_exchange_ns')
            result = result[:a]+str(original_bound)+result[b:]
        else:
            closing = result.rfind('}')
            result = result[:closing]+',"source_frame_exchange_ns":'+str(original_bound)+result[closing:]
    return result.encode()


class Shards:
    def __init__(self, root, target_bytes, guard, resume=False, compress='none'):
        if compress not in ('none', 'zstd'):
            raise ValueError('Unsupported shard compression: ' + str(compress))
        self.root, self.target_bytes, self.guard = root, target_bytes, guard
        self.resume = resume
        self.compress = compress
        self.reader = None
        self.entries = []
        self.handle = None
        self.entry = None
        self.digest = None
        self._pending_meta = None

    def close(self):
        if self.reader is not None:
            extra = self.reader.read(1)
            self.reader.close()
            self.reader = None
            if extra:
                raise ValueError("Resume shard has unexpected extra bytes")
        if self.handle is not None:
            self.handle.close()
            self.handle = None
            if self.compress == 'zstd':
                raw_path = self.root / self.entry['path']
                zst_name = self.entry['path'] + '.zst'
                zst_path = self.root / zst_name
                comp_bytes, comp_sha = compress_file_zstd(raw_path, zst_path)
                raw_path.unlink()
                self.entry['uncompressed_bytes'] = self.entry['bytes']
                self.entry['bytes'] = comp_bytes
                self.entry['sha256'] = comp_sha
                self.entry['path'] = zst_name
                self.entry['compression'] = 'zstd'
            else:
                self.entry['sha256'] = self.digest.hexdigest()

    def write(self, line, segment, feed):
        meta = self._pending_meta
        self._pending_meta = None
        if self.handle is not None and (self.entry['bytes'] + len(line) > self.target_bytes
                                       or self.entry['segment'] != segment):
            self.close()
        if self.handle is None:
            name = f'{feed}/{len(self.entries):06d}.jsonl'
            (self.root / feed).mkdir(exist_ok=True)
            path = self.root / name
            if self.resume and path.exists():
                self.reader = path.open('rb')
                self.handle = path.open('ab')
            else:
                self.handle = path.open('xb')
            self.digest = hashlib.sha256()
            self.entry = {'path': name, 'segment': segment, 'bytes': 0, 'records': 0,
                          'exchange_min_ns': None, 'exchange_max_ns': None,
                          'receipt_min_ms': None, 'receipt_max_ms': None}
            self.entries.append(self.entry)
        retained = False
        if self.reader is not None:
            previous = self.reader.read(len(line))
            if previous:
                if previous != line:
                    raise ValueError('Resume shard differs from deterministic input')
                retained = True
            else:
                self.reader.close()
                self.reader = None
        self.guard(0 if retained else len(line))
        if not retained:
            self.handle.write(line)
        self.digest.update(line)
        self.entry['bytes'] += len(line)
        self.entry['records'] += 1
        if meta is not None:
            received_ms, times = meta
        else:
            row = json.loads(line, parse_float=str)
            received_ms = row['received_ms']
            times = [v for _, v in event_times(row, feed)]
        for prefix, values in [('exchange', times), ('receipt', [received_ms])]:
            suffix = 'ns' if prefix == 'exchange' else 'ms'
            for value in values:
                for which, op in [('min', min), ('max', max)]:
                    key = f'{prefix}_{which}_{suffix}'
                    old = self.entry[key]
                    self.entry[key] = value if old is None else op(old, value)


def save_manifest(root, manifest):
    temporary = root / 'manifest.json.partial'
    temporary.write_text(json.dumps(manifest, indent=2, sort_keys=True) + '\n')
    temporary.replace(root / 'manifest.json')


def validate_segment(root, entries, binary, feed, segment_id):
    """Replay through a pipe, avoiding a second complete archive on disk."""
    import threading
    errors = []
    command = [str(binary), '--config', str(root/'config.toml'), 'replay-l3', '/dev/stdin']
    if feed == 'trades':
        command.append('--trades')
    prefix = f'{feed}-{segment_id:06d}-replay'
    with (root/f'{prefix}.json').open('wb') as stdout, (root/f'{prefix}.log').open('wb') as stderr:
        process = subprocess.Popen(command, stdout=stdout, stderr=stderr, stdin=subprocess.PIPE)
        def pump():
            try:
                with process.stdin as target:
                    for entry in entries:
                        with open_shard(root/entry['path']) as source:
                            shutil.copyfileobj(source, target, 1024**2)
            except BaseException as error:
                errors.append(error)
        thread = threading.Thread(target=pump, daemon=True)
        thread.start()
        try:
            result = process.wait(timeout=1800)
        finally:
            if process.poll() is None:
                process.kill()
                process.wait()
            thread.join(timeout=5)
        if result or errors or thread.is_alive():
            raise ValueError(f'{feed} native replay failed; inspect {prefix}.log')
    return json.loads((root/f'{prefix}.json').read_text())


def build(runs, output, binary, shard_bytes=64*1024**2,
          max_output_bytes=8*1024**3, reserve_bytes=1024**3, provenance=None, resume=False,
          source_selection=None, source_catalogs=None, compress='none'):
    if min(shard_bytes, max_output_bytes, reserve_bytes) <= 0:
        raise ValueError('Positive resource limits required')
    runs, output, binary = [Path(p).resolve() for p in runs], Path(output), Path(binary).resolve()
    if not runs or len(set(runs)) != len(runs):
        raise ValueError('Need distinct source runs')
    if source_selection is not None:
        if not isinstance(source_selection, dict) or set(source_selection) != set(map(str,runs)):
            raise ValueError('Explicit selection bounds required for every source')
        for bounds in source_selection.values():
            if (not isinstance(bounds,dict) or set(bounds) != {'start_ns','end_ns'}
                    or type(bounds['start_ns']) is not int or bounds['start_ns'] < 0
                    or bounds['end_ns'] is not None and (type(bounds['end_ns']) is not int
                        or bounds['end_ns'] <= bounds['start_ns'])):
                raise ValueError('Invalid source exchange-time selection bounds')
    if resume:
        previous = json.loads((output/'manifest.json').read_text())
        if previous.get('accepted'):
            raise ValueError('Refusing to resume an already accepted dataset')
        if (previous.get('requested_runs') != sorted(map(str, runs))
                or previous['limits']['shard_target_bytes'] != shard_bytes
                or previous.get('source_selection') != source_selection
                or previous.get('provenance') != provenance):
            raise ValueError('Resume settings/source list changed')
        backup = output/f'failed-manifest-{len(list(output.glob("failed-manifest-*.json"))):03d}.json'
        shutil.copyfile(output/'manifest.json', backup)
    else:
        output.mkdir(parents=True, exist_ok=False)
    manifest = {'schema_version': 1, 'status': 'incomplete', 'accepted': False,
                'policy': 'newer_session_all_symbol_snapshot_exchange_time_no_fallback',
                'provenance': provenance, 'sources': [], 'segments': [], 'shards': [],
                'requested_runs': sorted(map(str, runs)),
                'source_selection': source_selection,
                'boundaries': [], 'replay': {}, 'limits': {'max_output_bytes': max_output_bytes,
                'reserve_bytes': reserve_bytes, 'shard_target_bytes': shard_bytes},
                'semantics': ['L3 pre-roll is required input, not an overlapping observation.',
                              'Handoffs reset state; crossing labels must be excluded.',
                              'Disconnects and source changes do not recover missing events.',
                              'No common atomic L3/trade event order is asserted.']}
    save_manifest(output, manifest)
    writers = {}
    dedup = None
    budget = {'used': 0, 'free': 0, 'pending': 0, 'calls': 1000}

    def guard(extra=0, force=False):
        # L3 emits only shard bytes between checkpoints: charge every byte in
        # memory, refreshing filesystem metadata every 1000 records. Scanning
        # all shard paths for every market message made the cloud pilot slow.
        # Trade writes also change SQLite, so keep fresh accounting there.
        if force or dedup is not None or budget['calls'] >= 1000:
            for writer in writers.values():
                if writer.handle is not None:
                    writer.handle.flush()
            budget['used'] = sum(p.stat().st_size for p in output.rglob('*') if p.is_file())
            if dedup is not None:
                # Include dirty pages, not only the current on-disk database.
                budget['used'] += max(0, dedup.storage_bytes() - dedup.path.stat().st_size)
            budget['free'] = shutil.disk_usage(output).free
            budget['pending'] = 0
            budget['calls'] = 0
        if (budget['used'] + budget['pending'] + extra + 65536 > max_output_bytes
                or budget['free'] - budget['pending'] < reserve_bytes + extra):
            raise ValueError('Dataset budget/headroom reached; incomplete evidence retained')
        budget['pending'] += extra
        budget['calls'] += 1

    try:
        signature = None
        cached_sources = dict(source_catalogs or {})
        if set(cached_sources)-set(map(str,runs)):
            raise ValueError('Cached catalog refers to an unrequested source')
        if resume:
            cached_sources.update({str(Path(source['run']).resolve()):source for source in previous['sources']})
        for run in runs:
            settings = tomllib.loads((run / 'config.toml').read_text())
            current = {key: settings.get(key) for key in ('symbols', 'depth', 'l3_websocket_url', 'websocket_url')}
            if not current['symbols'] or not current['depth']:
                raise ValueError('Missing source symbols/depth')
            if signature is not None and signature != current:
                raise ValueError('Incompatible source settings')
            signature = current
            cached = cached_sources.get(str(run))
            if cached is not None:
                if sha256(run/'config.toml') != cached['config_sha256']:
                    raise ValueError('Resume configuration changed')
                catalogs = cached['catalogs']
                for feed in ('level3', 'trades'):
                    catalog = catalogs[feed]
                    expected = raw_feed_path(run, feed)
                    if (Path(catalog['source']).resolve() != expected
                            or expected.stat().st_size != catalog['bytes']
                            or sha256(expected) != catalog['sha256']):
                        raise ValueError('Resume source bytes changed')
                    for generation in catalog['generations']:
                        if 'exchange_max_ns' not in generation:
                            minimum, maximum = generation_exchange_bounds(catalog, generation)
                            generation.update(exchange_min_ns=minimum, exchange_max_ns=maximum)
                    print(f'verified cached {feed} index: {run.name}', flush=True)
            else:
                catalogs = {feed: index_capture(raw_feed_path(run, feed), feed)
                            for feed in ('level3', 'trades')}
            first = catalogs['level3']['generations'][0]['snapshots']
            if any(symbol not in first for symbol in current['symbols']):
                raise ValueError('Missing initial L3 snapshot')
            ready = max(first[symbol][0]['exchange_ns'] for symbol in current['symbols'])
            manifest['sources'].append({'run': str(run), 'config_sha256': sha256(run/'config.toml'),
                                        'ready_ns': ready, 'catalogs': catalogs})
        manifest['sources'].sort(key=lambda s: s['ready_ns'])
        if resume and previous['sources']:
            identity = lambda source: (source['run'], source['config_sha256'],
                tuple(source['catalogs'][f]['sha256'] for f in ('level3', 'trades')))
            identities = {source['run']: identity(source) for source in manifest['sources']}
            if any(identities.get(source['run']) != identity(source) for source in previous['sources']):
                raise ValueError('Resume source bytes changed')
        if len({s['ready_ns'] for s in manifest['sources']}) != len(runs):
            raise ValueError('Ambiguous equal source readiness times')
        manifest['signature'] = signature
        manifest['unavailable_intervals'] = []
        for source_id, source in enumerate(manifest['sources']):
            for feed, catalog in source['catalogs'].items():
                previous = None
                for generation in catalog['generations']:
                    ready = (max((snapshots[0]['received_ms'] for snapshots in generation['snapshots'].values()),
                                 default=None) if feed == 'level3' else None)
                    manifest['unavailable_intervals'].append({'source': source_id, 'feed': feed,
                        'generation': generation['generation'], 'clock': 'source_receipt_wall_ms',
                        'start_ms': previous if previous is not None else generation['connected_ms'],
                        'end_ms': ready, 'reason': 'connection_and_snapshot_warmup' if feed == 'level3'
                            else 'connection_and_trade_readiness_unknown',
                        'note': 'Null end is unknown readiness, not proof of missing trades.'})
                    previous = generation['disconnected_ms']
        manifest['binary_sha256'] = sha256(binary)
        shutil.copyfile(Path(manifest['sources'][0]['run'])/'config.toml', output/'config.toml')
        for index, source in enumerate(manifest['sources']):
            source['end_exclusive_ns'] = (manifest['sources'][index+1]['ready_ns']
                                           if index+1 < len(runs) else None)
            if source_selection is not None:
                bounds = source_selection[source['run']]
                end = source['end_exclusive_ns']
                if (bounds['start_ns'] < source['ready_ns']
                        or end is not None and (bounds['start_ns'] >= end
                            or bounds['end_ns'] is None or bounds['end_ns'] > end)):
                    raise ValueError('Explicit selection exceeds authoritative source ownership')
                source['selection_start_ns'] = bounds['start_ns']
                source['end_exclusive_ns'] = bounds['end_ns']
                for stamp, reason in ((bounds['start_ns'],'job_selection_start'),
                                      (bounds['end_ns'],'job_selection_end')):
                    if stamp is not None:
                        manifest['boundaries'].append(dict(exchange_ns=stamp,reason=reason,
                            source=index,exclude_crossing_labels=True))
            manifest['boundaries'].append({'exchange_ns': source['ready_ns'],
                'reason': 'source_snapshot_reset', 'source': index, 'exclude_crossing_labels': True})
        save_manifest(output, manifest)
        for feed in ('level3', 'trades'):
            writer = writers[feed] = Shards(output, shard_bytes, guard, resume=resume, compress=compress)
            if feed == 'trades':
                index_path = output/'trade-ids.sqlite'
                if index_path.exists():
                    index_path = output/f'trade-ids-attempt-{len(list(output.glob("trade-ids*.sqlite"))):03d}.sqlite'
                dedup = TradeDeduplicator(index_path)
            generation_id = 0
            for source_id, source in enumerate(manifest['sources']):
                catalog = source['catalogs'][feed]
                low, high = source.get('selection_start_ns',source['ready_ns']), source['end_exclusive_ns']
                fast = find_fast_tools() if feed == 'level3' else None
                for generation in catalog['generations']:
                    last_byte = None
                    first_active = None
                    if fast is not None:
                        for offset, length, _, _, times in _scan_meta_fast(fast, catalog['source'], feed, generation['start_byte'], generation['end_byte']):
                            eligible = [t for _, t in times if t >= low and (high is None or t < high)]
                            if eligible:
                                first_active = min(eligible) if first_active is None else min(first_active, min(eligible))
                                last_byte = offset + length
                    else:
                        for offset, line, row in rows(catalog['source'], generation['start_byte'], generation['end_byte']):
                            message = row.get('message', {})
                            if feed == 'trades' and message.get('type') != 'update':
                                continue
                            times = event_times(row, feed)
                            eligible = [t for _, t in times if t >= low and (high is None or t < high)]
                            if eligible:
                                first_active = min(eligible) if first_active is None else min(first_active, min(eligible))
                                last_byte = offset + len(line)
                    if last_byte is None:
                        continue
                    if feed == 'level3':
                        if any(symbol not in generation['snapshots'] for symbol in signature['symbols']):
                            raise ValueError('Selected generation lacks configured snapshots')
                    generation_id += 1
                    segment_id = len(manifest['segments'])
                    segment = {'feed': feed, 'source': source_id, 'generation': generation_id,
                        'source_generation': generation['generation'], 'source_start_byte': generation['start_byte'],
                        'source_end_byte': last_byte, 'active_start_ns': low, 'active_end_ns': high,
                        'first_active_ns': first_active, 'connected_ms': generation['connected_ms'],
                        'observed_support_max_ns': generation['exchange_max_ns'],
                        'original_disconnect_ms': generation['disconnected_ms'],
                        'reconstruction': 'original_generation_start_and_snapshots',
                        'synthetic_disconnect': True}
                    manifest['segments'].append(segment)
                    last_ms = generation['connected_ms']
                    if fast is not None:
                        with open_shard(catalog['source'], start_byte=generation['start_byte']) as raw_src:
                            for _, length, kind, recv_ms, times in _scan_meta_fast(fast, catalog['source'], feed, generation['start_byte'], last_byte):
                                line = raw_src.read(length)
                                if len(line) != length:
                                    raise ValueError('Unexpected EOF while reading fast-scanned L3 record')
                                if kind == 'disconnected':
                                    continue
                                line = remap_generation(line, generation_id)
                                writer._pending_meta = (recv_ms, [t for _, t in times])
                                writer.write(line, segment_id, feed)
                                last_ms = recv_ms
                    else:
                        for _, line, row in rows(catalog['source'], generation['start_byte'], last_byte):
                            if row['kind'] == 'disconnected':
                                continue
                            if feed == 'trades' and row['kind'] == 'message':
                                line = filter_trades(line, low, high)
                                if line is None:
                                    continue
                                line = dedup.filter(line, generation_id)
                                if line is None:
                                    continue
                            line = remap_generation(line, generation_id)
                            writer.write(line, segment_id, feed)
                            last_ms = row['received_ms']
                    writer._pending_meta = (last_ms, [])
                    writer.write((json.dumps({'kind': 'disconnected', 'generation': generation_id,
                                              'received_ms': last_ms})+'\n').encode(), segment_id, feed)
                    if dedup is not None:
                        dedup.commit()
                    writer.close()
                    guard(force=True)
                    print(f'{feed}: selected source {source_id} generation {generation_id}', flush=True)
            writer.close()
            manifest['shards'].extend(writer.entries)
            if dedup is not None:
                manifest['trade_deduplication'] = {'kept': dedup.kept, 'removed': dedup.removed}
                dedup.close()
                dedup = None
            save_manifest(output, manifest)
            if not writer.entries:
                raise ValueError(f'No selected {feed} observations')
            # Validate each independent clock domain without duplicating an archive.
            # A source switch can overlap receipt clocks even with disjoint event time.
            manifest['replay'][feed] = []
            for segment_id in sorted({e['segment'] for e in writer.entries}):
                entries = [e for e in writer.entries if e['segment'] == segment_id]
                report = validate_segment(output, entries, binary, feed, segment_id)
                manifest['replay'][feed].append({'segment': segment_id, 'report': report})
                guard(force=True)
        for source in manifest['sources']:
            for catalog in source['catalogs'].values():
                if sha256(Path(catalog['source'])) != catalog['sha256']:
                    raise ValueError('Source changed during build')
            if sha256(Path(source['run'])/'config.toml') != source['config_sha256']:
                raise ValueError('Source config changed during build')
        expected = {e['path'] for e in manifest['shards']}
        actual = {str(p.relative_to(output)) for feed in ('level3', 'trades')
                  for pat in ('*.jsonl', '*.jsonl.zst') for p in (output/feed).glob(pat)}
        if actual != expected:
            raise ValueError('Unexpected retained shards; preserve and inspect separately')
        manifest.update(status='completed', accepted=True)
        save_manifest(output, manifest)
        guard(force=True)
        return manifest
    except BaseException as error:
        for writer in writers.values():
            writer.close()
        manifest.update(status='failed', accepted=False, error=str(error))
        save_manifest(output, manifest)
        raise
    finally:
        if dedup is not None:
            dedup.close()


def segment_support_max(manifest, segment):
    value = segment.get('observed_support_max_ns')
    if value is not None:
        return value
    # Backward-compatible certification for the original single-generation
    # pilot; do not extend a generation using another generation's timestamps.
    source_id = segment.get('source')
    if source_id is not None:
        catalog = manifest['sources'][source_id]['catalogs'][segment['feed']]
        if len(catalog['generations']) == 1:
            return max((b['exchange_max_ns'] for b in catalog['blocks']
                        if b['exchange_max_ns'] is not None), default=None)
    return None


def generation_exchange_bounds(catalog, generation):
    """Use full indexed blocks; scan only blocks crossing generation edges."""
    low = high = None
    begin, end = generation['start_byte'], generation['end_byte']
    for block in catalog['blocks']:
        if block['end_byte'] <= begin or block['start_byte'] >= end:
            continue
        if begin <= block['start_byte'] and block['end_byte'] <= end:
            values = [value for value in (block['exchange_min_ns'], block['exchange_max_ns'])
                      if value is not None]
        else:
            values = []
            for offset, line, row in rows(catalog['source'], max(begin, block['start_byte']),
                                          min(end, block['end_byte'])):
                if row['generation'] != generation['generation'] or offset+len(line) > end:
                    raise ValueError('Misaligned source generation index')
                values.extend(t for _, t in event_times(row, catalog['feed']))
        if values:
            low = min(values) if low is None else min(low, min(values))
            high = max(values) if high is None else max(high, max(values))
    return low, high


def enrich_support_metadata(root):
    """Upgrade a local accepted v1 artifact before immutable publication.

    Preserve the old manifest as evidence. Never rewrite shards or a published
    HF version. Every source hash is checked; no whole-source copy is made.
    """
    root = Path(root)
    original = (root/'manifest.json').read_bytes()
    manifest = json.loads(original)
    if not manifest.get('accepted') or manifest['status'] != 'completed':
        raise ValueError('Only accepted local datasets can be enriched')
    if all('observed_support_max_ns' in segment for segment in manifest['segments']):
        return manifest
    for source in manifest['sources']:
        for catalog in source['catalogs'].values():
            if sha256(Path(catalog['source'])) != catalog['sha256']:
                raise ValueError('Source integrity failure during metadata enrichment')
            for generation in catalog['generations']:
                low, high = generation_exchange_bounds(catalog, generation)
                generation.update(exchange_min_ns=low, exchange_max_ns=high)
    for segment in manifest['segments']:
        catalog = manifest['sources'][segment['source']]['catalogs'][segment['feed']]
        generation = next(g for g in catalog['generations'] if g['generation'] == segment['source_generation'])
        segment['observed_support_max_ns'] = generation['exchange_max_ns']
    previous_hash = hashlib.sha256(original).hexdigest()
    backup = root/f'manifest.before-support-{previous_hash[:12]}.json'
    with backup.open('xb') as output:
        output.write(original)
    manifest['metadata_revision'] = {'reason': 'exact_generation_exchange_support',
                                   'previous_manifest_sha256': previous_hash,
                                   'raw_shards_changed': False}
    save_manifest(root, manifest)
    return manifest


def find_legacy_frame_bounds(root):
    """Audit original trade frames; return only missing availability bounds.

    This does not rewrite shards. A caller can add the returned map to a new
    version's manifest as `frame_exchange_bounds_ns` after preserving the parent.
    """
    root = Path(root)
    manifest = json.loads((root/'manifest.json').read_text())
    original = {}
    for source in manifest['sources']:
        catalog = source['catalogs']['trades']
        if sha256(Path(catalog['source'])) != catalog['sha256']:
            raise ValueError('Original trade capture integrity failure')
        low, high = source.get('selection_start_ns',source['ready_ns']), source['end_exclusive_ns']
        for _, _, row in rows(catalog['source']):
            message = row.get('message', {})
            if message.get('channel') != 'trade' or message.get('type') != 'update':
                continue
            times = event_times(row, 'trades')
            bound = max((t for _, t in times), default=None)
            if row.get('source_frame_exchange_ns') is not None:
                bound = max(bound, row['source_frame_exchange_ns'])
            for event, (_, stamp) in zip(message['data'], times):
                if stamp >= low and (high is None or stamp < high):
                    original.setdefault((event['symbol'], event['trade_id']), bound)
    result = {}
    for entry in manifest['shards']:
        if not entry['path'].startswith('trades/'):
            continue
        path = root/entry['path']
        if sha256(path) != entry['sha256']:
            raise ValueError('Derived trade capture integrity failure')
        for offset, _, row in rows(path):
            message = row.get('message', {})
            if message.get('channel') != 'trade' or message.get('type') != 'update':
                continue
            actual = max(timestamp_ns(event['timestamp']) for event in message['data'])
            existing = row.get('source_frame_exchange_ns')
            if existing is not None:
                actual = max(actual, existing)
            required = max(original[(event['symbol'], event['trade_id'])] for event in message['data'])
            if required > actual:
                result[f'trades:{entry["sha256"]}:{offset}'] = required
    return result


def range_prefix_index(entries, low, high, feed, support_max_ns=None):
    timed = [entry for entry in entries if entry['exchange_min_ns'] is not None]
    if not timed:
        return None
    if feed == 'level3':
        # A quiet interval still needs its starting book. Restrict extrapolation
        # to observed support, rather than inventing continuity after a capture.
        support = max(entry['exchange_max_ns'] for entry in timed)
        if support_max_ns is not None:
            support = max(support, support_max_ns)
        if support < low:
            return None
        candidates = [i for i, entry in enumerate(entries)
                      if entry['exchange_min_ns'] is not None and entry['exchange_min_ns'] < high]
    else:
        candidates = [i for i, entry in enumerate(entries) if entry['exchange_min_ns'] is not None
                      and entry['exchange_min_ns'] < high and entry['exchange_max_ns'] >= low]
    return max(candidates) if candidates else None


def iter_range(root, start, end, feed, symbol, warmup_start=None):
    """Yield raw envelopes plus selected data indices; replay ALL pre-roll first.

    Required reconstruction can span earlier shards. `active_data_indices` is
    empty for pre-roll/control records. Never reserialize L3 messages to select
    a symbol: checksums and other symbols' book maintenance still need raw input.
    """
    root = Path(root)
    from replay_checkpoints import checkpoint_for, resume_location, seed_records
    manifest = json.loads((root/'manifest.json').read_text())
    if not manifest['accepted'] or manifest['status'] != 'completed':
        raise ValueError('Dataset is not accepted')
    active_low, high = timestamp_ns(start), timestamp_ns(end)
    low = timestamp_ns(warmup_start) if warmup_start is not None else active_low
    if low > active_low or active_low >= high or feed not in ('level3', 'trades') or symbol not in manifest['signature']['symbols']:
        raise ValueError('Invalid range/feed/symbol')
    for segment_id, segment in enumerate(manifest['segments']):
        if segment['feed'] != feed:
            continue
        a = max(low, segment['active_start_ns'])
        b = min(high, segment['active_end_ns']) if segment['active_end_ns'] is not None else high
        if a >= b:
            continue
        entries = [e for e in manifest['shards'] if e['segment'] == segment_id]
        # Determine final candidate block; read all preceding shards for state.
        prefix_end = range_prefix_index(entries, a, b, feed, segment_support_max(manifest, segment))
        if prefix_end is None:
            continue
        checkpoint = checkpoint_for(manifest, segment_id, a) if feed == 'level3' else None
        resume_index, resume_offset = (resume_location(entries, checkpoint['source_end_byte'])
                                       if checkpoint is not None else (0, 0))
        # Find the final actual observation, not merely the last intersecting
        # shard. Do not feed later records to the consumer after range end.
        final = None
        # Search backward for the final useful shard, then replay its prefix
        # once. Do not scan a multi-hour pre-roll twice just to find range end.
        for index in range(prefix_end, resume_index-1, -1):
            if (feed == 'trades' and (entries[index]['exchange_min_ns'] is None
                    or entries[index]['exchange_min_ns'] >= b
                    or entries[index]['exchange_max_ns'] < a)):
                continue
            path = root/entries[index]['path']
            if path.stat().st_size != entries[index]['bytes'] or sha256(path) != entries[index]['sha256']:
                raise ValueError('Shard integrity failure')
            for offset, line, row in rows(path, resume_offset if index == resume_index else 0):
                times = event_times(row, feed)
                if (any(t < b for _, t in times) if feed == 'level3'
                        else any(s == symbol and a <= t < b for s, t in times)):
                    final = (index, offset)
            if final is not None:
                break
        if checkpoint is not None:
            for line in seed_records(root, checkpoint, segment):
                row = json.loads(line, parse_float=str)
                yield {'raw': line, 'segment': segment_id, 'active_data_indices': [],
                       'warmup_data_indices': [],
                       'role': 'reconstruction', 'reset': row['kind'] == 'connected',
                       'derived_checkpoint': True, 'event_id': None, 'wire_index': None,
                       'frame_exchange_ns': None}
        if final is None:
            continue
        segment_offset = sum(uncompressed_bytes(entry) for entry in entries[:resume_index])
        for index, entry in enumerate(entries[:final[0]+1]):
            if index < resume_index:
                continue
            path = root/entry['path']
            if path.stat().st_size != entry['bytes'] or sha256(path) != entry['sha256']:
                raise ValueError('Shard integrity failure')
            for offset, line, row in rows(path, resume_offset if index == resume_index else 0):
                if index == final[0] and offset > final[1]:
                    break
                times = event_times(row, feed)
                identity = f'{feed}:{entry["sha256"]}:{offset}'
                frame_time = max((t for _, t in times), default=None)
                for supplied in (row.get('source_frame_exchange_ns'),
                                 manifest.get('frame_exchange_bounds_ns', {}).get(identity)):
                    if supplied is not None:
                        frame_time = supplied if frame_time is None else max(frame_time, supplied)
                indices = [i for i, (s, t) in enumerate(times) if s == symbol and max(a, active_low) <= t < b]
                warmup = [i for i, (s, t) in enumerate(times) if s == symbol and a <= t < min(active_low, b)]
                yield {'raw': line, 'segment': segment_id, 'active_data_indices': indices,
                       'warmup_data_indices': warmup,
                       'role': 'observation' if indices else ('feature_warmup' if warmup else 'reconstruction'),
                       'reset': row['kind'] == 'connected', 'derived_checkpoint': False,
                       'event_id': identity,
                       'wire_index': segment_offset+offset,
                       # A batched trade frame cannot arrive before its latest
                       # constituent execution; schedule the envelope once.
                       'frame_exchange_ns': frame_time,
                       'frame_time_basis': ('trade_latest_execution_lower_bound' if feed == 'trades'
                                            else 'matching_engine_message')}
            segment_offset += uncompressed_bytes(entry)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--run', type=Path, action='append', required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--binary', type=Path, required=True)
    parser.add_argument('--shard-mib', type=int, default=64)
    parser.add_argument('--resume', action='store_true', help='Verify retained shard prefixes, then append; preserve failed indexes')
    parser.add_argument('--max-output-gib', type=float, default=8)
    parser.add_argument('--reserve-gib', type=float, default=1)
    parser.add_argument('--compress', choices=('none', 'zstd'), default='none')
    args = parser.parse_args()
    build(args.run, args.output, args.binary, args.shard_mib*1024**2,
          int(args.max_output_gib*1024**3), int(args.reserve_gib*1024**3), resume=args.resume,
          compress=args.compress)


if __name__ == '__main__':
    main()
