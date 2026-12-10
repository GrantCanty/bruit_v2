#!/usr/bin/env python3
"""Build non-overlapping L3 and trade captures from saved run folders.

Conservative policy: newer sessions take over at their connection boundary.
No fallback to an older session, delta deduplication, or fabricated checkpoints.
L3 message bytes and retained trade-event tokens survive unchanged. Outer
generation IDs are remapped; duplicate trade entries are removed from batches.
"""
import argparse
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import shutil
import sqlite3
import subprocess
import tomllib


def sha256(path):
    digest = hashlib.sha256()
    with path.open('rb') as source:
        for block in iter(lambda: source.read(1024 * 1024), b''):
            digest.update(block)
    return digest.hexdigest()


def integer(value):
    return isinstance(value, int) and not isinstance(value, bool) and value >= 0


def index_run(run, feed='level3'):
    """One bounded-memory pass; record byte offsets, lifecycle and snapshot times."""
    capture = run / f'raw/{feed}.jsonl'
    config = run / 'config.toml'
    settings = tomllib.loads(config.read_text())
    signature = {key: settings.get(key) for key in ('symbols', 'depth', 'l3_websocket_url', 'websocket_url')}
    if not signature['symbols'] or not integer(signature['depth']):
        raise ValueError(f'{config}: missing symbols/depth')
    generations = []
    active = None
    last_ms = -1
    last_generation = -1
    offset = 0
    digest = hashlib.sha256()
    with capture.open('rb') as source:
        for number, line in enumerate(source, 1):
            row = json.loads(line, parse_float=str)
            generation, received = row.get('generation'), row.get('received_ms')
            if not integer(generation) or not integer(received) or received < last_ms:
                raise ValueError(f'{capture}:{number}: invalid generation/time or clock regression')
            last_ms = received
            kind = row.get('kind')
            if kind == 'connected':
                if active is not None or generation <= last_generation:
                    raise ValueError(f'{capture}:{number}: invalid connection lifecycle')
                last_generation = generation
                active = {'generation': generation, 'start_ms': received,
                          'first_record': number, 'start_byte': offset, 'ready_ms': {},
                          'ready_evidence': {}, 'redacted_subscription_acks': 0,
                          'last_offset_ns': None}
                generations.append(active)
            elif active is None or active['generation'] != generation:
                raise ValueError(f'{capture}:{number}: record outside connected generation')
            elif kind == 'message':
                monotonic = row.get('received_offset_ns')
                if monotonic is not None:
                    previous = active['last_offset_ns']
                    if not integer(monotonic) or (previous is not None and monotonic < previous):
                        raise ValueError(f'{capture}:{number}: monotonic clock regression')
                    active['last_offset_ns'] = monotonic
                message = row['message']
                expected_channel = 'level3' if feed == 'level3' else 'trade'
                if message.get('channel') in ('level3', 'trade') and message['channel'] != expected_channel:
                    raise ValueError(f'{capture}:{number}: wrong feed channel')
                if feed == 'level3' and message.get('channel') == 'level3' and message.get('type') == 'snapshot':
                    for event in message['data']:
                        active['ready_ms'].setdefault(event['symbol'], received)
                        active['ready_evidence'].setdefault(event['symbol'], 'original_snapshot')
                if feed == 'trades' and message.get('method') == 'subscribe' and message.get('success') is True:
                    result = message.get('result', {})
                    if result.get('channel') == 'trade' and result.get('symbol') in signature['symbols']:
                        active['ready_ms'].setdefault(result['symbol'], received)
                        active['ready_evidence'].setdefault(result['symbol'], 'subscription_acknowledgment')
                    elif not result and message.get('channel') in (None, 'trade'):
                        # The collector intentionally strips result/symbol from
                        # control replies, even on the separate public socket.
                        # Counting replies cannot establish per-symbol readiness.
                        active['redacted_subscription_acks'] += 1
                if feed == 'trades' and message.get('channel') == 'trade':
                    for event in message.get('data', []):
                        symbol = event['symbol']
                        if symbol in signature['symbols']:
                            active['ready_ms'].setdefault(symbol, received)
                            active['ready_evidence'].setdefault(symbol, 'first_observed_trade_conservative_bound')
            elif kind != 'disconnected':
                raise ValueError(f'{capture}:{number}: unknown record kind')
            digest.update(line)
            offset += len(line)
            if kind == 'disconnected':
                active.update(end_ms=received, end_byte=offset, last_record=number)
                active.pop('last_offset_ns')
                active = None
            if number % 1_000_000 == 0:
                print(f'indexed {capture}: {number} records', flush=True)
    if active is not None or not generations:
        raise ValueError(f'{capture}: empty or unclosed capture; preserve and inspect separately')
    for generation in generations:
        missing = set(signature['symbols']) - generation['ready_ms'].keys()
        generation['unknown_readiness_symbols'] = sorted(missing)
        if missing and (feed == 'level3' or not (generation['ready_ms'] or generation['redacted_subscription_acks'])):
            readiness = 'snapshots' if feed == 'level3' else 'successful trade subscriptions'
            raise ValueError(f'{capture}: generation {generation["generation"]} lacks {readiness}: {sorted(missing)}')
    return {'run': str(run), 'capture': str(capture), 'config': str(config), 'feed': feed,
            'sha256': digest.hexdigest(), 'bytes': offset, 'signature': signature,
            'readiness_evidence': 'original_snapshots' if feed == 'level3' else 'per_generation_ack_or_first_trade_bound_or_unknown',
            'config_sha256': sha256(config), 'generations': generations}


def plan(sources):
    sources = sorted(sources, key=lambda source: source.get('session_start_ms', source['generations'][0]['start_ms']))
    starts = [source.get('session_start_ms', source['generations'][0]['start_ms']) for source in sources]
    if len(set(starts)) != len(starts):
        raise ValueError('Ambiguous equal session start times; choose one source explicitly')
    if any(source['signature'] != sources[0]['signature'] for source in sources):
        raise ValueError('Incompatible symbols/depth/L3 endpoint; do not merge these runs')
    selected = []
    for index, source in enumerate(sources):
        next_start = starts[index + 1] if index + 1 < len(starts) else None
        for generation_index, generation in enumerate(source['generations']):
            if next_start is not None and generation['start_ms'] >= next_start:
                continue
            # Natural EOF/disconnect is inclusive for messages in that same ms;
            # handoffs remain exclusive. Do not lose the last millisecond merely
            # because the collector closed immediately after its final message.
            end = generation['end_ms'] + 1
            if generation_index + 1 < len(source['generations']):
                end = min(end, source['generations'][generation_index + 1]['start_ms'])
            if next_start is not None:
                end = min(end, next_start)
            available = {symbol: timestamp for symbol, timestamp in generation['ready_ms'].items()
                         if timestamp < end}
            unknown = sorted(set(source['signature']['symbols']) - available.keys())
            ready = None if unknown else max(available.values())
            if unknown and source['feed'] == 'level3':
                raise ValueError('Handoff before all snapshots are ready; choose different source runs')
            selected.append({'source': source, 'original': generation, 'start_ms': generation['start_ms'],
                             'end_exclusive_ms': end, 'all_symbols_ready_ms': ready,
                             'unknown_readiness_symbols': unknown,
                             'ready_evidence': {symbol: generation['ready_evidence'][symbol] for symbol in available}})
    return selected


def remap_generation(line, generation):
    """Replace only a top-level JSON value, keeping all wire-number tokens intact."""
    text = line.decode('utf-8')
    decoder = json.JSONDecoder(parse_float=str)
    position = text.index('{') + 1
    while True:
        while text[position].isspace() or text[position] == ',':
            position += 1
        key, end = decoder.raw_decode(text, position)
        position = end
        while text[position].isspace():
            position += 1
        if text[position] != ':':
            raise ValueError('Invalid JSON object')
        position += 1
        while text[position].isspace():
            position += 1
        _, end = decoder.raw_decode(text, position)
        if key == 'generation':
            return (text[:position] + str(generation) + text[end:]).encode('utf-8')
        position = end
        while text[position].isspace():
            position += 1
        if text[position] == '}':
            raise ValueError('Missing outer generation')


def value_span(text, key):
    """Find one top-level object value without serializing its nested payload."""
    decoder = json.JSONDecoder(parse_float=str)
    position = text.index('{') + 1
    while True:
        while text[position].isspace() or text[position] == ',':
            position += 1
        name, position = decoder.raw_decode(text, position)
        while text[position].isspace():
            position += 1
        if text[position] != ':':
            raise ValueError('Invalid JSON object')
        position += 1
        while text[position].isspace():
            position += 1
        _, end = decoder.raw_decode(text, position)
        if name == key:
            return position, end
        position = end
        while text[position].isspace():
            position += 1
        if text[position] == '}':
            raise ValueError(f'Missing {key}')


class TradeDeduplicator:
    """Disk-backed IDs; preserve raw tokens even when removing part of a batch."""
    def __init__(self, path):
        self.path = path
        self.database = sqlite3.connect(path)
        self.database.execute('PRAGMA cache_size = -2048')
        self.database.execute('CREATE TABLE seen (symbol TEXT, trade_id TEXT, digest TEXT, generation INTEGER, received_ms INTEGER, PRIMARY KEY(symbol, trade_id)) WITHOUT ROWID')
        self.removed = 0
        self.kept = 0

    def filter(self, line, generation):
        text = line.decode('utf-8')
        received_ms = json.loads(text, parse_float=str)['received_ms']
        start, end = value_span(text, 'message')
        message = text[start:end]
        parsed = json.loads(message, parse_float=str)
        if parsed.get('channel') != 'trade':
            return line
        data_start, data_end = value_span(message, 'data')
        data = message[data_start:data_end]
        decoder = json.JSONDecoder(parse_float=str)
        position = 1
        retained = []
        removed = 0
        while True:
            while data[position].isspace() or data[position] == ',':
                position += 1
            if data[position] == ']':
                break
            trade, finish = decoder.raw_decode(data, position)
            symbol, trade_id = trade['symbol'], trade['trade_id']
            if not isinstance(symbol, str) or not integer(trade_id) or trade_id > 2**64 - 1:
                raise ValueError('Invalid trade symbol/ID')
            canonical = dict(trade)
            for field in ('price', 'qty'):
                value = Decimal(str(trade[field]))
                if not value.is_finite():
                    raise ValueError('Non-finite trade decimal')
                sign, digits, exponent = value.as_tuple()
                digits = list(digits)
                while digits and digits[-1] == 0:
                    digits.pop()
                    exponent += 1
                canonical[field] = [sign if digits else 0, digits, exponent if digits else 0]
            digest = hashlib.sha256(json.dumps(canonical, sort_keys=True).encode()).hexdigest()
            previous = self.database.execute('SELECT digest FROM seen WHERE symbol=? AND trade_id=?',
                                             (symbol, str(trade_id))).fetchone()
            if previous is not None:
                if previous[0] != digest:
                    raise ValueError(f'Conflicting duplicate trade: {symbol} ID {trade_id}')
                removed += 1
            else:
                self.database.execute('INSERT INTO seen VALUES (?, ?, ?, ?, ?)',
                                      (symbol, str(trade_id), digest, generation, received_ms))
                retained.append(data[position:finish])
                self.kept += 1
            position = finish
        self.removed += removed
        if not removed:
            return line
        if not retained:
            return None
        message = message[:data_start] + '[' + ','.join(retained) + ']' + message[data_end:]
        return (text[:start] + message + text[end:]).encode('utf-8')

    def commit(self):
        self.database.commit()

    def storage_bytes(self):
        # Account for dirty database pages before SQLite flushes its page cache.
        pages = self.database.execute('PRAGMA page_count').fetchone()[0]
        page_size = self.database.execute('PRAGMA page_size').fetchone()[0]
        journal_bytes = sum(path.stat().st_size for path in self.path.parent.glob(self.path.name + '-*'))
        return pages * page_size + journal_bytes

    def close(self):
        self.database.close()


def build(runs, output, binary, max_output_bytes, headroom_bytes, feed='level3', sources=None):
    output.mkdir(parents=True, exist_ok=False)
    result = {'schema_version': 1, 'status': 'running', 'accepted': False,
              'policy': 'newer_session_at_connection_boundary_no_fallback',
              'limitations': ['Replay integrity only; no claim of gap-free exchange events or live freshness.',
                              'Each handoff resets the book; snapshots are state, not recovered events.',
                              'Receipt-wall-time selection assumes comparable source clocks.',
                              'Feeds have no assumed atomic cross-feed ordering. No strategy labels/features are produced.'],
              'feed': feed,
              'segments': []}
    deduplicator = None

    def save():
        temporary = output / 'manifest.json.tmp'
        temporary.write_text(json.dumps(result, indent=2) + '\n')
        temporary.replace(output / 'manifest.json')

    save()
    try:
        sources = sources if sources is not None else [index_run(run, feed) for run in runs]
        if len({source['capture'] for source in sources}) != len(sources):
            raise ValueError('Duplicate source capture')
        result['sources'] = sources
        selected = plan(sources)
        result['unavailable_intervals'] = []
        previous_end = selected[0]['start_ms']
        for item in selected:
            result['unavailable_intervals'].append({
                'start_ms': previous_end, 'end_ms': item['all_symbols_ready_ms'],
                'reason': 'connection_gap_and_snapshot_warmup' if feed == 'level3' else 'connection_gap_and_subscription_startup',
                'note': ('Unknown end means archive cannot certify all-symbol readiness; do not assume coverage.'
                         if item['all_symbols_ready_ms'] is None else
                         'Exclude crossing labels; readiness may be a conservative first-trade bound, not exact subscription time.')})
            previous_end = min(item['end_exclusive_ms'], item['original']['end_ms'])
        # Conservative upper bound: selected generations, before overlap trimming.
        estimate = sum(item['original']['end_byte'] - item['original']['start_byte'] + 256
                       for item in selected)
        if estimate > max_output_bytes or estimate + headroom_bytes > shutil.disk_usage(output).free:
            raise ValueError('Insufficient output budget/free disk for conservative estimate; use fewer runs or a larger analysis disk')
        result['binary_sha256'] = sha256(binary)
        config = Path(selected[0]['source']['config'])
        shutil.copyfile(config, output / 'config.toml')
        partial = output / f'{feed}.partial.jsonl'
        if feed == 'trades':
            deduplicator = TradeDeduplicator(output / 'trade-ids.sqlite')
        written = 0
        with partial.open('xb') as target:
            for new_generation, item in enumerate(selected, 1):
                original = item['original']
                segment = {key: item[key] for key in ('start_ms', 'end_exclusive_ms', 'all_symbols_ready_ms')}
                segment.update(source=item['source']['capture'], source_generation=original['generation'],
                               generation=new_generation, output_start_byte=written, records=0,
                               ready_evidence=item['ready_evidence'],
                               unknown_readiness_symbols=item['unknown_readiness_symbols'],
                               warmup_ms=(None if item['all_symbols_ready_ms'] is None else
                                          item['all_symbols_ready_ms'] - item['start_ms']))
                result['segments'].append(segment)
                last_ms = item['start_ms']
                with Path(item['source']['capture']).open('rb') as source:
                    source.seek(original['start_byte'])
                    while source.tell() < original['end_byte']:
                        line = source.readline()
                        row = json.loads(line, parse_float=str)
                        if row['received_ms'] >= item['end_exclusive_ms'] or row['kind'] == 'disconnected':
                            break
                        if deduplicator is not None and row['kind'] == 'message':
                            line = deduplicator.filter(line, new_generation)
                            if line is None:
                                continue
                        line = remap_generation(line, new_generation)
                        index_bytes = 0
                        if deduplicator is not None:
                            if segment['records'] % 1000 == 0:
                                deduplicator.commit()
                            index_bytes = deduplicator.storage_bytes()
                        if written + index_bytes + len(line) + 256 > max_output_bytes:
                            raise ValueError('Output budget reached; partial output retained')
                        if segment['records'] % 10000 == 0 and shutil.disk_usage(output).free < headroom_bytes + len(line) + 256:
                            raise ValueError('Disk headroom reached; partial output retained')
                        target.write(line)
                        written += len(line)
                        segment['records'] += 1
                        last_ms = row['received_ms']
                # Derived lifecycle boundary, never presented as an exchange event.
                boundary = (json.dumps({'kind': 'disconnected', 'generation': new_generation,
                                        'received_ms': min(item['end_exclusive_ms'], original['end_ms'])}) + '\n').encode()
                target.write(boundary)
                written += len(boundary)
                segment.update(records=segment['records'] + 1, output_end_byte=written,
                               last_retained_received_ms=last_ms, synthetic_disconnect=True,
                               disconnect_ms=min(item['end_exclusive_ms'], original['end_ms']))
                print(f'stitched generation {new_generation}: {segment["records"]} records', flush=True)
                save()
        if deduplicator is not None:
            deduplicator.commit()
            result['trade_deduplication'] = {'key': ['Kraken spot', 'symbol', 'trade_id'],
                                           'retained': deduplicator.kept, 'removed': deduplicator.removed,
                                           'index': 'trade-ids.sqlite', 'conflicting_duplicates': 'fail_closed'}
            deduplicator.close()
            deduplicator = None
        # Reject sources that changed during indexing/writing, even if replay passes.
        for source in sources:
            if (sha256(Path(source['capture'])) != source['sha256']
                    or sha256(Path(source['config'])) != source['config_sha256']):
                raise ValueError('Source changed during merge; partial output retained')
        result['output_sha256'] = sha256(partial)
        result['output_bytes'] = written
        with (output / 'replay.json').open('wb') as stdout, (output / 'replay.log').open('wb') as stderr:
            command = [str(binary), '--config', str(output / 'config.toml'), 'replay-l3', str(partial)]
            if feed == 'trades':
                command.append('--trades')
            replay = subprocess.run(command, stdout=stdout, stderr=stderr,
                                    stdin=subprocess.DEVNULL, check=False)
        result['replay_returncode'] = replay.returncode
        if replay.returncode:
            raise ValueError('Strict replay failed; inspect replay.log. Partial output is NOT accepted')
        result['replay_report'] = json.loads((output / 'replay.json').read_text())
        artifact_bytes = sum(path.stat().st_size for path in output.iterdir() if path.is_file())
        # Include the expanded final manifest, not just its last on-disk version.
        projected = (artifact_bytes - (output / 'manifest.json').stat().st_size
                     + len(json.dumps(result, indent=2).encode()) + 4096)
        if projected > max_output_bytes or shutil.disk_usage(output).free < headroom_bytes:
            raise ValueError('Final output/index/report budget or disk headroom exceeded; partial output retained')
        result['artifact_bytes_before_final_manifest'] = artifact_bytes
        partial.rename(output / f'{feed}.jsonl')
        result.update(status='completed', accepted=True)
        save()
        return result
    except BaseException as error:
        result.update(status='failed', accepted=False, error=str(error))
        save()
        raise
    finally:
        if deduplicator is not None:
            deduplicator.close()


def build_both(runs, output, binary, max_output_bytes, headroom_bytes):
    """One shared session schedule/budget, with independent feed lifecycles."""
    output.mkdir(parents=True, exist_ok=False)
    manifest = {'schema_version': 2, 'accepted': False, 'status': 'running', 'feeds': {},
                'policy': 'handoff_at_earliest_connection_of_new_session_no_fallback',
                'max_output_bytes': max_output_bytes, 'headroom_bytes': headroom_bytes,
                'cross_feed_ordering': 'independent; no atomic order assumed'}

    def save():
        temporary = output / 'manifest.json.tmp'
        temporary.write_text(json.dumps(manifest, indent=2) + '\n')
        temporary.replace(output / 'manifest.json')

    save()
    try:
        # Check small trade files before spending minutes indexing L3 captures.
        indexed = {feed: [index_run(run, feed) for run in runs] for feed in ('trades', 'level3')}
        indexed = {feed: indexed[feed] for feed in ('level3', 'trades')}
        handoffs = []
        for index, run in enumerate(runs):
            start = min(indexed[feed][index]['generations'][0]['start_ms'] for feed in indexed)
            for feed in indexed:
                indexed[feed][index]['session_start_ms'] = start
            handoffs.append({'run': str(run), 'start_ms': start})
        manifest['session_handoffs'] = sorted(handoffs, key=lambda item: item['start_ms'])
        # Reserve a conservative extra input-sized allowance for the SQLite ID index.
        estimate = sum(item['original']['end_byte'] - item['original']['start_byte'] + 256
                       for sources in indexed.values() for item in plan(sources))
        estimate += sum(source['bytes'] for source in indexed['trades'])
        if estimate > max_output_bytes or estimate + headroom_bytes > shutil.disk_usage(output).free:
            raise ValueError('Insufficient combined output/index budget or free disk')
        for feed, sources in indexed.items():
            used = sum(path.stat().st_size for path in output.rglob('*') if path.is_file())
            result = build(runs, output / feed, binary, max_output_bytes - used, headroom_bytes,
                           feed=feed, sources=sources)
            manifest['feeds'][feed] = {'accepted': result['accepted'], 'manifest': f'{feed}/manifest.json',
                                       'output_sha256': result['output_sha256']}
            save()
        (output / 'raw').mkdir()
        for feed in indexed:
            # Same filesystem: hard links expose familiar raw/* paths without copies.
            (output / 'raw' / f'{feed}.jsonl').hardlink_to(output / feed / f'{feed}.jsonl')
        shutil.copyfile(output / 'level3/config.toml', output / 'config.toml')
        # raw/* are hard links: charge each inode once, rather than twice.
        files = {path.stat().st_ino: path.stat().st_size for path in output.rglob('*') if path.is_file()}
        if sum(files.values()) + 4096 > max_output_bytes or shutil.disk_usage(output).free < headroom_bytes:
            raise ValueError('Combined output/index/report budget or disk headroom exceeded')
        manifest.update(status='completed', accepted=True)
        save()
        return manifest
    except BaseException as error:
        manifest.update(status='failed', accepted=False, error=str(error))
        save()
        raise


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--run', type=Path, action='append', required=True,
                        help='Saved run folder containing config.toml and raw/{level3,trades}.jsonl; repeat')
    parser.add_argument('--output', type=Path, required=True, help='New output directory')
    parser.add_argument('--binary', type=Path, required=True, help='Built bruit executable (no network collection)')
    parser.add_argument('--feeds', choices=('both', 'level3', 'trades'), default='both')
    parser.add_argument('--max-output-gib', type=float, default=8)
    parser.add_argument('--headroom-gib', type=float, default=1)
    args = parser.parse_args()
    if args.max_output_gib <= 0 or args.headroom_gib <= 0:
        parser.error('Budgets must be positive')
    arguments = ([run.resolve() for run in args.run], args.output.resolve(), args.binary.resolve(),
                 int(args.max_output_gib * 1024**3), int(args.headroom_gib * 1024**3))
    if args.feeds == 'both':
        build_both(*arguments)
    else:
        build(*arguments, feed=args.feeds)
    print(f'Accepted output: {args.output}', flush=True)


if __name__ == '__main__':
    main()
