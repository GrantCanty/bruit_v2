#!/usr/bin/env python3
"""Bounded sparse exchange-time index for one immutable capture.

This indexes bytes, not validated books. Native CRC replay remains mandatory.
It neither stitches sessions nor declares a reconnect gap recovered.
"""
import argparse
from datetime import datetime, timezone
from functools import lru_cache
import hashlib
import json
from pathlib import Path
import re
import subprocess

from shard_io import find_fast_tools, is_zstd_path, open_shard

STAMP = re.compile(r'(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(?:\.(\d{1,9}))?Z\Z')
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


@lru_cache(maxsize=4096)
def whole_second_ns(value):
    instant = datetime.fromisoformat(value).replace(tzinfo=timezone.utc)
    delta = instant - EPOCH
    return (delta.days * 86400 + delta.seconds) * 10**9


def timestamp_ns(value):
    match = STAMP.fullmatch(value)
    if not match:
        raise ValueError(f'Expected UTC RFC3339 timestamp: {value!r}')
    return whole_second_ns(match[1]) + int((match[2] or '').ljust(9, '0'))


def event_times(row, feed):
    """Use message time for L3, individual execution times for trade batches."""
    if row.get('kind') != 'message':
        return []
    message = row['message']
    channel = 'level3' if feed == 'level3' else 'trade'
    if message.get('channel') != channel:
        return []
    return [(event['symbol'], timestamp_ns(event['timestamp']))
            for event in message['data']]


def index_capture(path, feed, block_bytes=8 * 1024**2, max_record_bytes=16 * 1024**2):
    if feed not in ('level3', 'trades') or min(block_bytes, max_record_bytes) <= 0:
        raise ValueError('Invalid feed or size limit')
    fast = find_fast_tools() if max_record_bytes == 16 * 1024**2 else None
    if fast is not None:
        proc = subprocess.run(
            [str(fast), 'index', str(path), '--feed', feed, '--block-bytes', str(block_bytes)],
            capture_output=True,
        )
        if proc.returncode != 0:
            raise ValueError(proc.stderr.decode(errors='replace').strip() or 'l3_fast_tools index failed')
        return json.loads(proc.stdout)
    digest = hashlib.sha256()
    blocks, generations = [], []
    offset = count = 0
    active = None
    last_generation = -1
    block = None
    with open_shard(path) as source:
        while True:
            line = source.readline(max_record_bytes + 1)
            if not line:
                break
            if len(line) > max_record_bytes or not line.endswith(b'\n'):
                raise ValueError('Oversized or unterminated record')
            row = json.loads(line, parse_float=str)
            generation = row.get('generation')
            if type(generation) is not int or generation < 0:
                raise ValueError('Invalid generation')
            if row['kind'] == 'connected':
                if active is not None or generation <= last_generation:
                    raise ValueError('Invalid connection lifecycle')
                active = {'generation': generation, 'start_byte': offset,
                          'first_record': count + 1, 'snapshots': {},
                          'connected_ms': row['received_ms'],
                          'symbol_exchange_bounds': {},
                          'exchange_min_ns': None, 'exchange_max_ns': None}
                generations.append(active)
                last_generation = generation
            elif active is None or generation != active['generation']:
                raise ValueError('Record outside connection generation')
            elif row['kind'] not in ('message', 'disconnected'):
                raise ValueError('Unknown capture record kind')
            if block is None:
                block = {'start_byte': offset, 'first_record': count + 1,
                         'exchange_min_ns': None, 'exchange_max_ns': None,
                         'receipt_min_ms': None, 'receipt_max_ms': None}
            received = row['received_ms']
            if type(received) is not int or received < 0:
                raise ValueError('Invalid receipt time')
            for key, operation in [('receipt_min_ms', min), ('receipt_max_ms', max)]:
                block[key] = received if block[key] is None else operation(block[key], received)
            times = event_times(row, feed)
            for symbol, value in times:
                if feed=='level3' or row.get('message',{}).get('type')=='update':
                    support=active['symbol_exchange_bounds'].setdefault(symbol,
                        {'exchange_min_ns':value,'exchange_max_ns':value,'events':0})
                    support['exchange_min_ns']=min(support['exchange_min_ns'],value)
                    support['exchange_max_ns']=max(support['exchange_max_ns'],value)
                    support['events']+=1
                low, high = block['exchange_min_ns'], block['exchange_max_ns']
                block['exchange_min_ns'] = value if low is None else min(low, value)
                block['exchange_max_ns'] = value if high is None else max(high, value)
                low, high = active['exchange_min_ns'], active['exchange_max_ns']
                active['exchange_min_ns'] = value if low is None else min(low, value)
                active['exchange_max_ns'] = value if high is None else max(high, value)
            message = row.get('message', {})
            if feed == 'level3' and message.get('channel') == 'level3' and message.get('type') == 'snapshot':
                for symbol, value in times:
                    active['snapshots'].setdefault(symbol, []).append(
                        {'byte': offset, 'record': count + 1, 'exchange_ns': value,
                         'received_ms': received})
            digest.update(line)
            offset += len(line)
            count += 1
            if row['kind'] == 'disconnected':
                active['end_byte'] = offset
                active['last_record'] = count
                active['disconnected_ms'] = received
                active = None
            if offset - block['start_byte'] >= block_bytes:
                block.update(end_byte=offset, last_record=count)
                blocks.append(block)
                block = None
    if block is not None:
        block.update(end_byte=offset, last_record=count)
        blocks.append(block)
    if not count or active is not None:
        raise ValueError('Empty or unclosed capture; preserve for separate recovery')
    result = {'schema_version': 1, 'kind': 'single_capture_sparse_index',
              'integrity': 'byte_index_only_not_crc_validated', 'feed': feed,
              'source': str(path), 'sha256': digest.hexdigest(), 'bytes': offset,
              'records': count, 'blocks': blocks, 'generations': generations}
    if is_zstd_path(path):
        file_digest = hashlib.sha256()
        with Path(path).open('rb') as raw_file:
            while chunk := raw_file.read(1024 * 1024):
                file_digest.update(chunk)
        result['uncompressed_bytes'] = offset
        result['uncompressed_sha256'] = result['sha256']
        result['bytes'] = Path(path).stat().st_size
        result['sha256'] = file_digest.hexdigest()
        result['compression'] = 'zstd'
    return result


def select_blocks(catalog, start, end):
    """Candidates only: exact selection still filters individual event times."""
    low, high = timestamp_ns(start), timestamp_ns(end)
    if low >= high:
        raise ValueError('Expected start < end')
    return [block for block in catalog['blocks']
            if block['exchange_min_ns'] is not None
            and block['exchange_min_ns'] < high and block['exchange_max_ns'] >= low]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('capture', type=Path)
    parser.add_argument('--feed', required=True, choices=('level3', 'trades'))
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--block-mib', type=int, default=8)
    args = parser.parse_args()
    result = index_capture(args.capture, args.feed, args.block_mib * 1024**2)
    # Refuse overwrite; a failed write cannot masquerade as an accepted index.
    with args.output.open('x') as output:
        json.dump(result, output, indent=2)
        output.write('\n')


if __name__ == '__main__':
    main()
