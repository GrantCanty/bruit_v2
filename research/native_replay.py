"""Bounded native-validated historical queues, separate from hypothetical fills.

The native executable consumes exact capture bytes. Its per-frame all-depth CRC
checks this Python projection; source SHA-256 and exchange CRC remain separate.
No reduction is labelled an execution or cancellation by this module.
"""
from collections import Counter
from decimal import Decimal
from itertools import groupby
import hashlib
import json
import os
from pathlib import Path
import select
import subprocess
import tempfile
import time
import zlib

from research.execution import decimal

MAX_RECORD = 16*1024**2


class HistoricalBook:
    def __init__(self, max_orders=100_000):
        if type(max_orders) is not int or max_orders <= 0:
            raise ValueError('Positive visible-order budget required')
        self.max_orders = max_orders
        self.orders = {}
        self.symbol = self.generation = None
        self.valid = False

    def projection(self, orders=None):
        orders = self.orders if orders is None else orders
        return [list(row) for row in sorted(orders.values(), key=lambda o: (o[0] != 'buy',
                Decimal(o[2]).copy_negate() if o[0] == 'buy' else Decimal(o[2]), o[5]))]

    def apply(self, frame):
        try:
            return self._apply(frame)
        except Exception:
            self.valid = False
            raise

    def _apply(self, frame):
        if frame.get('schema_version') != 1:
            raise ValueError('Unsupported native frame schema')
        kind = frame['kind']
        if kind in ('connected', 'disconnected'):
            self.orders = {};self.symbol = None;self.valid = False
            self.generation = frame['generation'] if kind == 'connected' else None
            return []
        if kind == 'control':
            return []
        if kind not in ('snapshot', 'update') or frame['generation'] != self.generation:
            raise ValueError('Native frame lifecycle mismatch')
        if kind == 'update' and (not self.valid or frame['symbol'] != self.symbol):
            raise ValueError('Native update needs same-symbol snapshot')
        before = self.orders
        candidate = {} if kind == 'snapshot' else dict(before)
        seen = set()
        for entry in frame['removed']:
            if entry['id'] not in candidate or entry['id'] in seen or entry['reason'] not in ('depth_exit', 'reduction_unknown'):
                raise ValueError('Invalid native removal')
            seen.add(entry['id']);candidate.pop(entry['id'])
        seen.clear()
        for row in frame['upserts']:
            if len(row) != 6:
                raise ValueError('Invalid native order schema')
            side, identity, price, quantity, priority, rank = row
            if (side not in ('buy', 'sell') or not isinstance(identity, str) or not identity
                    or identity in seen or not isinstance(price, str) or not isinstance(quantity, str)
                    or min(decimal(price), decimal(quantity)) <= 0
                    or type(priority) is not int or type(rank) is not int or rank < 0):
                raise ValueError('Invalid native order')
            candidate[identity] = list(row);seen.add(identity)
        if len(candidate) > self.max_orders or len(candidate) != frame['visible_orders']:
            raise ValueError('Native visible-order count/budget mismatch')
        projection = self.projection(candidate)
        levels = {}
        for row in projection:
            key = row[0], Decimal(row[2])
            rank = levels.get(key, 0)
            if rank != row[5]:
                raise ValueError('Noncontiguous native queue ranks')
            levels[key] = rank+1
        bids = [Decimal(o[2]) for o in projection if o[0] == 'buy']
        asks = [Decimal(o[2]) for o in projection if o[0] == 'sell']
        if not bids or not asks or max(bids) >= min(asks):
            raise ValueError('Empty/crossed native state')
        raw = json.dumps(projection, ensure_ascii=False, separators=(',', ':')).encode()
        if zlib.crc32(raw) != frame['state_crc32']:
            raise ValueError('All-depth native projection integrity failure')
        changes = []
        if kind != 'snapshot':
            reasons = {e['id']: e['reason'] for e in frame['removed']}
            edits = Counter(e['id'] for e in frame['edits'])
            for identity in sorted(before.keys() | candidate.keys()):
                old, new = before.get(identity), candidate.get(identity)
                if old != new:
                    changes.append({'id': identity, 'before': old, 'after': new,
                                    'removal_reason': reasons.get(identity),
                                    'multiple_wire_edits': edits[identity] > 1})
        self.orders = candidate;self.symbol = frame['symbol'];self.valid = True
        return changes

    def fingerprint(self):
        return hashlib.sha256(json.dumps(self.projection(), ensure_ascii=False,
                                        separators=(',', ':')).encode()).hexdigest()


def _response(process, buffer, timeout):
    deadline = time.monotonic()+timeout
    while b'\n' not in buffer:
        remaining = deadline-time.monotonic()
        if remaining <= 0 or not select.select([process.stdout], [], [], max(0, remaining))[0]:
            raise TimeoutError('Native frame response timed out')
        block = os.read(process.stdout.fileno(), min(65536, MAX_RECORD+1-len(buffer)))
        if not block:
            raise ValueError('Native validation stopped; partial stream is not accepted')
        buffer += block
        if len(buffer) > MAX_RECORD:
            raise ValueError('Native frame record budget reached')
    line, buffer = buffer.split(b'\n', 1)
    return json.loads(line), buffer


def native_frames(items, binary, depth, *, max_orders=100_000, max_records=1_000_000,
                  max_output_bytes=512*1024**2, response_timeout=30):
    """One segment only; validated_end explicitly permits an open range prefix.

    Consumers must exhaust the iterator and retain the accepted end marker. A
    later failed frame does not turn a partial analysis into an accepted result.
    Raw input is piped; no concatenated source archive is written.
    """
    if (depth not in (10, 100, 1000) or any(type(v) is not int or v <= 0
            for v in (max_orders, max_records, max_output_bytes)) or response_timeout <= 0):
        raise ValueError('Invalid native validation/resource limits')
    command = [str(Path(binary).resolve()), str(depth), str(max_orders), str(max_records), str(max_output_bytes)]
    with tempfile.TemporaryFile() as errors:
        process = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                   stderr=errors, bufsize=0)
        buffer = b'';count = 0;segment = None
        try:
            for item in items:
                if segment is None:
                    segment = item['segment']
                if item['segment'] != segment:
                    raise ValueError('Native pipe requires one independent segment')
                raw = item['raw']
                if not isinstance(raw, bytes) or len(raw) > MAX_RECORD or not raw.endswith(b'\n'):
                    raise ValueError('Invalid/oversized capture record')
                # FileIO writes can be short for pipe-sized records.
                remaining = memoryview(raw)
                while remaining:
                    written = process.stdin.write(remaining)
                    if not written:
                        raise ValueError('Native input pipe closed')
                    remaining = remaining[written:]
                frame, buffer = _response(process, buffer, response_timeout)
                count += 1
                if frame.get('record') != count or frame.get('schema_version') != 1:
                    raise ValueError('Native input/output correspondence failure')
                yield dict(item, native=frame)
            process.stdin.close()
            summary, buffer = _response(process, buffer, response_timeout)
            status = process.wait(timeout=response_timeout)
            if (status or buffer or summary.get('kind') != 'validated_end'
                    or summary.get('records') != count or summary.get('schema_version') != 1):
                raise ValueError('Native stream did not finish validation')
            yield {'segment': segment, 'native': summary, 'role': 'validation_end',
                   'active_data_indices': [], 'warmup_data_indices': [], 'derived_checkpoint': False}
        except (BrokenPipeError, OSError) as error:
            raise ValueError('Native validation pipe failed; partial stream unaccepted') from error
        finally:
            if process.poll() is None:
                process.kill();process.wait()
            process.stdin.close();process.stdout.close()


def validated_history(items, binary, depth, *, symbol, **limits):
    """Yield selected-symbol frames with verified historical state and changes.

    Other symbols still pass native CRC validation. Each segment has an independent
    native pipe/receipt clock. No source handoff is silently joined to prior state.
    """
    for segment, group in groupby(items, key=lambda item: item['segment']):
        book = HistoricalBook(limits.get('max_orders', 100_000))
        for item in native_frames(group, binary, depth, **limits):
            frame = item['native']
            if frame['kind'] == 'validated_end':
                yield item
                continue
            if frame['kind'] in ('connected', 'disconnected', 'control'):
                changes = book.apply(frame)
            elif frame['symbol'] != symbol:
                continue
            else:
                changes = book.apply(frame)
            yield dict(item, changes=changes, state_sha256=book.fingerprint(),
                       historical_orders=book.projection() if frame['kind'] == 'snapshot' else None)
