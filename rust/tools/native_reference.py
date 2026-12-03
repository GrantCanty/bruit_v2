"""Compare replay with the repeatability of two independent native connections.
Payload matching uses exact JSON tokens. Phase removes one constant per symbol;
no drift fitting, event removal by latency, or tail trimming is performed.
"""
import collections
from contextlib import ExitStack
import hashlib
import json
from pathlib import Path
import statistics
import subprocess
import time


def run_pair(commands, output, stems, timeout):
    children = []
    with ExitStack() as stack:
        try:
            for command, stem in zip(commands, stems, strict=True):
                stdout = stack.enter_context((output / (stem + '.json')).open('w'))
                stderr = stack.enter_context((output / (stem + '.log')).open('w'))
                children.append(subprocess.Popen(command, stdout=stdout, stderr=stderr))
            deadline = time.monotonic() + timeout
            while any(child.poll() is None for child in children):
                if time.monotonic() > deadline:
                    raise RuntimeError('native pair timed out')
                time.sleep(.1)
            for child, stem in zip(children, stems, strict=True):
                if child.returncode:
                    raise RuntimeError(f'{stem} failed: ' + (output / (stem + '.log')).read_text())
        finally:
            for child in children:
                if child.poll() is None:
                    child.terminate()
                    child.wait(timeout=5)
    # Parse only after both clients stop: analysis never competes with capture.
    return [json.loads((output / (stem + '.json')).read_text()) for stem in stems]


def book_timeline(path):
    decoder = json.JSONDecoder()
    result = []
    frame_index = 0
    with Path(path).open() as stream:
        for line in stream:
            record = json.loads(line)
            if record['kind'] != 'message':
                continue
            index = frame_index
            frame_index += 1
            if record['message'].get('channel') != 'book':
                continue
            start = line.index('"message":') + len('"message":')
            while line[start].isspace():
                start += 1
            _, end = decoder.raw_decode(line, start)
            digest = hashlib.sha256(line[start:end].encode()).hexdigest()
            result.append({'payload_sha256': digest, 'frame_index': index,
                           'offset_ns': record['received_offset_ns'],
                           'symbol': record['message']['data'][0]['symbol']})
    return result


def timing(reference, observed, distribution):
    if len(reference) != len(observed) or len(reference) < 2:
        raise RuntimeError('insufficient matched timing samples')
    if any(b < a for a, b in zip(observed, observed[1:])):
        raise RuntimeError('native matched updates changed per-symbol order')
    phase = [b - a for a, b in zip(reference, observed, strict=True)]
    median = statistics.median(phase)
    return {
        'median_centered_phase_abs_ns': distribution(abs(value - median) for value in phase),
        'first_match_phase_abs_ns': distribution(abs(value - phase[0]) for value in phase),
        'interarrival_error_abs_ns': distribution(abs((observed[i] - observed[i-1]) - (reference[i] - reference[i-1])) for i in range(1, len(reference))),
    }


class NativeReference:
    def __init__(self, source, control, distribution, minimum_coverage=.9):
        self.distribution = distribution
        source_events, control_events = book_timeline(source), book_timeline(control)
        source_counts = collections.Counter(event['payload_sha256'] for event in source_events)
        control_counts = collections.Counter(event['payload_sha256'] for event in control_events)
        unique_control = {event['payload_sha256']: event for event in control_events if control_counts[event['payload_sha256']] == 1}
        self.pairs = collections.defaultdict(list)
        for event in source_events:
            digest = event['payload_sha256']
            if source_counts[digest] == 1 and digest in unique_control:
                self.pairs[event['symbol']].append((event, unique_control[digest]))
        symbols = sorted({event['symbol'] for event in source_events})
        if set(symbols) != set(self.pairs):
            raise RuntimeError('native control has no matching data for a source symbol')
        self.summary = {'minimum_payload_coverage': minimum_coverage, 'per_symbol': {}}
        for symbol in symbols:
            pairs = self.pairs[symbol]
            source_count = sum(event['symbol'] == symbol for event in source_events)
            control_count = sum(event['symbol'] == symbol for event in control_events)
            coverage = [len(pairs) / source_count, len(pairs) / control_count]
            if min(coverage) < minimum_coverage or len(pairs) < 2:
                raise RuntimeError(f'insufficient exact native payload overlap for {symbol}: {coverage}')
            self.summary['per_symbol'][symbol] = {
                'reference_book_events': source_count, 'control_book_events': control_count,
                'matched_unique_payloads': len(pairs), 'coverage': coverage,
                'timing': timing([a['offset_ns'] for a, b in pairs], [b['offset_ns'] for a, b in pairs], distribution),
            }

    def compare(self, arrivals, absolute_tolerance_ns=25_000):
        checks = {}
        per_symbol = {}
        for symbol, pairs in self.pairs.items():
            observed = [arrivals[a['frame_index']]['received_offset_ns'] for a, b in pairs]
            replay = timing([a['offset_ns'] for a, b in pairs], observed, self.distribution)
            native = self.summary['per_symbol'][symbol]['timing']
            per_symbol[symbol] = replay
            for metric in ('median_centered_phase_abs_ns', 'interarrival_error_abs_ns'):
                for quantile in ('p50', 'p95', 'p99'):
                    baseline = native[metric][quantile]
                    value = replay[metric][quantile]
                    checks[f'{symbol}/{metric}/{quantile}'] = {
                        'native_ns': baseline, 'replay_ns': value,
                        'limit_ns': baseline + absolute_tolerance_ns,
                        'accepted': value <= baseline + absolute_tolerance_ns,
                    }
        return {'per_symbol': per_symbol, 'checks': checks,
                'accepted': all(check['accepted'] for check in checks.values())}
