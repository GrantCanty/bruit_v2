#!/usr/bin/env python3
"""Offline L3 replay of every recorded generation through bounded named pipes.

Original capture bytes are never rewritten. Each generation is an independent
replay with checksum verification unchanged; a failed child cannot prevent later
generations from being examined. Requires a local Unix filesystem for FIFOs.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import time


def replay_generations(binary, config, capture, output):
    output.mkdir(parents=True, exist_ok=False)
    rows = []
    state = None
    previous_generation = 0
    summary = {'status': 'running', 'capture': str(capture),
               'binary_sha256': hashlib.sha256(binary.read_bytes()).hexdigest(),
               'config_sha256': hashlib.sha256(config.read_bytes()).hexdigest(),
               'generations': rows,
               'limitations': ['Offline book integrity only; not live freshness or continuity acceptance.',
                               'Each failed generation stops at its first replay error; later generations still run.',
                               'Transport causes cannot be reconstructed from book data alone.']}

    def save():
        temporary = output / 'results.json.tmp'
        temporary.write_text(json.dumps(summary, indent=2) + '\n')
        temporary.replace(output / 'results.json')

    def finish():
        nonlocal state
        if state is None:
            return
        if state['writer'] is not None:
            try:
                state['writer'].close()
            except BrokenPipeError:
                pass
        try:
            code = state['child'].wait(timeout=60)
        except subprocess.TimeoutExpired:
            state['child'].kill()
            code = state['child'].wait()
        state['stdout'].close()
        state['stderr'].close()
        state['fifo'].unlink()
        row = state['row']
        row['returncode'] = code
        row['sha256'] = state['hash'].hexdigest()
        row['accepted'] = code == 0 and row['closed']
        if code == 0:
            row['report'] = json.loads((output / row['report_file']).read_text())
        else:
            with (output / row['log_file']).open('rb') as log:
                log.seek(0, os.SEEK_END)
                log.seek(max(0, log.tell() - 8000))
                row['error_tail'] = log.read().decode(errors='replace')
        print('generation', row['generation'], 'PASS' if row['accepted'] else 'FAIL',
              'records', row['records'], row.get('error_tail', '').strip(), flush=True)
        state = None
        save()

    save()
    try:
        with capture.open('rb') as source:
            for record_number, line in enumerate(source, 1):
                # Numeric order fields are not reserialized or converted to float.
                envelope = json.loads(line, parse_float=str)
                generation = envelope.get('generation')
                if not isinstance(generation, int) or isinstance(generation, bool):
                    raise ValueError(f'Invalid generation at original record {record_number}')
                if state is None or generation != state['row']['generation']:
                    finish()
                    if generation <= previous_generation:
                        raise ValueError(f'Non-increasing generation at record {record_number}')
                    previous_generation = generation
                    name = f'generation-{generation}'
                    fifo = output / (name + '.fifo')
                    os.mkfifo(fifo, 0o600)
                    stdout = (output / (name + '.json')).open('wb')
                    stderr = (output / (name + '.log')).open('wb')
                    row = {'generation': generation, 'first_record': record_number,
                           'records': 0, 'bytes': 0, 'closed': False,
                           'report_file': name + '.json', 'log_file': name + '.log'}
                    rows.append(row)
                    child = subprocess.Popen([str(binary), '--config', str(config),
                                              'replay-l3', str(fifo)],
                                             stdin=subprocess.DEVNULL, stdout=stdout, stderr=stderr)
                    state = {'child': child, 'writer': None, 'stdout': stdout,
                             'stderr': stderr, 'fifo': fifo, 'row': row,
                             'hash': hashlib.sha256()}
                    deadline = time.monotonic() + 30
                    while child.poll() is None:
                        try:
                            fd = os.open(fifo, os.O_WRONLY | os.O_NONBLOCK)
                            os.set_blocking(fd, True)
                            state['writer'] = os.fdopen(fd, 'wb', buffering=0)
                            break
                        except OSError as error:
                            import errno
                            if error.errno != errno.ENXIO:
                                raise
                            if time.monotonic() >= deadline:
                                raise TimeoutError('Replay did not open its input pipe')
                            time.sleep(0.02)
                row = state['row']
                row['records'] += 1
                row['bytes'] += len(line)
                row['last_record'] = record_number
                row['closed'] = envelope.get('kind') == 'disconnected'
                state['hash'].update(line)
                if state['writer'] is not None:
                    try:
                        # Unbuffered file writes can be short; send every byte.
                        remaining = memoryview(line)
                        while remaining:
                            sent = state['writer'].write(remaining)
                            if not sent:
                                raise BrokenPipeError('Replay input closed')
                            remaining = remaining[sent:]
                    except BrokenPipeError:
                        state['writer'].close()
                        state['writer'] = None
                if record_number % 1_000_000 == 0:
                    print('scanned records', record_number, 'generation', generation, flush=True)
        finish()
        summary['status'] = 'completed'
        summary['accepted'] = bool(rows) and all(row['accepted'] for row in rows)
        summary['passed'] = sum(row['accepted'] for row in rows)
        summary['failed'] = len(rows) - summary['passed']
        save()
        return summary
    except BaseException as error:
        if state is not None:
            state['child'].kill()
            finish()
        summary['status'] = 'interrupted' if isinstance(error, KeyboardInterrupt) else 'failed'
        summary['error'] = str(error)
        summary['accepted'] = False
        save()
        raise


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', type=Path, required=True)
    parser.add_argument('--config', type=Path, required=True)
    parser.add_argument('--capture', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    result = replay_generations(*(getattr(args, name).resolve()
                                  for name in ['binary', 'config', 'capture', 'output']))
    print('summary:', args.output / 'results.json', flush=True)
    raise SystemExit(0 if result['accepted'] else 1)


if __name__ == '__main__':
    main()
