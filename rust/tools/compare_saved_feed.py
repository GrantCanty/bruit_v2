#!/usr/bin/env python3
"""Capture a public minute, replay through the live client, and measure fidelity.
No API credentials, order endpoints, or account simulator are used.
"""
import argparse
import hashlib
import json
import math
from pathlib import Path
import subprocess
import time


def run_wait(args, output, stem, timeout):
    with (output / (stem + '.json')).open('w') as stdout, (output / (stem + '.log')).open('w') as stderr:
        child = subprocess.Popen(args, stdout=stdout, stderr=stderr)
        deadline = time.monotonic() + timeout
        try:
            while child.poll() is None:
                if time.monotonic() > deadline:
                    raise RuntimeError(f'{stem} timed out')
                time.sleep(0.1)
            if child.returncode:
                raise RuntimeError(f'{stem} failed: ' + (output / (stem + '.log')).read_text())
        finally:
            if child.poll() is None:
                child.terminate()
                child.wait(timeout=5)
    return json.loads((output / (stem + '.json')).read_text())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--bin-dir', type=Path, default=Path(__file__).resolve().parents[1] / 'target/release')
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--seconds', type=int, default=60)
    parser.add_argument('--symbols', default='BTC/USD,ETH/USD')
    parser.add_argument('--depth', type=int, default=10)
    parser.add_argument('--spin-us', type=int, default=0)
    args = parser.parse_args()
    if args.seconds <= 0 or args.spin_us < 0:
        parser.error('duration must be positive and spin budget nonnegative')
    output = args.output.resolve()
    output.mkdir()  # Evidence is never overwritten.
    client = str(args.bin_dir.resolve() / 'bruit')
    server = str(args.bin_dir.resolve() / 'bruit-feed')
    symbols = args.symbols.split(',')
    config = output / 'live.toml'
    config.write_text('symbols = ' + json.dumps(symbols) + f'\ndepth = {args.depth}\n')
    source = output / 'live.jsonl'
    print('capturing live public feed', flush=True)
    live = run_wait([client, '--config', str(config), 'collect', '--duration-secs', str(args.seconds), '--record', str(source)], output, 'live-client', args.seconds + 30)
    summary = json.loads(subprocess.check_output([server, 'inspect', str(source)], text=True))
    if summary['timing_source'] != 'monotonic_ns':
        raise RuntimeError('new experiment requires monotonic nanosecond capture offsets')
    results = {'source': summary, 'live': live, 'source_delivery_counts_match_capture': live['events'] == summary['book_events'], 'replays': []}
    for recording in [True, False]:
        name = 'replay-recording' if recording else 'replay-no-recording'
        ready = output / (name + '-ready.json')
        server_report = output / (name + '-server.json')
        stdout = (output / (name + '-server.log')).open('w')
        child = subprocess.Popen([server, 'serve', '--capture', str(source), '--listen', '127.0.0.1:0', '--mode', 'saved', '--spin-us', str(args.spin_us), '--ready-file', str(ready), '--report', str(server_report)], stdout=stdout, stderr=subprocess.STDOUT)
        try:
            deadline = time.monotonic() + 15
            while not ready.exists() or not ready.stat().st_size:
                if child.poll() is not None or time.monotonic() > deadline:
                    raise RuntimeError('replay server did not become ready')
                time.sleep(0.05)
            ready_data = json.loads(ready.read_text())
            replay_config = output / (name + '.toml')
            # Original exchange timestamps stay byte-for-byte unchanged. Only this
            # loopback collect-mode config permits historical exchange timestamps.
            replay_config.write_text(config.read_text() + 'websocket_url = ' + json.dumps(ready_data['url']) + '\nmax_event_age_ms = 86400000\n')
            duration = math.ceil(ready_data['planned_span_ns'] / 1e9) + 2
            command = [client, '--config', str(replay_config), 'collect', '--duration-secs', str(duration)]
            observed = output / (name + '.jsonl')
            if recording:
                command += ['--record', str(observed)]
            print('running', name, 'through the live socket/decoder/channel path', flush=True)
            report = run_wait(command, output, name + '-client', duration + 30)
            if report['events'] != summary['book_events'] or report['metrics']['stale_events'] or report['metrics']['queue_overflows'] or report['metrics']['reconnects']:
                raise RuntimeError('replay client lost or rejected book events')
            deadline = time.monotonic() + 5
            while child.poll() is None:
                if time.monotonic() > deadline:
                    raise RuntimeError('replayer failed to close')
                time.sleep(0.05)
            stdout.close()
            if child.returncode:
                raise RuntimeError('replayer failed: ' + (output / (name + '-server.log')).read_text())
            row = {'client_recording': recording, 'client': report, 'server': json.loads(server_report.read_text())}
            if recording:
                fidelity = json.loads(subprocess.check_output([server, 'compare', str(source), str(observed)], text=True))
                row['fidelity'] = fidelity
                (output / 'fidelity.json').write_text(json.dumps(fidelity, indent=2) + '\n')
                print('payload identity:', fidelity['payloads_and_order_match'], 'arrival phase error p99 ns:', fidelity['arrival_phase_error_abs']['p99_ns'], flush=True)
            results['replays'].append(row)
            (output / 'results.json').write_text(json.dumps(results, indent=2) + '\n')
        finally:
            if child.poll() is None:
                child.terminate()
                child.wait(timeout=5)
            stdout.close()
    results['capture_sha256'] = hashlib.sha256(source.read_bytes()).hexdigest()
    results['limitations'] = [
        'Replay preserves application text payloads, ordering and recorded receive-time gaps; TCP/TLS fragmentation and remote server internals are not reproduced.',
        'Scheduling accuracy is measured, not assumed. Zero payload errors does not imply zero timing error.',
        'Live and first replay both record; the second replay disables client recording to estimate its overhead on the same saved input.',
        'Arrival timing cannot be checked in the no-recording replay. Counters and book checksums are still verified.',
        'One run per condition on a shared development machine is a baseline, not a production latency guarantee.'
    ]
    (output / 'results.json').write_text(json.dumps(results, indent=2) + '\n')
    print('results:', output / 'results.json', flush=True)


if __name__ == '__main__':
    main()
