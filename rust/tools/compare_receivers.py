#!/usr/bin/env python3
"""Compare blocking/Tokio timestamp-only receivers with the normal collect client.
Uses a saved public book capture and a separate loopback replay-server process.
"""
import argparse
import json
import math
from pathlib import Path
import subprocess
import time
from urllib.parse import urlparse

from compare_saved_feed import distribution, run_wait


def timing(reference, observed):
    if len(reference) != len(observed) or not reference:
        raise RuntimeError('timing sample counts differ or are empty')
    signed = [(b - observed[0]) - (a - reference[0]) for a, b in zip(reference, observed, strict=True)]
    median = sorted(signed)[(len(signed) - 1) // 2]
    return {
        'first_frame_anchored_phase_error_abs_ns': distribution(abs(v) for v in signed),
        'median_phase_offset_ns': median,
        # Constant startup/transport offsets are unknown; report both methods.
        # Centering subtracts one constant, with no drift/slope correction.
        'median_centered_phase_error_abs_ns': distribution(abs(v - median) for v in signed),
        'interarrival_error_abs_ns': distribution(abs((observed[i] - observed[i-1]) - (reference[i] - reference[i-1])) for i in range(1, len(reference))) if len(reference) > 1 else None,
        'last_phase_drift_ns': signed[-1],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--capture', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--bin-dir', type=Path, default=Path(__file__).resolve().parents[1] / 'target/release')
    parser.add_argument('--rounds', type=int, default=2)
    parser.add_argument('--busy-poll', action='store_true')
    parser.add_argument('--spin-us', type=int, default=1000)
    args = parser.parse_args()
    if args.rounds < 1 or args.spin_us < 0:
        parser.error('rounds must be positive and spin budget nonnegative')
    source = args.capture.resolve()
    output = args.output.resolve()
    output.mkdir()
    server_bin = str(args.bin_dir.resolve() / 'bruit-feed')
    client_bin = str(args.bin_dir.resolve() / 'bruit')
    summary = json.loads(subprocess.check_output([server_bin, 'inspect', str(source)], text=True))
    if summary['timing_source'] != 'monotonic_ns':
        raise RuntimeError('nanosecond capture timing required')
    reference = [rec['received_offset_ns'] for line in source.open() if (rec := json.loads(line))['kind'] == 'message']
    result = {
        'source_path': str(source), 'source': summary, 'rounds': args.rounds,
        'order': 'minimal/tokio/runtime then runtime/tokio/minimal', 'runs': [],
        'limitations': [
            'Sequential trials replay identical payloads/planned pacing, but actual sender pacing and system load can differ. Per-run sender traces are retained.',
            'Minimal uses blocking Tungstenite; tokio is a timestamp-only sink on a spawned task in a default multithread Tokio runtime, with the live connection/frame-limit/idle-timeout/cancellation-select pattern. The normal client additionally decodes/applies books, records metrics and delivers through a queue. Differences cannot be attributed to book processing alone.',
            'All conditions preallocate receive timestamps and write output only after receiving. The normal client additionally locks its trace vector; neither timestamp-only receiver does.',
            'The timestamp-only receivers do not parse, hash, retain or validate payloads. Complete text-frame counts are checked; CRC/content checks belong to the server and normal client.',
            'Phase is normalized at the first frame; median-centered errors separately remove one constant offset without correcting drift. Neither measures absolute one-way latency.',
        ],
    }
    for round_index in range(args.rounds):
        order = ['minimal', 'tokio', 'runtime'] if round_index % 2 == 0 else ['runtime', 'tokio', 'minimal']
        for receiver in order:
            name = f'round-{round_index+1}-{receiver}'
            ready = output / (name + '-ready.json')
            server_report = output / (name + '-server.json')
            with (output / (name + '-server.log')).open('w') as log:
                command = [server_bin, 'serve', '--capture', str(source), '--listen', '127.0.0.1:0', '--mode', 'saved', '--spin-us', str(args.spin_us), '--timing-trace', '--ready-file', str(ready), '--report', str(server_report)]
                if args.busy_poll:
                    command.append('--busy-poll')
                child = subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT)
                try:
                    deadline = time.monotonic() + 15
                    while not ready.exists() or not ready.stat().st_size:
                        if child.poll() is not None or time.monotonic() > deadline:
                            raise RuntimeError(f'{name} server did not start')
                        time.sleep(.05)
                    info = json.loads(ready.read_text())
                    duration = math.ceil(info['planned_span_ns'] / 1e9) + 2
                    if receiver in ['minimal', 'tokio']:
                        address = urlparse(info['url']).netloc
                        command = [server_bin, 'receive', '--transport', 'tokio' if receiver == 'tokio' else 'blocking', '--address', address, '--symbols', ','.join(summary['symbols']), '--depth', str(summary['depth']), '--messages', str(summary['messages'])]
                    else:
                        config = output / (name + '.toml')
                        config.write_text('symbols = ' + json.dumps(summary['symbols']) + f"\ndepth = {summary['depth']}\nwebsocket_url = " + json.dumps(info['url']) + f"\nmax_event_age_ms = 18446744073709551615\narrival_trace_capacity = {summary['messages']}\n")
                        command = [client_bin, '--config', str(config), 'collect', '--duration-secs', str(duration)]
                    print('running', name, flush=True)
                    client_report = run_wait(command, output, name + '-client', duration + 30)
                    deadline = time.monotonic() + 5
                    while child.poll() is None:
                        if time.monotonic() > deadline:
                            raise RuntimeError(f'{name} server did not stop')
                        time.sleep(.05)
                    if child.returncode:
                        raise RuntimeError(f'{name} server failed')
                    sender = json.loads(server_report.read_text())
                    if receiver in ['minimal', 'tokio']:
                        arrivals = client_report['received_offsets_ns']
                        if client_report['messages_received'] != summary['messages']:
                            raise RuntimeError('minimal receiver message count mismatch')
                        client_metrics = {'messages_received': client_report['messages_received'], 'payload_bytes': client_report['payload_bytes']}
                    else:
                        m = client_report['metrics']
                        if client_report['events'] != summary['book_events'] or any(m[k] for k in ['stale_events', 'queue_overflows', 'reconnects', 'recorded']):
                            raise RuntimeError('normal client rejected/lost events or recorded raw payloads')
                        trace = client_report['arrival_trace']
                        if len({a['generation'] for a in trace}) != 1:
                            raise RuntimeError('normal client reconnected')
                        arrivals = [a['received_offset_ns'] for a in trace]
                        client_metrics = m
                    row = {
                        'name': name, 'receiver': receiver, 'client_metrics': client_metrics,
                        'sender': {k: v for k, v in sender.items() if k != 'send_offsets_ns'},
                        'arrival_vs_saved': timing(reference, arrivals),
                        'arrival_vs_actual_send': timing(sender['send_offsets_ns'], arrivals),
                    }
                    result['runs'].append(row)
                    (output / 'results.json').write_text(json.dumps(result, indent=2) + '\n')
                    print(name, 'sender p99 ns', sender['send_start_lateness']['p99_ns'], 'receive-vs-send centered p99 ns', row['arrival_vs_actual_send']['median_centered_phase_error_abs_ns']['p99'], flush=True)
                finally:
                    if child.poll() is None:
                        child.terminate()
                        child.wait(timeout=5)
    print('results:', output / 'results.json', flush=True)


if __name__ == '__main__':
    main()
