#!/usr/bin/env python3
"""Capture a public minute, replay through the live client, and measure fidelity.
No API credentials, order endpoints, or account simulator are used.
"""
import argparse
import hashlib
import json
import math
import shutil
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


def distribution(values):
    ordered = sorted(values)
    if not ordered:
        raise RuntimeError('missing timing samples')
    return {name: ordered[math.ceil(q * len(ordered)) - 1] for name, q in [('p50', .5), ('p95', .95), ('p99', .99), ('max', 1)]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--bin-dir', type=Path, default=Path(__file__).resolve().parents[1] / 'target/release')
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--seconds', type=int, default=60)
    parser.add_argument('--symbols', default='BTC/USD,ETH/USD')
    parser.add_argument('--depth', type=int, default=10)
    parser.add_argument('--spin-us', type=int, default=1000)
    parser.add_argument('--busy-poll', action='store_true', help='keep one replay thread busy to avoid timer wake-up delay')
    parser.add_argument('--capture', type=Path, help='reuse an existing capture instead of connecting to Kraken')
    parser.add_argument('--max-send-lateness-us', type=int, default=100)
    parser.add_argument('--max-arrival-error-us', type=int, default=100)
    args = parser.parse_args()
    if args.seconds <= 0 or min(args.spin_us, args.max_send_lateness_us, args.max_arrival_error_us) < 0:
        parser.error('duration must be positive; spin and timing budgets must be nonnegative')
    output = args.output.resolve()
    output.mkdir()  # Evidence is never overwritten.
    client = str(args.bin_dir.resolve() / 'bruit')
    server = str(args.bin_dir.resolve() / 'bruit-feed')
    symbols = args.symbols.split(',')
    config = output / 'live.toml'
    config.write_text('symbols = ' + json.dumps(symbols) + f'\ndepth = {args.depth}\n')
    source = output / 'live.jsonl'
    live = None
    if args.capture:
        shutil.copyfile(args.capture, source)
    else:
        print('capturing live public feed', flush=True)
        live = run_wait([client, '--config', str(config), 'collect', '--duration-secs', str(args.seconds), '--record', str(source)], output, 'live-client', args.seconds + 30)
    summary = json.loads(subprocess.check_output([server, 'inspect', str(source)], text=True))
    if summary['timing_source'] != 'monotonic_ns':
        raise RuntimeError('timing experiment requires monotonic nanosecond capture offsets')
    # The source capture defines the subscription when replaying an existing file.
    config.write_text('symbols = ' + json.dumps(summary['symbols']) + f"\ndepth = {summary['depth']}\n")
    results = {
        'source': summary, 'live': live,
        'source_delivery_counts_match_capture': None if live is None else live['events'] + live['metrics']['stale_events'] == summary['book_events'],
        'timing_budgets_us': {'send_lateness_p99': args.max_send_lateness_us, 'arrival_phase_error_p99': args.max_arrival_error_us},
        'replays': [],
    }
    reference_offsets = [rec['received_offset_ns'] for line in source.open() if (rec := json.loads(line))['kind'] == 'message']
    normalized_arrivals = []
    for recording in [True, False]:
        name = 'replay-recording' if recording else 'replay-no-recording'
        ready = output / (name + '-ready.json')
        server_report = output / (name + '-server.json')
        stdout = (output / (name + '-server.log')).open('w')
        server_args = [server, 'serve', '--capture', str(source), '--listen', '127.0.0.1:0', '--mode', 'saved', '--spin-us', str(args.spin_us), '--timing-trace', '--ready-file', str(ready), '--report', str(server_report)]
        if args.busy_poll:
            server_args.append('--busy-poll')
        child = subprocess.Popen(server_args, stdout=stdout, stderr=subprocess.STDOUT)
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
            replay_config.write_text(config.read_text() + 'websocket_url = ' + json.dumps(ready_data['url']) + '\nmax_event_age_ms = 18446744073709551615\n' + f"arrival_trace_capacity = {summary['messages']}\n")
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
            sender = json.loads(server_report.read_text())
            row = {'client_recording': recording, 'client': report, 'server': sender, 'send_timing_budget_met': sender['send_start_lateness']['p99_ns'] <= args.max_send_lateness_us * 1000}
            arrivals = report.get('arrival_trace', [])
            if len(arrivals) != summary['messages'] or len({a['generation'] for a in arrivals}) != 1:
                raise RuntimeError('incomplete or reconnected arrival trace')
            offsets = [a['received_offset_ns'] for a in arrivals]
            normalized = [a - offsets[0] for a in offsets]
            normalized_arrivals.append(normalized)
            row['arrival_phase_error_abs_ns'] = distribution(abs(a - (b - reference_offsets[0])) for a, b in zip(normalized, reference_offsets, strict=True))
            row['arrival_timing_budget_met'] = row['arrival_phase_error_abs_ns']['p99'] <= args.max_arrival_error_us * 1000
            # Both clocks are anchored to their first frame; this measures
            # phase variation after send-start, not one-way network latency.
            sends = sender['send_offsets_ns']
            row['send_to_receive_phase_error_abs_ns'] = distribution(abs(recv - (sent - sends[0])) for recv, sent in zip(normalized, sends, strict=True))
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
        'Replay targets application-observed receive-time gaps; those already include receiver scheduling. Exchange send times, TCP/TLS fragmentation and remote server internals are not reconstructed.',
        'Scheduling accuracy is measured, not assumed. Zero payload errors does not imply zero timing error.',
        'When captured live, live and first replay both record; the second replay disables client recording on the same saved input. Unequal observed pacing prevents a clean recorder-cost conclusion.',
        'Both replay conditions use the same bounded, preallocated in-memory timestamp trace. Its allocation and final JSON output occur outside the measurement window; per-frame trace overhead is present in both conditions. No-recording payload identity is checked by counts/book CRCs rather than a raw-payload hash.',
        'One run per condition on a shared development machine is a baseline, not a production latency guarantee.'
    ]
    results['recording_pair_arrival_phase_difference_abs_ns'] = distribution(abs(a-b) for a,b in zip(*normalized_arrivals, strict=True))
    results['timing_validated_for_comparison'] = all(row['send_timing_budget_met'] and row['arrival_timing_budget_met'] for row in results['replays']) and results['recording_pair_arrival_phase_difference_abs_ns']['p99'] <= args.max_arrival_error_us * 1000
    results['recorder_comparison_timing_accepted'] = results['timing_validated_for_comparison']
    (output / 'results.json').write_text(json.dumps(results, indent=2) + '\n')
    print('results:', output / 'results.json', flush=True)
    if not results['timing_validated_for_comparison']:
        raise SystemExit('Timing fidelity budget exceeded; evidence saved. Do not treat this trial as a precise latency comparison.')


if __name__ == '__main__':
    main()
