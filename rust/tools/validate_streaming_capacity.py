#!/usr/bin/env python3
"""Finite loopback capacity matrix, independent of exchange/network latency.

Every rate/recording condition retains failures. Input captures must contain
valid snapshots and updates. This is a finite workload check, not a steady-state
capacity guarantee. No credentials or order endpoints are used.
"""
import argparse
import json
import math
import re
import subprocess
import time
from pathlib import Path

from compare_saved_feed import run_wait
from validate_depth100_recording import inventory


def repeat_capture(source, destination, repeats):
    """Repeat exact wire payloads, with synthetic monotonic envelope clocks."""
    decoder = json.JSONDecoder()
    payloads = []
    with source.open() as stream:
        for line in stream:
            if json.loads(line)['kind'] == 'message':
                match = re.search(r'"message"\s*:\s*', line)
                if match is None:
                    raise ValueError('capture message missing wire payload')
                _, end = decoder.raw_decode(line, match.end())
                payloads.append(line[match.end():end])
    with destination.open('x') as output:
        output.write('{"kind":"connected","generation":1,"received_ms":1}\n')
        index = 0
        for _ in range(repeats):
            for payload in payloads:
                output.write('{"kind":"message","generation":1,"received_ms":' + str(index + 2)
                             + ',"received_offset_ns":' + str(index * 1_000_000) + ',"message":' + payload + '}\n')
                index += 1
        output.write('{"kind":"disconnected","generation":1,"received_ms":' + str(index + 2) + '}\n')


def trial(binary, root, source, summary, rate, recording, round_index, pace='fixed', burst_size=500):
    name = f'{source.stem}-{rate}-{int(recording)}-{round_index}'
    ready = root / (name + '-ready.json')
    sender_report = root / (name + '-server.json')
    command = [str(binary / 'bruit-feed'), 'serve', '--capture', str(source), '--listen', '127.0.0.1:0',
               '--mode', pace, '--interval-us', str(math.ceil(1_000_000 / rate)),
               '--burst-size', str(burst_size), '--burst-gap-ms', str(max(1, math.ceil(burst_size * 1000 / rate))),
               '--spin-us', '0', '--ready-file', str(ready), '--report', str(sender_report)]
    row = {'source': str(source), 'pace': pace, 'burst_size': burst_size if pace == 'burst' else None,
           'rate_requested_frames_per_second': rate, 'recording': recording,
           'round': round_index, 'accepted': False, 'server_command': command}
    with (root / (name + '-server.log')).open('w') as log:
        server = subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT)
        try:
            deadline = time.monotonic() + 30
            while not ready.exists() or ready.stat().st_size == 0:
                if server.poll() is not None or time.monotonic() > deadline:
                    raise RuntimeError('server did not become ready')
                time.sleep(.05)
            setup = json.loads(ready.read_text())
            config = root / (name + '.toml')
            config.write_text('symbols = ' + json.dumps(summary['symbols']) + '\ndepth = ' + str(summary['depth'])
                              + '\nwebsocket_url = ' + json.dumps(setup['url'])
                              + '\nmax_event_age_ms = 18446744073709551615\n')
            seconds = math.ceil(setup['planned_span_ns'] / 1e9) + 2
            client = [str(binary / 'bruit'), '--config', str(config), 'collect', '--duration-secs', str(seconds)]
            observed = root / (name + '.jsonl')
            if recording:
                client += ['--record', str(observed)]
            row['client'] = run_wait(client, root, name + '-client', seconds + 30)
            server.wait(timeout=10)
            if server.returncode:
                raise RuntimeError('server returned failure')
            sender = json.loads(sender_report.read_text())
            row['server'] = sender
            metrics = row['client']['metrics']
            checks = {'book_count': row['client']['events'] == summary['book_events'],
                      'message_count': metrics['messages'] == summary['messages'],
                      'no_reconnects': metrics['reconnects'] == 0,
                      'no_overflows': metrics['queue_overflows'] == 0,
                      'no_stale_events': metrics['stale_events'] == 0,
                      'no_shutdown_discards': metrics['shutdown_events'] == 0}
            if recording:
                comparison = json.loads(subprocess.check_output([str(binary / 'bruit-feed'), 'compare', str(source), str(observed)], text=True))
                row['fidelity'] = comparison
                # The comparison tool exits nonzero for content mismatch.
                contents = inventory(observed)
                row['recording_inventory'] = contents
                checks['record_count'] = contents['records'] == metrics['recorded']
            span = sender['elapsed_send_ns'] / 1e9
            row['achieved_sender_frames_per_second'] = summary['messages'] / span if span > 0 else None
            row['checks'] = checks
            row['accepted'] = all(checks.values())
        except (RuntimeError, subprocess.SubprocessError, OSError) as error:
            row['error'] = str(error)
        finally:
            if server.poll() is None:
                server.terminate()
                try:
                    server.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    server.kill()
                    server.wait()
    return row


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--captures', type=Path, nargs='+', required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--bin-dir', type=Path, default=Path(__file__).resolve().parents[1] / 'target/release')
    parser.add_argument('--rates', type=int, nargs='+', default=[1000, 10000, 50000])
    parser.add_argument('--rounds', type=int, default=2)
    parser.add_argument('--repeat-capture', type=int, default=1, help='repeat wire payloads with synthetic monotonic envelope clocks')
    parser.add_argument('--pace', choices=['fixed', 'burst'], default='fixed')
    parser.add_argument('--burst-size', type=int, default=500)
    args = parser.parse_args()
    if args.rounds < 1 or args.repeat_capture < 1 or args.burst_size < 1 or any(rate < 1 or rate > 1_000_000 for rate in args.rates):
        parser.error('positive rounds and rates 1..1000000 required')
    if len({p.stem for p in args.captures}) != len(args.captures):
        parser.error('capture stems must be unique')
    root = args.output.resolve()
    root.mkdir()
    binary = args.bin_dir.resolve()
    report = {'status': 'running', 'trials': [], 'sources': [],
              'limitations': ['Finite original-payload loopback trials, not a sustained capacity guarantee or live latency comparison.',
                              'Historical exchange ages are permitted only for this loopback collector.',
                              'Configured rate is not proof of achieved rate; actual send duration and lateness remain reported.',
                              'Rates share one development host with other validation work.']}
    for source in args.captures:
        source = source.resolve()
        original_inventory = inventory(source)
        original_source = str(source)
        if args.repeat_capture > 1:
            extended = root / ('repeat-' + source.name)
            repeat_capture(source, extended, args.repeat_capture)
            source = extended
        summary = json.loads(subprocess.check_output([str(binary / 'bruit-feed'), 'inspect', str(source)], text=True))
        report['sources'].append(dict(path=str(source), summary=summary, inventory=inventory(source),
                                      original_source=original_source, original_inventory=original_inventory,
                                      repeats=args.repeat_capture, synthetic_envelope_clocks=args.repeat_capture > 1))
        for rate in args.rates:
            for round_index in range(args.rounds):
                for recording in ([False, True] if round_index % 2 == 0 else [True, False]):
                    row = trial(binary, root, source, summary, rate, recording, round_index + 1, args.pace, args.burst_size)
                    report['trials'].append(row)
                    (root / 'results.json').write_text(json.dumps(report, indent=2) + '\n')
                    print(source.stem, rate, 'recording', recording, 'accepted', row['accepted'], flush=True)
    report['status'] = 'passed' if all(row['accepted'] for row in report['trials']) else 'failed'
    (root / 'results.json').write_text(json.dumps(report, indent=2) + '\n')
    if report['status'] != 'passed':
        raise SystemExit('Capacity conditions failed; see retained evidence')


if __name__ == '__main__':
    main()
