#!/usr/bin/env python3
"""Capture a public minute, replay through the live client, and measure fidelity.
No API credentials, order endpoints, or account simulator are used.
"""
import argparse
import hashlib
import json
import math
import shutil
import statistics
import socket
from pathlib import Path
import subprocess
import time

from native_reference import NativeReference, run_pair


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


def stage_summary(report):
    samples = report.get('stage_trace', [])
    expected = report['events'] + report['metrics']['stale_events']
    if not expected or len(samples) != expected or len({(s['generation'], s['sequence']) for s in samples}) != expected or len({s['frame_id'] for s in samples}) != expected:
        raise RuntimeError('missing or duplicate book stage samples')
    return {key: distribution(s[key] for s in samples) for key in [
        'preparation_ns', 'decode_ns', 'book_view_ns', 'publish_preparation_ns', 'handoff_ns', 'total_ns']}


def phase_summary(observed, reference):
    errors = [a - (b - reference[0]) for a, b in zip(observed, reference, strict=True)]
    center = statistics.median(errors)
    return {'first_frame_abs_ns': distribution(abs(e) for e in errors),
            'median_centered_abs_ns': distribution(abs(e - center) for e in errors),
            'interarrival_abs_ns': distribution(abs((observed[i] - observed[i-1]) - (reference[i] - reference[i-1])) for i in range(1, len(observed)))}


def compact_report(report):
    return {k: v for k, v in report.items() if k not in ('stage_trace', 'arrival_trace')}


def stage_comparison(live, replay, relative, absolute_ns):
    checks = {}
    # Descriptive acceptance budgets, not a statistical equivalence test.
    for stage in live:
        for quantile in ('p50', 'p95', 'p99'):
            baseline = live[stage][quantile]
            difference = abs(replay[stage][quantile] - baseline)
            absolute_limit = min(absolute_ns, {'p50': 5_000, 'p95': 10_000}.get(quantile, absolute_ns))
            tolerance = max(absolute_limit, baseline * relative)
            checks[stage + '/' + quantile] = {
                'live_ns': baseline, 'replay_ns': replay[stage][quantile],
                'difference_ns': difference, 'tolerance_ns': tolerance,
                'accepted': difference <= tolerance}
    return checks


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument('--bin-dir', type=Path, default=Path(__file__).resolve().parents[1] / 'target/release')
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--seconds', type=int, default=60)
    parser.add_argument('--symbols', default='BTC/USD,ETH/USD')
    parser.add_argument('--depth', type=int, default=10)
    parser.add_argument('--spin-us', type=int, default=1000)
    parser.add_argument('--native-reference', action='store_true', help='capture a second native connection to measure native repeatability; retain strict timing diagnostics separately')
    parser.add_argument('--client-busy-poll', action='store_true', help='keep the same client I/O executor active in live and replay; one CPU core per client')
    parser.add_argument('--busy-poll', action='store_true', help='keep one replay thread busy to avoid timer wake-up delay')
    parser.add_argument('--max-stage-relative-error', type=float, default=.25)
    parser.add_argument('--max-stage-absolute-error-us', type=int, default=25)
    parser.add_argument('--rounds', type=int, default=2, help='reverse recording trial order each round')
    parser.add_argument('--trace-capacity', type=int, default=1_000_000)
    parser.add_argument('--capture', type=Path, help='reuse an existing capture instead of connecting to Kraken')
    parser.add_argument('--max-send-lateness-us', type=int, default=100)
    parser.add_argument('--max-arrival-error-us', type=int, default=100)
    args = parser.parse_args()
    if args.rounds <= 0 or not 1 <= args.trace_capacity <= 1_000_000 or args.seconds <= 0 or min(args.spin_us, args.max_send_lateness_us, args.max_arrival_error_us) < 0:
        parser.error('duration must be positive; spin and timing budgets must be nonnegative')
    if not math.isfinite(args.max_stage_relative_error) or args.max_stage_relative_error < 0 or args.max_stage_absolute_error_us < 0:
        parser.error('stage budgets must be finite and nonnegative')
    if args.native_reference and args.capture:
        parser.error('--native-reference requires fresh paired native captures')
    # Fail before a minute-long empty capture when sandbox networking is disabled.
    try:
        with socket.socket() as probe:
            probe.bind(('127.0.0.1', 0))
    except OSError as error:
        raise SystemExit(f'Socket validation unavailable: {error}. Run in a session permitting loopback listeners and Kraken WebSocket connections.') from error
    output = args.output.resolve()
    output.mkdir()  # Evidence is never overwritten.
    client = str(args.bin_dir.resolve() / 'bruit')
    server = str(args.bin_dir.resolve() / 'bruit-feed')
    symbols = args.symbols.split(',')
    config = output / 'live.toml'
    config.write_text('symbols = ' + json.dumps(symbols) + f'\ndepth = {args.depth}\nbusy_poll = {str(args.client_busy_poll).lower()}\narrival_trace_capacity = {args.trace_capacity}\nstage_trace_capacity = {args.trace_capacity}\n')
    source = output / 'live.jsonl'
    live = None
    native = None
    native_source = output / 'native-control.jsonl'
    if args.capture:
        shutil.copyfile(args.capture, source)
    else:
        print('capturing paired native public feeds' if args.native_reference else 'capturing live public feed', flush=True)
        command = [client, '--config', str(config), 'collect', '--duration-secs', str(args.seconds), '--record']
        if args.native_reference:
            live, native = run_pair([command + [str(source)], command + [str(native_source)]], output, ['live-client', 'native-control-client'], args.seconds + 30)
        else:
            live = run_wait(command + [str(source)], output, 'live-client', args.seconds + 30)
    if live and (not live['metrics']['messages'] or live['metrics']['reconnects'] or live['metrics']['queue_overflows']):
        raise RuntimeError('live capture is empty, reconnected, or overloaded; raw evidence retained')
    summary = json.loads(subprocess.check_output([server, 'inspect', str(source)], text=True))
    native_summary = None
    native_reference = None
    if native is not None:
        if native['metrics']['reconnects'] or native['metrics']['queue_overflows']:
            raise RuntimeError('native control reconnected or overloaded')
        native_summary = json.loads(subprocess.check_output([server, 'inspect', str(native_source)], text=True))
        if native['events'] + native['metrics']['stale_events'] + native['metrics'].get('shutdown_events', 0) != native_summary['book_events']:
            raise RuntimeError('native control does not account for every book event')
        native_reference = NativeReference(source, native_source, distribution)
    if summary['timing_source'] != 'monotonic_ns':
        raise RuntimeError('timing experiment requires monotonic nanosecond capture offsets')
    # The source capture defines the subscription when replaying an existing file.
    config.write_text('symbols = ' + json.dumps(summary['symbols']) + f"\ndepth = {summary['depth']}\nbusy_poll = {str(args.client_busy_poll).lower()}\n")
    results = {
        'comparison_basis': 'native_repeatability' if args.native_reference else 'strict_schedule_precision',
        'client_busy_poll': args.client_busy_poll,
        'native_control': compact_report(native) if native else None,
        'native_control_source': native_summary,
        'native_control_stages': stage_summary(native) if native else None,
        'native_repeatability': native_reference.summary if native_reference else None,
        'source': summary, 'live': compact_report(live) if live else None,
        'live_stages': stage_summary(live) if live else None,
        'source_delivery_counts_match_capture': None if live is None else live['events'] + live['metrics']['stale_events'] + live['metrics'].get('shutdown_events', 0) == summary['book_events'],
        'timing_budgets_us': {'send_lateness_p99': args.max_send_lateness_us, 'arrival_phase_error_p99': args.max_arrival_error_us},
        'stage_budgets': {'relative_error': args.max_stage_relative_error, 'absolute_error_ns': args.max_stage_absolute_error_us * 1000, 'quantile_absolute_caps_ns': {'p50': 5000, 'p95': 10000, 'p99': args.max_stage_absolute_error_us * 1000}},
        'replays': [],
    }
    if live and not results['source_delivery_counts_match_capture']:
        raise RuntimeError('live book dequeues do not account for the capture')
    if native_reference:
        results['native_control_stage_comparison'] = stage_comparison(results['live_stages'], results['native_control_stages'], args.max_stage_relative_error, args.max_stage_absolute_error_us * 1000)
        results['native_control_stages_accepted'] = all(check['accepted'] for check in results['native_control_stage_comparison'].values())
        native_phase_floor = min(symbol['timing']['median_centered_phase_abs_ns']['p99'] for symbol in native_reference.summary['per_symbol'].values())
        # Sender pacing must consume at most 1% of measured native phase variation,
        # with the original absolute 100-us target as the minimum budget.
        results['native_calibrated_send_budget_ns'] = max(args.max_send_lateness_us * 1000, native_phase_floor * .01)
    (output / 'results.json').write_text(json.dumps(results, indent=2) + '\n')
    results['offline'] = []
    for staged in [False, True, True, False]:
        command = [str(args.bin_dir.resolve() / 'examples/validate_workload'), 'bench', '--capture', str(source), '--depth', str(summary['depth']), '--symbols', ','.join(summary['symbols']), '--updates', '100000']
        if staged:
            command.append('--stage-timing')
        results['offline'].append(run_wait(command, output, f'offline-{len(results["offline"])}', 60))
    with source.open() as stream:
        reference_offsets = [rec['received_offset_ns'] for line in stream if (rec := json.loads(line))['kind'] == 'message']
    normalized_arrivals = []
    for trial in range(args.rounds * 2):
        recording = [True, False, False, True][trial % 4]
        name = ('replay-recording' if recording else 'replay-no-recording') + f'-{trial // 2 + 1}'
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
            replay_config.write_text(config.read_text() + 'websocket_url = ' + json.dumps(ready_data['url']) + '\nmax_event_age_ms = 18446744073709551615\n' + f"arrival_trace_capacity = {summary['messages']}\nstage_trace_capacity = {summary['book_events']}\n")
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
            row = {'client_recording': recording, 'round': trial // 2 + 1, 'client': compact_report(report), 'stages': stage_summary(report), 'server': {k: v for k, v in sender.items() if k != 'send_offsets_ns'}, 'send_timing_budget_met': sender['send_start_lateness']['p99_ns'] <= args.max_send_lateness_us * 1000}
            arrivals = report.get('arrival_trace', [])
            if len(arrivals) != summary['messages'] or len({a['generation'] for a in arrivals}) != 1:
                raise RuntimeError('incomplete or reconnected arrival trace')
            offsets = [a['received_offset_ns'] for a in arrivals]
            normalized = [a - offsets[0] for a in offsets]
            normalized_arrivals.append(normalized)
            row['arrival_phase_error_abs_ns'] = distribution(abs(a - (b - reference_offsets[0])) for a, b in zip(normalized, reference_offsets, strict=True))
            row['arrival_phase'] = phase_summary(normalized, reference_offsets)
            if native_reference:
                row['native_timing_comparison'] = native_reference.compare(arrivals, args.max_stage_absolute_error_us * 1000)
                row['native_calibrated_send_timing_accepted'] = sender['send_start_lateness']['p99_ns'] <= results['native_calibrated_send_budget_ns']
            row['arrival_timing_budget_met'] = row['arrival_phase_error_abs_ns']['p99'] <= args.max_arrival_error_us * 1000
            # Both clocks are anchored to their first frame; this measures
            # phase variation after send-start, not one-way network latency.
            sends = sender['send_offsets_ns']
            row['actual_send_phase'] = phase_summary(normalized, sends)
            row['send_to_receive_phase_error_abs_ns'] = distribution(abs(recv - (sent - sends[0])) for recv, sent in zip(normalized, sends, strict=True))
            if recording:
                fidelity = json.loads(subprocess.check_output([server, 'compare', str(source), str(observed)], text=True))
                row['fidelity'] = fidelity
                row['content_accepted'] = all(fidelity[k] for k in ('payloads_and_order_match', 'book_counts_match', 'final_quotes_match'))
                if not row['content_accepted']:
                    results['replays'].append(row)
                    (output / 'results.json').write_text(json.dumps(results, indent=2) + '\n')
                    raise RuntimeError('replay payload/book fidelity failed')
                (output / 'fidelity.json').write_text(json.dumps(fidelity, indent=2) + '\n')
                print('payload identity:', fidelity['payloads_and_order_match'], 'arrival phase error p99 ns:', fidelity['arrival_phase_error_abs']['p99_ns'], flush=True)
            if live and recording:
                row['stage_comparison'] = stage_comparison(results['live_stages'], row['stages'], args.max_stage_relative_error, args.max_stage_absolute_error_us * 1000)
                row['stages_accepted'] = all(v['accepted'] for v in row['stage_comparison'].values())
                if native_reference:
                    row['native_control_stage_comparison'] = stage_comparison(results['native_control_stages'], row['stages'], args.max_stage_relative_error, args.max_stage_absolute_error_us * 1000)
                    row['native_control_stages_accepted'] = all(check['accepted'] for check in row['native_control_stage_comparison'].values())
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
        'Live and replay use optional bounded stage and arrival traces. Stage samples are paired by generation/sequence/frame ID and include stale dequeues; all boundaries precede freshness filtering. Pre-decode preparation includes recording enqueue and arrival tracing.',
        'Both replay conditions use the same bounded, preallocated in-memory timestamp trace. Its allocation and final JSON output occur outside the measurement window; per-frame trace overhead is present in both conditions. No-recording payload identity is checked by counts/book CRCs rather than a raw-payload hash.',
        'Native-reference mode retains the original strict precision result. Native performance acceptance additionally requires exact contents, tight client-stage agreement against both native clients, and phase/gap errors no worse than measured native repeatability plus 25 us. It is not a claim of exact microsecond schedule reproduction.',
        'Trial order reverses each round. Shared-machine scheduling, TLS/loopback differences and application-observed capture timing remain confounders.'
    ]
    results['recording_pair_arrival_phase_difference_abs_ns'] = distribution(abs(a-b) for pair in range(args.rounds) for a,b in zip(normalized_arrivals[pair*2], normalized_arrivals[pair*2+1], strict=True))
    results['timing_validated_for_comparison'] = all(row['send_timing_budget_met'] and row['arrival_timing_budget_met'] for row in results['replays']) and results['recording_pair_arrival_phase_difference_abs_ns']['p99'] <= args.max_arrival_error_us * 1000
    if native_reference:
        results['native_equivalence_accepted'] = results['native_control_stages_accepted'] and all(
            row['native_timing_comparison']['accepted'] and row['native_calibrated_send_timing_accepted']
            and (not row['client_recording'] or row['content_accepted'] and row['stages_accepted'] and row['native_control_stages_accepted'])
            for row in results['replays'])
        results['live_replay_comparable'] = results['native_equivalence_accepted']
    else:
        results['live_replay_comparable'] = None if live is None else results['timing_validated_for_comparison'] and all(row['stages_accepted'] and row['content_accepted'] for row in results['replays'] if row['client_recording'])
    results['recorder_comparison_timing_accepted'] = results['timing_validated_for_comparison']
    (output / 'results.json').write_text(json.dumps(results, indent=2) + '\n')
    print('results:', output / 'results.json', flush=True)
    if results['live_replay_comparable'] is False:
        raise SystemExit('Live/replay equivalence budgets failed; all evidence retained.')
    if not results['timing_validated_for_comparison'] and not args.native_reference:
        raise SystemExit('Timing fidelity budget exceeded; evidence saved. Do not treat this trial as a precise latency comparison.')


if __name__ == '__main__':
    main()
