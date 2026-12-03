#!/usr/bin/env python3
"""Bounded public-feed/paper validation with resource monitoring and replay checks.

No credentials or real order endpoints. Continuous recording is optional so a
long soak cannot consume unbounded capture storage. Output must be a new folder.
"""
import argparse
import hashlib
import json
import signal
import statistics
import subprocess
import time
from pathlib import Path

from compare_saved_feed import run_wait, distribution
from analyze_connection_latency import timestamp_ms
from validate_depth100_recording import inventory


def resource_samples(reader, elapsed):
    samples = []
    while True:
        position = reader.tell()
        line = reader.readline()
        if not line:
            break
        if not line.endswith('\n'):
            reader.seek(position)
            break
        row = json.loads(line)
        fields = row.get('fields', {})
        if fields.get('message') == 'runtime metrics' and fields.get('peak_rss_bytes') is not None:
            samples.append({'peak_rss_kib': fields['peak_rss_bytes'] / 1024,
                            'user_cpu_us': fields['user_cpu_us'],
                            'system_cpu_us': fields['system_cpu_us'],
                            'messages': fields['messages'], 'reconnects': fields['reconnects'],
                            'market_sessions_started': fields.get('market_sessions_started'),
                            'market_sessions_ready': fields.get('market_sessions_ready'),
                            'market_ready': fields.get('market_ready'),
                            'market_failures': json.loads(fields['market_failures']) if isinstance(fields.get('market_failures'), str) else fields.get('market_failures'),
                            'stale_events': fields.get('stale_events', 0),
                            'stale_generation_events': fields.get('stale_generation_events'),
                            'stale_local_events': fields.get('stale_local_events'),
                            'stale_exchange_events': fields.get('stale_exchange_events'),
                            'queue_overflows': fields.get('queue_overflows', 0),
                            'elapsed_seconds': elapsed, 'timestamp': row.get('timestamp')})
    return samples


def capture_freshness(path, max_age_ms=1000):
    ages = {}
    outside = {'past': 0, 'future': 0}
    outside_receipts = []
    with path.open() as stream:
        for line in stream:
            record = json.loads(line)
            message = record.get('message', {})
            if message.get('channel') != 'book':
                continue
            event = message['data'][0]
            if event.get('timestamp') is None:
                continue
            age = record['received_ms'] - int(timestamp_ms(event['timestamp']))
            ages.setdefault(event['symbol'], []).append(age)
            if abs(age) > max_age_ms:
                outside['past' if age > 0 else 'future'] += 1
                outside_receipts.append(record['received_ms'])
    return {'receipt_age_ms_by_symbol': {symbol: dict(distribution(values), min=min(values)) for symbol, values in ages.items()},
            'outside_age_budget_at_receipt': outside,
            'outside_budget_receipt_interval_ms': [min(outside_receipts), max(outside_receipts)] if outside_receipts else None,
            'limitation': 'Signed raw clock-domain age at receipt, not measured one-way transit or exact consumer rejection count.'}


def assess(report, contents=None, replays=None):
    metrics = report['metrics']
    checks = {
        'both_symbols_received': all(report['events_by_symbol'].get(sym, 0) > 0 for sym in ['BTC/USD', 'ETH/USD']),
        'no_queue_overflows': metrics['queue_overflows'] == 0,
        'no_stale_events': metrics['stale_events'] == 0,
        'books_accounted': metrics['book_updates'] == report['events'] + metrics['stale_events'] + metrics['shutdown_events'],
    }
    reasons = ['stale_generation_events', 'stale_local_events', 'stale_exchange_events']
    if all(key in metrics for key in reasons):
        checks['stale_reasons_accounted'] = sum(metrics[key] for key in reasons) == metrics['stale_events']
    if 'market_sessions_started' in metrics:
        checks['market_readiness_observed'] = 0 < metrics['market_sessions_ready'] <= metrics['market_sessions_started']
    if report['mode'] == 'paper':
        checks['fills_accounted'] = metrics['fills'] == report['portfolio']['fills']
        # The runner starts fresh accounts. Persistent-account runs must compare
        # cumulative portfolio fills with the previous checkpoint's fill total.
    if contents is not None:
        checks.update(recorded_count=metrics['recorded'] == contents['records'],
                      message_count=metrics['messages'] == contents['messages'],
                      book_count=metrics['book_updates'] == contents['books'])
    if replays:
        checks['replay_counts'] = all(r['events'] == metrics['book_updates'] for r in replays)
        checks['deterministic_replay'] = (replays[0]['portfolio'] == replays[1]['portfolio']
                                          and replays[0]['events_by_symbol'] == replays[1]['events_by_symbol'])
        if report['mode'] == 'paper' and metrics['shutdown_events'] == 0 and metrics['stale_events'] == 0:
            checks['live_replay_financials'] = report['portfolio'] == replays[0]['portfolio']
    return checks


def run_case(binary, root, depth, mode, seconds, record, sample_seconds, max_rss_mib, max_capture_mib):
    name = f'{mode}-{depth}'
    config = root / (name + '.toml')
    config.write_text('symbols = ["BTC/USD", "ETH/USD"]\ndepth = ' + str(depth) + '\nqueue_capacity = 1024\nmetrics_interval_secs = ' + str(max(1, int(sample_seconds))) + '\n'
                      '[strategy]\nenabled = true\nquantity = "0.0001"\nimbalance_threshold = "0.2"\ncooldown_ms = 1000\n'
                      '[simulation]\nslippage_bps = "0"\n')
    capture = root / (name + '.jsonl')
    command = [str(binary / 'bruit'), '--json-logs', '--config', str(config), mode, '--duration-secs', str(seconds)]
    if record:
        command += ['--record', str(capture)]
    started = time.monotonic()
    samples = []
    reasons = []
    stderr_path = root / (name + '.log')
    with (root / (name + '.json')).open('w') as stdout, stderr_path.open('w') as stderr, (root / (name + '-resources.jsonl')).open('w') as resources, stderr_path.open() as log_reader:
        child = subprocess.Popen(command, stdout=stdout, stderr=stderr)
        (root / (name + '-process.json')).write_text(json.dumps({'pid': child.pid, 'command': command, 'started_unix': time.time()}, indent=2) + '\n')
        try:
            previous = started
            previous_wall = time.time()
            while child.poll() is None:
                now = time.monotonic()
                wall_now = time.time()
                if max(now - previous, wall_now - previous_wall) > max(10, sample_seconds * 3):
                    reasons.append('monitoring_gap_or_host_suspension')
                previous = now
                previous_wall = wall_now
                new_samples = resource_samples(log_reader, now - started)
                for sample in new_samples:
                    samples.append(sample)
                    resources.write(json.dumps(sample) + '\n')
                    resources.flush()
                    if sample['peak_rss_kib'] > max_rss_mib * 1024:
                        reasons.append('rss_limit')
                if capture.exists() and capture.stat().st_size > max_capture_mib * 1024**2:
                    reasons.append('capture_size_limit')
                if stderr_path.stat().st_size > 32 * 1024**2:
                    reasons.append('log_size_limit')
                if now - started > seconds + 30:
                    reasons.append('shutdown_timeout')
                if reasons:
                    child.send_signal(signal.SIGINT)
                    try:
                        child.wait(timeout=10)
                    except subprocess.TimeoutExpired:
                        child.kill()
                        child.wait()
                    break
                time.sleep(sample_seconds)
        finally:
            if child.poll() is None:
                child.send_signal(signal.SIGINT)
                try:
                    child.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    child.kill()
                    child.wait()
    elapsed = time.monotonic() - started
    final_report = json.loads((root / (name + '.json')).read_text()) if child.returncode == 0 else None
    if final_report and final_report.get('process_resources'):
        usage = final_report['process_resources']
        samples.append(dict(peak_rss_kib=usage['peak_rss_bytes'] / 1024,
                            user_cpu_us=usage['user_cpu_us'], system_cpu_us=usage['system_cpu_us'],
                            elapsed_seconds=elapsed, messages=final_report['metrics']['messages'],
                            reconnects=final_report['metrics']['reconnects'], timestamp=None))
        with (root / (name + '-resources.jsonl')).open('a') as resources:
            resources.write(json.dumps(samples[-1]) + '\n')
        if usage['peak_rss_bytes'] > max_rss_mib * 1024**2:
            reasons.append('rss_limit')
    outcome = {'name': name, 'seconds_requested': seconds, 'elapsed_seconds': elapsed,
               'command': command, 'returncode': child.returncode, 'failure_reasons': sorted(set(reasons)),
               'accepted': False, 'functional_accepted': False, 'freshness_accepted': False, 'recording': record, 'resource_samples': len(samples)}
    if samples:
        warm = [s for s in samples if s['elapsed_seconds'] >= min(30, seconds / 4)]
        window = max(1, len(warm) // 5)
        growth = statistics.median(s['peak_rss_kib'] for s in warm[-window:]) - statistics.median(s['peak_rss_kib'] for s in warm[:window]) if warm else None
        outcome['resources'] = {'peak_rss_kib': max(s['peak_rss_kib'] for s in samples),
                                'peak_rss_median_growth_after_warmup_kib': growth,
                                'last_user_cpu_us': samples[-1]['user_cpu_us'],
                                'last_system_cpu_us': samples[-1]['system_cpu_us']}
    if child.returncode == 0:
        report = final_report
        contents = inventory(capture) if record else None
        replays = [run_wait([str(binary / 'bruit'), '--config', str(config), 'replay', str(capture)], root, name + f'-replay-{i}', max(60, seconds)) for i in range(2)] if record else None
        checks = assess(report, contents, replays)
        checks['duration_completed'] = elapsed >= seconds
        checks['resource_samples_present'] = len(samples) >= 2
        growth = outcome.get('resources', {}).get('peak_rss_median_growth_after_warmup_kib')
        checks['rss_growth_within_64_mib'] = growth is not None and growth <= 64 * 1024
        functional = {key: value for key, value in checks.items() if key != 'no_stale_events'}
        outcome.update(report=report, inventory=contents, replays=replays, checks=checks,
                       capture_freshness=capture_freshness(capture) if record else None,
                       functional_accepted=not reasons and all(functional.values()),
                       freshness_accepted=checks['no_stale_events'],
                       accepted=not reasons and all(checks.values()))
    return outcome


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--bin-dir', type=Path, default=Path(__file__).resolve().parents[1] / 'target/release')
    parser.add_argument('--seconds', type=int, default=300, help='duration of each case')
    parser.add_argument('--depths', type=int, nargs='+', choices=[10, 100], default=[10, 100])
    parser.add_argument('--modes', nargs='+', choices=['collect', 'paper'], default=['collect', 'paper'])
    parser.add_argument('--record', action='store_true')
    parser.add_argument('--sample-seconds', type=float, default=5)
    parser.add_argument('--max-rss-mib', type=int, default=512)
    parser.add_argument('--max-capture-mib', type=int, default=2048)
    args = parser.parse_args()
    if len(set(args.depths)) != len(args.depths) or len(set(args.modes)) != len(args.modes):
        parser.error('depths and modes must not repeat')
    if args.seconds < 10 or not 0 < args.sample_seconds <= args.seconds / 2 or min(args.max_rss_mib, args.max_capture_mib) <= 0:
        parser.error('positive limits, seconds >= 10, and sample interval <= seconds/2 required')
    root = args.output.resolve()
    root.mkdir()
    binary = args.bin_dir.resolve()
    results = {'status': 'running', 'cases': [], 'binary_sha256': hashlib.sha256((binary / 'bruit').read_bytes()).hexdigest(),
               'limits': {'rss_mib': args.max_rss_mib, 'capture_mib_per_case': args.max_capture_mib, 'log_mib_per_case': 32, 'post_warmup_rss_growth_mib': 64},
               'limitations': ['Resource samples measure the process peak RSS high-water mark, not current RSS or proof of no leak.', 'A monitoring gap fails uninterrupted-soak acceptance.', 'Native disconnects may recover; reconnect count is reported, not required to be zero.', 'Paper mode exercises software mechanics only; this is not strategy evaluation.']}
    destination = root / 'results.json'
    destination.write_text(json.dumps(results, indent=2) + '\n')
    try:
        for depth in args.depths:
            for mode in args.modes:
                print('starting', mode, depth, args.seconds, 'seconds', flush=True)
                outcome = run_case(binary, root, depth, mode, args.seconds, args.record,
                                   args.sample_seconds, args.max_rss_mib, args.max_capture_mib)
                results['cases'].append(outcome)
                destination.write_text(json.dumps(results, indent=2) + '\n')
                print(outcome['name'], 'accepted:', outcome['accepted'], flush=True)
        results['status'] = 'passed' if all(c['accepted'] for c in results['cases']) else 'failed'
        results['functional_status'] = 'passed' if all(c['functional_accepted'] for c in results['cases']) else 'failed'
        results['freshness_status'] = 'passed' if all(c['freshness_accepted'] for c in results['cases']) else 'failed'
    except BaseException as error:
        results['status'] = 'interrupted' if isinstance(error, KeyboardInterrupt) else 'failed'
        results['error'] = str(error)
        raise
    finally:
        destination.write_text(json.dumps(results, indent=2) + '\n')
    if results['status'] != 'passed':
        raise SystemExit('Validation failed; inspect retained evidence')


if __name__ == '__main__':
    main()
