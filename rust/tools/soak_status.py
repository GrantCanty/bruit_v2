#!/usr/bin/env python3
"""Read-only progress and recovery evidence for running or completed soaks.

Does not signal processes or change their duration. Partial observations never
become completed acceptance, even when a minimum observation window is reached.
"""
import argparse
import datetime
import json
from pathlib import Path
import time


def complete_rows(path):
    if not path.exists():
        return []
    rows = []
    with path.open() as stream:
        for line in stream:
            if not line.endswith('\n'):
                break
            rows.append(json.loads(line))
    return rows


def unix_time(value):
    return datetime.datetime.fromisoformat(value.replace('Z', '+00:00')).timestamp() if value else None


def recovery_events(logs):
    events = []
    books = None
    for row in logs:
        fields = row.get('fields', {})
        message = fields.get('message')
        if message in ['market session lost; rebuilding books', 'market session failure']:
            events.append({'timestamp': row.get('timestamp'), 'generation': fields.get('generation'),
                           'reason': fields.get('failure_reason', 'unclassified_legacy'),
                           'error': fields.get('error'), 'last_sample_books_before_failure': books,
                           'post_subscription_book_baseline': None,
                           'resubscribed_at': None, 'resubscribed_generation': None,
                           'all_books_ready_at': None, 'subscription_to_ready_ns': None,
                           'book_progress_after_resubscription': False})
        elif message == 'subscribed to market data' and events:
            event = events[-1]
            if not event['resubscribed_at'] and fields.get('generation', 0) > (event['generation'] or 0):
                event['resubscribed_at'] = row.get('timestamp')
                event['resubscribed_generation'] = fields.get('generation')
        elif message == 'all configured books validated' and events:
            event = events[-1]
            if fields.get('generation') == event['resubscribed_generation']:
                event['all_books_ready_at'] = row.get('timestamp')
                event['subscription_to_ready_ns'] = fields.get('ready_elapsed_ns')
        elif message == 'runtime metrics':
            books = fields.get('book_updates')
            if events and events[-1]['resubscribed_at']:
                baseline = events[-1]['post_subscription_book_baseline']
                if baseline is None:
                    events[-1]['post_subscription_book_baseline'] = books
                elif books is not None and books > baseline:
                    events[-1]['book_progress_after_resubscription'] = True
    return events


def summarize(root, now=None, minimum_seconds=None, recent_seconds=120):
    now = time.time() if now is None else now
    root = Path(root)
    if (root / 'run/results.json').exists():
        root = root / 'run'
    state = json.loads((root / 'results.json').read_text())
    cases = []
    for path in sorted(root.glob('*-resources.jsonl')):
        name = path.name.removesuffix('-resources.jsonl')
        samples = complete_rows(path)
        logs = complete_rows(root / (name + '.log'))
        completed = next((case for case in state.get('cases', []) if case['name'] == name), None)
        paired_client = next((client for client in state.get('clients', []) if client['name'] == name), None)
        paired_report = None
        report_path = root / (name + '.json')
        if paired_client and state.get('status') in ['captured', 'completed', 'failed', 'interrupted'] and report_path.exists():
            try:
                paired_report = json.loads(report_path.read_text())
            except json.JSONDecodeError:
                pass  # A failed/interrupted child may leave incomplete output.
        latest = samples[-1] if samples else None
        timestamp = latest.get('timestamp') if latest else None
        if not timestamp:
            timestamp = next((row.get('timestamp') for row in reversed(logs) if row.get('fields', {}).get('message') == 'runtime metrics'), None)
        age = now - unix_time(timestamp) if timestamp else None
        recent = age is not None and 0 <= age <= recent_seconds
        observed = latest.get('elapsed_seconds', 0) if latest else 0
        monotonic_keys = ['messages', 'reconnects', 'stale_events', 'queue_overflows', 'user_cpu_us', 'system_cpu_us', 'peak_rss_kib']
        counters_monotonic = all(all(a.get(key) is None or b.get(key) is None or b[key] >= a[key] for key in monotonic_keys) for a, b in zip(samples, samples[1:]))
        warm = [sample for sample in samples if sample.get('elapsed_seconds', 0) >= 30]
        growth = warm[-1]['peak_rss_kib'] - warm[0]['peak_rss_kib'] if warm else None
        peak = max((sample['peak_rss_kib'] for sample in samples), default=None)
        process_path = root / (name + '-process.json')
        process = json.loads(process_path.read_text()) if process_path.exists() else paired_client
        requested = None
        if process and '--duration-secs' in process['command']:
            requested = int(process['command'][process['command'].index('--duration-secs') + 1])
        snapshot = None
        if latest or paired_report:
            counters = completed.get('report', {}).get('metrics', latest) if completed else paired_report.get('metrics', latest) if paired_report else latest
            snapshot = {key: counters.get(key) for key in ['messages', 'reconnects', 'stale_events', 'queue_overflows',
                        'stale_generation_events', 'stale_local_events', 'stale_exchange_events',
                        'market_sessions_started', 'market_sessions_ready', 'market_ready', 'market_failures']}
        status = ('completed_result' if completed else 'completed_client_report' if paired_report else 'active_observation' if state.get('status') == 'running' and recent
                  else 'stale_running_record' if state.get('status') == 'running' else 'unfinished_case')
        cases.append({'name': name, 'status': status, 'monitored_elapsed_seconds': observed,
                      'original_requested_seconds': requested, 'latest_metrics_timestamp': timestamp,
                      'observation_age_seconds': age, 'observation_recent': recent,
                      'minimum_observation_seconds': minimum_seconds,
                      'minimum_observation_reached': observed >= minimum_seconds if minimum_seconds is not None else None,
                      'resource_samples': len(samples), 'peak_rss_kib': peak,
                      'peak_rss_growth_after_30s_kib': growth, 'sample_counters_monotonic': counters_monotonic,
                      'latest_counters': snapshot, 'recoveries': recovery_events(logs),
                      'completed_acceptance': {key: completed.get(key) for key in ['accepted', 'functional_accepted', 'freshness_accepted', 'failure_reasons']} if completed else None,
                      'client_report_path': str(report_path) if paired_report else None,
                      'result_path': str(root / 'results.json')})
    return {'observed_utc': datetime.datetime.fromtimestamp(now, datetime.timezone.utc).isoformat(),
            'monitor_status_record': state.get('status'), 'monitor_error': state.get('error'), 'cases': cases,
            'limitations': ['Read-only file observations; recent output is not an independent OS process-liveness probe.',
                            'An observation window reaching its minimum is not completed soak acceptance.',
                            'Missing legacy reason/readiness counters remain null; generic legacy disconnects cannot be reclassified.',
                            'Book progress after resubscription does not by itself prove every symbol became ready.',
                            'Peak RSS is a high-water mark, not current RSS or proof of no leak.',
                            'Monitored elapsed time may include time before a log sample was consumed; metric timestamps and observation age are retained.']}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--input', type=Path, required=True)
    parser.add_argument('--minimum-seconds', type=int)
    parser.add_argument('--recent-seconds', type=int, default=120)
    parser.add_argument('--output', type=Path, help='optional new evidence file; refuses overwrite')
    args = parser.parse_args()
    if args.recent_seconds < 1 or (args.minimum_seconds is not None and args.minimum_seconds < 1):
        parser.error('observation limits must be positive')
    report = summarize(args.input, minimum_seconds=args.minimum_seconds, recent_seconds=args.recent_seconds)
    rendered = json.dumps(report, indent=2) + '\n'
    if args.output:
        with args.output.open('x') as stream:
            stream.write(rendered)
    print(rendered, end='')


if __name__ == '__main__':
    main()
