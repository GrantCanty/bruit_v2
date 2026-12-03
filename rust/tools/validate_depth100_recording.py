#!/usr/bin/env python3
"""Recheck the original depth-100 recording burst and bounded public streaming.

Uses public books only. Never submits orders. Output must be a new directory.
"""
import argparse
import hashlib
import json
from pathlib import Path
from compare_saved_feed import run_wait


def inventory(path):
    counts = {'records': 0, 'messages': 0, 'books': 0}
    digest = hashlib.sha256()
    with path.open('rb') as source:
        for line in source:
            digest.update(line)
            row = json.loads(line)
            counts['records'] += 1
            if row['kind'] == 'message':
                counts['messages'] += 1
                counts['books'] += row['message'].get('channel') == 'book'
    return dict(counts, sha256=digest.hexdigest(), bytes=path.stat().st_size)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--capture', type=Path, required=True, help='original complete depth-100 capture')
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--seconds', type=int, default=120, help='seconds for each live polling profile')
    parser.add_argument('--burst-rounds', type=int, default=3)
    parser.add_argument('--burst-only', action='store_true', help='skip public network captures')
    parser.add_argument('--bin-dir', type=Path, default=Path(__file__).resolve().parents[1] / 'target/release')
    args = parser.parse_args()
    if args.seconds < 1 or args.burst_rounds < 1:
        parser.error('--seconds and --burst-rounds must be positive')
    root = args.output.resolve()
    source = args.capture.resolve()
    source_inventory = inventory(source)
    root.mkdir()
    binary = args.bin_dir.resolve()
    report = {'source': str(source), 'source_inventory': source_inventory,
              'queue_capacity': 1024, 'depth': 100, 'symbols': ['BTC/USD', 'ETH/USD'],
              'burst': [], 'live': [], 'accepted': False,
              'limitations': ['Bounded development-host validation, not a 24-hour soak or a universal capacity guarantee.',
                              'Maximum-speed offline bursts exclude WebSocket transport; live profiles use different upstream workloads.']}

    def save():
        (root / 'results.json').write_text(json.dumps(report, indent=2) + '\n')

    save()
    checks = []
    for index in range(args.burst_rounds):
        stem = f'burst-{index + 1}'
        capture = root / (stem + '.jsonl')
        result = run_wait([str(binary / 'examples/validate_workload'), 'bench', '--capture', str(source),
                           '--depth', '100', '--updates', '20000', '--record', str(capture)], root, stem, 60)
        contents = inventory(capture)
        accepted = (result['processed_updates'] == 20000 and not result['recorder_overloaded']
                    and contents['books'] == 20000 and contents['records'] == 20001)
        report['burst'].append(dict(result=result, inventory=contents, accepted=accepted))
        checks.append(accepted)
        save()
        print(stem, 'accepted:', accepted, flush=True)
    for busy in ([] if args.burst_only else [False, True]):
        stem = 'live-active' if busy else 'live-parked'
        config = root / (stem + '.toml')
        config.write_text('symbols = ["BTC/USD", "ETH/USD"]\ndepth = 100\nqueue_capacity = 1024\nbusy_poll = ' + str(busy).lower() + '\n')
        capture = root / (stem + '.jsonl')
        print('measuring', stem, args.seconds, 'seconds', flush=True)
        result = run_wait([str(binary / 'bruit'), '--config', str(config), 'collect',
                           '--duration-secs', str(args.seconds), '--record', str(capture)], root, stem, args.seconds + 30)
        replay = run_wait([str(binary / 'bruit'), '--config', str(config), 'replay', str(capture)], root, stem + '-replay', 60)
        contents = inventory(capture)
        metrics = result['metrics']
        accepted = (metrics['queue_overflows'] == 0 and metrics['reconnects'] == 0
                    and metrics['stale_events'] == 0 and metrics['recorded'] == contents['records']
                    and metrics['messages'] == contents['messages']
                    and metrics['book_updates'] == contents['books'] == replay['events']
                    and result['events'] + metrics['stale_events'] + metrics['shutdown_events'] == contents['books']
                    and all(result['events_by_symbol'].get(sym, 0) > 0 for sym in report['symbols']))
        report['live'].append(dict(profile=stem, seconds=args.seconds, result=result,
                                   replay=replay, inventory=contents, accepted=accepted))
        checks.append(accepted)
        save()
        print(stem, 'accepted:', accepted, flush=True)
    report['accepted'] = all(checks)
    save()
    if not report['accepted']:
        raise SystemExit('Validation failed; inspect retained results and logs')


if __name__ == '__main__':
    main()
