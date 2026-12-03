#!/usr/bin/env python3
"""Validate one fresh Kraken capture, then two independent fresh captures.
All trials use compare_saved_feed.py's unchanged fidelity/stage budgets.
"""
import argparse
import json
from pathlib import Path
import subprocess
import sys


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--additional-captures', type=int, default=2)
    args, forwarded = parser.parse_known_args()
    if args.additional_captures < 0 or any(arg == '--capture' or arg.startswith('--capture=') for arg in forwarded):
        parser.error('verification requires fresh captures and a nonnegative additional count')
    output = args.output.resolve()
    output.mkdir()  # Never overwrite prior evidence.
    manifest = {'status': 'in_progress', 'requested_captures': args.additional_captures + 1, 'trials': []}
    for index in range(args.additional_captures + 1):
        destination = output / f'capture-{index + 1}'
        command = [sys.executable, str(Path(__file__).with_name('compare_saved_feed.py')), '--output', str(destination), *forwarded]
        result = subprocess.run(command, check=False)
        accepted = False
        if (destination / 'results.json').exists():
            accepted = json.loads((destination / 'results.json').read_text()).get('live_replay_comparable') is True
        manifest['trials'].append({'output': str(destination), 'exit_code': result.returncode, 'accepted': accepted})
        manifest['status'] = 'in_progress' if accepted and not result.returncode else 'failed'
        (output / 'verification.json').write_text(json.dumps(manifest, indent=2) + '\n')
        if result.returncode or not accepted:
            raise SystemExit('Validation failed; evidence retained. Additional captures require the preceding trial to pass.')
    manifest['status'] = 'passed'
    (output / 'verification.json').write_text(json.dumps(manifest, indent=2) + '\n')
    print('All independent captures passed:', output / 'verification.json')


if __name__ == '__main__':
    main()
