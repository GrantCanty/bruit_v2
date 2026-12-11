#!/usr/bin/env python3
"""Optional bounded tcpdump TEXT trace of IPv4 SYN/FIN/RST headers, never payloads.

Run separately from the collector when capture privileges are available. No sudo,
TLS key logging, pcap output, ASCII payload dumps or collector behavior changes.
"""
import argparse
import ipaddress
import json
import os
from pathlib import Path
import selectors
import shutil
import signal
import subprocess
import time


def command(peers, local_port=None):
    addresses = []
    if len(peers)>16:
        raise ValueError('At most 16 numeric peers are supported')
    for peer in peers:
        address = ipaddress.ip_address(peer)
        if address.version != 4:
            raise ValueError('This control-flag filter supports IPv4 only')
        addresses.append(str(address))
    if not addresses:
        raise ValueError('At least one peer is required')
    if local_port is not None and not 1 <= local_port <= 65535:
        raise ValueError('Invalid local port')
    expression = 'ip and tcp and port 443 and (' + ' or '.join('host ' + peer for peer in addresses) + ')'
    if local_port is not None:
        expression += ' and port ' + str(local_port)
    expression += ' and (tcp[tcpflags] & (tcp-syn|tcp-fin|tcp-rst) != 0)'
    return ['tcpdump', '-i', 'any', '-p', '-nn', '-tt', '-S', '-l', '-s', '96', expression]


def capture(arguments, output, seconds, max_bytes):
    if seconds <= 0 or seconds > 43200 or max_bytes < 8192:
        raise ValueError('Duration must be 1..43200 seconds and budget at least 8192 bytes')
    output.mkdir(parents=True, exist_ok=False)
    result = {'status': 'running', 'command': arguments, 'duration_seconds': seconds,
              'max_bytes': max_bytes, 'payloads_saved': False,
              'scope': 'IPv4 control packets only; peer/port filter may include other connections; not a full loss trace'}
    process = None
    written = 0
    started = time.monotonic()
    try:
        if shutil.disk_usage(output).free < max_bytes + 1024**2:
            raise RuntimeError('Insufficient free space for bounded trace')
        process = subprocess.Popen(arguments, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                   stderr=subprocess.PIPE, start_new_session=True)
        with selectors.DefaultSelector() as selector, (output / 'tcp-control.log').open('xb') as packets, (output / 'tcpdump.log').open('xb') as errors:
            for stream, target in ((process.stdout, packets), (process.stderr, errors)):
                os.set_blocking(stream.fileno(), False)
                selector.register(stream, selectors.EVENT_READ, target)
            while selector.get_map():
                if time.monotonic() - started >= seconds:
                    result['status'] = 'duration_completed'
                    break
                for key, _ in selector.select(timeout=0.25):
                    block = os.read(key.fileobj.fileno(), 65536)
                    if not block:
                        selector.unregister(key.fileobj)
                        continue
                    remaining = max_bytes - 4096 - written
                    accepted = block[:remaining]
                    key.data.write(accepted)
                    written += len(accepted)
                    if len(block) > len(accepted):
                        result['status'] = 'limit_reached'
                        break
                if result['status'] == 'limit_reached':
                    break
            if result['status'] == 'running':
                result['status'] = 'exited'
    except BaseException as error:
        result['status'] = 'interrupted' if isinstance(error, KeyboardInterrupt) else 'unavailable_or_failed'
        result['error_category'] = type(error).__name__
        raise
    finally:
        if process is not None:
            if process.poll() is None:
                try:
                    os.killpg(process.pid, signal.SIGINT)
                except ProcessLookupError:
                    pass  # The child may exit between poll() and killpg().
                try:
                    process.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    try:
                        os.killpg(process.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                    process.wait()
            result['returncode'] = process.returncode
            # Retain tcpdump shutdown/drop statistics without exceeding the budget.
            for stream, name in ((process.stdout, 'tcp-control.log'), (process.stderr, 'tcpdump.log')):
                remaining = max(0, max_bytes - 4096 - written)
                try:
                    tail = stream.read(remaining) if remaining else b''
                    if tail:
                        with (output / name).open('ab') as target:
                            target.write(tail)
                        written += len(tail)
                finally:
                    stream.close()
        result.update(bytes=written, elapsed_seconds=time.monotonic() - started)
        (output / 'manifest.json').write_text(json.dumps(result, indent=2) + '\n')
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--peer', action='append', required=True, help='IPv4 peer; repeat for both observed Kraken addresses')
    parser.add_argument('--local-port', type=int, help='optional socket port to restrict the trace')
    parser.add_argument('--output', type=Path, required=True, help='new directory, preferably inside the run folder')
    parser.add_argument('--seconds', type=int, required=True)
    parser.add_argument('--max-mib', type=int, default=4)
    args = parser.parse_args()
    result = capture(command(args.peer, args.local_port), args.output.resolve(), args.seconds, args.max_mib * 1024**2)
    print(json.dumps(result, indent=2))
    if result.get('returncode') not in (0, None) and result['status'] == 'exited':
        raise SystemExit(2)


if __name__ == '__main__':
    main()
