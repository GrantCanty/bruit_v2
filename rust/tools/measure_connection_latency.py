#!/usr/bin/env python3
"""Capture connection RTT, timestamp-age estimates and local delivery separately."""
import argparse
import json
from pathlib import Path
from compare_saved_feed import run_wait, distribution, compact_report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--seconds', type=int, default=60)
    parser.add_argument('--polling-cycle-ms', type=int, default=0)
    parser.add_argument('--single-active', action='store_true', help='one active capture for calibration or focused verification')
    parser.add_argument('--nodelay-comparison', action='store_true')
    parser.add_argument('--bin-dir', type=Path, default=Path(__file__).resolve().parents[1] / 'target/release')
    args = parser.parse_args()
    if args.seconds < 3:
        parser.error('duration must be at least three seconds')
    if args.polling_cycle_ms and not args.single_active:
        parser.error('--polling-cycle-ms requires --single-active')
    root = args.output.resolve(); root.mkdir()
    rows = []
    conditions = [(True, False), (False, False), (True, False)] if not args.nodelay_comparison else [(True, True), (True, False), (True, True)]
    if args.single_active:
        conditions = [(True, False)]
    for index, (busy, nodelay) in enumerate(conditions):
        name = f'{index+1}-' + ('active' if busy else 'parked') + ('-nodelay' if nodelay else '') + ('-cycle' if args.polling_cycle_ms else '')
        config = root / (name+'.toml')
        config.write_text('symbols = ["BTC/USD", "ETH/USD"]\ndepth = 10\nbusy_poll = '+str(busy).lower()+'\ntcp_nodelay = '+str(nodelay).lower()+'\nlatency_polling_cycle_ms = '+str(args.polling_cycle_ms)+'\nlatency_trace_capacity = 1000000\nlatency_probe_interval_ms = 1000\n')
        print('measuring', name, flush=True)
        report = run_wait([str(args.bin_dir.resolve()/'bruit'),'--config',str(config),'collect','--duration-secs',str(args.seconds),'--record',str(root/(name+'.jsonl'))],root,name,args.seconds+30)
        samples = report['latency_trace']; fresh = [s for s in samples if s['kind']=='freshness']; rtts = [s['elapsed_ns'] for s in samples if s['kind']=='ping_rtt']
        row = {'name':name,'client':compact_report(report),'startup':[s for s in samples if s['kind'] in ('connected','subscription_sent','first_book','books_ready')], 'probe_counts':{k:sum(s['kind']==k for s in samples) for k in ['ping_sent','ping_rtt','ping_timeout','ping_cancelled']}, 'ping_rtt_ns': distribution(rtts) if rtts else None,'local_delivery_ns':distribution(s['local_delivery_ns'] for s in fresh),'missing_exchange_timestamps':sum(s['exchange_ms'] is None for s in fresh),'negative_timestamp_ages':sum(s['exchange_to_frame_ms'] is not None and s['exchange_to_frame_ms']<0 for s in fresh),'freshness_ms':{sym:distribution(s['exchange_to_consumer_ms'] for s in fresh if s['symbol']==sym and s['exchange_ms'] is not None) for sym in ['BTC/USD','ETH/USD']}}
        row['client'].pop('latency_trace',None)
        rows.append(row)
        (root/'results.json').write_text(json.dumps({'runs':rows,'limitations':['Freshness is a signed timestamp-age estimate at millisecond resolution, not measured one-way network latency. Local/exchange clock skew, exchange timestamp semantics, batching and remote processing contribute.','RTT includes client write/wake/read and peer ping handling. It is not safe to divide RTT by two to infer feed transit.','Startup connected duration combines DNS/TCP/TLS/WebSocket upgrade. First-book and books-ready durations start before subscription send.','Profiles run sequentially in active/parked/active order on different native workloads. All events are measured before freshness filtering.']},indent=2)+'\n')
        print(name, 'RTT p50/p99 ms', None if not rtts else [row['ping_rtt_ns'][q]/1e6 for q in ['p50','p99']], 'freshness',row['freshness_ms'],flush=True)


if __name__ == '__main__':main()
