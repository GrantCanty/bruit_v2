#!/usr/bin/env python3
"""Summarize probes and conditionally calibrate exchange timestamp ages.
No host clock changes, assumed RTT/2 transit, or clipping of negative ages.
"""
import argparse
import datetime
import json
from pathlib import Path
from compare_saved_feed import distribution


def timestamp_ms(value):
    point = datetime.datetime.fromisoformat(value.replace('Z', '+00:00'))
    delta = point - datetime.datetime(1970, 1, 1, tzinfo=datetime.timezone.utc)
    return delta.days * 86400000 + delta.seconds * 1000 + delta.microseconds / 1000


def offset_interval(request_ms, response_ms, server_in_ms, server_out_ms, margin_ms=1):
    if server_out_ms < server_in_ms:
        raise ValueError('server response precedes request')
    # theta = server clock minus local clock. Nonnegative path delays give
    # server_out-local_receive <= theta <= server_in-local_send.
    lower = server_out_ms - response_ms - margin_ms
    upper = server_in_ms - request_ms + margin_ms
    if lower > upper:
        raise ValueError('clock interval is inconsistent')
    return lower, upper


def analyze(root):
    summary = json.loads((root / 'results.json').read_text())
    rows = []
    for row in summary['runs']:
        name = row['name']; report = json.loads((root / (name + '.json')).read_text())
        samples = report['latency_trace']; starts = {}; connected = {}; bounds = {}; processing = []
        for sample in samples:
            if sample['kind'] == 'subscription_sent': starts[sample['generation']] = sample
            if sample['kind'] == 'connected': connected[sample['generation']] = sample
        with (root / (name + '.jsonl')).open() as stream:
            records = [json.loads(line) for line in stream]
        epochs = {v['generation']: v['received_ms'] for v in records if v['kind']=='connected'}
        approximate = False
        for record in records:
            if record['kind'] != 'message': continue
            message = record['message']; generation = record['generation']
            if message.get('method') != 'subscribe' or not message.get('success') or message.get('req_id') != generation or 'time_in' not in message: continue
            start = starts[generation].get('started_wall_ms')
            margin = 1
            if start is None:
                approximate = True; margin = 2
                start = epochs[generation] + connected[generation]['elapsed_ns'] / 1e6
            server_in, server_out = timestamp_ms(message['time_in']), timestamp_ms(message['time_out'])
            lower, upper = offset_interval(start, record['received_ms'], server_in, server_out, margin)
            if generation in bounds:
                previous = bounds[generation]; lower=max(lower,previous[0]);upper=min(upper,previous[1])
            if lower > upper: raise ValueError('acknowledgements disagree on the clock interval')
            bounds[generation] = [lower, upper]; processing.append(server_out-server_in)
        fresh = [s for s in samples if s['kind']=='freshness']
        per_mode = {}
        modes = sorted({s.get('active_at_consumer', row['name'].find('parked') < 0) for s in fresh})
        for active in modes:
            events = [s for s in fresh if s.get('active_at_consumer', row['name'].find('parked') < 0)==active]
            ages = [s for s in events if s['exchange_to_consumer_ms'] is not None and s['generation'] in bounds]
            pings = [s['elapsed_ns'] for s in samples if s['kind']=='ping_rtt' and s.get('active_at_send',active)==active and s.get('active_at_receive',active)==active]
            mode = {'book_samples':len(events), 'local_delivery_ns':distribution(s['local_delivery_ns'] for s in events),'ping_samples':len(pings),'ping_rtt_ns':distribution(pings) if pings else None}
            if ages:
                mode['conditional_age_interval_ms'] = {
                    'lower':distribution(s['exchange_to_consumer_ms'] + bounds[s['generation']][0] for s in ages),
                    'upper':distribution(s['exchange_to_consumer_ms'] + bounds[s['generation']][1] for s in ages)}
                oldest = sorted(ages,key=lambda s:s['exchange_to_consumer_ms'])[-max(1,len(ages)//100):]
                fractions = [s['local_delivery_ns']/1e6/(s['exchange_to_consumer_ms']+bounds[s['generation']][0]) for s in oldest if s['exchange_to_consumer_ms']+bounds[s['generation']][0]>0]
                mode['slowest_one_percent_local_fraction_using_age_lower_bound'] = distribution(fractions) if fractions else None
            per_mode['active' if active else 'parked'] = mode
        rows.append({'name':name,'startup':row['startup'],'probe_counts':row['probe_counts'],'clock_offset_server_minus_local_ms':bounds,'approximate_send_clock':approximate,'ack_server_processing_ms':distribution(processing) if processing else None,'profiles':per_mode})
    return {'runs':rows,'limitations':[
        'Clock intervals assume nonnegative request/response path delays, stable local clock, and consistent exchange clock domains. Exchange book timestamps and API acknowledgement clocks may differ.',
        'Older captures without started_wall_ms use an approximate send timestamp with a 2-ms margin; those intervals are indicative, not guaranteed bounds.',
        'Age has millisecond resolution. No RTT/2 one-way transit estimate or silent clamping of negative ages is used.',
        'RTT includes peer processing and local scheduling; a timeout means a response exceeded the probe period, not proven packet loss.',
        'Small probe sets have coarse tail quantiles; these are diagnostics, not latency guarantees.'
    ], 'sources':['https://docs.kraken.com/exchange/api-reference/spot-websocket-v2/ping','https://docs-legacy.kraken.com/api/docs/websocket-v2/book/']}


def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('directory',type=Path);args=parser.parse_args()
    result=analyze(args.directory);output=args.directory/'analysis.json';output.write_text(json.dumps(result,indent=2)+'\n');print(output)


if __name__ == '__main__':main()
