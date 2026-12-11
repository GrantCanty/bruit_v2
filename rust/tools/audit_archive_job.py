"""Independent exact-wire selection audit before publishing an archive job."""
from collections import Counter
import hashlib
import json
from pathlib import Path
import time

from replay_catalog import timestamp_ns
from replay_dataset import rows
from stitch_l3 import value_span


def normalized_generation(line):
    text=line.decode();a,b=value_span(text,'generation')
    return (text[:a]+'0'+text[b:]).encode()


def audit(dataset,*,max_trade_events=500_000,guard=None):
    if type(max_trade_events) is not int or max_trade_events<=0:raise ValueError('Positive audit event budget required')
    dataset=Path(dataset);manifest=json.loads((dataset/'manifest.json').read_text())
    if not manifest.get('accepted') or len(manifest['sources'])!=1:
        raise ValueError('One native-accepted source-owned dataset required')
    source=manifest['sources'][0]
    low,high=source.get('selection_start_ns',source['ready_ns']),source['end_exclusive_ns']
    expected=hashlib.sha256();actual=hashlib.sha256()
    expected_counts=Counter();actual_counts=Counter();trade_maps=[{},{}]
    def selected(stamp):return stamp>=low and (high is None or stamp<high)
    def take(line,row,digest,counts,trades,feed):
        message=row.get('message',{})
        if feed=='level3' and message.get('channel')=='level3':
            if len(message['data'])!=1:raise ValueError('Native L3 schema requires one symbol per envelope')
            event=message['data'][0]
            if selected(timestamp_ns(event['timestamp'])):
                digest.update(normalized_generation(line));counts[event['symbol']]+=1
        elif feed=='trades' and message.get('channel')=='trade' and message.get('type')=='update':
            for event in message['data']:
                if not selected(timestamp_ns(event['timestamp'])):continue
                identity=(event['symbol'],event['trade_id'])
                previous=trades.get(identity)
                if previous is not None and previous!=event:raise ValueError('Conflicting original trade identity')
                if previous is None and len(trades)>=max_trade_events:raise ValueError('Audit trade-event budget reached')
                if previous is not None and trades is trade_maps[1]:raise ValueError('Derived dataset reused trade volume')
                trades[identity]=event
    last=time.monotonic()
    for feed in ('level3','trades'):
        for number,(_,line,row) in enumerate(rows(source['catalogs'][feed]['source'])):
            take(line,row,expected,expected_counts,trade_maps[0],feed)
            if number%100_000==0 and guard:guard()
            if time.monotonic()-last>30:
                print(json.dumps(dict(phase='independent_source_audit',feed=feed,records=number+1)),flush=True);last=time.monotonic()
    for entry in manifest['shards']:
        feed=manifest['segments'][entry['segment']]['feed']
        for _,line,row in rows(dataset/entry['path']):take(line,row,actual,actual_counts,trade_maps[1],feed)
        if guard:guard()
    if expected.digest()!=actual.digest() or expected_counts!=actual_counts or trade_maps[0]!=trade_maps[1]:
        raise ValueError('Independent source ownership audit disagrees with derived observations')
    trade_hash=hashlib.sha256()
    for identity,event in sorted(trade_maps[0].items()):
        trade_hash.update((json.dumps(event,sort_keys=True,separators=(',',':'))+'\n').encode())
    return dict(schema_version=1,accepted=True,l3_messages_by_symbol=dict(expected_counts),
        l3_normalized_observation_sha256=expected.hexdigest(),unique_trade_events=len(trade_maps[0]),
        trade_events_by_symbol=dict(Counter(k[0] for k in trade_maps[0])),trade_projection_sha256=trade_hash.hexdigest(),
        normalization='Only the outer capture generation integer is replaced by zero; L3 wire tokens remain exact.',
        scope='Original-to-derived owned observation fidelity, not gap repair or hypothetical fill validation')
