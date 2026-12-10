#!/usr/bin/env python3
"""Compare exact native updates and probe behavior around frame-receipt gaps.

Uses a disk-backed index; analysis starts only after both captures stop. Arrival
comparisons use the same host's wall clock, with monotonic clock checks retained.
"""
import argparse
import collections
import datetime
import hashlib
import json
import math
from pathlib import Path
import sqlite3
from analyze_connection_latency import timestamp_ms
from compare_saved_feed import distribution


def utc(ms):
    return datetime.datetime.fromtimestamp(ms/1000,datetime.timezone.utc).isoformat()


def optional_distribution(values):
    values=list(values)
    return dict(distribution(values),min=min(values),count=len(values)) if values else None


def index_stream(root,name,side,db,gap_ms):
    report=json.loads((root/(name+'.json')).read_text())
    counters=collections.Counter();updates=collections.Counter();last=None;last_book=None
    gaps=[];book_gaps=[];boundaries=[];batch=[];digest=hashlib.sha256();clock_error=0
    decoder=json.JSONDecoder()
    with (root/(name+'.jsonl')).open('rb') as source:
        for raw in source:
            digest.update(raw);row=json.loads(raw);counters['records']+=1
            if row['kind']!='message':continue
            counters['messages']+=1;mono=row['received_offset_ns'];wall=row['received_ms'];generation=row['generation'];message=row['message']
            current=(generation,mono,wall)
            if last:
                if last[0]==generation:
                    delta=(mono-last[1])/1e6
                    if delta<0:raise ValueError('capture monotonic clock moved backwards')
                    clock_error=max(clock_error,abs(wall-last[2]-delta))
                    if delta>gap_ms:gaps.append(dict(generation=generation,start_ms=last[2],end_ms=wall,monotonic_gap_ms=delta))
                elif wall-last[2]>gap_ms:
                    boundaries.append(dict(previous_generation=last[0],generation=generation,start_ms=last[2],end_ms=wall,wall_gap_ms=wall-last[2]))
            last=current
            if message.get('channel')!='book':continue
            counters['books']+=1;event=message['data'][0];symbol=event['symbol']
            if last_book and last_book[0]==generation and (mono-last_book[1])/1e6>gap_ms:
                book_gaps.append(dict(generation=generation,start_ms=last_book[2],end_ms=wall,monotonic_gap_ms=(mono-last_book[1])/1e6))
            last_book=current
            if message.get('type')!='update':continue
            updates[symbol]+=1
            line=raw.decode();start=line.index('"message":')+len('"message":')
            while line[start].isspace():start+=1
            _,end=decoder.raw_decode(line,start);payload_hash=hashlib.sha256(line[start:end].encode()).digest()
            age=wall-int(timestamp_ms(event['timestamp'])) if event.get('timestamp') else None
            batch.append((side,payload_hash,counters['books'],symbol,generation,wall,mono,age))
            if len(batch)>=2000:db.executemany('INSERT INTO events VALUES(?,?,?,?,?,?,?,?)',batch);batch.clear()
    if batch:db.executemany('INSERT INTO events VALUES(?,?,?,?,?,?,?,?)',batch)
    db.commit();metrics=report['metrics']
    checks={'record_count':counters['records']==metrics['recorded'],'message_count':counters['messages']==metrics['messages'],
            'book_count':counters['books']==metrics['book_updates'],
            'consumer_accounting':report['events']+metrics['stale_events']+metrics['shutdown_events']+metrics['queue_overflows']==metrics['book_updates'],
            'no_consumer_overload':metrics['queue_overflows']==0,'both_symbols':all(updates[s]>0 for s in ['BTC/USD','ETH/USD']),
            'no_per_book_trace':not any(s['kind']=='freshness' for s in report.get('latency_trace',[]))}
    probes=[sample for sample in report.get('latency_trace',[]) if sample['kind'].startswith('ping_')]
    probe_clock_error=0;last_probe={}
    for sample in probes:
        if 'wall_ms' not in sample or 'offset_ns' not in sample:continue
        previous=last_probe.get(sample['generation'])
        if previous:probe_clock_error=max(probe_clock_error,abs(sample['wall_ms']-previous['wall_ms']-(sample['offset_ns']-previous['offset_ns'])/1e6))
        last_probe[sample['generation']]=sample
    counts=collections.Counter(sample['kind'] for sample in probes)
    checks['probe_samples_present']=counts['ping_sent']>0
    checks['probe_timestamps_present']=all('wall_ms' in sample and 'offset_ns' in sample for sample in probes)
    compact={key:value for key,value in report.items() if key not in ['latency_trace','arrival_trace','stage_trace']}
    ticks=[]
    log_path=root/(name+'.log')
    if log_path.exists():
        with log_path.open() as log:
            for line in log:
                if not line.endswith('\n'):break
                row=json.loads(line);fields=row.get('fields',{})
                if fields.get('message')=='runtime metrics':ticks.append(dict(wall_ms=timestamp_ms(row['timestamp']),fields=fields))
    summary={'name':name,'_metric_ticks':ticks,'client':compact,'capture_counts':dict(counters),'update_counts':dict(updates),
             'capture_sha256':digest.hexdigest(),'integrity_checks':checks,'text_gaps':gaps,'book_gaps':book_gaps,
             'generation_boundary_gaps':boundaries,'maximum_wall_monotonic_delta_disagreement_ms':clock_error,
             'maximum_probe_wall_monotonic_delta_disagreement_ms':probe_clock_error,
             'probe_counts':dict(counts),'unresolved_ping_sends':len({(p['generation'],p['sequence']) for p in probes if p['kind']=='ping_sent'}-{(p['generation'],p['sequence']) for p in probes if p['kind'] in ['ping_rtt','ping_timeout','ping_cancelled']}),'ping_rtt_ns':optional_distribution(s['elapsed_ns'] for s in probes if s['kind']=='ping_rtt')}
    return summary,probes


def signed_phase_histogram(db,symbol):
    rows=list(db.execute('SELECT b_ms-a_ms, COUNT(*) FROM matches WHERE symbol=? GROUP BY b_ms-a_ms ORDER BY b_ms-a_ms',(symbol,)))
    count=sum(n for _,n in rows)
    if not count:return None
    result={'count':count,'min':rows[0][0],'max':rows[-1][0]}
    for key,q in [('p50',.5),('p95',.95),('p99',.99)]:
        target=math.ceil(count*q);total=0
        for value,n in rows:
            total+=n
            if total>=target:result[key]=value;break
    return result


def probe_window(probes,start,end):
    rows=[row for row in probes if start<row['wall_ms']<end]
    return {'sent':sum(row['kind']=='ping_sent' for row in rows),
            'matching_pongs_received':sum(row['kind']=='ping_rtt' for row in rows),
            'timeouts_observed':sum(row['kind']=='ping_timeout' for row in rows),
            'rtt_ns_received':optional_distribution(row['elapsed_ns'] for row in rows if row['kind']=='ping_rtt'),
            'events':rows}


def correlate_gap(db,gap,side,other,probes,other_probes,kind="text_gaps"):
    own='a' if side==0 else 'b';control='b' if side==0 else 'a';start=gap['start_ms'];end=gap['end_ms']
    window_start=start if kind=='old_age_episodes' else end
    window_end=end if kind=='old_age_episodes' else end+2000
    rows=list(db.execute(f'SELECT {own}_ms-{control}_ms, {own}_age FROM matches WHERE {own}_gen=? AND {own}_ms>=? AND {own}_ms<=?',(gap['generation'],window_start,window_end)))
    delayed=[phase for phase,age in rows if age is not None and age>1000]
    overlaps=[dict(generation=row['generation'],start_ms=row['start_ms'],end_ms=row['end_ms'],overlap_ms=max(0,min(end,row['end_ms'])-max(start,row['start_ms']))) for row in other[kind] if row['start_ms']<end and row['end_ms']>start]
    counterpart_updates=db.execute('SELECT COUNT(*) FROM events WHERE side=? AND wall_ms>? AND wall_ms<?',(1-side,start,end)).fetchone()[0]
    evidence=dict(gap,gap_kind=kind,start_utc=utc(start),end_utc=utc(end),match_window_ms=[window_start,window_end],matched_updates_in_window=len(rows),
                  source_minus_counterpart_receipt_ms=optional_distribution(phase for phase,_ in rows),
                  matched_aged_updates=len(delayed),aged_source_minus_counterpart_receipt_ms=optional_distribution(delayed),
                  counterpart_updates_received_during_gap=counterpart_updates,counterpart_overlapping_gaps=overlaps,
                  source_probes_during_gap=probe_window(probes,start,end),counterpart_probes_during_gap=probe_window(other_probes,start,end))
    if delayed and evidence['aged_source_minus_counterpart_receipt_ms']['p50']>1000:
        evidence['observation']='matched_aged_updates_arrived_later_on_this_connection'
    elif overlaps:evidence['observation']='overlapping_'+kind
    else:evidence['observation']='no_strong_connection_specific_or_shared_gap_attribution'
    return evidence


def analyze(root,output,gap_ms=2000):
    root=Path(root);output=Path(output);output.mkdir()
    db=sqlite3.connect(output/'matches.sqlite')
    try:
        db.execute('PRAGMA temp_store=FILE');db.execute('PRAGMA cache_size=-32768')
        db.execute('CREATE TABLE events(side INTEGER,digest BLOB,ordinal INTEGER,symbol TEXT,generation INTEGER,wall_ms INTEGER,offset_ns INTEGER,age_ms INTEGER)')
        streams=[];probes=[]
        for side,name in enumerate(['a','b']):
            stream,trace=index_stream(root,name,side,db,gap_ms);streams.append(stream);probes.append(trace)
        db.execute('CREATE INDEX event_identity ON events(side,digest)')
        db.execute('CREATE TABLE counts AS SELECT side,digest,COUNT(*) n FROM events GROUP BY side,digest')
        db.execute('CREATE UNIQUE INDEX count_identity ON counts(side,digest)')
        db.execute('''CREATE TABLE matches AS SELECT a.symbol,a.generation a_gen,b.generation b_gen,
                    a.wall_ms a_ms,b.wall_ms b_ms,a.age_ms a_age,b.age_ms b_age
                    FROM events a JOIN counts ca ON ca.side=0 AND ca.digest=a.digest AND ca.n=1
                    JOIN events b ON b.side=1 AND b.digest=a.digest AND b.symbol=a.symbol
                    JOIN counts cb ON cb.side=1 AND cb.digest=b.digest AND cb.n=1 WHERE a.side=0''')
        db.execute('CREATE INDEX a_receipt ON matches(a_ms)');db.execute('CREATE INDEX b_receipt ON matches(b_ms)');db.commit()
        matching={}
        for symbol in ['BTC/USD','ETH/USD']:
            count=db.execute('SELECT COUNT(*) FROM matches WHERE symbol=?',(symbol,)).fetchone()[0]
            coverage=[count/stream['update_counts'].get(symbol,0) if stream['update_counts'].get(symbol,0) else 0 for stream in streams]
            matching[symbol]={'matched_unique_updates':count,'coverage':coverage,'b_minus_a_receipt_ms':signed_phase_histogram(db,symbol)}
        for side,stream in enumerate(streams):
            episodes=[]
            for generation,wall,age in db.execute('SELECT generation,wall_ms,age_ms FROM events WHERE side=? AND age_ms>1000 ORDER BY ordinal',(side,)):
                if not episodes or generation!=episodes[-1]['generation'] or wall-episodes[-1]['end_ms']>1000:
                    episodes.append(dict(generation=generation,start_ms=wall,end_ms=wall,updates=0,max_raw_age_ms=age))
                episodes[-1]['end_ms']=wall;episodes[-1]['updates']+=1;episodes[-1]['max_raw_age_ms']=max(age,episodes[-1]['max_raw_age_ms'])
            stream['old_age_episodes']=episodes
            old,future,missing=db.execute('SELECT COALESCE(SUM(age_ms>1000),0),COALESCE(SUM(age_ms< -1000),0),COALESCE(SUM(age_ms IS NULL),0) FROM events WHERE side=?',(side,)).fetchone()
            stream['raw_update_age_at_receipt_counts']={'past_over_1s':old,'future_over_1s':future,'missing_timestamp':missing}
        for side,stream in enumerate(streams):
            for kind in ['text_gaps','book_gaps','old_age_episodes']:
                stream[kind]=[correlate_gap(db,gap,side,streams[1-side],probes[side],probes[1-side],kind) for gap in stream[kind]]
                for episode in stream[kind]:
                    episode['source_runtime_metrics_during_gap']=[tick for tick in stream['_metric_ticks'] if episode['start_ms']<tick['wall_ms']<episode['end_ms']]
                    episode['counterpart_runtime_metrics_during_gap']=[tick for tick in streams[1-side]['_metric_ticks'] if episode['start_ms']<tick['wall_ms']<episode['end_ms']]
                if max(max(s['maximum_wall_monotonic_delta_disagreement_ms'],s['maximum_probe_wall_monotonic_delta_disagreement_ms']) for s in streams)>50:
                    for gap in stream[kind]:gap['observation']='local_clock_discontinuity_weakens_timing_attribution'
        for stream in streams:stream.pop('_metric_ticks')
        result={'integrity_accepted':all(all(stream['integrity_checks'].values()) for stream in streams),
                'matching_coverage_at_least_90_percent':all(min(row['coverage'])>=.9 for row in matching.values()),
                'gap_threshold_ms':gap_ms,'streams':streams,'matching':matching,
                'limitations':['Only unique exact update payloads are matched; duplicates/unmatched frames contribute to reported coverage, not invented pairings.',
                               'Arrival comparisons use one host wall clock at millisecond resolution. Per-generation monotonic disagreement is retained; clock jumps weaken attribution.',
                               'Ping RTT measures WebSocket peer handling plus client write/read/scheduling, not matching-engine RTT or one-way transit.',
                               'A probe timeout is an unobserved matching reply within the probe interval, not proof of packet loss. Unmatched expired replies are not retained; RTT tails are censored.',
                               'Simultaneous stalls on one host do not separate common network, upstream/gateway and host causes.',
                               'No packet capture was performed. Pre-frame TLS/read scheduling is not separately timed.',
                               'Exchange timestamp age is clock-sensitive: a constant clock offset can create old-age episodes on both connections without a transport stall.',
                               'Book quiet periods alone are not transport failures; text gaps, counterpart matching and probes are reported separately.',
                               'Generation boundaries are listed separately, not treated as same-connection monotonic gaps.',
                               'Active ping probes perturb the connection; absence of a reproduced stall is not proof the original issue is fixed.']}
        (output/'results.json').write_text(json.dumps(result,indent=2)+'\n')
        return result
    finally:db.close()


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--input',type=Path,required=True);parser.add_argument('--output',type=Path,required=True)
    parser.add_argument('--gap-ms',type=int,default=2000)
    args=parser.parse_args()
    if args.gap_ms<=0:parser.error('gap must be positive')
    result=analyze(args.input,args.output,args.gap_ms)
    print('integrity accepted',result['integrity_accepted'],'coverage accepted',result['matching_coverage_at_least_90_percent'],'text gaps',[len(s['text_gaps']) for s in result['streams']])


if __name__=='__main__':main()
