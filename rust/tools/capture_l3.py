#!/usr/bin/env python3
"""Read-only authenticated L3 + public trades capture, bounded and replay-verified.

Credentials are inherited from the environment, never written into configurations.
Each feed has its own lifecycle, receipt timestamps and raw capture. No cross-feed
execution/cancellation labels are inferred. Failures are retained, never restarted.
"""
import argparse
from collections import deque
import json
import os
from pathlib import Path
import signal
import shutil
import stat
import subprocess
import time
from collector_environment import identity, observe_egress, process_pressure
from shard_io import compress_file_zstd


def progress_counts(metrics):
    # Missing counters from an older binary remain unknown, not invented zeros.
    return {key:metrics.get(key) for key in ['messages','stale_events','reconnects','queue_overflows',
            'stale_exchange_events','stale_local_events','stale_generation_events']}


def storage_observation(root):
    """Count all file sizes under root without following symlinks, plus real free space."""
    total=0;pending=[root]
    while pending:
        with os.scandir(pending.pop()) as entries:
            for entry in entries:
                try:info=entry.stat(follow_symlinks=False)
                except FileNotFoundError:continue
                if stat.S_ISDIR(info.st_mode):pending.append(entry.path)
                else:total+=info.st_size
    return {'root':str(root),'file_bytes':total,'filesystem_free_bytes':shutil.disk_usage(root).free}


def storage_error(observation,total_mib,headroom_mib):
    if observation['file_bytes']>=(total_mib-headroom_mib)*1024**2:
        return 'total storage budget reached (shutdown headroom reserved)'
    if observation['filesystem_free_bytes']<=headroom_mib*1024**2:
        return 'filesystem free space reached shutdown headroom'
    return None


def assess(report, replays):
    checks={}
    for name,payload in [('level3','book_updates'),('trades','trades')]:
        native=report[name];metrics=native['metrics'];replay=replays[name]
        checks[name]={
            'ready':metrics['market_sessions_ready']>0,
            'payloads_present':metrics[payload]>0,
            'no_overflow':metrics['queue_overflows']==0,
            'no_session_failure':not metrics['market_failures'],
            'no_reconnect':metrics['reconnects']==0,
            'live_accounting':native['events']+metrics['stale_events']==metrics[payload],
            'record_count':replay['metrics']['recorded']==metrics['recorded'],
            'message_count':replay['metrics']['messages']==metrics['messages'],
            'payload_count':replay['events']==metrics[payload],
        }
    integrity=all(all(row.values()) for row in checks.values())
    fresh=all(report[name]['metrics']['stale_events']==0 for name in ['level3','trades'])
    return {'checks':checks,'integrity_accepted':integrity,'freshness_accepted':fresh,'accepted':integrity and fresh}


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output',type=Path,required=True)
    parser.add_argument('--seconds',type=int,default=1800)
    parser.add_argument('--depth',type=int,choices=[10,100,1000],default=100)
    parser.add_argument('--symbols',nargs='+',default=['BTC/USD','ETH/USD'])
    parser.add_argument('--bin-dir',type=Path,default=Path(__file__).resolve().parents[1]/'target/release')
    parser.add_argument('--max-capture-mib',type=int,default=2048,help='per feed; 0 disables this cap when a total storage budget is enabled')
    parser.add_argument('--max-total-disk-mib',type=int,default=0,help='combined file budget under --storage-root; 0 disables the shared guard')
    parser.add_argument('--storage-root',type=Path,help='count all files here, including other runs/builds; defaults to the new output directory')
    parser.add_argument('--disk-headroom-mib',type=int,default=512,help='reserve within the shared budget and minimum actual free filesystem space')
    parser.add_argument('--max-rss-mib',type=int,default=512,help='combined collector process')
    parser.add_argument('--max-log-mib',type=int,default=64)
    parser.add_argument('--startup-timeout-secs',type=int,default=60)
    parser.add_argument('--application-ping-interval-ms',type=int,default=0,help='optional Kraken JSON ping; 0 disables, otherwise 1000..60000 ms')
    parser.add_argument('--observe-egress',action='store_true',help='best-effort public IP/colo observation from a separate Kraken HTTPS trace request')
    parser.add_argument('--compress',choices=['none','zstd'],default='zstd',help='post-replay zstd compression of raw captures (default: zstd)')
    args=parser.parse_args()
    if args.application_ping_interval_ms!=0 and not 1000<=args.application_ping_interval_ms<=60000:
        parser.error('application ping interval must be zero or 1000..60000 ms')
    if args.seconds<10 or min(args.max_rss_mib,args.max_log_mib,args.startup_timeout_secs,args.disk_headroom_mib)<=0 or min(args.max_capture_mib,args.max_total_disk_mib)<0:
        parser.error('seconds >=10, positive RSS/log/startup/headroom and nonnegative storage limits required')
    if args.max_capture_mib==0 and args.max_total_disk_mib==0:
        parser.error('disabling per-feed caps requires --max-total-disk-mib')
    if args.max_total_disk_mib and args.max_total_disk_mib<=args.disk_headroom_mib:
        parser.error('total disk budget must exceed shutdown headroom')
    if args.storage_root is not None and not args.max_total_disk_mib:
        parser.error('--storage-root requires --max-total-disk-mib')
    if not os.environ.get('KRAKEN_API_KEY') or not os.environ.get('KRAKEN_API_SECRET'):
        parser.error('KRAKEN_API_KEY and KRAKEN_API_SECRET must be set in the environment (do not put them in arguments or files)')
    trace_capacity=max(10000,args.seconds*4)
    if trace_capacity>1_000_000:
        parser.error('requested probe trace exceeds client capacity; use shorter capture segments')
    root=args.output.resolve();storage_root=(args.storage_root or root).resolve()
    if args.max_total_disk_mib and storage_root!=root:
        if not storage_root.is_dir() or storage_root not in root.parents:
            parser.error('--storage-root must be an existing ancestor of the output directory')
    root.mkdir(parents=True)
    config=root/'config.toml';raw=root/'raw';binary=args.bin_dir.resolve()/'bruit'
    config.write_text('symbols = '+json.dumps(args.symbols)+'\ndepth = '+str(args.depth)+'\nqueue_capacity = 4096\nmetrics_interval_secs = 5\nlatency_trace_capacity = '+str(trace_capacity)+'\nlatency_trace_freshness = false\nlatency_probe_interval_ms = 1000\n')
    with config.open('a') as output:
        output.write('l3_application_ping_interval_ms = '+str(args.application_ping_interval_ms)+'\n')
    manifest={'status':'running','seconds_requested':args.seconds,'depth':args.depth,'symbols':args.symbols,'credentials':'environment only; read-only token request','limits':{'capture_mib_per_feed':args.max_capture_mib,'rss_mib_process':args.max_rss_mib,'log_mib':args.max_log_mib,'startup_seconds':args.startup_timeout_secs}}
    manifest['limits'].update(total_disk_mib=args.max_total_disk_mib,storage_root=str(storage_root),disk_headroom_mib=args.disk_headroom_mib,storage_poll_seconds=5)
    manifest['identity']=identity(binary,Path(__file__).resolve().parents[1])
    if args.observe_egress:manifest['egress_observation']=observe_egress()
    host_history=deque(maxlen=12);next_host_sample=0;host_failures=0
    destination=root/'results.json'
    def save():destination.write_text(json.dumps(manifest,indent=2)+'\n')
    save();child=None;replay_child=None;started=time.monotonic();ready=set();peak_rss=0;latest={};last_storage_check=None
    def check_storage(force=False):
        nonlocal last_storage_check
        if not args.max_total_disk_mib:return
        now=time.monotonic()
        if not force and last_storage_check is not None and now-last_storage_check<5:return
        manifest['storage']=storage_observation(storage_root);last_storage_check=now;save()
        problem=storage_error(manifest['storage'],args.max_total_disk_mib,args.disk_headroom_mib)
        if problem:raise RuntimeError(problem)
    try:
        check_storage(force=True)
        command=[str(binary),'--json-logs','--config',str(config),'--duration-secs',str(args.seconds),'--record',str(raw),'collect-l3']
        with (root/'client.json').open('w') as out,(root/'client.log').open('w') as err,(root/'client.log').open() as logs:
            child=subprocess.Popen(command,stdin=subprocess.DEVNULL,stdout=out,stderr=err)
            manifest['command']=command;manifest['pid']=child.pid;save();next_progress=0
            while child.poll() is None:
                elapsed=time.monotonic()-started
                check_storage()
                if elapsed>=next_host_sample:
                    host_history.append(process_pressure(child.pid));next_host_sample=elapsed+5
                    manifest['recent_host_pressure']=list(host_history)
                while True:
                    offset=logs.tell();line=logs.readline()
                    if not line.endswith('\n'):logs.seek(offset);break
                    row=json.loads(line);fields=row.get('fields',{})
                    if fields.get('message')=='L3 collection session failed':
                        if host_failures<128:
                            context={'failure_timestamp':row.get('timestamp'),'feed':fields.get('feed'),'generation':fields.get('generation'),
                                'preceding_host_observations':list(host_history),'observed_after_warning':process_pressure(child.pid)}
                            with (root/'host-failure-context.jsonl').open('a') as output:
                                output.write(json.dumps(context)+'\n')
                        else:manifest['host_failure_context_omitted']=host_failures-127
                        host_failures+=1
                    if fields.get('message')=='L3 capture feed ready':ready.add(fields['feed'])
                    if fields.get('message')=='L3 capture progress' and fields.get('feed') in ['level3','trade']:
                        name='trades' if fields['feed']=='trade' else 'level3'
                        latest[name]=progress_counts(fields)
                    peak_rss=max(peak_rss,fields.get('peak_rss_bytes',0))
                if peak_rss>args.max_rss_mib*1024**2:raise RuntimeError('collector RSS limit exceeded')
                for name in ['level3','trades']:
                    path=raw/(name+'.jsonl')
                    if args.max_capture_mib and path.exists() and path.stat().st_size>args.max_capture_mib*1024**2:raise RuntimeError(name+' capture limit exceeded')
                if (root/'client.log').stat().st_size>args.max_log_mib*1024**2:raise RuntimeError('log limit exceeded')
                if elapsed>=args.startup_timeout_secs and ready!={'level3','trade'}:raise RuntimeError('startup readiness timeout; inspect client.log')
                if elapsed>args.seconds+30:raise RuntimeError('collector shutdown timeout')
                if elapsed>=next_progress:
                    manifest.update(elapsed_seconds=elapsed,feeds_ready=sorted(ready),peak_rss_bytes=peak_rss,latest_observations=latest);save()
                    print('elapsed',round(elapsed),'seconds',json.dumps(latest),flush=True);next_progress=elapsed+60
                time.sleep(1)
        if child.returncode:raise RuntimeError('collector failed; inspect client.log')
        capture_elapsed=time.monotonic()-started
        check_storage(force=True)
        for name in ['level3','trades']:
            if args.max_capture_mib and (raw/(name+'.jsonl')).stat().st_size>args.max_capture_mib*1024**2:raise RuntimeError(name+' final capture exceeds limit')
        if (root/'client.log').stat().st_size>args.max_log_mib*1024**2:raise RuntimeError('final log exceeds limit')
        report=json.loads((root/'client.json').read_text())
        latest={name:progress_counts(report[name]['metrics']) for name in ['level3','trades']}
        manifest['latest_observations']=latest
        print('elapsed',round(capture_elapsed),'seconds (final)',json.dumps(latest),flush=True)
        usage=report.get('process_resources')
        if usage and usage['peak_rss_bytes']>args.max_rss_mib*1024**2:raise RuntimeError('final collector RSS exceeds limit')
        manifest['status']='captured';save();replays={}
        for name in ['level3','trades']:
            command=[str(binary),'--config',str(config),'replay-l3',str(raw/(name+'.jsonl'))]
            if name=='trades':command.append('--trades')
            with (root/(name+'-replay.json')).open('w') as out,(root/(name+'-replay.log')).open('w') as err:
                check_storage(force=True)
                replay_started=time.monotonic()
                replay_child=subprocess.Popen(command,stdout=out,stderr=err)
                while replay_child.poll() is None:
                    check_storage()
                    if time.monotonic()-replay_started>max(60,args.seconds):raise RuntimeError(name+' integrity replay timed out')
                    time.sleep(1)
            if replay_child.returncode:raise RuntimeError(name+' integrity replay failed; inspect replay log')
            replays[name]=json.loads((root/(name+'-replay.json')).read_text())
        check_storage(force=True)
        if args.compress=='zstd':
            comp_files={}
            for name in ['level3','trades']:
                src=raw/(name+'.jsonl');dst=raw/(name+'.jsonl.zst')
                uncomp_bytes=src.stat().st_size
                comp_bytes,comp_sha=compress_file_zstd(src,dst)
                check_storage(force=True)
                if dst.stat().st_size!=comp_bytes:raise RuntimeError(name+' compressed size mismatch')
                src.unlink()
                comp_files['raw/'+name+'.jsonl.zst']={'bytes':comp_bytes,'uncompressed_bytes':uncomp_bytes,'sha256':comp_sha}
            manifest['raw_compression']={'codec':'zstd','files':comp_files}
            check_storage(force=True)
        manifest.update(assess(report,replays));manifest['duration_completed']=capture_elapsed>=args.seconds
        manifest['capture_elapsed_seconds']=capture_elapsed
        manifest['accepted']=manifest['accepted'] and manifest['duration_completed']
        manifest['status']='completed';manifest['elapsed_seconds']=time.monotonic()-started;save()
        print('completed',destination,'integrity accepted',manifest['integrity_accepted'],'freshness accepted',manifest['freshness_accepted'],flush=True)
    except BaseException as error:
        manifest.update(status='interrupted' if isinstance(error,KeyboardInterrupt) else 'failed',error=str(error),elapsed_seconds=time.monotonic()-started,latest_observations=latest);save();raise
    finally:
        for process in [replay_child,child]:
            if process is not None and process.poll() is None:
                process.send_signal(signal.SIGINT)
                try:process.wait(timeout=10)
                except subprocess.TimeoutExpired:process.kill();process.wait()


if __name__=='__main__':main()
