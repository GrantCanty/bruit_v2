#!/usr/bin/env python3
"""Capture two independent native feeds with bounded probe-only diagnostics.

Public feed and simulated paper accounts only. No credentials or real orders.
"""
import argparse
from contextlib import ExitStack
import datetime
import hashlib
import json
from pathlib import Path
import signal
import subprocess
import time
from validate_runtime_soak import resource_samples


def check_startup(latest, elapsed, deadline):
    if elapsed < deadline:
        return
    missing=[name for name in ['a','b'] if latest.get(name,{}).get('market_sessions_ready',0)<1]
    if missing:
        raise RuntimeError('startup readiness timeout: '+', '.join(missing)+' never validated all configured books; inspect connection failures before rerunning')


def parse_args(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output',type=Path,required=True)
    parser.add_argument('--seconds',type=int,default=1800,help='capture duration in seconds (minimum 10; no duration upper limit)')
    parser.add_argument('--bin-dir',type=Path,default=Path(__file__).resolve().parents[1]/'target/release')
    parser.add_argument('--max-capture-mib',type=int,default=2048)
    parser.add_argument('--max-rss-mib',type=int,default=512)
    parser.add_argument('--gap-ms',type=int,default=2000)
    parser.add_argument('--startup-timeout-secs',type=int,default=60)
    args=parser.parse_args(argv)
    if args.seconds<10 or min(args.max_capture_mib,args.max_rss_mib,args.gap_ms,args.startup_timeout_secs)<=0:
        parser.error('seconds >=10 and positive limits required')
    return args


def main():
    args=parse_args()
    root=args.output.resolve();root.mkdir();binary=args.bin_dir.resolve()/'bruit'
    manifest={'status':'running','seconds_requested':args.seconds,'started_utc':datetime.datetime.now(datetime.timezone.utc).isoformat(),
              'binary_sha256':hashlib.sha256(binary.read_bytes()).hexdigest(),'clients':[],
              'configuration':{'symbols':['BTC/USD','ETH/USD'],'depth':100,'mode':'paper','probe_interval_ms':1000,
                               'latency_trace_freshness':False,'max_event_age_ms':1000,'gap_ms':args.gap_ms},
              'limits':{'capture_mib_per_client':args.max_capture_mib,'rss_mib_per_client':args.max_rss_mib,'log_mib_per_client':32,'startup_timeout_seconds':args.startup_timeout_secs}}
    destination=root/'results.json'
    def save():destination.write_text(json.dumps(manifest,indent=2)+'\n')
    save();children=[];latest={};started=time.monotonic()
    try:
        with ExitStack() as stack:
            readers={};resources={}
            for name in ['a','b']:
                config=root/(name+'.toml')
                config.write_text('symbols = ["BTC/USD", "ETH/USD"]\ndepth = 100\nqueue_capacity = 1024\nmetrics_interval_secs = 5\nlatency_trace_capacity = '+str(max(10000,args.seconds*4))+'\nlatency_trace_freshness = false\nlatency_probe_interval_ms = 1000\n[strategy]\nenabled = true\nquantity = "0.0001"\nimbalance_threshold = "0.2"\ncooldown_ms = 1000\n[simulation]\nslippage_bps = "0"\n')
                command=[str(binary),'--json-logs','--config',str(config),'paper','--duration-secs',str(args.seconds),'--record',str(root/(name+'.jsonl'))]
                stdout=stack.enter_context((root/(name+'.json')).open('w'))
                stderr=stack.enter_context((root/(name+'.log')).open('w'))
                child=subprocess.Popen(command,stdin=subprocess.DEVNULL,stdout=stdout,stderr=stderr)
                children.append(child);readers[name]=stack.enter_context((root/(name+'.log')).open())
                resources[name]=stack.enter_context((root/(name+'-resources.jsonl')).open('w'))
                manifest['clients'].append({'name':name,'pid':child.pid,'command':command})
            save();next_progress=0
            while any(child.poll() is None for child in children):
                elapsed=time.monotonic()-started
                for name,child in zip(['a','b'],children,strict=True):
                    for sample in resource_samples(readers[name],elapsed):
                        latest[name]=sample;resources[name].write(json.dumps(sample)+'\n');resources[name].flush()
                        if sample['peak_rss_kib']>args.max_rss_mib*1024:raise RuntimeError(name+' RSS limit exceeded')
                    capture=root/(name+'.jsonl')
                    if capture.exists() and capture.stat().st_size>args.max_capture_mib*1024**2:raise RuntimeError(name+' capture limit exceeded')
                    if (root/(name+'.log')).stat().st_size>32*1024**2:raise RuntimeError(name+' log limit exceeded')
                    if child.poll() not in (None,0):raise RuntimeError(name+' client exited unsuccessfully; inspect log')
                check_startup(latest,elapsed,args.startup_timeout_secs)
                if elapsed>args.seconds+30:raise RuntimeError('paired capture shutdown timeout')
                if elapsed>=next_progress:
                    manifest['latest_observations']=latest;manifest['elapsed_seconds']=elapsed;save()
                    print('elapsed',round(elapsed),'seconds',json.dumps({key:{field:value.get(field) for field in ['messages','stale_events','reconnects','queue_overflows']} for key,value in latest.items()}),flush=True)
                    next_progress=elapsed+60
                time.sleep(1)
            if any(child.returncode for child in children):raise RuntimeError('paired client failure')
        manifest['status']='captured';manifest['elapsed_seconds']=time.monotonic()-started;save()
        from analyze_paired_stalls import analyze
        analysis=analyze(root,root/'analysis',args.gap_ms)
        manifest['status']='completed';manifest['analysis_path']=str(root/'analysis/results.json')
        manifest['integrity_accepted']=analysis['integrity_accepted'];manifest['text_gap_episodes']=sum(len(s['text_gaps']) for s in analysis['streams']);manifest['old_age_episodes']=sum(len(s['old_age_episodes']) for s in analysis['streams']);save()
        print('completed',destination,'integrity accepted',manifest['integrity_accepted'],'text-gap episodes',manifest['text_gap_episodes'],flush=True)
    except BaseException as error:
        manifest['status']='interrupted' if isinstance(error,KeyboardInterrupt) else 'failed'
        manifest['error']=str(error);manifest['latest_observations']=latest;manifest['elapsed_seconds']=time.monotonic()-started;save();raise
    finally:
        for child in children:
            if child.poll() is None:
                child.send_signal(signal.SIGINT)
                try:child.wait(timeout=10)
                except subprocess.TimeoutExpired:child.kill();child.wait()


if __name__=='__main__':main()
