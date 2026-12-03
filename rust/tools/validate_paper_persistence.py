#!/usr/bin/env python3
"""Verify cumulative paper-account state across bounded public-feed restarts."""
import argparse
import hashlib
import json
from pathlib import Path
from compare_saved_feed import run_wait
from validate_depth100_recording import inventory


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output',type=Path,required=True)
    parser.add_argument('--seconds',type=int,default=60)
    parser.add_argument('--bin-dir',type=Path,default=Path(__file__).resolve().parents[1]/'target/release')
    args=parser.parse_args()
    if args.seconds<10:parser.error('seconds must be at least 10')
    root=args.output.resolve();root.mkdir();binary=args.bin_dir.resolve()/'bruit'
    config=root/'config.toml';state=root/'account.jsonl'
    config.write_text('symbols = ["BTC/USD", "ETH/USD"]\ndepth = 100\n[strategy]\nenabled = true\nquantity = "0.0001"\nimbalance_threshold = "0.2"\ncooldown_ms = 1000\n[simulation]\nslippage_bps = "0"\nstate_path = '+json.dumps(str(state))+'\n')
    results={'status':'running','runs':[],'binary_sha256':hashlib.sha256(binary.read_bytes()).hexdigest(),
             'limitations':['Bounded public/paper runs, not strategy evaluation or real orders.','Metrics fills are per process; portfolio fills are cumulative.','Freshness acceptance is reported separately without changing its production limit.']}
    destination=root/'results.json'
    def save():destination.write_text(json.dumps(results,indent=2)+'\n')
    save();previous=0
    try:
        for index in range(2):
            name=f'paper-{index+1}';capture=root/(name+'.jsonl')
            report=run_wait([str(binary),'--config',str(config),'paper','--duration-secs',str(args.seconds),'--record',str(capture)],root,name,args.seconds+30)
            contents=inventory(capture);metrics=report['metrics'];fills=report['portfolio']['fills']
            with state.open() as stream:
                for line in stream: checkpoint=json.loads(line)
            persisted=checkpoint['state']['broker']
            checks={'resumed_correctly':report['paper_account_resumed']==bool(index),'fill_delta':fills-previous==metrics['fills'],
                    'books_accounted':report['events']+metrics['stale_events']+metrics['shutdown_events']+metrics['queue_overflows']==metrics['book_updates']==contents['books'],
                    'messages_accounted':metrics['messages']==contents['messages'],'recorded_count':metrics['recorded']==contents['records'],
                    'no_overflow':metrics['queue_overflows']==0,'both_symbols_received':all(report['events_by_symbol'].get(sym,0)>0 for sym in ['BTC/USD','ETH/USD']),
                    'rejection_reasons_accounted':metrics['stale_events']==sum(metrics[key] for key in ['stale_generation_events','stale_local_events','stale_exchange_events']),
                    'durable_financials':persisted['portfolio']==report['portfolio'],
                    'durable_cancellations':persisted['canceled']==report['canceled_orders'],
                    'no_saved_pending_on_clean_stop':not persisted['pending']}
            results['runs'].append({'name':name,'client':report,'inventory':contents,'checks':checks,'functional_accepted':all(checks.values()),'freshness_accepted':metrics['stale_events']==0,'journal_bytes':state.stat().st_size})
            save();print(name,'resumed',report['paper_account_resumed'],'total/new fills',fills,metrics['fills'],'functional accepted',all(checks.values()),flush=True)
            previous=fills
        results['status']='passed' if all(row['functional_accepted'] for row in results['runs']) else 'failed'
    except BaseException as error:
        results['status']='failed';results['error']=str(error);raise
    finally:save()
    if results['status']!='passed':raise SystemExit('Persistent paper validation failed; evidence retained')


if __name__=='__main__':main()
