"""Predeclared activity-selected and independent-run attribution evaluation."""
from collections import Counter
from decimal import Decimal
import json
from pathlib import Path

from research.attribution import candidate_components
from research.attribution_scenarios import native_reductions
from research.bridge_pilot import REVISION, PREFIX, guard, sha, replay_tools
from research.execution import exact
from research.native_replay import validated_history
from rust.tools.replay_catalog import timestamp_ns


def utc(stamp):
    from datetime import datetime, timezone
    seconds, nanos = divmod(stamp, 10**9)
    return datetime.fromtimestamp(seconds, timezone.utc).strftime('%Y-%m-%dT%H:%M:%S')+f'.{nanos:09d}Z'


def trades_from(items, epoch, low, high):
    result = []
    for item in items:
        raw = json.loads(item['raw'], parse_float=str)
        for index in item['active_data_indices']:
            t = raw['message']['data'][index];stamp = timestamp_ns(t['timestamp'])
            if low <= stamp < high:
                result.append(dict(id=str(t['trade_id']), epoch=epoch, symbol=t['symbol'],
                    side=t['side'], price=t['price'], quantity=t['qty'], exchange_ns=stamp,
                    available_ns=item['frame_exchange_ns']))
    return result


def shifted_controls(trades, low, high, tolerance, shift=5*10**9):
    if (any(type(n) is not int or n < 0 for n in (low,high,tolerance,shift)) or low >= high):
        raise ValueError('Explicit nonnegative shifted-control support required')
    kept, excluded = [], []
    for event in trades:
        shifted = dict(event,exchange_ns=event['exchange_ns']+shift,
                       available_ns=event['available_ns']+shift)
        (kept if low+tolerance <= shifted['exchange_ns'] < high-tolerance else excluded).append(shifted)
    return kept, excluded


@exact
def metrics(reductions, trades, graph):
    total = sum((Decimal(t['quantity']) for t in trades), Decimal(0))
    unmatched = sum((Decimal(trades[i]['quantity']) for i in graph['unmatched_trade_indices']), Decimal(0))
    balanced = sum((Decimal(c['trade_quantity']) for c in graph['components']
                    if c['classification'] in ('isolated_equal_candidate', 'balanced_ambiguous_component')), Decimal(0))
    residuals = [reductions[r]['exchange_ns']-trades[t]['exchange_ns']
                 for c in graph['components'] for t,r in c['edges']]
    return dict(trades=len(trades), trade_quantity=str(total), candidate_quantity=str(total-unmatched),
        candidate_fraction=str((total-unmatched)/total) if total else None,
        balanced_quantity=str(balanced), guaranteed_executed_quantity='0',
        component_classes=dict(Counter(c['classification'] for c in graph['components'])),
        candidate_edges=graph['candidate_edges'],
        candidate_residual_ns={'min':min(residuals),'max':max(residuals)} if residuals else None,
        unmatched_trades=len(graph['unmatched_trade_indices']),
        unmatched_reductions=len(graph['unmatched_reduction_indices']),
        excluded_reductions=dict(Counter(graph['excluded_reductions'].values())))


def run(root, binary, output, *, independent_control_extension=False, only_independent=False):
    if not output.resolve().is_relative_to(root.resolve()):
        raise ValueError('Evaluation outputs must count against the working-root budget')
    fetch_range, iter_range = replay_tools()
    output.mkdir(exist_ok=False)
    report = dict(schema_version=1, completed=False, selection=[], cases=[],
        independent_control_extension=independent_control_extension,only_independent=only_independent,
        protocol_sha256=sha(Path(__file__).with_name('reconciliation_evaluation_protocol.md')),
        exact_maker_attribution='not_established', binary_sha256=sha(binary))
    def save():
        (output/'summary.json').write_text(json.dumps(report, indent=2))
    def fetch(revision, prefix, start, end, feed):
        guard(root)
        return fetch_range('cheoso/kraken_trading', revision, prefix, root/'cache',
            start, end, feed, 'BTC/USD', max_cache_bytes=512*1024**2, reserve_bytes=1024**3)
    save()
    try:
        for start in ('2026-12-10T03:10:00Z', '2026-12-10T04:10:00Z', '2026-12-10T05:10:00Z'):
            low = timestamp_ns(start);end = utc(low+10*10**9)
            cache = fetch(REVISION, PREFIX, start, end, 'trades')
            items = list(iter_range(cache, start, end, 'trades', 'BTC/USD'))
            ts = trades_from(items, 'selection-only', low, low+10*10**9)
            report['selection'].append(dict(start=start, trades=len(ts)))
        ranking = sorted(report['selection'], key=lambda x:(x['trades'], x['start']))
        report['frozen_regimes'] = {'quiet':ranking[0], 'busy':ranking[-1]}
        save()
        print(json.dumps({'phase':'regimes_frozen','selection':report['frozen_regimes']}),flush=True)
        windows = []
        for regime in ('quiet','busy'):
            low = timestamp_ns(report['frozen_regimes'][regime]['start'])
            windows.append((regime, REVISION, PREFIX, low+15*10**9, low+36*10**9,
                            low+20*10**9, low+30*10**9))
        a = timestamp_ns('2026-12-10T11:37:14.644157632Z');b = a+10*10**9
        windows.append(('independent-run','e95b49bd058c90252032357c22fdb8eb4a5e6269',
            'derived/replay/v1/pilot-20261211T0203Z',a,b+(6*10**9 if independent_control_extension else 0),
            a+2*10**9,b-2*10**9))
        if only_independent:windows=windows[-1:]
        for name, revision, prefix, low, high, active_low, active_high in windows:
            entry = dict(name=name, revision=revision, prefix=prefix, support=[utc(low),utc(high)],
                         evaluation=[utc(active_low),utc(active_high)], status='incomplete')
            report['cases'].append(entry);save()
            try:
                cache = fetch(revision,prefix,utc(low),utc(high),'level3')
                records = list(validated_history(iter_range(cache,utc(low),utc(high),'level3','BTC/USD'),
                    binary,100,symbol='BTC/USD',max_records=250_000,max_output_bytes=256*1024**2))
                lsegments = {r['segment'] for r in records}
                tcache = fetch(revision,prefix,utc(low),utc(high),'trades')
                titems = list(iter_range(tcache,utc(low),utc(high),'trades','BTC/USD'))
                tsegments = {r['segment'] for r in titems}
                manifest = json.loads((cache/'manifest.json').read_text())
                if len(lsegments) != 1 or len(tsegments) != 1:raise ValueError('Continuous per-feed epochs required')
                ls,ts = next(iter(lsegments)),next(iter(tsegments))
                if manifest['segments'][ls]['source'] != manifest['segments'][ts]['source']:
                    raise ValueError('Different source feeds cannot establish the declared epoch')
                epoch=f'{revision}:l3-{ls}:trade-{ts}'
                reductions=native_reductions(records,epoch=epoch)
                trades=trades_from(titems,epoch,active_low,active_high)
                resets=[r['native']['exchange_ns'] for r in records
                        if r['native']['kind']=='snapshot' and not r['derived_checkpoint']]
                excluded=[t for t in trades if any(abs(t['exchange_ns']-s)<=10_000_000 for s in resets)]
                excluded_ids={t['id'] for t in excluded};trades=[t for t in trades if t['id'] not in excluded_ids]
                entry.update(native_records=len(records),reductions=len(reductions),excluded_boundary_trades=len(excluded),
                    excluded_boundary_quantity=str(sum((Decimal(t['quantity']) for t in excluded),Decimal(0))),
                    feed_segments={'level3':ls,'trades':ts}, sensitivities=[])
                for tolerance in (0,100_000,1_000_000,10_000_000):
                    graph=candidate_components(reductions,trades,tolerance)
                    shifted,outside=shifted_controls(trades,low,high,tolerance)
                    reset_controls=[t for t in shifted if any(abs(t['exchange_ns']-s)<=10_000_000 for s in resets)]
                    reset_ids={t['id'] for t in reset_controls};shifted=[t for t in shifted if t['id'] not in reset_ids]
                    control=candidate_components(reductions,shifted,tolerance)
                    entry['sensitivities'].append(dict(tolerance_ns=tolerance,
                        unshifted=metrics(reductions,trades,graph),shifted_plus_5s=metrics(reductions,shifted,control),
                        shifted_excluded_outside_support=dict(trades=len(outside),
                            quantity=str(sum((Decimal(t['quantity']) for t in outside),Decimal(0)))),
                        shifted_excluded_snapshot_reset=dict(trades=len(reset_controls),
                            quantity=str(sum((Decimal(t['quantity']) for t in reset_controls),Decimal(0))))))
                    if tolerance==100_000:
                        (output/f'graph-{name}.json').write_text(json.dumps(graph,indent=2))
                primary=entry['sensitivities'][1]
                fraction=primary['unshifted']['candidate_fraction'];control=primary['shifted_plus_5s']['candidate_fraction']
                entry['hypothesis']=('non_evaluable_zero_trades' if fraction is None else
                    'non_evaluable_shifted_coverage' if control is None else
                    'supported_in_this_window' if Decimal(fraction)>=Decimal('0.9') and Decimal(control)<Decimal('0.1') else 'rejected')
                entry['status']='completed'
                (output/f'inputs-{name}.json').write_text(json.dumps(dict(
                    reductions=reductions,trades=trades,support_ns=[low,high]),indent=2))
                guard(root)
            except Exception as error:
                entry.update(status='failed_retained',failure={'type':type(error).__name__,'message':str(error)})
            save()
            print(json.dumps({'phase':'window','name':name,'status':entry['status'],
                              'hypothesis':entry.get('hypothesis')}),flush=True)
        report['completed']=all(c['status']=='completed' for c in report['cases'])
        report['storage']=guard(root);save()
        return report
    except Exception as error:
        report['failure']={'type':type(error).__name__,'message':str(error)};save();raise


if __name__ == '__main__':
    import argparse
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--working-root', required=True, type=Path)
    parser.add_argument('--binary', required=True, type=Path)
    parser.add_argument('--output', required=True, type=Path)
    parser.add_argument('--independent-control-extension',action='store_true')
    parser.add_argument('--only-independent',action='store_true')
    args = parser.parse_args()
    result = run(args.working_root,args.binary,args.output,
                 independent_control_extension=args.independent_control_extension,
                 only_independent=args.only_independent)
    print(json.dumps({'completed':result['completed'], 'cases':len(result['cases'])}))
