"""Bounded pinned-data software pilot; run remotely, never collect live data.

Run with ``python -m research.bridge_pilot --help`` from a source checkout.
Publication is a separate immutable operation; this module handles no secrets.
"""
import argparse
from collections import Counter
from decimal import Decimal, ROUND_DOWN, localcontext
import hashlib
import json
from pathlib import Path
import shutil

from research.execution import Simulator
from research.historical_execution import HistoricalExecution
from research.latency import Clock, Distribution, Profile, STAGES
from research.market_replay import compact_reconstruction
from research.native_replay import validated_history
from research.trade_replay import TradeReplay
from rust.tools.replay_catalog import timestamp_ns

REVISION = 'bea43f1580fa6978e12bc4ebbfcf57cbb36ec278'
PREFIX = 'derived/replay/v1/overlap-pilot-20261211T0229Z'
START = '2026-12-10T03:00:05Z'
END = '2026-12-10T03:00:07Z'
POLICY_CASES = (('none','0'),('passive','0.001'),('passive','0.01'),
                ('aggressive','0.001'),('aggressive','0.01'))


def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def guard(root):
    used = sum(p.stat().st_size for p in root.rglob('*') if p.is_file())
    free = shutil.disk_usage(root).free
    if used > 4*1024**3 or free < 1024**3:
        raise ValueError('Pilot total working budget or reserve reached')
    return dict(working_bytes=used, free_bytes=free, total_bytes=shutil.disk_usage(root).total)


def replay_tools():
    # Existing tools are also standalone CLIs and use sibling module imports.
    import sys
    directory = str(Path(__file__).resolve().parents[1]/'rust/tools')
    if directory not in sys.path:sys.path.insert(0, directory)
    from replay_hub import fetch_range
    from replay_dataset import iter_range
    return fetch_range, iter_range


def run(root, binary, output, modes=('conservative',), *,
        profile_keys=('idealized','colocation','custom'), seeds=(0,1,2,3,4),
        policy_cases=POLICY_CASES):
    from research.attribution_scenarios import MODES
    if not modes or len(set(modes)) != len(modes) or any(m not in MODES for m in modes):
        raise ValueError('Unique supported attribution modes required')
    if (not profile_keys or len(set(profile_keys)) != len(profile_keys)
            or any(p not in ('idealized','colocation','custom') for p in profile_keys)
            or not seeds or len(set(seeds)) != len(seeds)
            or any(type(s) is not int or not 0 <= s <= 4 for s in seeds)
            or not policy_cases or len(set(policy_cases)) != len(policy_cases)
            or any(c not in POLICY_CASES for c in policy_cases)):
        raise ValueError('Bounded subsets of the predeclared profile/seed/policy cases required')
    if not output.resolve().is_relative_to(root.resolve()):
        raise ValueError('Pilot outputs must count against the working-root budget')
    fetch_range, iter_range = replay_tools()
    output.mkdir(exist_ok=False)
    report = {'schema_version': 1, 'accepted': False, 'dataset_revision': REVISION,
              'dataset_prefix': PREFIX, 'window': [START, END], 'cases': [],
              'attribution_modes': list(modes),
              'sampling':dict(profile_keys=list(profile_keys),seeds=list(seeds),policy_cases=list(policy_cases)),
              'protocol_sha256': sha(Path(__file__).with_name('bridge_pilot_protocol.md')),
              'binary_sha256': sha(binary), 'source_sha256': {
                  p.name: sha(p) for p in Path(__file__).parent.glob('*.py')},
              'scope': 'Conditional bridge software only; no guaranteed maker attribution, edge or physical latency claim.'}
    if modes != ('conservative',):
        report['sensitivity_protocol_sha256'] = sha(Path(__file__).with_name('attribution_sensitivity_protocol.md'))
    def save():
        (output/'summary.json').write_text(json.dumps(report, indent=2))
    save()
    try:
        guard(root)
        lcache = fetch_range('cheoso/kraken_trading', REVISION, PREFIX, root/'cache',
                             START, END, 'level3', 'BTC/USD',
                             max_cache_bytes=512*1024**2, reserve_bytes=1024**3)
        records = list(validated_history(iter_range(lcache, START, END, 'level3', 'BTC/USD'),
                       binary, 100, symbol='BTC/USD', max_records=250_000,
                       max_output_bytes=256*1024**2))
        segments = {r['segment'] for r in records}
        if len(segments) != 1:raise ValueError('Pilot requires one L3 coverage epoch')
        final = next(r['state_sha256'] for r in reversed(records) if r['native']['kind'] in ('snapshot', 'update'))
        compact = compact_reconstruction(records, timestamp_ns(START))
        bootstrap = compact[0]['native']['exchange_ns']
        report['native_records'] = len(records)
        report['active_frames'] = sum(bool(r['active_data_indices']) for r in records)
        report['compacted_records'] = len(compact)
        report['expected_state_sha256'] = final
        report['bootstrap_received_ns'] = bootstrap
        print(json.dumps({'phase': 'native_accepted', 'records': len(records),
                          'compacted_records': len(compact)}), flush=True)
        tcache = fetch_range('cheoso/kraken_trading', REVISION, PREFIX, root/'cache',
                             START, END, 'trades', 'BTC/USD',
                             max_cache_bytes=512*1024**2, reserve_bytes=1024**3)
        trades = list(iter_range(tcache, START, END, 'trades', 'BTC/USD'))
        tsegments = {r['segment'] for r in trades}
        manifest = json.loads((lcache/'manifest.json').read_text())
        if len(tsegments) != 1 or manifest['segments'][next(iter(segments))]['source'] != manifest['segments'][next(iter(tsegments))]['source']:
            raise ValueError('Require explicit same-source feed coverage')
        report['segments'] = {'level3': next(iter(segments)), 'trades': next(iter(tsegments))}
        from research.attribution_scenarios import native_reductions, frame_scenarios
        reductions = native_reductions(records, epoch='pinned-coverage')
        exact_trades = []
        for item in trades:
            raw = json.loads(item['raw'], parse_float=str)
            for index in item['active_data_indices']:
                t = raw['message']['data'][index]
                exact_trades.append(dict(id=str(t['trade_id']), epoch='pinned-coverage', symbol=t['symbol'],
                    side=t['side'], price=t['price'], quantity=t['qty'],
                    exchange_ns=timestamp_ns(t['timestamp']), available_ns=item['frame_exchange_ns']))
        resolutions = {mode:frame_scenarios(reductions, exact_trades, 100_000, mode=mode) for mode in modes}
        report['resolution_frames'] = {mode:len(r) for mode,r in resolutions.items()}
        del records
        stages = {s: Distribution() for s in STAGES}
        stages['market_data'] = Distribution(300_000, 100_000, 10_000, 1_000_000, 20_000_000)
        available = dict(idealized=Profile.idealized(),colocation=Profile.colocation(),
                         custom=Profile('custom-bursty',stages))
        profiles = [available[key] for key in profile_keys]
        schedules = {}
        import itertools
        for mode, profile in itertools.product(modes, profiles):
            for seed in seeds:
                for policy, fraction in policy_cases:
                    clock = Clock(profile, seed)
                    sim = Simulator('10000', '1', '0', '0', '0.0001', clock=clock)
                    trade_replay = TradeReplay(trades, clock, stream='pinned:trades')
                    driver = HistoricalExecution(compact, sim, clock, stream='pinned:l3',
                        freshness_ns=10**9, warmup_ns=0, end_ns=timestamp_ns(END)+10**9,
                        bootstrap_received_ns=bootstrap, trades=trade_replay,
                        frame_resolutions=resolutions[mode])
                    attempted = []
                    def strategy(state):
                        if policy == 'none' or attempted or state['observation_kind'] != 'book':return []
                        attempted.append(1)
                        side = 'buy' if policy == 'passive' else 'sell'
                        rows = [r for r in state['book'] if r[0] == side]
                        price = rows[0][2]
                        with localcontext() as context:
                            context.prec = 192
                            depth = sum(Decimal(r[3]) for r in rows if Decimal(r[2]) == Decimal(price))
                            quantity = min(Decimal('0.0001'), depth*Decimal(fraction)).quantize(Decimal('0.00000001'), rounding=ROUND_DOWN)
                        if not quantity:return []
                        return [dict(kind='submit', id='diagnostic', side='buy', price=price,
                                     quantity=str(quantity), ioc=policy == 'aggressive',
                                     post_only=policy == 'passive')]
                    driver.run(strategy)
                    if driver.replay.truth.fingerprint() != final or driver.replay.view.fingerprint() != final:
                        raise ValueError('Final native/delivered state mismatch')
                    fills = [r for r in sim.ledger if r['kind'] == 'fill']
                    if mode == 'conservative' and policy != 'aggressive' and fills:
                        raise ValueError('Conservative bridge fabricated passive executions')
                    if any(n['received_ns'] < n['exchange_ns'] for n in driver.replay.notifications):
                        raise ValueError('Premature market observation')
                    if mode == 'conservative' and sim.market_ids:raise ValueError('Trade observations became execution events')
                    schedule = json.dumps(clock.manifest(), sort_keys=True, separators=(',', ':')).encode()
                    digest = hashlib.sha256(schedule).hexdigest()
                    key = (profile.name, seed)
                    if key in schedules and schedules[key] != digest:
                        raise ValueError('Strategy altered external market schedule')
                    schedules[key] = digest
                    schedule_path = output/f'schedule-{digest}.json'
                    if not schedule_path.exists():schedule_path.write_bytes(schedule)
                    configuration = driver.configuration()
                    configuration['latency'].pop('schedule')
                    entry = dict(attribution_mode=mode, profile=profile.name, seed=seed, policy=policy,
                        target_depth_fraction=fraction, configuration=configuration,
                        schedule_sha256=digest, fills=fills, exchange_cash=str(sim.cash),
                        exchange_inventory=str(sim.inventory), client_cash=str(sim.client_cash),
                        client_inventory=str(sim.client_inventory), account_certain=sim.account_certain,
                        orders={k:dict(status=o.status, quantity=str(o.quantity), remaining=str(o.remaining))
                                for k,o in sim.orders.items()},
                        applied_conditional_frames=[r['event_id'] for r in sim.ledger if r['kind']=='conditional_resolution_applied'],
                        resolved_execution_ids=sorted(sim.market_ids),
                        censorship=dict(Counter(r['reason'] for r in sim.ledger if r['kind'] == 'censored_interval')),
                        trade_frames=len(trade_replay.notifications),
                        trade_events=sum(len(n['active_trades']) for n in trade_replay.notifications),
                        delivered_frames=len(driver.replay.notifications))
                    report['cases'].append(entry)
                    save();guard(root)
                print(json.dumps({'phase': 'scenario', 'attribution_mode':mode, 'profile': profile.name, 'seed': seed,
                                  'completed_cases': len(report['cases'])}), flush=True)
        report['storage'] = guard(root)
        report['accepted'] = True
        save()
        return report
    except Exception as error:
        report['failure'] = {'type': type(error).__name__, 'message': str(error)}
        save()
        raise


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--working-root', required=True, type=Path)
    parser.add_argument('--binary', required=True, type=Path)
    parser.add_argument('--output', required=True, type=Path)
    parser.add_argument('--attribution-mode', action='append',
                        choices=('conservative','isolated_candidate','balanced_candidate'))
    args = parser.parse_args()
    result = run(args.working_root, args.binary, args.output,
                 tuple(args.attribution_mode or ['conservative']))
    print(json.dumps({'accepted': result['accepted'], 'cases': len(result['cases']),
                      'storage': result['storage']}))
