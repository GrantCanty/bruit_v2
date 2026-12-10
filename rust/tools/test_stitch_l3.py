"""Small synthetic lifecycle cases using the existing published Kraken snapshot.

Native replay checks CRC and exact trailing-zero tokens; these are not live data
continuity or strategy tests.
"""
import contextlib
import io
import json
from pathlib import Path
import tempfile
import unittest

from stitch_l3 import TradeDeduplicator, build, build_both, index_run, plan, remap_generation

ROOT = Path(__file__).resolve().parents[2]
BINARY = ROOT / 'rust/target/debug/bruit'
SNAPSHOT = ''.join((ROOT / 'rust/fixtures/l3_snapshot.json').read_text().splitlines())


def lifecycle(kind, generation, timestamp):
    return json.dumps({'kind': kind, 'generation': generation, 'received_ms': timestamp}) + '\n'


def snapshot(generation, timestamp, payload=SNAPSHOT):
    return ('{"kind":"message","generation":' + str(generation)
            + ',"received_ms":' + str(timestamp) + ',"message":' + payload + '}\n')


class StitchTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)

    def run_folder(self, name, generations):
        run = self.root / name
        (run / 'raw').mkdir(parents=True)
        (run / 'config.toml').write_text('symbols = ["BTC/USD"]\ndepth = 10\n')
        text = ''
        for generation, start, ready, end in generations:
            text += lifecycle('connected', generation, start)
            text += snapshot(generation, ready)
            # A second valid snapshot is useful for exercising cut boundaries.
            text += snapshot(generation, end - 1)
            text += lifecycle('disconnected', generation, end)
        (run / 'raw/level3.jsonl').write_text(text)
        return run

    def build(self, runs, **kwargs):
        with contextlib.redirect_stdout(io.StringIO()):
            return build(runs, self.root / 'output', BINARY,
                         kwargs.get('budget', 10**7), 1024)

    def trades(self, run, start, end, batches, generation=1):
        text = lifecycle('connected', generation, start)
        ack = '{"method":"subscribe","success":true,"result":{"channel":"trade","symbol":"BTC/USD"}}'
        text += snapshot(generation, start + 1, ack)
        for timestamp, events in batches:
            text += snapshot(generation, timestamp, '{"channel":"trade","type":"update","data":[' + ','.join(events) + ']}')
        text += lifecycle('disconnected', generation, end)
        (run / 'raw/trades.jsonl').write_text(text)

    def trade(self, trade_id, symbol='BTC/USD', qty='0.10000000'):
        return ('{"symbol":' + json.dumps(symbol) + ',"price":44939.50000000,"qty":' + qty
                + ',"side":"buy","trade_id":' + str(trade_id)
                + ',"timestamp":"2024-01-08T12:26:45.066096694Z"}')

    def test_wire_numbers_and_nested_generation_unchanged(self):
        line = b'{"message":{"generation":12,"price":1.23000000000000001}, "generation" : 7}\n'
        self.assertEqual(remap_generation(line, 22),
                         b'{"message":{"generation":12,"price":1.23000000000000001}, "generation" : 22}\n')

    def test_old_session_reconnect_cannot_take_back_new_session(self):
        old = self.run_folder('old', [(1, 0, 1, 15), (2, 20, 21, 40)])
        new = self.run_folder('new', [(1, 10, 11, 50)])
        selected = plan([index_run(new), index_run(old)])
        self.assertEqual([(x['start_ms'], x['end_exclusive_ms']) for x in selected], [(0, 10), (10, 51)])

    def test_reject_clock_regression_and_incomplete_capture(self):
        run = self.run_folder('run', [(1, 10, 11, 20)])
        path = run / 'raw/level3.jsonl'
        original = path.read_text()
        path.write_text(original + lifecycle('connected', 2, 21))
        with self.assertRaisesRegex(ValueError, 'unclosed'):
            index_run(run)
        path.write_text(original.replace('"received_ms": 20', '"received_ms": 1'))
        with self.assertRaisesRegex(ValueError, 'clock regression'):
            index_run(run)

    def test_reject_missing_symbol_and_incompatible_depth(self):
        a = self.run_folder('a', [(1, 0, 1, 20)])
        b = self.run_folder('b', [(1, 10, 11, 30)])
        (b / 'config.toml').write_text('symbols = ["BTC/USD"]\ndepth = 100\n')
        with self.assertRaisesRegex(ValueError, 'Incompatible'):
            plan([index_run(a), index_run(b)])
        (b / 'config.toml').write_text('symbols = ["BTC/USD", "ETH/USD"]\ndepth = 10\n')
        with self.assertRaisesRegex(ValueError, 'lacks snapshots'):
            index_run(b)

    def test_reject_handoff_before_snapshot(self):
        a = self.run_folder('a', [(1, 0, 12, 20)])
        b = self.run_folder('b', [(1, 10, 11, 30)])
        with self.assertRaisesRegex(ValueError, 'before all snapshots'):
            plan([index_run(a), index_run(b)])

    def test_budget_rejects_before_writing_capture(self):
        run = self.run_folder('run', [(1, 0, 1, 10)])
        with self.assertRaisesRegex(ValueError, 'budget'):
            self.build([run], budget=1)
        self.assertFalse((self.root / 'output/level3.partial.jsonl').exists())
        self.assertFalse(json.loads((self.root / 'output/manifest.json').read_text())['accepted'])

    def test_partial_trade_batch_dedup_preserves_decimal_tokens(self):
        dedup = TradeDeduplicator(self.root / 'seen.sqlite')
        self.addCleanup(dedup.close)
        first = snapshot(1, 1, '{"channel":"trade","type":"update","data":[' + self.trade(1) + ']}').encode()
        self.assertEqual(dedup.filter(first, 1), first)
        second = snapshot(2, 2, '{"channel":"trade","type":"update","data":['
                          + self.trade(1, qty='0.1') + ',' + self.trade(2) + ']}').encode()
        output = dedup.filter(second, 2)
        self.assertEqual([trade['trade_id'] for trade in json.loads(output)['message']['data']], [2])
        self.assertIn(b'44939.50000000', output)
        self.assertIn(b'0.10000000', output)
        self.assertIsNone(dedup.filter(first, 2))
        self.assertEqual((dedup.kept, dedup.removed), (2, 2))

    def test_same_id_on_different_symbols_and_conflicting_duplicate(self):
        dedup = TradeDeduplicator(self.root / 'seen.sqlite')
        self.addCleanup(dedup.close)
        def line(trade):
            return snapshot(1, 1, '{"channel":"trade","type":"update","data":[' + trade + ']}').encode()
        dedup.filter(line(self.trade(2**64 - 1)), 1)
        self.assertIsNotNone(dedup.filter(line(self.trade(2**64 - 1, symbol='ETH/USD')), 1))
        with self.assertRaisesRegex(ValueError, 'Conflicting duplicate'):
            dedup.filter(line(self.trade(2**64 - 1, qty='0.2')), 2)

    def test_explicit_trade_ack_confirms_quiet_symbol_readiness(self):
        run = self.run_folder('run', [(1, 0, 1, 10)])
        self.trades(run, 0, 10, [])
        result = index_run(run, 'trades')
        self.assertEqual(result['generations'][0]['ready_ms'], {'BTC/USD': 1})
        path = run / 'raw/trades.jsonl'
        path.write_text(path.read_text().replace('"success":true', '"success":false'))
        with self.assertRaisesRegex(ValueError, 'successful trade subscriptions'):
            index_run(run, 'trades')

    def test_collector_redacted_ack_uses_first_trade_as_conservative_bound(self):
        # Minimal control schema observed in the real capture investigation;
        # provenance and archive hashes: validation/2026-12-10-kaggle-stitch.md.
        # No market payload from that archive is embedded in this regression.
        run = self.run_folder('run', [(1, 0, 1, 30)])
        self.trades(run, 0, 30, [(5, [self.trade(1)])])
        path = run / 'raw/trades.jsonl'
        redacted = '{"channel":null,"method":"subscribe","success":true}'
        original = '{"method":"subscribe","success":true,"result":{"channel":"trade","symbol":"BTC/USD"}}'
        path.write_text(path.read_text().replace(original, redacted))
        source = index_run(run, 'trades')
        generation = source['generations'][0]
        self.assertEqual(generation['redacted_subscription_acks'], 1)
        self.assertEqual(generation['ready_ms'], {'BTC/USD': 5})
        self.assertEqual(generation['ready_evidence']['BTC/USD'], 'first_observed_trade_conservative_bound')

    @unittest.skipUnless(BINARY.exists(), 'build debug bruit for native replay integration')
    def test_quiet_redacted_subscription_remains_unknown_and_replays(self):
        run = self.run_folder('run', [(1, 0, 1, 30)])
        self.trades(run, 0, 30, [])
        path = run / 'raw/trades.jsonl'
        text = path.read_text().replace('"result":{"channel":"trade","symbol":"BTC/USD"}', '"channel":null')
        path.write_text(text)
        with contextlib.redirect_stdout(io.StringIO()):
            result = build([run], self.root / 'output', BINARY, 10**7, 1024, feed='trades')
        self.assertTrue(result['accepted'])
        segment = result['segments'][0]
        self.assertIsNone(segment['all_symbols_ready_ms'])
        self.assertEqual(segment['unknown_readiness_symbols'], ['BTC/USD'])
        self.assertIsNone(result['unavailable_intervals'][0]['end_ms'])

    def test_trade_readiness_after_handoff_cannot_certify_selected_window(self):
        a = self.run_folder('a', [(1, 0, 1, 30)])
        b = self.run_folder('b', [(1, 10, 11, 40)])
        self.trades(a, 0, 30, [(15, [self.trade(1)])])
        self.trades(b, 10, 40, [(20, [self.trade(2)])])
        path = a / 'raw/trades.jsonl'
        original = '{"method":"subscribe","success":true,"result":{"channel":"trade","symbol":"BTC/USD"}}'
        path.write_text(path.read_text().replace(original, '{"channel":null,"method":"subscribe","success":true}'))
        selected = plan([index_run(a, 'trades'), index_run(b, 'trades')])
        self.assertIsNone(selected[0]['all_symbols_ready_ms'])
        self.assertEqual(selected[0]['unknown_readiness_symbols'], ['BTC/USD'])

    @unittest.skipUnless(BINARY.exists(), 'build debug bruit for native replay integration')
    def test_both_feeds_share_handoff_and_replay_with_trade_dedup(self):
        a = self.run_folder('a', [(1, 0, 1, 30)])
        b = self.run_folder('b', [(1, 12, 13, 40)])
        self.trades(a, 2, 30, [(5, [self.trade(1)]), (11, [self.trade(2)])])
        self.trades(b, 10, 40, [(14, [self.trade(1), self.trade(3)])])
        originals = {str(path): path.read_bytes() for run in (a, b) for path in (run / 'raw').iterdir()}
        with contextlib.redirect_stdout(io.StringIO()):
            result = build_both([b, a], self.root / 'output', BINARY, 10**7, 1024)
        self.assertTrue(result['accepted'])
        self.assertEqual([item['start_ms'] for item in result['session_handoffs']], [0, 10])
        for feed in ('level3', 'trades'):
            manifest = json.loads((self.root / f'output/{feed}/manifest.json').read_text())
            self.assertEqual(manifest['segments'][0]['end_exclusive_ms'], 10)
            self.assertEqual(manifest['replay_returncode'], 0)
        rows = [json.loads(line) for line in (self.root / 'output/raw/trades.jsonl').read_text().splitlines()]
        trades = [trade for row in rows if row['kind'] == 'message'
                  for trade in row['message'].get('data', [])]
        self.assertEqual([trade['trade_id'] for trade in trades], [1, 3])
        manifest = json.loads((self.root / 'output/trades/manifest.json').read_text())
        self.assertEqual(manifest['trade_deduplication']['removed'], 1)
        for path, content in originals.items():
            self.assertEqual(Path(path).read_bytes(), content)
        self.assertEqual((self.root / 'output/raw/trades.jsonl').stat().st_ino,
                         (self.root / 'output/trades/trades.jsonl').stat().st_ino)

    @unittest.skipUnless(BINARY.exists(), 'build debug bruit for native replay integration')
    def test_combined_failure_does_not_accept_pair(self):
        a = self.run_folder('a', [(1, 0, 1, 30)])
        self.trades(a, 0, 30, [(5, [self.trade(1)]), (6, [self.trade(1, qty='0.2')])])
        with contextlib.redirect_stdout(io.StringIO()):
            with self.assertRaisesRegex(ValueError, 'Conflicting duplicate'):
                build_both([a], self.root / 'output', BINARY, 10**7, 1024)
        manifest = json.loads((self.root / 'output/manifest.json').read_text())
        self.assertFalse(manifest['accepted'])
        self.assertFalse((self.root / 'output/raw').exists())

    @unittest.skipUnless(BINARY.exists(), 'build debug bruit for native replay integration')
    def test_trade_reconnect_is_independent_of_l3_generation(self):
        run = self.run_folder('run', [(1, 0, 1, 40)])
        self.trades(run, 2, 10, [(5, [self.trade(1)])])
        path = run / 'raw/trades.jsonl'
        first = path.read_text()
        self.trades(run, 20, 30, [(22, [self.trade(1), self.trade(2)])], generation=2)
        path.write_text(first + path.read_text())
        with contextlib.redirect_stdout(io.StringIO()):
            build_both([run], self.root / 'output', BINARY, 10**7, 1024)
        l3 = json.loads((self.root / 'output/level3/manifest.json').read_text())
        trades = json.loads((self.root / 'output/trades/manifest.json').read_text())
        self.assertEqual(len(l3['segments']), 1)
        self.assertEqual(len(trades['segments']), 2)
        gap = trades['unavailable_intervals'][1]
        self.assertEqual((gap['start_ms'], gap['end_ms']), (10, 21))
        self.assertEqual(trades['trade_deduplication']['removed'], 1)

    def test_combined_budget_is_shared(self):
        run = self.run_folder('run', [(1, 0, 1, 30)])
        self.trades(run, 0, 30, [(5, [self.trade(1)])])
        # Enough for either input separately, but not their combined conservative
        # bound plus the trade index allowance.
        budget = (run / 'raw/level3.jsonl').stat().st_size + 256
        with contextlib.redirect_stdout(io.StringIO()):
            with self.assertRaisesRegex(ValueError, 'combined output/index budget'):
                build_both([run], self.root / 'output', BINARY, budget, 1024)
        self.assertFalse((self.root / 'output/level3').exists())

    @unittest.skipUnless(BINARY.exists(), 'build the debug bruit binary for native CRC integration')
    def test_overlap_passes_native_replay_preserves_precision_and_originals(self):
        a = self.run_folder('a', [(1, 0, 1, 20)])
        b = self.run_folder('b', [(1, 10, 11, 30)])
        originals = [(run / 'raw/level3.jsonl').read_bytes() for run in (a, b)]
        result = self.build([b, a])
        self.assertTrue(result['accepted'])
        rows = [json.loads(line) for line in (self.root / 'output/level3.jsonl').read_text().splitlines()]
        self.assertEqual([(r['generation'], r['received_ms']) for r in rows if r['kind'] == 'message'],
                         [(1, 1), (2, 11), (2, 29)])
        self.assertIn(b'0.45210000', (self.root / 'output/level3.jsonl').read_bytes())
        for run, original in zip((a, b), originals):
            self.assertEqual((run / 'raw/level3.jsonl').read_bytes(), original)
        self.assertEqual(result['unavailable_intervals'][1]['start_ms'], 10)
        self.assertEqual(result['unavailable_intervals'][1]['end_ms'], 11)

    @unittest.skipUnless(BINARY.exists(), 'build the debug bruit binary for native CRC integration')
    def test_bad_checksum_retains_partial_and_fails_closed(self):
        run = self.run_folder('run', [(1, 0, 1, 10)])
        path = run / 'raw/level3.jsonl'
        path.write_text(path.read_text().replace('1063832831', '1063832832'))
        with self.assertRaisesRegex(ValueError, 'Strict replay failed'):
            self.build([run])
        self.assertTrue((self.root / 'output/level3.partial.jsonl').exists())
        self.assertFalse((self.root / 'output/level3.jsonl').exists())

    @unittest.skipUnless(BINARY.exists(), 'build the debug bruit binary for native CRC integration')
    def test_reconnect_gap_is_explicit(self):
        run = self.run_folder('run', [(1, 0, 1, 10), (2, 20, 22, 30)])
        result = self.build([run])
        gap = result['unavailable_intervals'][1]
        self.assertEqual((gap['start_ms'], gap['end_ms']), (10, 22))

    @unittest.skipUnless(BINARY.exists(), 'build the debug bruit binary for native CRC integration')
    def test_final_message_in_disconnect_millisecond_is_retained(self):
        run = self.run_folder('run', [(1, 0, 1, 10)])
        path = run / 'raw/level3.jsonl'
        path.write_text(path.read_text().replace('"received_ms":9,', '"received_ms":10,'))
        result = self.build([run])
        self.assertEqual(result['segments'][0]['last_retained_received_ms'], 10)


if __name__ == '__main__':
    unittest.main()
