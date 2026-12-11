from pathlib import Path
import unittest

from research.latency import Clock, Profile, Distribution, STAGES
from research.market_replay import MarketReplay, compact_reconstruction
from research.native_replay import validated_history
from test_native_replay import BINARY, ROOT, capture


@unittest.skipUnless(BINARY.exists(), 'build l3_frames first')
class MarketReplayTests(unittest.TestCase):
    def history(self):
        messages = (ROOT/'rust/fixtures/l3_quantity_increase.jsonl').read_text().splitlines()
        return list(validated_history(capture(messages), BINARY, 10, symbol='BTC/USD'))

    def clock(self, delay=100_000_000):
        stages = {s: Distribution() for s in STAGES};stages['market_data'] = Distribution(delay)
        return Clock(Profile('test-delayed', stages), 42)

    def test_strategy_book_cannot_observe_exchange_future(self):
        rows = self.history();market = [r for r in rows if r['native']['kind'] in ('snapshot', 'update')]
        initial, updated = (r['native']['exchange_ns'] for r in market)
        replay = MarketReplay(rows, self.clock(), stream='fixture:g1')
        replay.advance(updated)
        self.assertTrue(replay.truth.valid);self.assertFalse(replay.view.valid)
        final = replay.truth.fingerprint()
        replay.advance(initial+100_000_000)
        self.assertEqual(replay.view.fingerprint(), market[0]['state_sha256'])
        self.assertNotEqual(replay.view.fingerprint(), final)
        received = []
        replay.run(lambda notice, book: received.append((notice, book)))
        self.assertEqual(replay.view.fingerprint(), final)
        self.assertEqual(len(received), 1)
        self.assertEqual(received[0][0]['received_ns'], updated+100_000_000)
        self.assertEqual(received[0][0]['event_id'], 'fixture:2')

    def test_incomplete_or_cross_source_history_is_refused(self):
        rows = self.history()
        with self.assertRaisesRegex(ValueError, 'validated native prefix'):
            MarketReplay(rows[:-1], self.clock(), stream='fixture:g1')
        second = [dict(r, segment=1) for r in rows]
        with self.assertRaisesRegex(ValueError, 'independent replay epochs'):
            MarketReplay(rows+second, self.clock(), stream='fixture:g1')

    def test_checkpoint_is_bootstrap_not_a_synthetic_market_event(self):
        rows = self.history()
        rows[1] = dict(rows[1], derived_checkpoint=True, event_id=None, wire_index=None)
        with self.assertRaisesRegex(ValueError, 'explicit causal bootstrap'):
            MarketReplay(rows, self.clock(), stream='fixture:g1')
        first = rows[1]['native']['exchange_ns']
        replay = MarketReplay(rows, self.clock(), stream='fixture:g1', bootstrap_received_ns=first+500_000_000)
        notifications = replay.run()
        self.assertEqual(len(notifications), 1)
        self.assertEqual(notifications[0]['received_ns'], first+500_000_000)
        self.assertEqual(len(replay.clock.schedule), 1)

    def test_repeatable_ordered_delivery_and_explicit_observed_calibration(self):
        rows = self.history()
        a = MarketReplay(rows, self.clock(), stream='fixture:g1')
        b = MarketReplay(rows, self.clock(), stream='fixture:g1')
        self.assertEqual(a.run(), b.run())
        with self.assertRaisesRegex(ValueError, 'receipt clock mapping'):
            MarketReplay(rows, Clock(Profile('observed', market_mode='observed'), 1), stream='fixture:g1')

    def test_book_only_compaction_preserves_selected_observations(self):
        rows = self.history();initial=rows[1]['native']['exchange_ns']
        cut=rows[2]['native']['exchange_ns']
        compact=compact_reconstruction(rows,cut)
        self.assertTrue(compact[0]['derived_checkpoint'])
        self.assertIsNone(compact[0]['raw'])
        whole=MarketReplay(rows,self.clock(),stream='fixture:g1')
        short=MarketReplay(compact,self.clock(),stream='fixture:g1',bootstrap_received_ns=initial+100_000_000)
        self.assertEqual(whole.run(),short.run())
        with self.assertRaisesRegex(ValueError,'Cannot discard'):
            compact_reconstruction(rows,cut+1)


if __name__ == '__main__':unittest.main()
