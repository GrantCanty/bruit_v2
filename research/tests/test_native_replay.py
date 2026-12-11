import copy
from decimal import Decimal
import json
import os
from pathlib import Path
import unittest
import zlib

from research.native_replay import HistoricalBook, native_frames, validated_history

ROOT = Path(__file__).resolve().parents[2]
BINARY = Path(os.environ.get('BRUIT_FRAMES_BINARY', ROOT/'rust/target/debug/examples/l3_frames'))


class ProjectionTests(unittest.TestCase):
    def test_price_ordering_keeps_29_digit_precision_and_returns_copies(self):
        book = HistoricalBook()
        book.orders = {'low': ['buy', 'low', '1.0000000000000000000000000001', '1', 0, 0],
                       'high': ['buy', 'high', '1.0000000000000000000000000002', '1', 0, 0]}
        projection = book.projection()
        self.assertEqual([o[1] for o in projection], ['high', 'low'])
        projection[0][3] = '999'
        self.assertEqual(book.orders['high'][3], '1')


def capture(messages):
    rows = [b'{"kind":"connected","generation":1,"received_ms":100}\n']
    rows += [(f'{{"kind":"message","generation":1,"received_ms":{101+i},"received_offset_ns":{i},"message":'+m+'}\n').encode()
             for i, m in enumerate(messages)]
    return [dict(raw=row, segment=0, event_id=f'fixture:{i}', wire_index=i,
                 role='reconstruction' if i < 2 else 'observation',
                 active_data_indices=[] if i < 2 else [0], warmup_data_indices=[],
                 derived_checkpoint=False) for i, row in enumerate(rows)]


def order(identity, price, quantity='1.00', event=None):
    return dict(order_id=identity, limit_price=price, order_qty=quantity,
                timestamp='2026-01-01T00:00:00Z', **({'event': event} if event else {}))


def message(kind, bids, asks, checksum_bids=None, checksum_asks=None):
    digits = lambda s: s.replace('.', '').lstrip('0')
    all_orders = (asks if checksum_asks is None else checksum_asks)+(bids if checksum_bids is None else checksum_bids)
    checksum = zlib.crc32(''.join(digits(o['limit_price'])+digits(o['order_qty']) for o in all_orders).encode())
    row = dict(channel='level3', type=kind, data=[dict(symbol='TEST/USD', bids=bids, asks=asks,
               checksum=checksum, timestamp='2026-01-01T00:00:01Z')])
    return json.dumps(row)


@unittest.skipUnless(BINARY.exists(), 'build l3_frames first')
class NativeReplayTests(unittest.TestCase):
    def history(self, messages, symbol='BTC/USD', **limits):
        return list(validated_history(capture(messages), BINARY, 10, symbol=symbol, **limits))

    def test_captured_increase_and_same_size_priority_survive(self):
        for name in ('l3_quantity_increase.jsonl', 'l3_same_quantity_repriority.jsonl'):
            with self.subTest(name=name):
                rows = self.history((ROOT/'rust/fixtures'/name).read_text().splitlines())
                self.assertEqual(rows[-1]['native']['kind'], 'validated_end')
                self.assertEqual(rows[-1]['native']['open_generation'], 1)
                update = rows[-2]
                self.assertTrue(update['changes'])
                changed = [c for c in update['changes'] if c['before'] and c['after'] and c['before'][4] != c['after'][4]]
                self.assertEqual(len(changed), 1)
                self.assertTrue(all(c['removal_reason'] is None for c in changed))
                self.assertEqual(update['event_id'], 'fixture:2')
                self.assertNotEqual(update['state_sha256'], rows[-3]['state_sha256'])

    def test_depth_trimming_is_not_a_cancellation(self):
        bids = [order('b'+str(p), str(p)+'.0') for p in range(100, 90, -1)]
        asks = [order('a'+str(p), str(p)+'.0') for p in range(101, 111)]
        add = order('new', '100.5000', event='add')
        rows = self.history([message('snapshot', bids, asks),
                            message('update', [], [add], bids, [add]+asks[:9])], 'TEST/USD')
        change = next(c for c in rows[-2]['changes'] if c['id'] == 'a110')
        self.assertEqual(change['removal_reason'], 'depth_exit')
        self.assertIsNone(change['after'])
        image = rows[1]['historical_orders']
        self.assertTrue(all(isinstance(o[2], str) and isinstance(o[3], str) for o in image))

    def test_all_depth_corruption_is_rejected_atomically(self):
        rows = self.history((ROOT/'rust/fixtures/l3_quantity_increase.jsonl').read_text().splitlines())
        book = HistoricalBook()
        for item in rows[:-2]:book.apply(item['native'])
        saved = book.fingerprint()
        frame = copy.deepcopy(rows[-2]['native'])
        frame['upserts'][0][3] = '999.00000'
        with self.assertRaisesRegex(ValueError, 'integrity'):
            book.apply(frame)
        self.assertEqual(book.fingerprint(), saved)
        self.assertFalse(book.valid)

    def test_bad_crc_and_resource_limits_do_not_accept_partial_output(self):
        lines = (ROOT/'rust/fixtures/l3_quantity_increase.jsonl').read_text().splitlines()
        frame = json.loads(lines[1]);frame['data'][0]['checksum'] = 0
        with self.assertRaisesRegex(ValueError, 'validation stopped|pipe'):
            self.history([lines[0], json.dumps(frame)])
        for limits in [dict(max_orders=1), dict(max_records=1), dict(max_output_bytes=100)]:
            with self.subTest(limits=limits), self.assertRaises(ValueError):
                self.history(lines, **limits)

    def test_symbols_and_generation_boundaries_remain_independent(self):
        first = (ROOT/'rust/fixtures/l3_quantity_increase.jsonl').read_text().splitlines()
        items = capture(first)
        other = capture(first)
        for item in other:
            item['segment'] = 1
        rows = list(validated_history(items+other, BINARY, 10, symbol='BTC/USD'))
        self.assertEqual(sum(r['native']['kind'] == 'validated_end' for r in rows), 2)
        self.assertEqual(sum(r['native']['kind'] == 'connected' for r in rows), 2)
        other_symbol = first[0].replace('BTC/USD', 'ETH/USD')
        rows = self.history([other_symbol]+first)
        self.assertEqual(sum(r['native']['kind'] == 'snapshot' for r in rows), 1)


if __name__ == '__main__':unittest.main()
