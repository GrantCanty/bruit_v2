import hashlib
import json
from pathlib import Path
import tempfile
import unittest

from replay_catalog import index_capture, select_blocks, timestamp_ns


class CatalogTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / 'capture.jsonl'

    def write(self, message):
        rows = [dict(kind='connected', generation=1, received_ms=100),
                dict(kind='message', generation=1, received_ms=101, message=message),
                dict(kind='disconnected', generation=1, received_ms=102)]
        self.path.write_text(''.join(json.dumps(row) + '\n' for row in rows))

    def test_exact_nanoseconds(self):
        self.assertEqual(timestamp_ns('1970-01-01T00:00:00.000000001Z'), 1)
        self.assertEqual(timestamp_ns('1970-01-01T00:00:01Z'), 10**9)
        self.assertEqual(timestamp_ns('1969-12-31T23:59:59.999999999Z'), -1)
        self.assertEqual(timestamp_ns('2026-12-10T11:37:14.644157632Z'), 1796902634644157632)
        with self.assertRaises(ValueError):
            timestamp_ns('2026-01-01T00:00:00.0000000001Z')
        with self.assertRaises(ValueError):
            timestamp_ns('2026-02-29T00:00:00Z')

    def test_l3_message_time_not_order_priority(self):
        self.write(dict(channel='level3', type='snapshot', data=[dict(
            symbol='BTC/USD', timestamp='2026-12-10T12:00:00Z',
            bids=[dict(timestamp='2020-01-01T00:00:00Z', order_qty='1.00000000')])]))
        original = self.path.read_bytes()
        catalog = index_capture(self.path, 'level3', block_bytes=1)
        self.assertEqual(catalog['sha256'], hashlib.sha256(original).hexdigest())
        self.assertEqual(self.path.read_bytes(), original)
        self.assertEqual(len(select_blocks(catalog, '2026-12-10T12:00:00Z',
                                           '2026-12-10T12:00:01Z')), 1)
        self.assertFalse(select_blocks(catalog, '2026-12-10T11:59:59Z',
                                       '2026-12-10T12:00:00Z'))
        self.assertEqual(len(catalog['generations'][0]['snapshots']['BTC/USD']), 1)

    def test_trade_batch_bounds(self):
        self.write(dict(channel='trade', type='update', data=[
            dict(symbol='BTC/USD', timestamp='2026-12-10T12:00:02Z'),
            dict(symbol='ETH/USD', timestamp='2026-12-10T12:00:00Z')]))
        catalog = index_capture(self.path, 'trades', block_bytes=1)
        block = select_blocks(catalog, '2026-12-10T12:00:01Z', '2026-12-10T12:00:02Z')[0]
        self.assertEqual(block['exchange_max_ns'] - block['exchange_min_ns'], 2 * 10**9)
        support=catalog['generations'][0]['symbol_exchange_bounds']
        self.assertEqual(support['BTC/USD']['exchange_min_ns'],timestamp_ns('2026-12-10T12:00:02Z'))
        self.assertEqual(support['ETH/USD']['exchange_max_ns'],timestamp_ns('2026-12-10T12:00:00Z'))
        self.assertEqual(support['BTC/USD']['events'],1)

    def test_reject_partial_and_oversized(self):
        self.write(dict(channel='heartbeat'))
        with self.assertRaisesRegex(ValueError, 'Oversized'):
            index_capture(self.path, 'trades', max_record_bytes=8)
        self.path.write_bytes(self.path.read_bytes().rsplit(b'\n', 2)[0] + b'\n')
        with self.assertRaisesRegex(ValueError, 'unclosed'):
            index_capture(self.path, 'trades')

    def test_reject_invalid_lifecycle(self):
        self.path.write_text('{"kind":"message","generation":1,"received_ms":0}\n')
        with self.assertRaisesRegex(ValueError, 'outside'):
            index_capture(self.path, 'trades')


if __name__ == '__main__':
    unittest.main()
