import copy
import json
from pathlib import Path
import unittest

from research.instruments import InstrumentRules, RuleViolation
from research.venue_metadata import parse

FIXTURE = Path(__file__).resolve().parents[2]/'rust/fixtures/kraken_asset_pairs_20261211.json'


class VenueMetadataTests(unittest.TestCase):
    def test_exact_rules_public_identity_and_unknown_account_fee(self):
        report = parse(FIXTURE.read_bytes(), '2026-12-11T04:40:00Z')
        btc = InstrumentRules.from_manifest(report['instruments']['BTC/USD'])
        self.assertEqual(btc.price_increment, '0.1')
        self.assertEqual(btc.quantity_increment, '0.00000001')
        self.assertEqual(btc.minimum_quantity, '0.00006')
        self.assertEqual(report['account_fees']['status'], 'unverified')
        self.assertEqual(report['historical_effective_time'], 'unknown')
        btc.validate('100000.1', '0.00006')
        with self.assertRaises(RuleViolation):btc.validate('100000.01', '0.00006')
        with self.assertRaises(RuleViolation):btc.validate('100000.1', '0.00005')

    def test_unavailable_missing_or_changed_rules_fail_closed(self):
        original = json.loads(FIXTURE.read_bytes(), parse_float=str)
        changes = [('status', 'cancel_only'), ('lot_multiplier', 10),
                   ('lot_decimals', True), ('wsname', 'WRONG/USD'),
                   ('execution_venue','unsupported')]
        for field, value in changes:
            row = copy.deepcopy(original);row['result']['XXBTZUSD'][field] = value
            with self.subTest(field=field), self.assertRaises(ValueError):
                parse(json.dumps(row).encode(), '2026-12-11T04:40:00Z')
        row = copy.deepcopy(original);row['result'].pop('XETHZUSD')
        with self.assertRaises(ValueError):parse(json.dumps(row).encode(), '2026-12-11T04:40:00Z')


if __name__ == '__main__':unittest.main()
