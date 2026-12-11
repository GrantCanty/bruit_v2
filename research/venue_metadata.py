"""Read-only Kraken spot rule snapshots; account fee tiers remain unverified."""
import argparse
from datetime import datetime, timezone
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import urllib.request

from research.instruments import InstrumentRules

URL = 'https://api.kraken.com/0/public/AssetPairs?pair=XBTUSD,ETHUSD'
IDENTITIES = {'XXBTZUSD': ('XBTUSD', 'XBT/USD', 'BTC/USD'),
              'XETHZUSD': ('ETHUSD', 'ETH/USD', 'ETH/USD')}


def parse(payload, fetched_at):
    if not isinstance(payload, bytes) or len(payload) > 1024**2:
        raise ValueError('Bounded exact public metadata bytes required')
    row = json.loads(payload, parse_float=str)
    if row.get('error') != [] or set(row.get('result', {})) != set(IDENTITIES):
        raise ValueError('Failed or incomplete requested public pair metadata')
    digest = hashlib.sha256(payload).hexdigest()
    rules = {}
    for pair, (altname, wsname, symbol) in IDENTITIES.items():
        data = row['result'][pair]
        if (data.get('altname') != altname or data.get('wsname') != wsname
                or data.get('status') != 'online' or data.get('lot') != 'unit'
                or data.get('execution_venue') != 'international'
                or data.get('lot_multiplier') != 1
                or type(data.get('lot_decimals')) is not int
                or not 0 <= data['lot_decimals'] <= 18):
            raise ValueError('Unsupported identity/status/lot rules; fail closed')
        rules[symbol] = InstrumentRules(name=f'kraken-public-{pair}-{digest[:12]}',
            venue='kraken', symbol=symbol, as_of=fetched_at,
            source=f'{URL} response SHA-256 {digest}; retrieval time, not historical effective time',
            price_increment=data['tick_size'],
            quantity_increment=format(Decimal(1).scaleb(-data['lot_decimals']), 'f'),
            minimum_quantity=data['ordermin'], minimum_notional=data['costmin']).manifest()
    return {'schema_version': 1, 'source_url': URL, 'retrieved_at': fetched_at,
            'response_sha256': digest, 'instruments': rules,
            'scope': 'Public international spot metadata at retrieval; no order acceptance or account validation.',
            'account_fees': {'status': 'unverified', 'reason':
                'Public pair metadata does not establish account tier, discounts, region or charged fees.'},
            'historical_effective_time': 'unknown',
            'maximum_order_quantity': 'not established by this endpoint snapshot'}


def fetch(output):
    output = Path(output)
    output.mkdir(parents=True, exist_ok=False)
    with urllib.request.urlopen(URL, timeout=30) as response:
        payload = response.read(1024**2+1)
    fetched_at = datetime.now(timezone.utc).isoformat().replace('+00:00', 'Z')
    report = parse(payload, fetched_at)
    (output/'asset-pairs.json').write_bytes(payload)
    (output/'rules.json').write_text(json.dumps(report, indent=2))
    return report


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    print(json.dumps(fetch(args.output), indent=2))
