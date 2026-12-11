# Public rule snapshot, 11 December 2026

The read-only public request
`https://api.kraken.com/0/public/AssetPairs?pair=XBTUSD,ETHUSD` was retrieved at
2026-12-11T04:39:54.597623Z. Original response:
[`kraken_asset_pairs_20261211.json`](../rust/fixtures/kraken_asset_pairs_20261211.json),
SHA-256 `d8cda3a2d1c00acc8647e07501df7fd5a946870c0b792ae3666e53541421cdec`.
The [official endpoint documentation](https://docs.kraken.com/api-reference/market-data/get-tradable-asset-pairs)
was checked during implementation.

| Instrument | Tick | Quantity increment | Minimum quantity | Minimum notional |
| --- | --- | --- | --- | --- |
| BTC/USD (REST XBTUSD) | 0.1 USD | 0.00000001 BTC | 0.00006 BTC | 0.5 USD |
| ETH/USD | 0.01 USD | 0.00000001 ETH | 0.002 ETH | 0.5 USD |

Both returned `online`, unit lots, multiplier 1, international execution venue.
`venue_metadata.parse` maps REST identities explicitly, rejects unsupported
status/lot assumptions and constructs hashed `InstrumentRules` manifests.
These are public rules at retrieval, not proved historical rules for the capture
day, actual order acceptance, account permissions or regional eligibility.

The response's maker/taker fee arrays are empty. No account fee, volume tier,
discount, maximum order size or charged-fee assertion follows. No credential or
private endpoint was used. The execution pilots retain their separately declared
zero-fee diagnostic scenarios; their small quantities may violate these actual
venue minima and are not executable strategy results.
