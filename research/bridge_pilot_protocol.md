# Conservative historical execution pilot

Declared 11 December 2026 before running the native-data cases.

This is software acceptance for `strict_censor_on_unknown_or_shadow_divergence_v1`,
not an attribution experiment, strategy search, fill-accuracy study or PnL test.
Hypothesis: native truth remains CRC accepted and independent from hypothetical
queues, observations are delayed causally, consumed liquidity is never restored,
and unknown reductions/boundaries censor exposure rather than fabricate fills.
Reject on state mismatch, premature observation, duplicate volume, budget breach,
missing native end marker, unreported failure or any inferred passive execution.

- Pin `cheoso/kraken_trading` revision
  `bea43f1580fa6978e12bc4ebbfcf57cbb36ec278`, prefix
  `derived/replay/v1/overlap-pilot-20261211T0229Z`.
- BTC/USD depth 100, exchange range 2026-12-10 03:00:05–03:00:07 UTC.
  Fetch both feeds independently. Require a single segment per feed and the same
  original source; generation numbers need not agree. Original pre-roll is
  validated once and compacted before the active range. Bootstrap availability
  is assumed at the compacted state's exchange high-water time. No discarded
  feature warm-up or reconstruction notification is permitted.
- Three fixed profiles: idealized, nominal colocation, custom market-data delay
  with 300 us nominal, 100 us jitter, 1% tails of scale 1 ms capped at 20 ms.
  Seeds 0–4, all retained. No observed-clock or measured-latency claim.
- Fixed diagnostic policies: no order; one passive buy at delivered best bid;
  one aggressive IOC buy at delivered best ask. Submit once on the first book
  notification. For order policies run depth fractions 0.001 and 0.01; cap size
  at 0.0001 BTC and round down to a declared synthetic 0.00000001 BTC increment.
  Zero-size cases are explicitly skipped. These are software rule/zero-fee
  scenarios, including possibly subminimum quantities, not current venue rules.
- Shared causal driver includes independently delivered whole trade batches.
  Trades never become resolved execution events. Freshness 1 s, feature warm-up
  0 (book-only diagnostic); end at query end plus 1 s to drain configured delays.
  No new decisions after the initial action, no forced boundary liquidation.
- Working disk budget 4 GiB, cache at most 512 MiB, free-space reserve 1 GiB;
  at most 250,000 native input records and 256 MiB native output. No local raw
  downloads. Keep source/binary hashes, all scenario outcomes and negative results.
- Report accounting/fills as conditional software outputs only. Conservative
  passive fills must be zero. Aggressive fills consume shadow depth once; later
  divergence stops new risk and censors subsequent outcomes. Compare the final
  historical and delivered fingerprints with the separately accepted native state.

The official [L3 specification](https://docs.kraken.com/exchange/api-reference/spot-websocket-v2/level3)
excludes hidden iceberg quantity and in-flight orders. The
[trade specification](https://docs.kraken.com/exchange/api-reference/spot-websocket-v2/trade)
identifies taker side and batched executions, without resting-maker identity.
Those restrictions were checked on 11 December 2026. Central/optimistic maker
attribution and historical passive-fill accuracy remain separate open work.
