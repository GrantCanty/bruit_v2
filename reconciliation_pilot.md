# L3 and public-trade reconciliation pilot

11 December 2026. Branch: `research/l3-trade-reconciliation`.

## Question and method

Can visible L3 quantity reductions explain public trade volume sufficiently well
to support a queue-aware simulator? This is offline attribution research, not a
causal strategy feature or exchange-confirmed execution labeling.

`bruit-core/examples/l3_reductions.rs` maintains the native exact-decimal book,
accepts every snapshot/update CRC, and only then emits explicit quantity reductions
and deletions. It does not interpret local depth trimming as a cancellation.
`rust/tools/reconcile_l3_trades.py` joins candidates by symbol, opposite book side,
exact price and exchange-time proximity. Every trade/reduction quantity has a
one-use allocation capacity. Unmatched reductions are not labeled cancellations.

Initial rules were fixed before running: 60-second development followed by
120-second evaluation, tolerances 0/100 us/1 ms/10 ms, and a +5-second shifted
control with the same trade population. An isolated equal-quantity threshold of
99% and control fraction <=5% tested a deliberately strict near-exact individual
attribution hypothesis. That hypothesis failed; the negative result is retained.

After seeing that result, a grouped follow-up added connected candidate-component
volume balance (one-to-many/many-to-one). It used a separate later window, not a
retuned claim about the first held-out period. A balanced group is consistent
with execution attribution; it is not proof of maker identity or hidden state.

## Pinned inputs and scope

- HF: `cheoso/kraken_trading`, revision
  `b934987a0469a9e766da08f025fc955b9660d4a5`.
- Run: `runs/20261210T113444Z-5dee216b`, BTC/USD depth 100.
- L3 prefix: 134,217,761 bytes including a marked synthetic close, SHA-256
  `8b1cf5004f5c5bb2b3d47baa8e19371146a866592035b01c53f10e99f6c7f046`.
- Trade prefix: 391,934 bytes including a marked synthetic close, SHA-256
  `ab4294f3b409bd98a9f2ea3f052183bf7d8868006899062e08851b6490c25bb7`.
- Native reduction export: 71,121,311 bytes, SHA-256
  `cd693a8ec41923f5e82176b8913a31c7e7ef6fb78c614cf18efc072861b04ec9`.
- Initial windows begin 15 seconds after source all-symbol snapshot readiness;
  grouped follow-up begins 300 seconds after readiness. Every period fits within
  one L3 generation, with public-trade observations bracketing the periods in one
  trade generation. Quiet trade intervals alone do not certify delivery coverage.
- All capture access, native reconstruction and scoring ran on Kaggle. No raw
  captures were downloaded locally. Whole original archive hashes were not verified
  by this bounded-prefix experiment. Source revision and extract hashes are pinned.

## Results

At exact timestamp equality, no executions matched. At 100 us, feasible candidate
reductions explained all trade volume in all four windows; this does not establish
unique identities. Initial evaluation contained 92 trades / 1.49868125 BTC, with
30.63% of volume isolated as one trade and one equal reduction. Its +5s control
matched no volume at 100 us. Individual isolated matches had positive timestamp
residuals of 22–992 ns. This is measured alignment, not an asserted timestamp
truncation rule or network-delay measurement.

Grouped follow-up:

| Period | Trades | BTC volume | Balanced volume at 100 us | Shifted control at 100 us |
| --- | ---: | ---: | ---: | ---: |
| Development | 63 | 1.32933908 | 100% | 0% |
| Evaluation | 131 | 0.64246400 | 99.6023% | 0% |

Widening the evaluation tolerance to 10 ms reduced balanced-component volume to
36.55%, despite feasible candidate capacity remaining 100%. Larger windows merge
unrelated reductions into ambiguous components. This argues against casually
increasing the window to manufacture more apparent matches.

## Consequences and remaining work

L3 plus trades is promising for this sample. Individual one-to-one counts seriously
understate grouped volume agreement. Use explicit group attribution and conserve
volume; preserve ambiguous outcomes rather than calling every reduction a fill.

This is one instrument, one run and short windows, not a universal reliability
estimate. Next validation needs independent runs, busy/quiet conditions, boundary
cases, size sensitivity and native partial-fill/amendment examples. Hypothetical
orders were absent historically: simulator assumptions remain necessary. None of
these results establish a trading edge or production execution accuracy.

Reproduce on the analysis machine using local captures (on Kaggle for large data):

```sh
cargo build --locked --release --manifest-path rust/Cargo.toml \
  -p bruit-core --example l3_reductions
rust/target/release/examples/l3_reductions 100 \
  < /path/to/raw/level3.jsonl > /path/to/new-reductions.jsonl
python3 rust/tools/reconcile_l3_trades.py \
  --reductions /path/to/new-reductions.jsonl --trades /path/to/raw/trades.jsonl \
  --symbol BTC/USD --start 2026-12-10T11:37:14.644157632Z \
  --output /path/to/new-reconciliation-report.json
```

The exporter requires complete lifecycle envelopes and fails on invalid CRC.
Partial output from a failed exporter must never be scored as an accepted run.
Resource limits must cover inputs, reductions, shards, build and temporary files.
