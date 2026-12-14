# Next Experiments & Storage Plan

Updated: 2026-12-14. Captures the storage architecture decisions and the next
research/engineering validation gates following the 4-day BTC/USD `multiscale-v3`
and `TCN-16` / `GRU-16` benchmark.

## Current Verified Baseline (BTC/USD, 4+ Days / 17 Parts)

- **Consumer dataset:** `cheoso/kraken-replay`, release `v1-20261213` (17 parts,
  80.76 GB uncompressed JSONL, 3,264 verified objects; catalog revision
  `7798f080a3ad0bad51c8703d32603253e5962223`).
- **Cached ML feature table:** `releases/v1-20261213/features/multiscale-v3/btc-usd/`
  (17 Parquet files, 314.01 MB total, 3,659,230 100 ms rows / 2,554,973 eligible;
  revision `85a68c8df4ac25163c7d3affe8e34c22d6284f12`).
- **Untouched Day-4 Test (`899,252` sequence rows, `1,501` sixty-second blocks):**
  - **100 ms:** `base6` XGB `+3.91%` → `v3` XGB `+5.58%` → standalone `GRU-16` `+7.20%`
    → standalone `TCN-16` `+7.76%` → `XGB + TCN-16` blend **`+8.16%`** (all 60 s CIs > 0).
  - **1 s:** `base6` XGB `+7.02%` → `v3` XGB `+8.69%` → `XGB + TCN-16` blend `+9.35%`
    → forward-OOF `XGB + GRU-16` **`+9.53%`** (all 60 s CIs > 0).
  - **5 s:** `base6` XGB `+7.50%` → `v3` XGB `+8.62%` → `XGB + GRU-16` blend `+8.88%`
    → forward-OOF `XGB + TCN-16` **`+8.93%`** (60 s CIs > 0).
  - *Note:* Forecast skill does not establish trading profitability; fees, spread
    crossing, queue priority, adverse selection, and latency remain separate gates.

---

## 1. Storage & Data Management Decisions

### 1a. `cheoso/kraken_trading` vs. `cheoso/kraken-replay`
- **Keep existing `cheoso/kraken_trading` history untouched:**
  - Deleting `derived/` in a normal Git commit does not free HF LFS storage (old
    commits still reference the blobs unless history is rewritten/super-squashed,
    which would break pinned provenance SHAs).
  - Because `v1-20261213` was copied server-side via `CommitOperationCopy`, HF
    deduplicates identical LFS blobs on the backend.
  - Small metadata/evidence artifacts in `cheoso/kraken_trading/derived/` (~a few
    MB total) remain the pinned audit trail: ownership catalogs, the 17-run global
    trade audit (`trade-audit-17runs`), per-job `evidence-*` / `registry-final`,
    and earlier `derived/backtesting/v1/*` reports.
- **Direct publication for future runs:** when new raw runs arrive, convert and
  publish new derived parts directly into `cheoso/kraken-replay` (without writing
  duplicate `run-*` folders into `cheoso/kraken_trading/derived/`).

### 1b. Compressing Replay Shards (`.jsonl.zst`) vs. Parquet Feature Caches
- **Do not replace raw L3 replay shards with the 314 MB feature Parquet alone:**
  - The feature Parquet is a fast ML cache (29 columns at 100 ms) and does not
    contain individual visible orders. Full L3 replay shards remain required for
    engineering new L3 features and running queue-aware execution simulation.
- **Switch future replay releases (`v2+`) to Zstandard-compressed shards (`.jsonl.zst`):**
  - Compresses uncompressed L3 JSONL by **~8–12×** (80.76 GB → ~7–10 GB; a full
    month → ~50–70 GB instead of ~600 GB).
  - Preserves **100% byte-for-byte wire decimals and Kraken CRC32 checksums**.
  - Streams at >1 GB/s in Rust and cuts HF network download time by ~10×.
  - Keep **Parquet** strictly for flat tabular derived products (`multiscale-v3`
    feature caches and optional flat `trades` views for Data Studio).
- **Parallel shard fetching:** adopt 8-worker parallel shard downloads in
  `rust/tools/replay_hub.py` (`fetch_range()`) for ~4–6× faster raw replay loads.

---

## 2. Next Research & Engineering Tests

### 2a. ETH/USD Generalization Test
- Extract `multiscale-v3` 100 ms Parquet features for **ETH/USD** across all 17
  parts using `l3_feature_grid` and publish to
  `cheoso/kraken-replay` (`releases/v1-20261213/features/multiscale-v3/eth-usd/`).
- Evaluate on untouched Day-4 ETH/USD (Parts 14–17, 60-second block bootstrap):
  1. **Zero-shot transfer:** score the BTC/USD-trained `v3_xgb`, `TCN-16`, and
     `GRU-16` directly on ETH/USD (testing whether our dimensionless/relative
     features transfer across instruments without retraining).
  2. **ETH-trained models:** train `v3_xgb`, `TCN-16`, and `GRU-16` on ETH/USD
     Parts 1–9 (Val 10–13, Test 14–17) and compare against BTC/USD skill.

### 2b. Execution & Cost Realism Test
- Connect the `v3_xgb + TCN-16/GRU-16` forecasts to the historical execution
  bridge (`research/historical_execution.py` + `research/instruments.py` +
  `research/latency.py`).
- Explicitly evaluate net performance after:
  - Actual/candidate Kraken maker & taker fee tiers (verify actual account fee
    tier and regional eligibility separately).
  - Bid-ask spread crossing (aggressive vs. passive limit order policies).
  - Queue priority, partial fills, cancel races, inventory limits, and explicit
    exposure censoring (keeping conservative and conditional attribution scenarios
    separate; no fabricated fills).
  - Realistic latency profiles (idealized, nominal colocation, heavy-tail, and
    later measured deployment traces).

### 2c. Streaming Rust Inference Latency Microbenchmark
- Implement stateful single-tick inference in Rust (`bruit-core`) for:
  - **`GRU-16`** (`D=29, H=16`, 2,208 MACs/tick, ~9 KB weights)
  - **Ring-buffered `TCN-16`** (`5` layers, `k=2`, `d=[1,2,4,8,16]`, `C=16`,
    3,024 MACs/tick, ~12 KB weights)
- Verify exact numerical equivalence (`< 1e-5` float32 tolerance) against the
  trained PyTorch models on real sequences.
- Benchmark real single-core CPU **p50 / p99 / p99.9** per-tick latency on target
  CPU hardware to verify the **1–1.5 µs** encoder budget (and **~2–3 µs** combined
  encoder + shallow XGBoost budget).

### 2d. Purged Walk-Forward CV as Months of Data Accumulate
- As ongoing live captures add weeks and months of new runs:
  - Extract only new parts incrementally into Parquet (`~15–25 MB` per 6-hour part).
  - Replace the single 4-day split with **Purged Walk-Forward Cross-Validation**
    (both expanding and rolling windows, with purge/embargo gaps ≥ max horizon +
    lookback at every fold boundary) to measure cross-regime stability and produce
    clean forward out-of-fold encoder predictions across the entire timeline.
  - Reserve the final chronological block as an untouched holdout scored once
    after all features and architectures are frozen.
