# Bruit v2 — Next-Phase Roadmap (Storage, Architecture, Layers 2–3 & Multi-Month Research)

**Created:** 2026-12-15  
**Last Updated:** 2026-12-16  
**Scope:** Covers the transition from the 4-day prototype phase into a durable,
storage-efficient multi-month data pipeline, clean public/private architecture
split, production Layer 2/3 engines, and multi-week / multi-month strategy validation.

---

## Storage & 3-Repo Architecture (Implemented)

- **3-repo Hugging Face split (zero intermediate staging):**
  - `cheoso/kraken_trading` (public, read-only raw `runs/` only): all 25 historical raw runs losslessly compressed to `.jsonl.zst` (`135.40 GB → 11.44 GB`, `11.83×`), super-squashed (`b81b252fd7`), and `capture_l3.py` now defaults to `--compress zstd` (`0943c84`).
  - `cheoso/kraken-replay` (public, flat processed `.jsonl.zst` replay archive only): flat `parts/<part_id>/`, top-level `catalog.json`, `validation-summary.json`, Data Studio YAML card (`trades` + `level3`), super-squashed & re-tagged `v2-20261215-zst` (`d1a01ed044`, `112.02 GB → 9.52 GB`, `11.76×`).
  - `cheoso/private-kraken-replay` (**private**): holds `features/multiscale-v3/{btc-usd,eth-usd}/` (`b851422e`, `635.1 MB`) and future private research/dollar-bar datasets.
- **Rust JSONL/Zstd accelerator (`l3_fast_tools`, `e6af71b`, `4bd90cf`):** Eliminated 5 of 6 full Python `json.loads` passes per 6-hour run (~5× faster `prepare` indexing, ~3× faster `accept` wire audit, ~2× faster end-to-end).

---

## Ordered Execution Roadmap

### Milestone 1 — Complete Runs 17–24, Migrate to Uniform `.jsonl.zst` & Automate Daily Sync
- [x] **1a.** Converted Runs 17–24 to `.jsonl.zst` (direct single-hop to `cheoso/kraken-replay`), passed global 24-run trade uniqueness audit (`1,125,422` unique trades, `0` duplicates, `0` CRC invalidations), and published 24-part archive.
- [x] **1b.** Re-compressed Parts 1–16 from `.jsonl` to `.jsonl.zst` (`112.02 GB → 9.52 GB`, `11.76×`), migrated all 24 parts to flat `cheoso/kraken-replay/parts/` + `catalog.json`, verified fresh-consumer native CRC across 3 boundaries (`1→2`, `16→17`, `23→24`), moved `multiscale-v3` features to `cheoso/private-kraken-replay`, compressed all 25 raw runs in `cheoso/kraken_trading` (`135.40 GB → 11.44 GB`), and super-squashed both repos.
- [x] **1c.** Updated `rust/tools/kaggle_daily_sync.py` (`bc52406`, `55657d0`, `90cf67b`) for flat `parts/` layout, `l3_fast_tools`, `cheoso/private-kraken-replay` features, `GIT_TERMINAL_PROMPT=0`, and automatic tail-part capping (verified live on Run 24/25 sync).
- [x] **1d.** Upgraded `capture_l3.py` (`a6ba13e`, `0943c84`) to default to post-replay `--compress zstd`, with transparent `.jsonl`/`.jsonl.zst` support across `shard_io.py`, `replay_catalog.py`, `replay_dataset.py`, `archive_replay.py`, and `kaggle_daily_sync.py` (`141/141` `rust/tools` tests).
- [ ] **1e (follow-up):** Backfill `multiscale-v3` Parquet features for Parts 17–23 into `cheoso/private-kraken-replay/features/multiscale-v3/` (Parts 1–16 are already there; Parts 24+ are extracted automatically by `kaggle_daily_sync.py`).

---

### Milestone 2 — Public Infra vs. Private Strategy Architecture Split
- [x] **Public `bruit_v2` (generic engine, zero proprietary alpha/params/weights):**
  - `rust/crates/bruit-core/src/`: `book`, `l3`, `capture`, `timing`, `encoders.rs` (`StreamingGru16`, `StreamingTcn16`), `execution.rs` (Layer 2), `risk.rs` (Layer 3).
  - `rust/crates/bruit-client/`, `rust/tools/`, `research/`.
- [x] **Private `bruit_v2/strategy/`** (gitignored at `0708803`, initialized as standalone Git repo at `6d890cc`):
  - `strategy/crates/bruit-strategy/` depending on `bruit-core = { path = "../../../rust/crates/bruit-core" }`, `strategy/configs/`, `strategy/experiments/`.
- [ ] **Push `strategy/`** to your private GitHub remote (`git -C strategy remote add origin ... && git -C strategy push -u origin main`).

---

### Milestone 3 — Move Existing Strategy & Experiment Code into Private `strategy/`
- [x] Copied all 11 curated `/private/tmp/bruit_*.py` research/benchmark scripts into `strategy/experiments/`.
- [x] Ported strategy logic (`features.rs`, `sim.rs`, `src/bin/coloc_mm_sim.rs`) into `strategy/crates/bruit-strategy/` wired to `bruit_core::{encoders, execution, risk}` (`6/6` Rust tests + Clippy clean).
- [ ] Remove legacy prototype `rust/crates/bruit-core/examples/l3_coloc_mm_sim.rs` from public `bruit_v2` once parity against `strategy/crates/bruit-strategy` is confirmed on real `.jsonl.zst` parts.

---

### Milestone 4 — Implement Generic Layer 2 (Execution) & Layer 3 (Risk/Sizing) in `bruit-core`
- [x] **Layer 2 (`rust/crates/bruit-core/src/execution.rs`, `7b56532`):** Kraken Pro 17-tier `max(30d_volume, AoP)` `DynamicFeeAccount`, `LatencyModel` (zero/fixed/SplitMix64 jitter), `FillMode` (`StrictThrough`, `FifoQueue`), and `QuoteLifecycle` cancel-race engine.
- [x] **Layer 3 (`rust/crates/bruit-core/src/risk.rs`, `7b56532`):** `RiskConfig`, `RiskDecision`, and `RiskManager` (inventory/notional caps, Avellaneda-Stoikov linear skew, `max_hold_ns` flattening, volatility gate, permanent drawdown kill-switch). (`34/34` `bruit-core` tests + Clippy `-D warnings` clean.)
- [x] Wired `strategy/crates/bruit-strategy/` to the new Layer 1 → Layer 2 → Layer 3 interfaces (`6/6` unit tests pass).

---

### Milestone 5 — Retest Short-Horizon Colocation Strategies on Multi-Week Data
- [ ] Once `cheoso/kraken-replay` accumulates 2–4+ weeks of `.jsonl.zst` L3 + trade history (6+ days / 25 parts already live):
  - Run Purged Walk-Forward CV for `StreamingTcn16` + cross-asset `BTC ↔ ETH` Kalman signals.
  - Re-run event-level `200 µs ± 25 µs` colocation MM & Layer-3 inventory skew across multiple weeks and regimes (15-min block-bootstrap 95% CIs and `p-values`, testing both `0%` maker Tier 12 and cold-start `$25k/$50k` volume climb).
  - Verify whether BTC's positive `5 s` markout (`+0.30 bps`) + active inventory flattening and ETH's cross-asset edge (`+0.90` to `+2.95 bps/fill` on Day-4) hold statistically (`p < 0.05`) across multiple weeks.

---

### Milestone 6 — Gather Multi-Month Historical Kraken Trades & Test Dollar-Bar Strategies
- [x] Implemented & locally unit-tested (`4/4` tests in `strategy/experiments/test_track_b.py`):
  - `strategy/experiments/fetch_historical_trades.py` (rate-limited Kraken REST `/0/public/Trades` downloader with checkpoint/resume & separate provenance → `cheoso/private-kraken-replay/historical-rest-trades/v1/`).
  - `strategy/experiments/dollar_bar_pipeline.py` (`$500k/$1M` BTC & `$250k/$500k` ETH dollar-bar builder, causal features, Purged Walk-Forward CV + block-bootstrap `p-values`, Kraken Pro fee-ladder backtester).
- [ ] Run `fetch_historical_trades.py` on Kaggle to pull 3–6+ months of historical Kraken spot trades (`BTC/USD`, `ETH/USD`) into `cheoso/private-kraken-replay/historical-rest-trades/v1/`.
- [ ] Run `dollar_bar_pipeline.py` on Kaggle across the 3–6+ month dataset and evaluate all 3 Layer-1 targets (`μ̂`, `σ̂`, `P(|Δp| > k)`) and net fee-aware PnL across Kraken's full fee ladder (`0.05%–0.35%` taker, `0.00%–0.15%` maker).
