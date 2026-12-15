# Bruit v2 — Next-Phase Roadmap (Storage, Architecture, Layers 2–3 & Multi-Month Research)

**Created:** 2026-12-15  
**Scope:** Covers the transition from the 4-day prototype phase into a durable,
storage-efficient multi-month data pipeline, clean public/private architecture
split, production Layer 2/3 engines, and multi-week / multi-month strategy validation.

---

## Storage Recommendation: Compress Live Collector Raw Uploads to `.jsonl.zst`

- **Current raw burn rate:** `~136 GB` in 6 days (`~22.7 GB/day` → `~680 GB/month` → `~8.3 TB/year`).
- **With `.jsonl.zst` (~9× compression verified on Run 17):** `~2.5 GB/day` → `~75 GB/month` → `~900 GB/year`.
- **Safest implementation (zero hot-path latency risk, zero truncated-frame crash risk):**
  1. Keep `bruit collect-l3` writing plain `.jsonl` locally during each 6-hour capture (~4–6 GB, well within the 20 GB disk budget).
  2. Immediately after `bruit collect-l3` finishes and passes native `bruit replay-l3` CRC verification, compress `raw/level3.jsonl` → `raw/level3.jsonl.zst` and `raw/trades.jsonl` → `raw/trades.jsonl.zst` (`zstandard`, level 3, ~15 s) before uploading to `cheoso/kraken_trading/runs/`.
  3. Update `replay_catalog.py` and `archive_replay.py` to transparently accept either `raw/{feed}.jsonl` or `raw/{feed}.jsonl.zst` via `rust/tools/shard_io.py`, keeping full backward compatibility with Runs 1–24.
  4. **Timing:** Do this right after Milestone 1 so every new day of collection immediately saves ~20 GB/day.

---

## Ordered Execution Roadmap

### Milestone 1 — Complete Runs 17–24 & Migrate Runs 1–16 to `.jsonl.zst` (Continuity)
- **1a.** Finish the active `.jsonl.zst` batch for Runs 17–24 (PID `3704`), run the global 24-run `audit_archive_trades.py` check, publish the 24-run release to `cheoso/kraken-replay`, and extract `multiscale-v3` Parquet features for Runs 17–24 (BTC/USD & ETH/USD).
- **1b.** Re-compress Runs 1–16 in `cheoso/kraken-replay` from uncompressed `.jsonl` (`~80 GB`) to `.jsonl.zst` (`~9 GB`) in a clean, SHA-256-verified release (`v2-20261215`) so all 24 parts share one uniform `.jsonl.zst` format.
- **1c.** Verify `rust/tools/kaggle_daily_sync.py` on its first scheduled daily run (with `LEAVE_TAIL_BUFFER = True` and `--compress zstd`).
- **1d.** Upgrade the live collector upload wrapper (`capture_l3.py`) to compress verified `raw/{level3,trades}.jsonl` → `.jsonl.zst` before uploading to `cheoso/kraken_trading/runs/`, and verify backward-compatible indexing in `replay_catalog.py` + `archive_replay.py`.

---

### Milestone 2 — Public Infra vs. Private Strategy Architecture Split
- **Public `bruit_v2` (generic engine, zero proprietary alpha/params/weights):**
  - `rust/crates/bruit-core/src/`:
    - `market/` — `book`, `l3`, `capture`, `timing` (existing CRC-verified core)
    - `models/` — generic `StreamingGru16` & `StreamingTcn16` inference kernels (`encoders.rs`)
    - `execution/` — generic Layer 2 order/quote state machine, cancel-race simulator, dynamic fee-tier tracker
    - `risk/` — generic Layer 3 inventory caps, volatility/tail gating, position sizing, kill-switches
  - `rust/crates/bruit-client/` — Kraken WS/REST collector & live runtime (unchanged live capture contract).
  - `rust/tools/` & `research/` — archive/replay pipeline, `kaggle_daily_sync.py`, latency/execution/fee harnesses.
- **Private `bruit_v2/strategy/` (added to `bruit_v2/.gitignore`, separate private GitHub repo):**
  - `crates/bruit-strategy/` — private Rust crate depending on `bruit-core = { path = "../../rust/crates/bruit-core" }`, owning all custom features (`multiscale-v3`, cross-asset `BTC ↔ ETH` Kalman filters, trade-flow/CVD), custom signal combiners, and tuned quoting policies.
  - `configs/` — tuned Layer 1/2/3 parameter files.
  - `weights/` — exported trained model JSON weights.
  - `experiments/` — Kaggle research scripts and deep-dive reports.

---

### Milestone 3 — Move Existing Strategy & Experiment Code into Private `strategy/`
*(Moved right after Milestone 2 so `/private/tmp/` scripts are safely version-controlled before any reboot.)*
- Copy all `/private/tmp/bruit_*.py` research/benchmark scripts into `strategy/experiments/`.
- Move strategy-specific logic from `rust/crates/bruit-core/examples/l3_coloc_mm_sim.rs` (`CrossAssetState` Kalman + cancel/skew thresholds) into `strategy/crates/bruit-strategy/`, keeping only a generic config-driven simulator harness in `bruit_v2`.
- Keep all local validation JSON receipts organized under `strategy/validation/`.

---

### Milestone 4 — Implement Generic Layer 2 (Execution) & Layer 3 (Risk/Sizing) in `bruit-core`
- **Layer 2 (`bruit-core/src/execution/`):**
  - Port the Kraken Pro 17-tier `max(30d_volume, AoP)` fee & rolling-volume tracker (`research/layer2_fee_sim.py`) into Rust.
  - Implement generic order/quote lifecycle, post-only guard, cancel-in-flight state machine, and configurable latency/jitter injection matching `research/latency.py`.
- **Layer 3 (`bruit-core/src/risk/`):**
  - Inventory caps (`q_max`), Avellaneda-Stoikov-style inventory skew & max-hold-time flattening (directly addressing the BTC inventory-hold bottleneck found on Day-4), volatility/tail-risk quote-widening/pause gate (`HAR-RV` / `p_tail`), and drawdown/loss kill-switches.
- **Wire private `strategy/` to the new Layer 1 → Layer 2 → Layer 3 interfaces** (Milestone 6 from user list), with full Rust unit tests and deterministic replay verification.

---

### Milestone 5 — Retest Short-Horizon Colocation Strategies on Multi-Week Data
- Once Runs 17–24 (and subsequent daily Kaggle syncs) accumulate 2–4+ weeks of `.jsonl.zst` L3 + trade history:
  - Run Purged Walk-Forward CV for `StreamingTcn16` + cross-asset `BTC ↔ ETH` Kalman signals.
  - Re-run the event-level `200 µs ± 25 µs` colocation MM & inventory-skew evaluation across multiple weeks and regimes (with 15-minute block-bootstrap 95% CIs and `p-values`, testing both `0%` maker Tier 12 and cold-start `$25k/$50k` volume climb).
  - Verify whether BTC's positive `5 s` markout (`+0.30 bps`) + active inventory flattening and ETH's cross-asset edge (`+0.90` to `+2.95 bps/fill` on Day-4) hold statistically (`p < 0.05`) across multiple weeks.

---

### Milestone 6 — Gather Multi-Month Historical Kraken Trades & Test Dollar-Bar Strategies
- Pull 3–6+ months of historical Kraken spot trades (`BTC/USD`, `ETH/USD`, optionally `SOL/USD`) from Kraken's official historical trade CSV archive / REST API into a **separate** dataset with explicit provenance (never mixed into CRC-verified `cheoso/kraken-replay`).
- Build `$500k` / `$1M` BTC and `$250k` / `$500k` ETH **dollar bars** (which already reduced kurtosis from `17–37` down to `2.8–4.1` on Day-4) with pure trade-derived features: multi-hour signed USD CVD, bar-duration cascade speed, large-trade sweeps, HAR realized volatility, Kyle's λ, and cross-asset `BTC ↔ ETH` Kalman residuals.
- Evaluate all 3 Layer-1 targets (`μ̂`, `σ̂`, `P(|Δp| > k)`) and fee-aware Layer-2 execution across Kraken's full fee ladder (`0.05%–0.35%` taker, `0.00%–0.15%` maker) using Purged Walk-Forward CV with block-bootstrap `p-values`.
