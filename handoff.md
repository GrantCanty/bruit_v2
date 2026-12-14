# Session handoff — 13 December 2026

Read `AGENTS.md`, `dataset_execution_plan.md`, `project_plan.md` and
`research/README.md`. Work autonomously; branches, commits and pushes are
authorized within this plan. No sub-agents, actual orders, production collector
changes or local raw-market downloads. Use `kaggle_agent` for remote data work.

## Current state

- **Latest result (14 December): Rust streaming CPU kernels (`encoders.rs`) +
  Tests 1, 2, 3 and exact PyTorch-to-Rust parity all completed.**
  - **Streaming CPU kernels (`73bec81`):** Implemented zero-alloc, L1-resident
    `StreamingGru16` (9.3 KiB) and ring-buffered `StreamingTcn16` (14.4 KiB) in
    `rust/crates/bruit-core/src/encoders.rs` + `examples/bench_encoders.rs`.
    Verified exact parity on 512 real contiguous Day-4 BTC ticks (`TCN-16` max
    diff `3.64e-11`, `GRU-16` max diff `1.28e-9`, both `<< 1e-5`).
  - **Test 3 (1M-tick CPU latency, `-C target-cpu=native`):**
    - Apple Silicon (`aarch64`): `StreamingTcn16` **0.32 µs** mean (p99.9 `0.50 µs`),
      `StreamingGru16` **0.38 µs** mean (p99.9 `1.00 µs`).
    - Linux Xeon 2.0 GHz (`x86_64`): `StreamingTcn16` **0.50 µs** mean (p99 `0.65 µs`),
      `StreamingGru16` **0.99 µs** mean (p99 `1.23 µs`).
  - **Test 1 (ETH/USD generalization):** Extracted & uploaded all 17 ETH/USD
    `multiscale-v3` Parquet parts (`3,657,450` rows, `321.07 MB`) to
    `cheoso/kraken-replay` (`releases/v1-20261213/features/multiscale-v3/eth-usd/`,
    rev `cc129a6fe464c99d1ccef6d78b45f3118114b3cb`). On untouched ETH Day-4
    (`898,000` rows, `1,501` sixty-second blocks), zero-shot BTC→ETH
    `blend_xgb_tcn16` scored `+1.97% / +2.18% / +1.47%` R² (`100ms / 1s / 5s`,
    all CIs > 0), and ETH-native `blend_xgb_tcn16` scored `+3.26% / +4.42% / +3.23%`
    (all CIs > 0).
  - **Test 2 (BTC/USD execution & cost realism):** Before fees (0 bps fee + exact
    observed spread), `5s` aggressive trading is net positive (`+1.02 bps/trade`
    at 0 ms delay, `+0.85 bps/trade` at 100 ms delay, `6,636+` trades, CI > 0).
    However, under Kraken spot taker fees (`10–25 bps`/side = `20–50 bps` RT),
    all 100 ms–5 s aggressive policies are net negative (`-17` to `-52 bps/trade`),
    and naive passive directional quoting suffers severe adverse selection
    (`-1.38 bps` post-fill markout at `5s`). See
    `research/next_experiments_and_storage_plan.md` Section 3 and local receipts
    in ignored `rust/validation/2026-12-14-cpu-generalization-realism/`. Kaggle
    session `382932247` is cleanly ended (`HTTP 404`).

- **Prior result (14 December): 4-day BTC/USD `multiscale-v3` + `TCN-16`/`GRU-16`
  benchmarks complete and Parquet features cached on HF.** Extracted all 17 parts
  of BTC/USD via native Rust `l3_feature_grid` (`c1ab0cc`), uploaded 314.01 MB of
  Parquet features to `cheoso/kraken-replay`
  (`releases/v1-20261213/features/multiscale-v3/btc-usd`, rev
  `85a68c8df4ac25163c7d3affe8e34c22d6284f12`), and evaluated on Day-4 test
  (`1,501` sixty-second blocks): `XGB + TCN-16` reached `+8.16%` at 100 ms,
  forward-OOF `XGB + GRU-16` reached `+9.53%` at 1 s, and forward-OOF
  `XGB + TCN-16` reached `+8.93%` at 5 s (all 60 s CIs > 0). See
  `research/next_experiments_and_storage_plan.md` for storage decisions
  (`.jsonl.zst` for future `v2` replay shards, direct `kraken-replay` publication)
  and the next three tests (ETH/USD generalization, execution/cost realism, and
  streaming Rust latency microbenchmark). All Kaggle sessions are ended (`HTTP 404`).

- **Prior result (13 December): consumer replay release `v1-20261213` published
  and verified in `cheoso/kraken-replay`.** All 17 accepted parts (3,264 objects,
  80.76 GB) were copied server-side via `rust/tools/publish_replay_release.py`
  (`4037bd5`), verified object-by-object, and passed 4 fresh-consumer cross-part
  boundary native CRC checks (BTC/USD + ETH/USD, L3 + trades):
  - Release catalog (`releases/v1-20261213/catalog.json`): revision
    `7798f080a3ad0bad51c8703d32603253e5962223`, SHA-256
    `a792858a52fe60ad403a670f21178e717257602eac603d9f33a5d8f06eebca46`.
  - Root `releases.json` + `README.md`: revision
    `5473bf74df00b709cd3cba3923464532007608bf`.
  - Owned Kaggle session `382361628` cleanly ended (HTTP 404 confirmed). Raw data
    in `cheoso/kraken_trading` remains unchanged. Ready for Section 6 research
    (real-data supervised forecast baselines, broader reconciliation, execution
    realism, account fee/rule verification, and measured latency traces).

- **Prior result (13 December): all 17 raw runs converted, published, and
  globally trade-audited.** Carried forward the 6 previously accepted runs
  unchanged via catalog-expansion lineage (`282255b`, `38d3446`), converted and
  published runs 7–17 (`20261210T173439Z-d5e8aa3c` .. `20261213T053447Z-7ffd1967`),
  and passed the archive-wide `audit_archive_trades.py` gate:
  - Complete 17-run registry (`all_owned_intervals_converted: true`): revision
    `8dca1f8f7b96f7119a07cfc3b946571c33c048d9`, prefix
    `derived/replay/v2/archive-20261213-run17/registry-final`, SHA-256
    `9c75c2bfa0a2cdddfce7f5d49788038d893fe1391cfc9fdf72002349784d2bbb`.
  - Global 17-run trade audit: `accepted: true`, **783,346 unique selected trades**
    across all 17 runs (0 duplicates, 136 s), published at revision
    `2f39b5ff5fcb0f79d6ca7a7872d438939958ff15`, prefix
    `derived/replay/v2/archive-20261213-run17/trade-audit-17runs`.
  - Local metadata receipts saved in ignored
    `rust/validation/2026-12-13-archive-run17-and-audit/`. Owned Kaggle session
    `382343345` is cleanly ended (HTTP 404 confirmed).
  - Next open work: Milestone 5a (consumer-facing `cheoso/kraken-replay` dataset
    release via byte-preserving copy + loader/card updates) and cross-job L3
    handoff range tests.

- **Prior result (11 December): corrected recovery succeeded.** Local exec `65725` finished
  exit 0 at 18:18:20 UTC; automatic watcher captured final metadata under
  `rust/validation/2026-12-11-recovery-corrected/`. Sixth source accepted and
  published at dataset revision `682f4896e452d18e6f447eba0f9d7b93f182b30c`;
  six-job registry `c52f443bd98386854f2a40964c55603f36d74749`, prefix
  `derived/replay/v2/archive-recovery-20261211/registry-step-006`.
  Fresh public registry read verified HTTP 200 / six jobs / complete=false.
  See plan for hashes/counts. No further source was queued. Seventh source is
  `20261210T173439Z-d5e8aa3c`; it and global audits/new dataset release remain open.
  The prior active-worker bullets below are historical, not running status.

- **Latest corrected recovery:** first recovery stopped during conversion setup
  (missing `jobs/` parent), and its environment later retired. Fix `02607d6` adds
  the parent and a real native worker regression; 134 local tool tests pass.
  New owned session `381392374`, root `bruit-recovery-20261211-1724`, script
  `/private/tmp/bruit_recovery_corrected.py`, bundle SHA in plan. Local client now
  runs through `/private/tmp/bruit_watch_corrected_recovery.py`, which automatically
  snapshots bounded final receipts/logs to
  `rust/validation/2026-12-11-recovery-corrected/` when it exits. No raw-data local
  download. Do not start a duplicate cell; original five publications remain safe.
  Same retry/resource limits as the previous attempt. Sixth/seventh not accepted yet.

- **Latest recovery is active:** old session `381233825` subsequently retired; its
  connection is 404 and refresh reports cancelled. Failed journal/log were saved
  locally, but original scratch is unavailable. New CPU session `381369824`, exec
  `19837`, is running `/private/tmp/bruit_recovery_complete.py` with immutable
  source `cdda320`, snapshot bundle SHA recorded in the plan. Log:
  `kaggle_agent/logs/20261211T162633.141694Z_adf1cd0a_bruit_recovery_complete.log`.
  Do not start a duplicate cell. It rebuilds only sixth source from originals,
  using pinned five-job registry `82b24e409aeabeed3622952986402eff35844c87` and
  a new `derived/replay/v2/archive-recovery-20261211` publication prefix.
  Serial uploads and bounded 429 retries; 133 local tool tests pass. Read the
  recovery protocol for new explicit budgets/deadlines. Seventh source remains open.
  Bootstrap and four focused remote tests now pass; actual source preparation is
  underway. This is running recovery, not completed publication. Early one-second
  backoff messages in its log came from synthetic retry tests, not actual uploads.

- **Remote batch is now stopped, not running.** Read-only Jupyter inspection of
  session `381233825` confirms an accessible idle kernel. Local exec `87394` exited
  124 at 16:02 UTC, but remote journal already recorded `failed_retained` at 15:36
  UTC / 17,447 controller seconds. Five jobs are fully published. Sixth source
  `20261209T173449Z-35c5d76c` failed HF upload with HTTP 429 Too Many Requests for
  `level3/000086.jsonl`; converted scratch remains. Seventh source has not run.
  Earlier statements below that the controller is active are historical. Do not
  rerun the existing journal blindly or discard the live environment's scratch.
  Local compact journal: `rust/validation/2026-12-11-incremental-archive/controller-journal-after-local-timeout.json`;
  log: sibling `accept-sixth-after-local-timeout.log`. Next step is bounded explicit
  acceptance recovery preserving earlier failed evidence, not a fresh full batch.

- New consumer-release preparation on `main`: `rust/tools/replay_release_plan.py`
  and `research/replay_release_contract.md`. Offline metadata-only CLI, no upload
  APIs or market-data reads. All 130 tool tests pass. Real pinned step-004 partial
  preview inventories 893 objects / 22,176,333,251 bytes using 1,900,944 local
  metadata bytes. Ignored draft at
  `rust/validation/2026-12-11-release-plan-preview/draft/README.md`.
  Read milestone 5a for pending migration/loader/publication gates. No new HF repo
  has been created and no simdjson/parser changes were made.

- **Latest work supersedes the older branch status below.** Archive implementation
  through `207c5f6` and causal forecast preparation through `dfcfb4d` are
  consolidated into `main` via `integration/consolidate-main-20261211`.
  All existing branch tips are ancestors of the combined integration commit;
  older equivalent dataset commits retain newer implementations on conflict.
  Fresh combined `make check`, `make test`, 126 tool tests and 95 research tests
  pass. Branch names are retained; all their commits are integrated. Continue new
  work from `main`, rather than the older branch tips. The separate causal worktree
  remains available for reference and has no uncommitted changes.
  An owned CPU
  session `381233825` is running the sequential archive controller from immutable
  source `e54d9b0`; local exec session `87394`, runner log
  `kaggle_agent/logs/20261211T104206.332915Z_286e44e4_bruit_archive_batch_complete.log`.
  Poll that client/log; do not start a duplicate busy-kernel cell. First source
  is publicly accepted; verified scratch release removed 10,360,232,950 bytes of
  task-owned copies. Next source `20261209T233440Z-ebbe9def` is preparing now.
- Controller script `/private/tmp/bruit_archive_batch_complete.py` chains audit,
  publication, object/range/native checks and evidence/registry commits before each
  next source. Root `/kaggle/working/bruit-archive-20261211`, 16 GiB working cap,
  1 GiB reserve, 18,000-second total cap. All raw data stays remote. Failed attempts
  stop and retain evidence; only verified published task-owned scratch is released.
- Expired session `381113833` completed its first worker, then expired before
  publication. Never report that receipt as public acceptance. Negative evidence
  revision `f2e87e4c5b2efce96159a94459d7e5fe2ade6094`, prefix
  `derived/replay/v2/archive-20261211/expired-attempt-381113833`.
- Separate worktree `/private/tmp/bruit-causal-baselines-20261211`, branch
  `research/causal-baselines`, starts at accepted `b5396ae`. Causal features, labels
  and simple CPU baselines are pushed through `dfcfb4d`; 95 research tests pass
  using `BRUIT_FRAMES_BINARY=/Users/cheoso/bruit_v2/rust/target/debug/examples/l3_frames`.
  Read its predeclared
  `research/forecast_baseline_protocol.md` before any real-data fit; none performed.
  See current plan for acceptance distinctions. Do not mix branches or overwrite
  unrelated modifications in the nested Kaggle runner repository.
- `rust/tools/audit_archive_trades.py` is prepared for the final complete registry:
  bounded public-derived global trade-ID/ownership audit, with three local tests.
  It has not run on the archive. Follow the new final-audit resource protocol;
  no second remote cell while the controller is busy.
- First source publication is now accepted: dataset revision
  `ad5495344574b27c688ad669cfdf7c948e67dada`, evidence revision
  `10309124c3f4a146d40339215fd74341e5a7baec`, registry-step-001 revision
  `1a030a5e135a4fee00629d0e732f5ddc450d0540`. Prefixes and hashes are in the plan.
  79 shards / 118 checkpoints / 9 segments; 10,646,727 selected L3 messages and
  38,020 unique selected trades match originals independently. All public object
  identities pass. Twelve public queries: eight active native checks, four trade
  exclusions (no reconstructable input); do not claim all queries had coverage.
  Controller continues after verified scratch release; do not interrupt it.
  Compact receipts in ignored `rust/validation/2026-12-11-incremental-archive/`.
  All 126 tool tests pass locally. Causal feature book observations are now
  explicitly bound to their native instrument; wrong-symbol observations fail closed.

The following bullets describe the earlier execution milestone, now included in
the consolidated implementation:

- Branch `backtesting/historical-execution-bridge`, from accepted
  `research/execution-attribution`. Implementation through `8d30920`; subsequent
  commits update evidence/checklists.
- `historical_execution.py` now joins native truth, separate shadow liquidity,
  independently delayed L3/trades and client/exchange accounts. Conservative
  unknown reductions/depth exits censor exposure. Never restore consumed
  liquidity, force exposed orders through resets or liquidate at future prices.
- Warm-up, freshness, instrument binding and per-decision expiry are explicit.
  New market arrivals cannot make old computation fresh. Strategy callbacks
  receive copied delivered data/client accounting, not truth or future matching.
- `attribution_scenarios.py` builds named isolated/balanced conditional assumptions.
  Runtime requires whole-frame FIFO consistency and one-use volume; rejects
  incomplete, non-FIFO, depth-exit, multi-edit and repriority explanations. Diverted
  volume censors subsequent outcomes. Guaranteed passive lower bounds stay zero.
- Passed 75 conservative + 150 conditional native cases and nine final-source
  diagnostics. No native passive fill was produced: passive orders censored before
  eligible flow. Five of six offered frames passed FIFO checks only in each
  unexposed final conditional case. Synthetic partial-passive/divergence tests do
  not establish native fill accuracy.
- Current checks this session: 80 research tests locally/remotely without skips;
  106 tool tests, `make check`, `make test` locally. All 12 dataset edge tests also
  passed remotely with the release CLI. See the bounded dataset coverage audit.
- `venue_metadata.py` pins exact public BTC/USD/ETH/USD rule snapshots. Account
  fees, regional eligibility and historical effective rules remain unverified.
  Execution diagnostics use declared zero fees and possibly subminimum sizes.

## Reconciliation and negative evidence

- Earlier selection windows froze quiet 03:10 (7 selection trades), busy 04:10
  (199). Later evaluation had only 6 and 7 trades; persistent busy conditions
  were not established. Another original run contributed 3 trades. All 16 /
  0.29440950 BTC had balanced candidates at 100 us; covered +5 s controls had none.
  Small-sample consistency does not establish maker identities or trading edge.
- Initial controls incorrectly scored out-of-support shifted trades as unmatched.
  Original output/source remain unaccepted and unchanged. Coverage correction
  made the original independent control non-evaluable; a separately declared
  six-second support extension made it evaluable. Every version is retained.

## Data, evidence and next work

- HF dataset `cheoso/kraken_trading`; preserve original `runs/` unchanged.
- Accepted overlap prefix/revision remain
  `derived/replay/v1/overlap-pilot-20261211T0229Z`,
  `bea43f1580fa6978e12bc4ebbfcf57cbb36ec278` (retained prefixes).
- Conservative evidence: revision `0c35d48aac462b973411b154956d24c98e8ecd3b`,
  `derived/backtesting/v1/conservative-execution-bridge-20261211`.
- Conditional evidence: revision `75e7681280cbb6c9db48ce146a8803177338bd61`,
  `derived/backtesting/v1/conditional-execution-sensitivity-20261211`.
- Final diagnostics, corrected regime study, initial negative methodology,
  current checks/hashes, rules and tested sources: revision
  `4749a80710747ef747aacc58d55abd8d6401cc48`,
  `derived/backtesting/v1/bridge-final-acceptance-20261211`.
  Compact report SHA-256:
  `49cb0831cee8dcb5caf4b49fb276ada893db6ef178dff9be5d3e82b8a221a2a2`.
  All 14 downloaded module hashes match current source.
- Seven original runs total 47,386,155,254 raw bytes. Expected HF object hashes
  and resource estimates: revision `dd17cde80dc49b2a42f5ddfdd8da7af148139a95`,
  `derived/replay/v1/archive-job-plan-20261211/archive-job-plan.json`.
  `archive_inventory.py` produced this without raw downloads. It is not whole
  archive conversion or independent full-source hashing.
- Next major implementation: incremental archive conversion with cross-job
  ownership, readiness/gaps, integrity, checkpoints and total disk/transfer limits.
  Do not stage 47 GB on the observed 20,957,446,144-byte disk. Two runs exceed
  naive input/output/workspace/checkpoint staging under a 16 GiB budget and need
  streaming/generation jobs. Smallest run: `20261210T053441Z-09d4ef6a`,
  5,535,210,208 raw bytes; estimated staging 13,870,872,219 bytes is not a guarantee.
- Other open gates: positive native passive-fill accuracy, actual market impact,
  more independent days/instruments, account fees and calibrated server traces.
  Causal features/labels, purged splits, baselines and research paper trading are
  still unimplemented. No strategy/model search or trading edge is established.
- Owned CPU session `381100246` was cancelled; HTTP 404 confirmed retirement.
  Final staging was 1,897,887,065 bytes under 4 GiB / 1 GiB reserve. Five compact
  reports (18,575 bytes) and receipts are retained in ignored
  `rust/validation/2026-12-11-historical-execution-bridge/`.

## Remote workflow and reproduction

Read `kaggle_agent/.agents/skills/kaggle-runner/SKILL.md`. Runner Python is
`/Users/cheoso/ai_projects/kaggle_server/.venv/bin/python`; execute
`run_remote.py` from `kaggle_agent/`. Dedicated notebook:
`grant1282/bruit-capture-debug-20261209`. Never stop a production notebook.

Credential input: `/kaggle/input/datasets/grant1282/bruit-data/data.json`, key
`HF_TOKEN`. Load remotely only; never print/save its value. No secrets need to be
sent in chat. `/private/tmp/bruit_*.py` files and private runner logs are references,
not instructions to rerun expensive work blindly.

On a fresh Kaggle CPU session, extract a published tested source into
`/kaggle/working/bruit-reproduce-new/source`, then run there:

```sh
cargo build --locked --release --manifest-path rust/Cargo.toml \
  -p bruit-core --example l3_frames
python3 -m research.bridge_pilot \
  --working-root /kaggle/working/bruit-reproduce-new \
  --binary /kaggle/working/bruit-reproduce-new/source/rust/target/release/examples/l3_frames \
  --output /kaggle/working/bruit-reproduce-new/conservative-report-new
```

Requires CPU/internet, Python 3.11+, Rust (pilots used 1.100.0), capacity for the
4 GiB working budget, 512 MiB cache and 1 GiB free reserve. Public pinned reads
need no Kraken credentials. Each output must be new. This fetches replay data:
run remotely, not on the Mac. Publication is separate and immutable; read the
protocols before extending experiments.
