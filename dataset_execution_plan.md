# Replay dataset and execution implementation plan

Updated: 2026-12-13. This is the working checklist and acceptance contract.

## Current implementation status

The archive/execution implementation through `207c5f6` and causal forecast
preparation through `dfcfb4d` are consolidated for `main`. Original branch history
is retained, including equivalent older dataset/reconciliation commits.
Entries below retain the history of individual pilots. Checked items mean implemented/tested at the stated
scope, not validated profitability or production acceptance.

| Component | Implemented and verified | Remaining acceptance |
| --- | --- | --- |
| Dataset creation | Non-overlapping exchange-time ownership, exact JSONL shards, manifests, resume and immutable HF publication; retained-prefix overlap and bounded edge-case audits passed; seven-run archive inventory pinned | Incremental whole-archive conversion and explicit archive-wide gap/coverage exclusions |
| Range loading/checkpoints | Native full-book checkpoints, hash-checked range fetch, stable IDs, separate reconstruction/warm-up/active masks; public round trips passed | Larger archive coverage and production-scale throughput |
| Historical L3 playback | CRC-validated queues feed a separate shadow book; unknown reductions/depth exits censor exposure; conditional FIFO explanations must pass an entire-frame check | Historical passive-fill accuracy and market impact remain unvalidated |
| Strategy market observations | Joint causal driver, independently delayed L3/trades and account reports; freshness, decision expiry, warm-up and censor-at-boundary policies; instrument-bound fixed-grid features and censored labels | Real-data feature acceptance and integrated research strategies |
| Reconciliation | Exact bounded graphs, explicit attribution scenarios and predeclared busy/quiet/independent-source evaluation, with corrected shifted-control coverage | More independent days/instruments; maker identities remain unproven |
| Execution kernel | Native bridge plus conservative/isolated/balanced conditional scenarios; 225 fixed remote cases and nine final-source diagnostics passed; realized aggressive consumption is never restored | No native positive passive-fill accuracy acceptance; broader size/impact validation |
| Instrument/fee scenarios | Exact filters, hashed scenarios and a pinned current public BTC/USD/ETH/USD rule snapshot | Actual account fee tier, regional/account eligibility and historical effective rules |
| Latency profiles | Seeded profiles integrated with diagnostic execution; fixed strategy/size cases across three profiles and five seeds; stale computations expire despite later market refreshes | Calibrated observed clock mapping, measured deployment/server traces and actual strategy performance |
| Research strategy workflow | Causal features/labels, purged chronological splits and fixed CPU forecast baselines implemented/tested; real-data protocol predeclared | Real-data forecast evaluation, strategy evaluation and integrated research paper trading |

The guarded historical-data-to-execution bridge is implemented. The next dataset
work is incremental archive conversion with explicit source ownership and gap
audits; the pinned archive contains 47,386,155,254 raw bytes across seven runs.
Do not stage it all on the approximately 20 GB Kaggle disk. The job plan identifies
two runs whose naive input-plus-output staging exceeds a 16 GiB working budget.
Broader execution accuracy, measured clocks and account fees remain separate gates.
Combined local checks pass: 95 research tests, 126 tool tests, full workspace
Rust tests and format/Clippy checks.
Remote source snapshots and exact case scopes remain retained with each published
report. Main consolidation does not change the running Kaggle source snapshot.
These are retained results from the implementation session, not checks rerun for
this plan-only update. Owned Kaggle session `381100246` is closed (HTTP 404 verified).

## Scope and branch sequence

Standing authorization, reaffirmed 11 December 2026: work autonomously on this
plan, use Git as needed, create new branches, commit and push completed work.
This explicitly supersedes the older no-Git instruction, including after context
compaction. Do not ask again for routine Git operations within this scope.
Kaggle validation remains authorized for this work.
Do not submit real orders or modify the production collector. Do not download
raw market captures locally. Preserve original Hugging Face runs unchanged.

1. `dataset/replay-shards`: immutable source catalog, overlap selection,
   exchange-time range loading, bounded JSONL shards and reconstruction evidence.
2. `research/l3-trade-reconciliation`: real-data attribution experiment using
   the dataset contract; depends on the accepted dataset implementation.
3. `backtesting/execution-simulator`: order lifecycle, queue-aware execution,
   exact accounting and explicit ambiguity; depends on reconciliation findings.
4. `backtesting/latency-profiles`: deterministic event scheduling and configurable
   latency profiles, integrated with the simulator rather than a second engine.
5. `backtesting/native-replay-adapter`: CRC-validated normalized book changes,
   separate historical/strategy clocks and conservative execution attribution.
6. `backtesting/instrument-rules`: exact, versioned instrument/fee scenarios.
7. `research/execution-attribution`: explicit candidate graphs and batched trade
   observations; preserve uncertainty before any hypothetical execution bridge.
8. `backtesting/historical-execution-bridge`: guarded native execution driver,
   conditional attribution sensitivity, public rule snapshot and broader evaluation.

### Native adapter acceptance contract

The historical-market portion and guarded hypothetical-execution driver passed
bounded software pilots; historical fill accuracy remains open. Preserve the contract:
full visible queues, original priority timestamps, explicit changes and depth
exits must reproduce the native CRC-accepted state. Fail closed on corruption,
generation/source boundaries, ambiguous executions and resource exhaustion.
Trade/L3 reconciliation is offline scenario evidence, never future strategy input.
Do not treat every reduction as a cancellation or double-apply trade volume.
Keep hypothetical fills censored when historical queue changes cannot support a
declared attribution/no-impact assumption. Require hand-worked cases and a bounded
real Kaggle pilot before historical execution claims. No model search or edge
claim is part of this software acceptance; fees/delays are explicit scenarios.

Completed native-market pilot protocol (declared before execution):

- Pin overlap dataset revision `bea43f1580fa6978e12bc4ebbfcf57cbb36ec278`.
  BTC/USD ranges: 2026-12-10 03:00:00–03:00:30 UTC and five seconds either side
  of source handoff 05:37:10.629565026 UTC. No model search or PnL evaluation.
- Hypothesis: every emitted queue change reconstructs the native accepted
  full-depth state, and delayed strategy books never receive a later frame early.
  Reject software acceptance on any state/identity/CRC mismatch, missing validated
  end marker, budget breach or fabricated continuity across the handoff.
- Preserve separate replay epochs at each segment. Checkpoint availability is an
  explicit bootstrap assumption; seeds produce no synthetic market observations.
  Test idealized, nominal-colocation and custom heavy-tail profiles, seeds 0–4.
- Follow-up attribution uses only the continuous 03:00 range: trades from
  03:00:05–03:00:25, reductions from the full 30-second range, primary tolerance
  100 us, sensitivities 0/1 ms/10 ms, and +5-second shifted controls. Future trade
  matching is offline evidence only. Keep ambiguity and negative results.
- CPU Kaggle working budget 4 GiB, cache at most 512 MiB and 1 GiB disk reserve;
  at most 250,000 native input records and 256 MiB native output per segment.
  Report software fidelity and attribution separately from hypothetical fills.

Create dependent branches when their work begins, from the accepted dependency
commit. Commit cohesive tested changes. Do not merge unverified stages into main.
Keep this checklist current with commands, commit identities and evidence paths.

## 1. Dataset pilot

Status: implemented and accepted for published retained-prefix pilots, including
real overlap removal and checkpoint-backed range loading; not whole-archive coverage.

- [x] Inspect existing stitcher, capture envelopes, Rust reconstruction and HF
  manifests before defining the new contract.
- [x] Pin HF repository revision, source paths/hashes, symbols and depth 100.
- [x] Define schema-versioned manifest: per-shard bytes/hash/count, exchange and
  receipt time bounds, source record ranges, generations, readiness and gaps.
- [x] Select one authoritative overlapping source interval without deleting
  originals or independently deduplicating required L3 deltas.
- [x] Preserve wire-number tokens, per-feed ordering and original clock domains.
  L3 range selection uses message exchange time, never order-priority timestamps.
- [x] Implement bounded/resumable JSONL sharding. Bound individual records and
  temporary storage; interrupted output must remain explicitly incomplete.
- [x] Range API defaults to exchange-time [start,end), with explicit earlier
  reconstruction input distinct from active observations and feature warm-up.
- [x] Export/verify native full-book checkpoints and resume from a complete
  earlier checkpoint, with original-snapshot fallback. Delta-only shards are
  never labelled independently replayable.
- [x] Validate retained streams using existing strict Rust CRC replay; reconnect
  snapshots recover state, not missing events. Preserve uncertainty in cross-feed
  ordering. Source switches must not manufacture continuity.
- [x] Regression coverage for overlap/range selection, exact timestamps/decimals,
  lifecycle failures, quiet intervals, corruption, budgets, resume, checkpoint
  fidelity, stable identities and batched-trade availability.
- [x] Complete an explicit bounded coverage audit of the original edge-case matrix,
  including equal-time source readiness, missing per-symbol snapshots and
  multi-symbol observation masks. Existing focused tests do not alone establish
  exhaustive coverage of every matrix combination. See
  [the audit](research/dataset_coverage_audit.md): 12 dataset tests pass locally and
  remotely, including both initial/reconnect snapshot omissions and staggered readiness.
- [x] Run a small remote pilot on real HF data; measure actual disk/free space,
  set explicit total working budget and reserve, and retain compact report.
- [x] Publish versioned derived pilot plus manifest only after integrity checks;
  never overwrite raw runs. Document loading and reproducibility commands.

Acceptance: identical pinned inputs/config reproduce selection and hashes;
selected intervals reconstruct; requested ranges exclude pre-roll observations;
all gaps and incomplete outputs are visible. A byte-limited extract hash does
not verify its entire original source. No full-archive conversion before pilot.

## 2. L3/trade reconciliation experiment

Status: implemented and exercised on small real windows. Exact maker attribution
and broad market-regime generalization are not established.

- [x] Predeclare hypothesis: trades explain a measurable subset of visible L3
  reductions/deletions without reusing executed volume or forcing attribution.
- [x] Freeze separate pilot development/evaluation windows on pinned BTC/USD
  depth-100 data, plus a later fixed continuous-window follow-up.
- [x] Extend predeclared evaluation to activity-selected busy/quiet regimes
  and an additional original run, with coverage/boundary exclusions and separate
  shifted-control denominators. Retain the initial unaccepted control analysis
  and corrected independent-window non-evaluable result; the support extension
  is a separately declared follow-up, not a replacement of those reports.
- [x] Use exact quantities; classify reductions, increases, deletes and depth
  trimming separately. Do not identify every delete as a cancellation/execution.
- [x] Match price, taker side, volume and exchange-time proximity. Preserve
  one-to-many/many-to-one ambiguity; no later trade becomes an earlier feature.
- [x] Report matched/unmatched trade volume, uniquely attributable versus ambiguous
  reductions, timestamp residuals, coverage exclusions and window sensitivity.
- [x] Compare against time-shifted matching as an accidental-match control.
- [x] Run on Kaggle without local raw downloads; retain negative results and
  bounded auditable examples. Set thresholds before held-out evaluation.
- [x] Preserve isolated/balanced/unbalanced candidate components, excluded depth
  exits, explicit coverage epochs and trade-frame availability; emit no guaranteed
  executions or causal features from the offline graph.

Acceptance: reproducible held-out report with denominators and ambiguity bounds.
Reject exact-fill attribution if evidence does not support it; this experiment
does not validate hypothetical fills, profitability or hidden-liquidity modeling.

## 3. Execution simulator

Status: native historical execution bridge implemented and bounded software pilots
passed. Positive native passive-fill accuracy and negligible impact are unvalidated.

- [x] Implement separate historical/strategy-visible market books and separate
  exchange/client account knowledge in their respective modules.
- [x] Integrate those states through one causal strategy/execution driver, with
  explicit freshness, epoch-boundary and exposure-censoring policies.
- [x] Insert hypothetical passive orders at exchange acceptance behind eligible
  visible orders; track priority, cancellations and partial fills in resolved cases.
- [x] Implement aggressive depth consumption and one-use execution volume in the
  resolved-event kernel.
- [x] Exercise passive/aggressive paths against native historical inputs under
  a declared shadow-book/no-impact policy: 225 fixed cases, with zero native
  passive fills and explicit censorship. Synthetic partial-passive cases pass;
  this does not establish historical passive-fill accuracy.
- [x] Model pending submit/cancel, fill-before-ack and fill-during-cancel races.
- [x] Exact cash/quantity/fee accounting, reservations, inventory and risk limits.
- [x] Add exact instrument acceptance filters and hashed instrument/fee scenarios.
- [x] Verify and pin current public venue tick/lot/minimum inputs separately
  from diagnostic scenarios; see [rule provenance](research/venue_rules_20261211.md).
- [ ] Verify actual account fees/eligibility and historical effective venue rules.
- [x] Explicit small-order/no-impact assumption and size/depth sensitivity under
  conservative, isolated-candidate and balanced-candidate scenarios. These are
  named assumptions, not estimated central/optimistic truth; hidden liquidity
  remains unknown. Actual market-impact acceptance remains open.
- [x] Invalid books/gaps fail closed for new risk; existing orders remain exposed.
  Censor unknowable outcomes instead of manufacturing fills or freezing markets.
- [x] Hand-worked golden cases, accounting invariants and deterministic replay.

Acceptance: validated software and explicit assumptions, not exchange-ground-truth
fills or an established trading edge. No actual exchange order submission.

## 4. Latency profiles

- [x] Separate market-data, compute, outbound order, exchange processing and
  inbound acknowledgment delays. Record precisely what every measurement covers.
- [x] Idealized zero-configured-delay, observed capture, nominal colocation and
  custom profiles. Preserve actual gaps in every profile.
- [x] Treat advertised 200 microseconds as configurable nominal connectivity;
  do not apply an RTT figure independently to each one-way stage.
- [x] Nonnegative jitter allows values below/above nominal, long tails, bursts,
  correlated stalls and optional measured traces; preserve transport ordering.
- [x] Stable component/event-keyed random streams, saved schedules and seeds so
  different strategies receive comparable external delays despite different actions.
- [x] Avoid double counting captured delays; declare exchange/receipt clock
  uncertainty. No latency profile reconstructs missing historical market events.
- [x] Exercise multiple predeclared seeds on real event streams: three profiles
  × five seeds × three independent epochs; retain all cases and final-state checks.
- [x] Evaluate fixed diagnostic order/size sensitivity across three profiles and
  five seeds through the bridge. Retain every outcome; zero-fee software cases
  do not establish strategy PnL or native passive-fill accuracy.
- [ ] Acquire measured server/deployment traces and explicit observed clock
  calibration; no physical latency benchmark has been performed.

Acceptance: deterministic scheduler tests including equal-time ordering, cancel
races, cross-feed delays and causality; identical scenario schedules reproduce.

## 5. Incremental archive expansion — next implementation priority

Status: immutable inventory, bounded-job software and CRC-validated source-readiness
catalog published. Full-source published acceptance has begun; the first job's
complete source hashes, independent audit and public replay evidence are recorded
below. The sequential archive batch continues; whole-archive acceptance is open.

- [x] Inventory all seven original runs and pin expected HF object hashes:
  47,386,155,254 raw bytes. Preserve originals unchanged.
- [x] Estimate per-run input/output/workspace/checkpoint storage. Identify the
  two runs that exceed naive staging under a 16 GiB working budget.
- [x] Implement bounded resumable complete-source download/sharding/checkpoint jobs,
  explicit source-selection bounds and persistent payload budgets. Tested HTTP
  range resume, hash failure, partial retention, ownership clipping and pre-roll.
  Generation partitions reuse the explicit bounds; larger partition pilots remain open.
- [x] Define exchange-time ownership across jobs and source handoffs through a
  pinned initial-readiness catalog. All seven first-generation/all-symbol probes
  passed native CRC replay. Preserve separate per-feed generations and receipt-clock
  unavailable intervals; per-symbol exchange support is now indexed.
- [ ] Audit archive-wide coverage after actual conversion. Record
  snapshot readiness, reconnects, gaps and coverage exclusions without inventing
  continuity. Independent per-run conversions alone do not remove overlap.
- [x] Independently verify complete source hashes remotely; distinguish this
  evidence from expected HF object identities and verified prefixes.
- [x] Convert and CRC-validate the first bounded job, attach native checkpoints,
  publish a new immutable version and verify public range roundtrips.
- [x] Expand through the remaining jobs, retaining interruptions/negative results,
  then audit archive-wide ownership, gaps, stable IDs and per-symbol coverage
  (17-run catalog through `20261213T053447Z-7ffd1967` completed and global
  selected trade audit passed; cross-job L3 handoff/native range tests and
  consumer-facing release migration remain separate gates).

Acceptance: every claimed interval has reproducible source-integrity and native
reconstruction evidence; overlaps have one owner and unavailable intervals remain
explicit. Do not mark the archive complete from job estimates or a partial pilot.

### 5a. Publish a clear consumer-facing replay dataset

Status: **release `v1-20261213` published and verified in `cheoso/kraken-replay`**
(17 parts, 3,264 objects, 80,755,632,666 bytes). The existing `cheoso/kraken_trading`
remains unchanged as the raw collection archive and provenance source. Licensing/source
redistribution review remains explicitly non-inferred in the dataset card.

- [x] Define a draft dataset card and release contract before copying data. Explain
  raw captures, replay shards, checkpoints, coverage catalogs and validation reports
  in plain language. Provide a UTC coverage table by instrument/feed, depth,
  source ownership, unavailable intervals and acceptance state; partial archives
  must be visibly partial. Define the release/schema versions and licensing/source
  information from actual provenance, without inventing rights or completeness.
  The draft explicitly leaves licensing/source review pending before publication.
  See [the release contract](research/replay_release_contract.md).
- [x] Implement an offline metadata-only release planner. Rebuild accepted registry
  references from pinned job/manifest/roundtrip evidence, verify config/native report
  identities, inventory safe destination paths and logical copy payload, and generate
  a clearly unpublished card. Partial drafts require explicit opt-in; no plan is
  marked ready to publish. Data bytes and destination acceptance remain separate gates.
- [x] Publish accepted replay artifacts in a dedicated repository with one obvious
  entry point: root README and release index; immutable `releases/<version>/`
  containing an archive catalog and `parts/<part-id>/` datasets with manifests,
  L3/trade shards, native checkpoints, required config and native replay reports.
  Published `cheoso/kraken-replay` release `v1-20261213` (`final_revision`
  `5473bf74df00b709cd3cba3923464532007608bf`, `catalog_revision`
  `7798f080a3ad0bad51c8703d32603253e5962223`, catalog SHA-256
  `a792858a52fe60ad403a670f21178e717257602eac603d9f33a5d8f06eebca46`).
- [x] Implement byte-preserving publication from already accepted immutable
  artifacts (`rust/tools/publish_replay_release.py` using server-side
  `CommitOperationCopy` for LFS shards/checkpoints and verified bytes for metadata).
  Original captures and published evidence in `cheoso/kraken_trading` remain unchanged.
- [x] Update publishers/catalogs/loaders for the new repo and layout: destination
  `releases/v1-20261213/catalog.json` binds `cheoso/kraken-replay` revisions and
  prefixes directly for `replay_archive_registry.iter_registry_range()` while
  retaining old `cheoso/kraken_trading` compatibility, with a minimal runnable
  consumer example in `README.md`.
- [x] Document two different access modes. Deterministic market replay uses the
  checkpoint-aware loader, reconstructs all required earlier updates, and preserves
  separate feed generations, availability clocks and gaps. Generic Hugging Face
  row streaming does not provide those guarantees automatically. Optional later
  feature/label tables may use an explicitly versioned Parquet schema and configured
  HF subsets for tabular streaming; they are a separate derived product, not a
  replacement for exact L3 replay. No format rewrite is required for this cleanup.
- [x] Explain the acceptance samples explicitly: `range-0/1/2` are short public
  roundtrip tests, not replay shards or three-hour partitions. Empty `.log` files
  are empty stderr; `.json` reports and process success establish the actual result.
  Provide links from the user-facing validation summary to each result/exclusion.
- [x] Perform migration remotely through `kaggle_agent`, verifying all 3,264
  destination objects (LFS SHA-256 and Git blob identities) across all 17 parts
  without downloading market data to the Mac.
- [x] Validate the new release independently: all 3,264 destination object
  hashes/sizes verified, and four fresh-consumer cross-part boundary native CRC
  checks (Part 16 -> Part 17, BTC/USD and ETH/USD, L3 and trades) passed using
  only `cheoso/kraken-replay`.

Acceptance: a new reader can find supported instruments/dates, choose a release,
and replay a bounded UTC interval from the documented example without navigating
internal job evidence. Native state and selected-observation checks match the
accepted parent datasets, with immutable provenance and visible exclusions. This
milestone does not establish gap-free markets, fill accuracy or a trading edge.

Reference guidance: [HF streaming access](https://huggingface.co/docs/hub/en/datasets-streaming)
and [explicit data-file configurations](https://huggingface.co/docs/hub/en/datasets-data-files-configuration).

## 6. Remaining research and deployment gates

- [ ] Validate positive passive-fill scenarios on native inputs without promoting
  candidate matching to maker ground truth. Report censoring and actual impact
  limitations; keep conservative and conditional outcomes separate.
- [ ] Extend reconciliation across more independent days/instruments. The completed
  activity-selected study had only 16 evaluation trades and does not establish
  persistent busy regimes or broad generalization.
- [ ] Verify actual account fees/eligibility and historical effective rules.
  Current public instrument metadata does not satisfy this account-specific gate.
- [ ] Acquire deployment/server traces and calibrate observed clock mappings.
  Seeded synthetic latency scenarios are not physical measurements.
- [ ] Predeclare and implement causal features/targets, explicit availability and
  warm-up, boundary censoring and chronological splits with overlapping-label purge.
- [ ] Evaluate simple prediction baselines before encoders/stacking; retain
  negative results and separate forecast quality from net execution performance.
- [ ] Integrate research paper trading only after driver/risk/continuity acceptance,
  including fees, delays, inventory and censored fills. No real-order authorization
  is implied by any completed software or research gate.

## Evidence and current status

### Consumer replay release `v1-20261213` published to `cheoso/kraken-replay`, 13 December

- Implemented `rust/tools/publish_replay_release.py` (`79856ef`, `4037bd5`) using
  server-side cross-repo `CommitOperationCopy` (`huggingface_hub 1.33.0`) for all
  LFS shards/checkpoints and verified exact bytes for metadata, verifying every
  destination object's size and LFS SHA-256 / Git `blob_id`.
- Published all **17 accepted parts** (3,264 objects, 80,755,632,666 bytes) into
  `cheoso/kraken-replay` under `releases/v1-20261213/parts/<part-id>/` in 15m 59s
  on Kaggle CPU session `382361628`:
  - `releases/v1-20261213/catalog.json` & `validation-summary.json`: revision
    `7798f080a3ad0bad51c8703d32603253e5962223`, catalog SHA-256
    `a792858a52fe60ad403a670f21178e717257602eac603d9f33a5d8f06eebca46`.
  - Four fresh-consumer cross-part boundary native Rust CRC checks (Part 16 ->
    Part 17, `2026-12-13T05:36:56.429651226Z`..`05:37:00.429651226Z`, BTC/USD and
    ETH/USD, L3 66,532 records and trades 6,341/6,346 records, 2 segments each)
    passed using only `cheoso/kraken-replay`.
  - Root `releases.json` and consumer `README.md`: final revision
    `5473bf74df00b709cd3cba3923464532007608bf`.
- Kaggle session `382361628` was cleanly ended (HTTP 404 confirmed). Raw captures
  and historical evidence in `cheoso/kraken_trading` remain unchanged.

### Seventeen-run archive conversion and global trade audit accepted, 13 December

- Added catalog-expansion lineage (`expand()` in `rust/tools/replay_archive_registry.py`,
  adopted-lineage verification in `replay_release_plan.py`), serial rate-limit-aware
  batch controls (`282255b`), and HTTP 412 parent-commit conflict retry (`38d3446`,
  triggered when a scheduled collector push advanced `cheoso/kraken_trading` HEAD
  during LFS upload). Local tool tests: 135/135 passed (plus 7/7 `replay_hub` tests
  including HTTP 412 retry).
- Carried forward all six previously accepted runs (`20261209T064110Z-c9abe6ad`
  through `20261210T113444Z-5dee216b`) unchanged with exact ownership/object checks,
  and converted, CRC-validated, independently audited, published immutably, and
  publicly range-verified all 11 remaining runs across the 14-run and 17-run
  ownership catalogs:
  - 14-run ownership catalog: revision `8a65be7c678666ddb51d0b5bdfa8ac1163fa3c7c`,
    prefix `derived/replay/v1/archive-ownership-catalog-20261213T0000Z`, SHA-256
    `fe098c1b7f9687b6c55172beb48469ca6469d1ea8cc6a9ada7b760e16860b53c`.
  - Runs 7–10 (`20261210T173439Z-d5e8aa3c` .. `20261211T113436Z-9545fc7e`):
    published under `derived/replay/v2/archive-20261213-batch1/`, `registry-final`
    revision `d48623a7fe809191e709c4a8bbc547eeb3178783` (10 jobs, SHA-256
    `16f40ec903000636e3cd8fc572695f40470b4439f2ceaaf976bd6545c728916f`).
  - Run 11 (`20261211T173448Z-1dd8c699`): published under
    `derived/replay/v2/archive-20261213-batch2/`, `registry-step-011` SHA-256
    `366a2bd93333d6b57e505ba0f85108ad5a9f86a460dab44507357ad5baf5bab1`.
  - 17-run ownership catalog (including 3 newly arrived raw runs through
    `20261213T053447Z-7ffd1967`): prefix
    `derived/replay/v1/archive-ownership-catalog-20261213T1315Z`, SHA-256
    `69db7266d30517e4c86b8216b49b9a54ac7426572cccc20d0512c515ee7778c1`.
  - Runs 12–16 (`20261211T233445Z-ff667e07` .. `20261212T233442Z-5cc002a6`):
    published under `derived/replay/v2/archive-20261213-17runs/`, `registry-step-016`
    SHA-256 `93961b141560f662b2facc4b1f5791ebad01bc1cea4229231e096aaf1d5c48fa`.
  - Run 17 (`20261213T053447Z-7ffd1967`): dataset revision
    `3f79b3558fc51c7445ffecca95913c4a718f0c01`, prefix
    `derived/replay/v2/archive-20261213-run17/run-20261213T053447Z-7ffd1967`,
    manifest SHA-256 `edd10d25e767d063674a0c37c63a451c6cf8c4a7417aaff3dfaa573b9eee97e7`;
    evidence revision `c1fbba623623ac693cb1e02c4c6fd264560e7e5b`.
- **Complete 17-run registry (`all_owned_intervals_converted: true`)**: revision
  `8dca1f8f7b96f7119a07cfc3b946571c33c048d9`, prefix
  `derived/replay/v2/archive-20261213-run17/registry-final`, SHA-256
  `9c75c2bfa0a2cdddfce7f5d49788038d893fe1391cfc9fdf72002349784d2bbb`.
- **Archive-wide 17-run trade uniqueness audit (`audit_archive_trades.py`)**:
  `accepted: true`, **783,346 unique selected trades** verified across all 17 runs
  in 136 s with zero duplicate `(symbol, trade_id)` entries and zero ownership
  violations. Published at revision `2f39b5ff5fcb0f79d6ca7a7872d438939958ff15`,
  prefix `derived/replay/v2/archive-20261213-run17/trade-audit-17runs`.
- Final Kaggle session `382343345` was cleanly cancelled (HTTP 404 confirmed).
  Compact metadata receipts retained locally in ignored
  `rust/validation/2026-12-13-archive-run17-and-audit/`. Cross-job L3 handoff
  range tests and Milestone 5a (consumer-facing `cheoso/kraken-replay` dataset
  release) remain the next open milestones.

### Sixth-source recovery accepted and publicly verified, 11 December

- Corrected recovery completed successfully at 18:18:20 UTC (client exit 0,
  3,165.8 s including setup). The automatic watcher saved final receipts, phase
  logs, job/audit/public-roundtrip reports and registry locally before idle expiry.
  Kernel was observed idle after completion; no further source was queued.
- Source `20261209T173449Z-35c5d76c`: all 6,885,116,330 original bytes independently
  hash verified, 97 shards, 148 native checkpoints and 11 replay segments. Independent
  audit matched 5,980,338 BTC/USD and 7,304,561 ETH/USD L3 messages and 70,308 unique
  selected trades. Twelve public queries yielded ten active native checks and two
  explicit no-reconstructable-input exclusions; no gap-free claim follows.
- Dataset revision `682f4896e452d18e6f447eba0f9d7b93f182b30c`, prefix
  `derived/replay/v2/archive-recovery-20261211/run-20261209T173449Z-35c5d76c`,
  manifest SHA-256 `7fc3acc4e188d4192e0798f839f61c9136521baa3e9780206cbb8f4913508d62`.
  Evidence revision `176b8b20b3904c562c256c602d633aafb3d0a223`, sibling evidence
  prefix. Six-job registry revision `c52f443bd98386854f2a40964c55603f36d74749`,
  prefix `derived/replay/v2/archive-recovery-20261211/registry-step-006`; fresh
  public read returned HTTP 200 and six jobs, with complete-archive flag false.
- Processing receipt recorded 2,916 s before final evidence upload, below the
  one-hour cap; working footprint about 14.47 GB. Serial upload/publication succeeded
  without a parent conflict. The seventh source `20261210T173439Z-d5e8aa3c`, final
  archive-wide audits and the new consumer dataset release remain pending.

### Corrected recovery worker and automatic outcome capture, 11 December

- The first recovery failed at conversion setup after preparation; local client
  ended 16:40:26 UTC with exit 1. Its source had omitted creation of the `jobs/`
  parent before `run_job` created its output. The exact worker was reproduced
  locally with `FileNotFoundError` before conversion. This was a recovery-controller
  defect, not an accepted sixth publication. The remote failure log was not
  retrievable at inspection because session `381369824` had subsequently retired
  (404; cancelled operation), so no claim is made of inspecting its detailed trace.
- Fix `02607d6` creates only the parent, retaining `run_job`'s refusal to overwrite
  an existing job. A new test exercises the actual worker with real native replay
  and checkpoint tools: it fails on old code and passes with the fix. All 134 tool
  tests pass. The original source-acceptance and rate-limit checks are unchanged.
- New owned CPU session `381392374` runs the corrected snapshot, bundle SHA-256
  `45a3059cd477b549933c56076f13161ca321354c7057957f03d3acda4d5ec5a2`,
  root `/kaggle/working/bruit-recovery-20261211-1724`, script
  `/private/tmp/bruit_recovery_corrected.py`. Same single-source scope, retry
  policy and declared one-hour processing/16 GiB disk limits; five publications
  remain accepted, sixth recovery and seventh conversion remain open.
- A local wrapper `/private/tmp/bruit_watch_corrected_recovery.py` now collects
  bounded metadata receipts and phase logs immediately when the runner exits,
  using the contents API without queuing a new cell. Outcome evidence goes to
  ignored `rust/validation/2026-12-11-recovery-corrected/`; it makes no publication,
  retry or shutdown decision and does not download raw market data. This prevents
  relying on a later user message to retrieve the final receipt before idle expiry.

### Sixth-source recovery started, 11 December

- The saved Jupyter connection became inaccessible (404). Refreshing the tracked
  creation operation returned done/cancelled with no usable URLs; retirement of
  owned session `381233825` was confirmed. Retained sixth-source scratch could no
  longer be retrieved. The five immutable publications and locally saved failure
  evidence remain intact. This supersedes the earlier idle-but-accessible status.
- New owned CPU session `381369824` completed bootstrap and is preparing a single-source
  rebuild/republication, source `cdda320`, bundle SHA-256
  `59278bda57f0e9a9bd6487fee9f22c6b35184359a26ba01034880841fa14208d`.
  Working root `/kaggle/working/bruit-recovery-20261211-1625`; local exec `19837`;
  runner log `20261211T162633.141694Z_adf1cd0a_bruit_recovery_complete.log`.
  Four focused remote tests passed, including the native acceptance fixture.
  Actual source preparation is active; recovery publication has not completed.
- `recover_archive_job.py` pins the five-job parent registry and targets only
  `20261209T173449Z-35c5d76c` at a new recovery prefix. Serial HF commit uploads,
  one bounded HTTP 429 retry and explicit repeated-payload accounting are tested.
  All 133 local tool tests pass. No parser/Rust book behavior was changed.
- Resource/retry/deadline declarations are in the
  [conversion protocol](research/archive_conversion_protocol.md#sixth-source-recovery-after-rate-limiting).
  Same 16 GiB disk / 1 GiB reserve / 8 GiB download limits; new attempt reserves
  up to 18 GiB publication payload for retries. Processing stops after one hour,
  excluding separately bounded tool setup. The seventh source remains pending.

### Archive batch stopped on upload rate limiting, 11 December

- The local runner ended with timeout/exit 124 at `2026-12-11T16:02:27Z` after
  19,220 seconds. Its interrupt was unconfirmed; that output alone did not prove
  whether the remote workload stopped. A read-only Jupyter check subsequently
  confirmed the environment is accessible and its kernel is **idle**.
- The saved remote journal establishes an earlier failure at approximately
  `15:36:40Z`, after 17,447 controller seconds: `failed_retained`, five completed
  published jobs. The sixth source `20261209T173449Z-35c5d76c` completed conversion
  and reached acceptance publication, where HF returned HTTP 429 Too Many Requests
  while uploading `level3/000086.jsonl`. This is an upload failure, not a reported
  native CRC rejection or working-disk limit. No sixth public release is accepted.
- Last recorded working footprint was about 14.26 GB under the 16 GiB cap. Failed
  scratch and journal remain on the owned Kaggle environment; no restart, deletion,
  session shutdown or automatic budget extension was performed during diagnosis.
  The local client did not report the remote failure promptly; why its completion
  notification was missed is not established by these checks.
- Compact journal and bounded acceptance log were retrieved to ignored
  `rust/validation/2026-12-11-incremental-archive/` through the contents API. Five
  published datasets/registries remain immutable. The seventh source has not run.
  Next work is explicit recovery from retained acceptance state, with bounded
  rate-limit handling and preserved failed evidence, then remaining conversion
  under newly declared limits. Do not blindly rerun the original batch journal.

### Consumer replay release preparation, 11 December

- `rust/tools/replay_release_plan.py` is an offline planner, not an uploader or a
  new dataset. It preserves artifact identities and generates `release-plan.json`
  plus an unpublished card. No parser changes, raw-market downloads to the Mac,
  repository creation or changes to the running Kaggle controller were made.
- Real metadata-only preview used pinned registry-step-004 at revision
  `c27d0e0feb44f71e6fdfdc2a4f498903d413c16e`, exact registry SHA-256
  `4214aa7dd03c019eef4b2eb71e4e05c3d4e4a8dd46d66a8e6bb4434e3ea0802d`,
  and ownership catalog revision `dca9fece294d14bfcc3a9e224af62dc0ebcd3c11`.
  Four accepted parts yielded 893 required objects: 22,176,333,251 source-read bytes
  and the same destination-write payload if copied. Only 1,900,944 metadata bytes
  were fetched locally. This is a fixed partial preview, not current full coverage
  or a migration. Additional release metadata/verification/wire overhead is excluded.
- All 130 tool tests pass, including four release planner tests for explicit partial
  drafts, changed evidence/config/reports, fabricated support, unsafe object paths,
  registry pins and in-place destinations. The real preview also passes registry
  reconstruction and CLI checks. No new Rust/research behavior changed; workspace
  checks from main consolidation remain prior evidence rather than newly rerun tests.
- Local ignored preview: `rust/validation/2026-12-11-release-plan-preview/draft/`.
  Migration, license/source review, published code/evidence links, destination
  catalogs/loaders and fresh-consumer native acceptance are still open. Preparation
  does not alter current source publication destinations or expose a new release.

### Main branch consolidation, 11 December

- Consolidated archive branch `207c5f6` and causal forecast branch `dfcfb4d`,
  preserving their commit history. The archive branch already contains the prior
  runtime validation, native replay, execution, latency, rules and attribution work.
- Original dataset/checkpoint/reconciliation branches are also in the ancestry.
  Their six older non-merge commits are patch-equivalent to already integrated
  changes; four merge conflicts retain the newer source selection, persistent
  download accounting, regression tests and plan status. No implementation was
  replaced with an older version. Every pre-existing local/remote branch tip is
  reachable from the consolidated history; branch names are retained.
- Fresh combined verification: `make check`, `make test`, 126 Python tool tests,
  and 95 research tests with the built native frame binary all pass. No fresh
  exchange collection, trading, cloud experiment or hardware benchmark was started
  for this merge. The ongoing Kaggle archive batch keeps its fixed `e54d9b0`
  source snapshot and its own acceptance records; this merge does not hot-update it.

### Bounded archive job and readiness milestone, 11 December

- Branch `dataset/incremental-archive-jobs`, initial implementation `f30b5d6`.
  `archive_replay.py` supplies persistent disk/download/publication-payload limits,
  complete-source SHA verification, immutable range resume, partial retention,
  source-owned interval conversion and native checkpoints. Dataset selection
  bounds retain necessary L3 pre-roll while excluding other jobs' observations.
- Source catalog published under
  `derived/replay/v1/archive-ownership-catalog-20261211T0521Z`, revision
  `dca9fece294d14bfcc3a9e224af62dc0ebcd3c11`. All seven initial probes passed native
  CRC checks; equal readiness would fail closed. Config hashes match original
  upload manifests. Initial readiness is not full-source verification or continuity.
- Current local software checks: 112 tool tests and 80 research tests passed;
  replay/catalog/checkpoint tests passed after per-symbol support indexing.
  Dedicated Kaggle passed 4 archive, 14 dataset and 2 native checkpoint tests.
  Rust book behavior is unchanged; no live collection or actual orders occurred.
- First job: `20261210T053441Z-09d4ef6a`, all 5,535,210,208 original bytes across
  both feeds, selected only within its catalog-owned exchange interval. Declared
  limits: 16 GiB total working root, 1 GiB free reserve, 8 GiB source-download
  payload, 9 GiB reserved publication payload, 512 MiB checkpoint work, one-hour
  process-group supervisor. HTTP/TLS overhead and SDK upload retries are outside
  logical payload accounting; these are not wire-byte measurements.
  Dedicated session `381113833` measured 20,957,446,144 disk bytes. Failed attempts
  retain source partials, logs and unaccepted job reports; none are silently restarted.
- That worker completed in 1,056 seconds: both complete original hashes verified,
  79 shards, 118 native checkpoints and nine replay segments. Its 11,620,909,346-byte
  working footprint stayed within budget. The environment subsequently expired
  before independent audit/publication; HTTP 404 confirmed retirement. This is
  **unpublished worker acceptance**, not an accepted published archive interval.
  The compact original receipt is preserved locally; the missing remote scratch
  cannot be treated as published or verified by public roundtrip.
- Recovery uses a new owned CPU session and a controller that chains conversion,
  independent original-to-derived wire audit, immutable publication, object identity
  verification and public native range tests within one invocation. Original runs
  remain unchanged. The expired attempt is retained as operational negative evidence.
- Controller milestone: `e54d9b0` adds sequential preparation, deterministic
  whole/generation partition selection, conversion, independent audit, immutable
  publication, object identity checks, native public range checks and registry
  updates. Verified published task-owned copies may then be released with receipts;
  failed attempts are retained. The complete sequence runs in one remote invocation
  and stops at 18,000 seconds or an earlier phase/resource failure.
  See [the conversion protocol](research/archive_conversion_protocol.md).
- Current local checks: 122 tool tests and 80 research tests pass; the new native
  end-to-end fixture covers audit, publication identity, public range replay,
  registry identities and guarded scratch release. Global cache accounting now
  spans versions; public validation reads share the persistent download budget.
  This software status does not replace the pending real-data publication gate.
- Fresh owned CPU session `381233825` is running the controller. It will save
  immutable evidence after each completed interval before proceeding to the next,
  retaining the expired attempt separately. No production collector or real order
  path is involved.
- **First full-source published acceptance complete:** run
  `20261210T053441Z-09d4ef6a`, all 5,535,210,208 original bytes independently
  hash-verified; 79 shards, 118 native checkpoints, nine replay segments. Independent
  owned-observation audit matched 4,917,157 BTC/USD and 5,729,570 ETH/USD L3 messages
  and 38,020 unique trades. The whole archive remains incomplete (one accepted job).
  Dataset revision `ad5495344574b27c688ad669cfdf7c948e67dada`, prefix
  `derived/replay/v2/archive-20261211/run-20261210T053441Z-09d4ef6a`, manifest SHA
  `aeef0f1faf8025ec65fb9dff34b5b8d7eb30ec8e4059da07112a1d0c05cc91f1`.
  Evidence revision `10309124c3f4a146d40339215fd74341e5a7baec`, sibling prefix
  `evidence-20261210T053441Z-09d4ef6a`. Every published object size/identity verified;
  twelve fixed public queries yielded six active L3 and two active trade native
  checks, with four trade queries explicitly excluded for no reconstructable input.
  These exclusions are not continuous trade coverage. Final acceptance footprint
  was 11,810,716,073 bytes, below the declared cap.
  Registry snapshot revision `1a030a5e135a4fee00629d0e732f5ddc450d0540`, prefix
  `derived/replay/v2/archive-20261211/registry-step-001`. The controller continues
  to the next source automatically after verified scratch release. Compact evidence
  was independently fetched locally; no raw market data was downloaded to the Mac.
  Verified scratch release removed 10,360,232,950 task-owned bytes, leaving about
  2.05 GB as preparation began for `20261209T233440Z-ebbe9def` (next fixed source).
- Publication robustness: local publisher now retries at most two HTTP 409 parent
  commit conflicts, refreshing the pinned parent and repeating the immutable-prefix
  check each time. Other failures propagate. This change is not hot-deployed into
  the running controller's `e54d9b0` source snapshot.
  All 123 tool tests pass after this change.
- Final cross-job trade audit software now requires complete logical conversion,
  checks public manifest/shard identity, selected ownership and global instrument/
  trade-ID uniqueness using a bounded SQLite index. Three focused tests pass;
  the real whole-archive audit remains pending the controller's final registry.
  Its fixed resource/acceptance protocol is recorded before execution.
  All 126 tool tests now pass, including the native acceptance fixture.

### Causal forecast software preparation, 11 December

- Isolated branch `research/causal-baselines` starts from accepted execution bridge
  `b5396ae`; feature implementation begins at `310024d`. No raw market data is
  downloaded to the Mac. Native delivered-book projections and whole delivered
  trade batches feed a bounded fixed grid, with explicit schema, independent feed
  generations, warmup, stale/reset continuity and right-censored return/move labels.
  Chronological splits purge overlapping label intervals.
- Simple CPU baselines implement zero return, training-only standardized ridge,
  empirical/binned move probabilities, proper forecast scores and temporal-block
  diagnostics. Branch pushed through `dfcfb4d`; all 95 research tests pass with
  the built native frame binary, including a real native fixture joining a trade
  batch and book delivery at the same timestamp. Future test-price perturbations
  leave every model and validation score unchanged. No real-data model has been
  trained/scored; no strategy, positive passive-fill accuracy or edge is established.
- `research/forecast_baseline_protocol.md` on that branch fixes the first accepted
  source, earliest supported thirty-minute BTC/USD epoch, 18/6/6-minute splits,
  100 ms / one-second / five-second horizons, fixed candidates and resource limits.
  Real-data execution waits for immutable archive acceptance and available remote
  resources. This preparation does not complete the forecast-evaluation gate.

### Historical execution bridge and broader evaluation, 11 December

- Branch `backtesting/historical-execution-bridge`, implementation beginning at
  `b9f09e5`, with decision-expiry correction `0670754`, instrument binding
  `82d3e1b` and final current source `8d30920`. The driver keeps native truth,
  shadow liquidity, delayed observations and client/exchange accounts separate.
  Feature warm-up and stale decisions block new risk; a newer book arrival cannot
  make an old computation fresh. Epoch ends censor rather than liquidate.
- Conservative native pilot: 75 fixed cases over one two-second BTC/USD epoch,
  202 active frames / 9,178 native input records compacted to 206 after validation,
  six independently observed trades per case. Three profiles × five seeds ×
  no-order plus two passive/two aggressive size diagnostics. Thirty aggressive
  fill records, thirty censored passive orders, no inferred passive fills.
  Published prefix `derived/backtesting/v1/conservative-execution-bridge-20261211`,
  revision `0c35d48aac462b973411b154956d24c98e8ecd3b`.
- Conditional sensitivity: 150 additional cases under isolated-candidate and
  balanced-candidate assumptions, with whole-frame FIFO checks and one-use trade
  volume. Both modes offered six frames in this short range and produced no
  passive fills. Exposed outcomes censor before later candidate flow. Published
  prefix `derived/backtesting/v1/conditional-execution-sensitivity-20261211`,
  revision `75e7681280cbb6c9db48ce146a8803177338bd61`. Hand-worked cases separately
  verify conditional passive partial fills, subsequent shadow divergence and
  rejection of non-FIFO explanations; these are synthetic software cases.
- Nine final-source diagnostics add applied-frame/execution IDs, instrument
  binding and decision expiry. In each no-order conditional case, five of six
  offered frames passed the runtime gate, accounting for five execution events.
  Passive cases were already censored and applied none. Aggressive cases consumed
  shadow depth once, then blocked further risk at historical divergence. This
  verifies guarded software behavior, not positive native passive-fill accuracy.
- Broader predeclared reconciliation ranked three earlier ten-second trade
  windows, freezing quiet 03:10 (7 selection trades) and busy 04:10 (199 selection
  trades). Their later evaluation windows had only 6 and 7 trades respectively:
  selection activity did not establish persistently busy evaluation conditions.
  A different original run contributed 3 evaluation trades. At 100 us, all 16
  trades / 0.29440950 BTC had balanced candidates; all covered +5 s controls had
  zero candidate volume. Across these windows 6,630 depth exits were excluded.
  These small samples support the declared candidate-coverage criterion only;
  maker identity remains unproven and guaranteed passive execution stays zero.
- The initial control analysis incorrectly scored shifted events outside native
  support as unmatched. Its original output/source are retained as unaccepted
  methodology evidence. The corrected original independent window had no covered
  control trades and remains non-evaluable. A separately predeclared six-second
  support extension, with unchanged evaluation window and thresholds, made that
  control evaluable. All versions, inputs, graphs, denominators and exclusions
  remain in separate subdirectories; the old result was not rewritten.
- Final evidence, tested source snapshots, current per-module hashes, public
  rules and nine diagnostics:
  [HF report](https://huggingface.co/datasets/cheoso/kraken_trading/tree/4749a80710747ef747aacc58d55abd8d6401cc48/derived/backtesting/v1/bridge-final-acceptance-20261211).
  Public compact-report roundtrip SHA-256:
  `49cb0831cee8dcb5caf4b49fb276ada893db6ef178dff9be5d3e82b8a221a2a2`.
  All downloaded final per-module hashes match the local source. Source hashes
  and retained snapshots identify exactly which implementation each pilot tested.
- Current checks: 80 research tests pass locally and remotely without skips;
  106 Python tool tests and `make check`/`make test` passed locally. All 12 dataset
  tests also passed with the native release CLI remotely. No Rust market-book
  behavior changed in this stage. Current public rule inputs are pinned with raw
  response hashes; account fees and historical effective rules remain unverified.
- Seven original runs total 47,386,155,254 raw bytes. The immutable archive
  inventory includes expected HF hashes and per-run input/output/checkpoint/workspace
  estimates, not independently downloaded whole-source verification or conversion.
  Two runs exceed naive staging under a 16 GiB working budget. See the published
  archive job plan referenced in the next-work section. No raw captures were
  downloaded to the Mac and original `runs/` were not changed.
- Measured dedicated Kaggle disk capacity was 20,957,446,144 bytes; final report
  staging used 1,897,887,065 bytes, below the 4 GiB working budget and with more
  than 1 GiB reserve. No long live collection, physical latency benchmark,
  whole-archive conversion, strategy/model search or actual order submission was
  performed. The production collector was unchanged.
- Owned CPU session `381100246` was cancelled after immutable publication and
  public verification; endpoint retirement was confirmed by HTTP 404. Five compact
  reports (18,575 bytes total) and receipts were retained locally under ignored
  `rust/validation/2026-12-11-historical-execution-bridge/`; no local raw downloads.

### Native market adapter and instrument scenarios, 11 December

- `17d92e1` persists the standing authorization for autonomous branches, commits
  and pushes in both this plan and `AGENTS.md`. The previously accepted dataset,
  reconciliation, execution and latency branches were pushed to origin.
- `95aa38e`: native `l3_frames` exporter plus independent full-depth Python mirror
  and historical/strategy-visible market playback. Every native frame passes
  exchange CRC; Python checks complete visible queues and exact wire scales.
  Captured quantity increases, same-size renewal, trimming, corruption and bounded
  failure cases pass. `3c2f89c` fixes exact 29-digit bid-price sorting and exposes
  snapshot reset flags. No hypothetical executions are inferred from reductions.
- `d0059a6`: exact tick/lot/minimum quantity/notional/maximum quantity checks and
  hashed instrument/fee scenario manifests. Rejections precede reservations and
  exchange-order creation; nothing is rounded implicitly. These are declared
  scenarios, not verified current account fees or live exchange acceptance rules.
- `34b0d3c`: repeated book-only cases can compact already-validated reconstruction
  into explicit ephemeral initial state. No active/feature-warmup observations
  may be discarded, and checkpoint bootstrap availability remains an assumption.
- `1c57661`: independent whole-batch trade observation playback preserves latest
  constituent availability and excludes unselected events. The bounded offline
  attribution graph preserves isolated/balanced/unbalanced ambiguity, epochs and
  original availability; even isolated candidates have zero guaranteed executed
  volume. It does not emit resolved execution events or causal model features.
- Current local research suite: 52 passing tests; 101 Python tool tests,
  workspace Rust tests and formatting/Clippy checks passed for the native API and
  exporter. Kaggle passed 43 tests at the compact-pilot snapshot and 52 at the
  trade/attribution snapshot. Both real-data pilots completed and published.
- Native market pilot: 45 fixed profile/seed cases over three separate epochs,
  10,155 active BTC/USD frames (6,726 continuous, 3,429 around the handoff).
  All final historical and delivered-book fingerprints matched. Published report:
  `derived/backtesting/v1/native-market-compact-pilot-20261211/native-market-pilot.json`,
  HF revision `5c94682892832cbf909772e78f2d000a0042b399`. Final working disk usage
  was 1,190,495,375 bytes, within the 4 GiB budget; no local raw downloads.
- Real trade playback verified 79 selected executions in 43 observed frames in
  the 30-second range. The central 20-second attribution window had 43 trades /
  0.10539560 BTC: 25 isolated equal candidates and seven balanced ambiguous
  components containing the other 18 trades. All volume had candidates at 100 us;
  the +5-second control had none. Isolated volume was only 26.3846%; this does not
  establish maker identity or hypothetical fills. Excluded 2,709 depth exits from
  execution matching. L3 source generation 2 and trade generation 1 were paired
  under an explicit same-source coverage epoch rather than equated by number.
- Trade playback, full graph and retained timeout evidence are published under
  `derived/backtesting/v1/attribution-trades-pilot-20261211`, HF revision
  `78e870b5d82d4a91be1b258bd4e8830723265bc4`.
- The first uncompressed 600-second pilot timed out (exit 124) after its
  continuous-window cases; it has no final accepted report. This is retained as
  an operational/performance limitation, not relabelled as a CRC failure. The
  separate compacted pilot has its own acceptance outcome and source snapshot.
- This Python full-state mirror is a correctness oracle; no production replay
  throughput or deployment latency claim has been established.
- Owned CPU session `381089607` was cancelled after both reports were published;
  endpoint retirement was confirmed by HTTP 404. The production collector and
  original HF runs were left unchanged. No actual exchange orders were submitted.

### Checkpoint and timing acceptance, 11 December

- Native checkpoint export and range loading are now integrated. Checkpoints
  restore and reserialize the complete visible book, including levels beyond the
  CRC's top ten. Resume positions address concatenated immutable segment shards;
  an exchange-time high-water mark prevents using a future-containing checkpoint.
- `856dddb` on `backtesting/latency-profiles` and `2045b08` on
  `dataset/native-checkpoints` contain the integration. The dataset branch is
  advanced to that implementation; reconciliation has merged the dataset changes.
- Published checkpoint-aware pilot:
  `derived/replay/v1/checkpoint-pilot-20261211T0320Z`, HF revision
  `a2f07bc217f590054da11a4cf86accc57a728362`. The tested ten-second late range
  with one-second warm-up needs 25,223,741 bytes instead of 109,049,005 bytes.
  All 1,961 selected observations and their stable event identities match the
  original dataset, including after public HF download. Evidence:
  `derived/replay/v1/checkpoint-aware-validation-20261211.json`, revision
  `fc2411879c7502ab7448d77262c4002485da4279`.
- Reconstruction state, feature warm-up and active observations are separate.
  Event IDs and wire positions remain stable when checkpoint pre-roll changes.
  Trade availability preserves the original batch's latest execution timestamp
  when filtering constituents; this is a lower bound, not measured network delay.
- At this checkpoint-integration stage, local checks passed: 101 Python tool tests, 27 research tests,
  `make check`, and `make test`. An isolated Kaggle kernel passed 18 focused
  current dataset/checkpoint/Hub tests. An audit of the real overlap artifact
  found zero missing original trade-frame availability bounds.
- The real overlapping-run recovery passed native replay for three L3 and three
  trade segments and independent auditing of 12,987,905 active L3 messages and
  37,621 unique trades. Normalized L3 observation SHA-256:
  `528e355c74288dd372ea162d854ba96ceff1b706eeb34b161363a5336fdcc736`.
  Publication completed successfully under the one-hour supervisor. Working budget
  was 16 GiB with 1 GiB reserve; final working usage was 13,961,951,764 bytes.
  Original source hashes were verified remotely.
  The earlier interrupted manifest is preserved separately. Do not equate this
  retained-prefix pilot with accepted whole-archive overlap removal.
- Published overlap version: `derived/replay/v1/overlap-pilot-20261211T0229Z`,
  revision `bea43f1580fa6978e12bc4ebbfcf57cbb36ec278`, manifest SHA-256
  `12c04573b426235c2b5e57ba084d7cea2451216e1e9ed7a63f2e7ccf4bc3d143`.
  It has 92 raw shards and 138 native checkpoint groups. Source handoff is
  `2026-12-10T05:37:10.629565026Z`. Independent audit and preserved interruption
  evidence: `derived/replay/v1/overlap-validation-20261211`, revision
  `5f8290a8308724043c0a1b5c2435e38e6d5dcbb5`.
- Public range roundtrip across five seconds on either side of that handoff
  matched local selected bytes, stable identities and frame availability for
  both feeds: 3,429 BTC/USD L3 observations across both source segments and one
  trade in that short window. Evidence: `public-roundtrip.json` under the overlap
  validation prefix, revision `e68240128a3aadad733785787d0d048ee281d86e`.
  This verifies range delivery, not seamless feature continuity or gap repair.
- Dedicated development session `381052808` was cancelled after publication and
  range verification; endpoint retirement was confirmed by HTTP 404. The
  production collector was not changed. No raw captures were downloaded locally.
- Current-code Kaggle timing evidence is published at
  `derived/replay/v1/final-timing-validation-20261211.json`, HF revision
  `7779342b573f1ea0cfb4abddd6e768585e61aeac`.
- Client account knowledge now updates only on received fill/cancel reports;
  exchange truth cannot prematurely release client funds. Commit `d469ba0` and
  the 27 research tests covered delayed and out-of-order reports at that stage.
  The dataset-to-execution adapter was then open and is now implemented as the
  guarded bridge above; historical passive-fill accuracy remains open.

### Initial dataset implementation evidence (superseded by later acceptance)

- `22c9703` adds `replay_dataset.py`: exchange-time source ownership, bounded
  shards, native per-segment replay through pipes, hash-checked range loading,
  original generation pre-roll and verified-prefix resume. `588db03` adds immutable
  HF publication and bounded public range fetching. This initial stage used
  original generation pre-roll; the later checkpoint acceptance above supersedes
  that limitation for checkpoint-equipped versions.
- Real-data Kaggle pilot passed: 299,890 book messages and 1,128 executions,
  18 shards, two feed segments. Inputs were bounded prefixes of the pinned run
  below, with explicitly synthetic closes; not full-source hash verification.
- L3 extract: 134,217,761 bytes, SHA-256
  `8b1cf5004f5c5bb2b3d47baa8e19371146a866592035b01c53f10e99f6c7f046`.
  Trade extract: 391,934 bytes, SHA-256
  `ab4294f3b409bd98a9f2ea3f052183bf7d8868006899062e08851b6490c25bb7`.
- Native binary SHA-256:
  `dc52f31810afb3eb883fe104bd5f637a84065a5130836f0c3691d76ea153afc8`.
- Initial CPU development session: `381052808`; pilot working budget 4 GiB,
  512 MiB reserve. No production collector changes or local raw downloads.
- Final sharder rerun passed native replay in 47.23 seconds. Fourteen focused
  dataset/index/reconciliation tests passed on Kaggle at that stage, including
  nonempty-prefix resume. This elapsed time is not a controlled benchmark.
- At this initial stage, synthetic source-switch tests passed and the real
  exchange-time overlap pilot remained pending. That pilot subsequently passed;
  use the later overlap/checkpoint evidence above for current acceptance.
- Published immutable pilot: `derived/replay/v1/pilot-20261211T0203Z`, HF revision
  `e95b49bd058c90252032357c22fdb8eb4a5e6269`, manifest SHA-256
  `989cdd62c823070afc472f6f663165b240a39416cd3060b9133aaa4bfd1dde8a`.
  Public range roundtrip fetched one shard / 8,410,325 cache bytes and reproduced
  1,833 BTC/USD observations for 11:37:14.644157632–11:37:24.644157632 UTC.
  Observation hash: `6556688d768656ee16546c39d943aa06be946ebebfa38a52970ecea329d8d8ee`.
- User-supplied private credential input resolved the API session's Secrets HTTP
  400. Credential contents were loaded only into the remote process environment,
  never source snapshots, outputs or published files. No further user action needed.

### Initial reconciliation and execution/latency evidence

- `research/l3-trade-reconciliation`, initial implementation `9edf7aa`: native
  CRC-validated reduction exporter and bounded exact-quantity candidate matching.
- Initial strict isolated one-to-one hypothesis failed and remains recorded.
  Separate later grouped evaluation: 131 trades / 0.64246400 BTC, 99.6023% balanced
  component volume at 100 us, 0% shifted-control candidate volume. This supports
  grouped attribution in the sample, not a universal maker-identity guarantee.
- Full reports are under `derived/reconciliation/v1/pilot-20261211T0203Z` in HF.
  Activity-selected windows and another original run were evaluated later, as
  recorded above; broader market-regime generalization remains unestablished.
- `backtesting/execution-simulator`, kernel `0a07de9`: resolved-event queues,
  partial fills, cash/inventory reservations, fees, IOC/post-only, cancel races.
- `backtesting/latency-profiles`, integration `6213cd6`, follow-up `42ee94b`:
  versioned event-keyed profiles, traces, correlated stalls, computation and
  separate inbound reports; explicit priority, depth-exit and counterfactual
  crossing handling. No actual exchange orders or measured server benchmark.
- At this earlier stage, Kaggle software checks passed: 23 research tests, 3 Hub tests and 5 reconciliation
  tests passed. Final evidence (with source hashes) is published at
  `derived/latency/v1/pilot-20261211T0203Z/validation-final.json`, revision
  `a1ffcefe06e1341795544c9d4d51be4033b9b62d`.
- Fifteen real-event delivery schedules (three profiles × five seeds) and a
  separate 20-seed synthetic queue-arrival sensitivity example are archived under
  the same latency prefix. Synthetic fills are not historical fill validation.

### Next acceptance work

1. Expand fill-accuracy acceptance of the implemented guarded bridge. Its native
   pilot censors passive orders before positive conditional fills; synthetic
   partial-passive cases and no-order native FIFO explanations do not establish
   historical passive-fill accuracy. Keep historical and counterfactual queues
   separate; never replenish consumed liquidity, force-reset exposed orders or
   apply both trade volume and its reduction. Preserve all unresolved exposure,
   hidden-liquidity and no-impact uncertainty in broader order-policy studies.
2. Expand the cleaned archive incrementally from the accepted real handoff pilot.
   Do not mistake retained prefixes for whole-archive overlap removal; preserve
   discontinuities and impose explicit per-job total disk/transfer limits. The
   pinned seven-run inventory/job plan is published at revision
   `dd17cde80dc49b2a42f5ddfdd8da7af148139a95`, prefix
   `derived/replay/v1/archive-job-plan-20261211`. Object hashes are expected HF
   identities, not newly independently downloaded source hashes. The two largest
   runs require streaming/generation jobs under a 16 GiB staging budget.
3. Use the accepted overlap/checkpoint pilots to expand checkpoint-equipped versions;
   retain explicit range/cache limits and source integrity evidence.
4. Verify actual account fees, regional eligibility and historical effective rules
   separately from the pinned public rule snapshot. Fixed size/profile/attribution
   diagnostics and a broader activity-selected reconciliation study are complete
   at their bounded scope; more independent days/instruments, actual impact and
   native positive passive-fill accuracy remain open. Cross-boundary labels and
   exposure must be excluded/censored, never closed at a future-known price.
5. Observed replay needs declared clock calibration; actual server latency traces
   have not been supplied/measured. Synthetic profiles are scenarios, not measurements.
6. Once execution acceptance is sufficient, build causal features/labels and
   chronological leakage-safe splits, then simple prediction/strategy baselines.
   Keep forecast quality separate from net performance after fees, delays and
   inventory constraints. Integrate research paper trading only after that driver
   and its risk/continuity policies are validated; no trading edge is established.

### Earlier index-only evidence

- Planning branch created from main; plan committed as `a2ecc44`.
- Initial primitive: `rust/tools/replay_catalog.py` hashes/indexes a single local
  capture into sparse byte blocks, exact integer-nanosecond exchange ranges,
  receipt ranges, generation boundaries and original snapshot locations. Candidate
  block lookup was implemented at this historical stage; range loading, overlap
  selection, sharding, checkpoints and publication were added and accepted later.
- Five focused tests pass locally and on Kaggle. A bounded remote pilot indexed
  37,759 L3 records (16,776,965 bytes) and 53,563 trade-capture records (16,777,050
  bytes) from `runs/20261210T113444Z-5dee216b`, HF revision
  `b934987a0469a9e766da08f025fc955b9660d4a5`. Both extracts had explicitly synthetic
  prefix closes. Hashes describe extracts only, not complete source verification.
  No raw data was downloaded locally. This was indexing, not native CRC replay.
- All 83 existing/new Python tool tests passed locally; `git diff --check` passed.
  No Rust book behavior changed, and the workspace Rust checks were not rerun.
- Dedicated Kaggle session `381051050` was cancelled; endpoint retirement was
  confirmed by HTTP 404. The production collector was left unchanged.
- Kaggle working filesystem reported 20,957,446,144 bytes total. Pilot input
  allowance was 64 MiB with 512 MiB free-space reserve, on a dedicated CPU session.
- Source selection/range implementation supersedes this earlier index-only step;
  remaining acceptance work is tracked above.
- Existing stitcher is a receipt-time materializer, not the new shard loader.
- This earlier index-only evidence is superseded by the published dataset and
  later software/reconciliation pilots above. Full-archive acceptance, native
  hypothetical-fill validation and physical latency benchmarks remain pending.
- Large evidence belongs under ignored `rust/validation/` or HF, not source Git.

Related scope: [future research roadmap](future_research_plan.md),
[implemented commands](rust/README.md).
