# Replay dataset and execution implementation plan

Updated: 2026-12-11. This is the working checklist and acceptance contract.

## Scope and branch sequence

The user authorized Git branches/commits and Kaggle validation for this work.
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

Create dependent branches when their work begins, from the accepted dependency
commit. Commit cohesive tested changes. Do not merge unverified stages into main.
Keep this checklist current with commands, commit identities and evidence paths.

## 1. Dataset pilot

- [ ] Inspect existing stitcher, capture envelopes, Rust reconstruction and HF
  manifests before defining the new contract.
- [ ] Pin HF repository revision, source paths/hashes, symbols and depth 100.
- [ ] Define schema-versioned manifest: per-shard bytes/hash/count, exchange and
  receipt time bounds, source record ranges, generations, readiness and gaps.
- [ ] Select one authoritative overlapping source interval without deleting
  originals or independently deduplicating required L3 deltas.
- [ ] Preserve wire-number tokens, per-feed ordering and original clock domains.
  L3 range selection uses message exchange time, never order-priority timestamps.
- [ ] Implement bounded/resumable JSONL sharding. Bound individual records and
  temporary storage; interrupted output must remain explicitly incomplete.
- [ ] Range API defaults to exchange-time [start,end), with explicit earlier
  reconstruction input distinct from active observations and feature warm-up.
- [ ] Use original snapshots initially if derived checkpoints cannot yet be
  exported and verified by the Rust book implementation. Never label an arbitrary
  delta shard independently replayable.
- [ ] Validate retained streams using existing strict Rust CRC replay; reconnect
  snapshots recover state, not missing events. Preserve uncertainty in cross-feed
  ordering. Source switches must not manufacture continuity.
- [ ] Focused regression tests: overlap, equal timestamps, boundary inclusion,
  missing snapshots, reconnects, multi-symbol messages, exact decimals, corruption,
  budget exhaustion, restart and deterministic output.
- [ ] Run a small remote pilot on real HF data; measure actual disk/free space,
  set explicit total working budget and reserve, and retain compact report.
- [ ] Publish versioned derived pilot plus manifest only after integrity checks;
  never overwrite raw runs. Document loading and reproducibility commands.

Acceptance: identical pinned inputs/config reproduce selection and hashes;
selected intervals reconstruct; requested ranges exclude pre-roll observations;
all gaps and incomplete outputs are visible. A byte-limited extract hash does
not verify its entire original source. No full-archive conversion before pilot.

## 2. L3/trade reconciliation experiment

- [ ] Predeclare hypothesis: trades explain a measurable subset of visible L3
  reductions/deletions without reusing executed volume or forcing attribution.
- [ ] Freeze development and separate evaluation windows, including busy periods,
  on pinned BTC/USD depth-100 data with valid continuous coverage.
- [ ] Use exact quantities; classify reductions, increases, deletes and depth
  trimming separately. Do not identify every delete as a cancellation/execution.
- [ ] Match price, taker side, volume and exchange-time proximity. Preserve
  one-to-many/many-to-one ambiguity; no later trade becomes an earlier feature.
- [ ] Report matched/unmatched trade volume, uniquely attributable versus ambiguous
  reductions, timestamp residuals, coverage exclusions and window sensitivity.
- [ ] Compare against time-shifted matching as an accidental-match control.
- [ ] Run on Kaggle without local raw downloads; retain negative results and
  bounded auditable examples. Set thresholds before held-out evaluation.

Acceptance: reproducible held-out report with denominators and ambiguity bounds.
Reject exact-fill attribution if evidence does not support it; this experiment
does not validate hypothetical fills, profitability or hidden-liquidity modeling.

## 3. Execution simulator

- [ ] Separate exchange truth, strategy-visible state and simulated account.
- [ ] Insert hypothetical passive orders at exchange acceptance time behind
  eligible visible orders; track priority, cancellations and partial fills.
- [ ] Implement aggressive depth consumption and no double spending of liquidity.
- [ ] Model pending submit/cancel, fill-before-ack and fill-during-cancel races.
- [ ] Exact cash/quantity/fee accounting, reservations, inventory and risk limits.
- [ ] Explicit small-order/no-impact assumption; size/depth and conservative,
  central, optimistic attribution sensitivity; hidden liquidity remains unknown.
- [ ] Invalid books/gaps fail closed for new risk; existing orders remain exposed.
  Censor unknowable outcomes instead of manufacturing fills or freezing markets.
- [ ] Hand-worked golden cases, accounting invariants and deterministic replay.

Acceptance: validated software and explicit assumptions, not exchange-ground-truth
fills or an established trading edge. No actual exchange order submission.

## 4. Latency profiles

- [ ] Separate market-data, compute, outbound order, exchange processing and
  inbound acknowledgment delays. Record precisely what every measurement covers.
- [ ] Idealized zero-configured-delay, observed capture, nominal colocation and
  custom profiles. Preserve actual gaps in every profile.
- [ ] Treat advertised 200 microseconds as configurable nominal connectivity;
  do not apply an RTT figure independently to each one-way stage.
- [ ] Nonnegative jitter allows values below/above nominal, long tails, bursts,
  correlated stalls and optional measured traces; preserve transport ordering.
- [ ] Stable component/event-keyed random streams, saved schedules and seeds so
  different strategies receive comparable external delays despite different actions.
- [ ] Avoid double counting captured delays; declare exchange/receipt clock
  uncertainty. No latency profile reconstructs missing historical market events.
- [ ] Compare multiple predeclared seeds and measured-server profiles, reporting
  sensitivity instead of selecting the luckiest seed.

Acceptance: deterministic scheduler tests including equal-time ordering, cancel
races, cross-feed delays and causality; identical scenario schedules reproduce.

## Evidence and current status

- Planning branch created from main; plan committed as `a2ecc44`.
- Initial primitive: `rust/tools/replay_catalog.py` hashes/indexes a single local
  capture into sparse byte blocks, exact integer-nanosecond exchange ranges,
  receipt ranges, generation boundaries and original snapshot locations. Candidate
  block lookup is implemented; exact range loading, overlap selection, sharding,
  derived checkpoints and publication are still unchecked work above.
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
- Next: implement authoritative source selection and range/reconstruction plans
  against this index, preserving gaps before publishing any cleaned dataset.
- Existing stitcher is a receipt-time materializer, not the new shard loader.
- No cleaned-dataset acceptance, HF publication, reconciliation experiment,
  simulator validation or latency benchmark has been performed yet.
- Large evidence belongs under ignored `rust/validation/` or HF, not source Git.

Related scope: [future research roadmap](future_research_plan.md),
[implemented commands](rust/README.md).
