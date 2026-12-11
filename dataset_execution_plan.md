# Replay dataset and execution implementation plan

Updated: 2026-12-11. This is the working checklist and acceptance contract.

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

### Native adapter acceptance contract (next implementation)

First establish native reconstruction-to-event fidelity without simulated orders:
full visible queues, original priority timestamps, explicit changes and depth
exits must reproduce the native CRC-accepted state. Fail closed on corruption,
generation/source boundaries, ambiguous executions and resource exhaustion.
Trade/L3 reconciliation is offline scenario evidence, never future strategy input.
Do not treat every reduction as a cancellation or double-apply trade volume.
Keep hypothetical fills censored when historical queue changes cannot support a
declared attribution/no-impact assumption. Require hand-worked cases and a bounded
real Kaggle pilot before historical execution claims. No model search or edge
claim is part of this software acceptance; fees/delays are explicit scenarios.

Bounded native-market pilot, declared before execution:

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
- [x] Use original snapshots initially if derived checkpoints cannot yet be
  exported and verified by the Rust book implementation. Never label an arbitrary
  delta shard independently replayable.
- [x] Validate retained streams using existing strict Rust CRC replay; reconnect
  snapshots recover state, not missing events. Preserve uncertainty in cross-feed
  ordering. Source switches must not manufacture continuity.
- [ ] Focused regression tests: overlap, equal timestamps, boundary inclusion,
  missing snapshots, reconnects, multi-symbol messages, exact decimals, corruption,
  budget exhaustion, restart and deterministic output.
- [x] Run a small remote pilot on real HF data; measure actual disk/free space,
  set explicit total working budget and reserve, and retain compact report.
- [x] Publish versioned derived pilot plus manifest only after integrity checks;
  never overwrite raw runs. Document loading and reproducibility commands.

Acceptance: identical pinned inputs/config reproduce selection and hashes;
selected intervals reconstruct; requested ranges exclude pre-roll observations;
all gaps and incomplete outputs are visible. A byte-limited extract hash does
not verify its entire original source. No full-archive conversion before pilot.

## 2. L3/trade reconciliation experiment

- [x] Predeclare hypothesis: trades explain a measurable subset of visible L3
  reductions/deletions without reusing executed volume or forcing attribution.
- [ ] Freeze development and separate evaluation windows, including busy periods,
  on pinned BTC/USD depth-100 data with valid continuous coverage.
- [x] Use exact quantities; classify reductions, increases, deletes and depth
  trimming separately. Do not identify every delete as a cancellation/execution.
- [x] Match price, taker side, volume and exchange-time proximity. Preserve
  one-to-many/many-to-one ambiguity; no later trade becomes an earlier feature.
- [x] Report matched/unmatched trade volume, uniquely attributable versus ambiguous
  reductions, timestamp residuals, coverage exclusions and window sensitivity.
- [x] Compare against time-shifted matching as an accidental-match control.
- [x] Run on Kaggle without local raw downloads; retain negative results and
  bounded auditable examples. Set thresholds before held-out evaluation.

Acceptance: reproducible held-out report with denominators and ambiguity bounds.
Reject exact-fill attribution if evidence does not support it; this experiment
does not validate hypothetical fills, profitability or hidden-liquidity modeling.

## 3. Execution simulator

Status: tested resolved-event kernel, not a complete native replay adapter.

- [ ] Separate exchange truth, strategy-visible state and simulated account.
- [ ] Insert hypothetical passive orders at exchange acceptance time behind
  eligible visible orders; track priority, cancellations and partial fills.
- [ ] Implement aggressive depth consumption and no double spending of liquidity.
- [x] Model pending submit/cancel, fill-before-ack and fill-during-cancel races.
- [x] Exact cash/quantity/fee accounting, reservations, inventory and risk limits.
- [ ] Explicit small-order/no-impact assumption; size/depth and conservative,
  central, optimistic attribution sensitivity; hidden liquidity remains unknown.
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
- [ ] Compare multiple predeclared seeds and measured-server profiles, reporting
  sensitivity instead of selecting the luckiest seed.

Acceptance: deterministic scheduler tests including equal-time ordering, cancel
races, cross-feed delays and causality; identical scenario schedules reproduce.

## Evidence and current status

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
- Final local checks passed: 101 Python tool tests, 27 research tests,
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
  the 27 research tests cover delayed and out-of-order reports. Historical native
  hypothetical-fill acceptance and the dataset-to-execution adapter remain open.

### Dataset implementation, 11 December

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
- Synthetic overlap/source-switch tests pass native replay. A new real overlap
  pilot is still required for this exchange-time policy; the older stitcher's
  real receipt-time overlap validation does not establish that result.
- Published immutable pilot: `derived/replay/v1/pilot-20261211T0203Z`, HF revision
  `e95b49bd058c90252032357c22fdb8eb4a5e6269`, manifest SHA-256
  `989cdd62c823070afc472f6f663165b240a39416cd3060b9133aaa4bfd1dde8a`.
  Public range roundtrip fetched one shard / 8,410,325 cache bytes and reproduced
  1,833 BTC/USD observations for 11:37:14.644157632–11:37:24.644157632 UTC.
  Observation hash: `6556688d768656ee16546c39d943aa06be946ebebfa38a52970ecea329d8d8ee`.
- User-supplied private credential input resolved the API session's Secrets HTTP
  400. Credential contents were loaded only into the remote process environment,
  never source snapshots, outputs or published files. No further user action needed.

### Reconciliation and execution/latency branches

- `research/l3-trade-reconciliation`, initial implementation `9edf7aa`: native
  CRC-validated reduction exporter and bounded exact-quantity candidate matching.
- Initial strict isolated one-to-one hypothesis failed and remains recorded.
  Separate later grouped evaluation: 131 trades / 0.64246400 BTC, 99.6023% balanced
  component volume at 100 us, 0% shifted-control candidate volume. This supports
  grouped attribution in the sample, not a universal maker-identity guarantee.
- Full reports are under `derived/reconciliation/v1/pilot-20261211T0203Z` in HF.
  Broader busy/quiet conditions and independent runs remain unchecked above.
- `backtesting/execution-simulator`, kernel `0a07de9`: resolved-event queues,
  partial fills, cash/inventory reservations, fees, IOC/post-only, cancel races.
- `backtesting/latency-profiles`, integration `6213cd6`, follow-up `42ee94b`:
  versioned event-keyed profiles, traces, correlated stalls, computation and
  separate inbound reports; explicit priority, depth-exit and counterfactual
  crossing handling. No actual exchange orders or measured server benchmark.
- Final Kaggle software checks: 23 research tests, 3 Hub tests and 5 reconciliation
  tests passed. Final evidence (with source hashes) is published at
  `derived/latency/v1/pilot-20261211T0203Z/validation-final.json`, revision
  `a1ffcefe06e1341795544c9d4d51be4033b9b62d`.
- Fifteen real-event delivery schedules (three profiles × five seeds) and a
  separate 20-seed synthetic queue-arrival sensitivity example are archived under
  the same latency prefix. Synthetic fills are not historical fill validation.

### Next acceptance work

1. Implement a native validated dataset-to-resolved-event adapter. Preserve
   group attribution uncertainty, old queue priority, depth exits, original
   clock domains and independent strategy notification timing.
   Native historical/arrival playback and candidate graphs now pass their pilots;
   the remaining bridge must map those records into hypothetical execution without
   reusing volume. Keep the historical book independent from the counterfactual
   queue: our aggressive orders consume liquidity that still existed historically,
   and passive fills can divert volume from historical resting orders. Later native
   edits can therefore disagree with simulated queues. Do not force-reset exposed
   orders or apply both a trade and its matched L3 reduction. Declare a shadow-book
   and small-order policy, or censor the affected outcomes. Add explicit cases for
   those divergences, unknown reductions, old-priority depth entries, partial fills
   and fill/cancel races before any historical fill-accuracy claim.
2. Expand the cleaned archive incrementally from the accepted real handoff pilot.
   Do not mistake retained prefixes for whole-archive overlap removal; preserve
   discontinuities and impose explicit per-job total disk/transfer limits.
3. Expand checkpoint-equipped versions after the real overlap pilot passes;
   retain explicit range/cache limits and source integrity evidence.
4. Add instrument acceptance filters and declared attribution/order-size
   sensitivity; broaden reconciliation windows before historical fill claims.
   Exact declared instrument/fee scenarios are implemented; validate actual venue
   metadata/account fees separately. Wider busy/quiet evaluation, size/no-impact
   sensitivity and a causal feature/label pipeline remain open. Cross-boundary
   labels/exposure must be excluded or censored, not closed at a future-known price.
5. Observed replay needs declared clock calibration; actual server latency traces
   have not been supplied/measured. Synthetic profiles are scenarios, not measurements.

### Earlier index-only evidence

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
- Source selection/range implementation supersedes this earlier index-only step;
  remaining acceptance work is tracked above.
- Existing stitcher is a receipt-time materializer, not the new shard loader.
- This earlier index-only evidence is superseded by the published dataset and
  later software/reconciliation pilots above. Full-archive acceptance, native
  hypothetical-fill validation and physical latency benchmarks remain pending.
- Large evidence belongs under ignored `rust/validation/` or HF, not source Git.

Related scope: [future research roadmap](future_research_plan.md),
[implemented commands](rust/README.md).
