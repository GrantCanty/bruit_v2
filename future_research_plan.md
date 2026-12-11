# Research and trading development roadmap

Updated 11 December 2026.

Build one reproducible path from captured Kraken data to an evaluated strategy
before expanding model complexity. Continue collection and targeted connection
investigations alongside research. A reconnect-free long run is not a prerequisite
for using independently validated intervals with explicit gaps and recovery.

This document sets the current implementation priorities and summarizes the
required research/execution gates. The existing local `project_plan.md` provides
additional architecture and hypothesis detail; that untracked local note is not
part of this merge. Earlier validation counts are historical evidence, not a
substitute for checking the current implementation.

## Starting point

| Area | Available now | Remaining work |
| --- | --- | --- |
| Market data | L3 visible-order and public-trade collection; lifecycle/timestamps; exact-decimal book reconstruction and CRC replay | Continue coverage across market conditions; validate new diagnostics in native collection; investigate disconnects |
| Archived data | Immutable Hugging Face run archives and manifests | Dataset catalog, resumable processing, validated checkpoints and scalable derived storage |
| Overlap handling | Conservative L3/trade stitcher with shared session cuts, trade deduplication and replay checks; a bounded real-data cloud test passed | Virtual source selection, seamless validated checkpoint handoffs and any overlap-based gap repair |
| Research data | Raw captures and reconstruction primitives | No implemented research dataset/feature/model package at this planning point |
| Models | Hypotheses and four proposed prediction tasks | Causal features/labels, baselines, chronological experiments and versioned artifacts |
| Execution evaluation | Existing deterministic replay and basic paper/account/risk/recovery infrastructure | A credible L3 execution evaluator with realistic queue, delay, cancellation and fill uncertainty |
| Deployment | CPU-oriented Rust runtime and diagnostics | Model integration, shadow operation, validated paper execution and measured deployment behavior |

The current paper fill model uses displayed best-level liquidity. It does not
establish queue-aware HFT performance. Prediction quality, reconstruction quality,
execution realism and trading profitability remain separate statuses.

## 1. Build the research dataset pipeline

Start with BTC/USD, keeping venue, instrument and feed explicit so ETH/USD can
later test generalization. Introduce `research/` when this concrete implementation
begins; avoid a broad repository migration or empty framework first.

Deliverables:

- A catalog pinning dataset revisions, run/file hashes, symbols, depth and schema.
- Deterministic reconstruction using the existing Rust book logic, including
  snapshot initialization, exact decimals, every required delta and CRC checks.
- Coverage and quality intervals: source selection, generation boundaries,
  reconnect gaps, invalid periods and feature warm-up after recovery.
- A causal observation export with source references and declared sampling rules.
  Sampling derived features never permits dropping updates from book maintenance.
- A bounded, resumable processing path that works within the actual analysis disk.

Preserve exchange time, receipt wall time and per-session monotonic offsets.
Do not compare independent monotonic origins or assume atomic L3/trade ordering.
Later-arriving trades cannot become features for earlier decisions. Snapshot
recovery restores state, not the missing exchange events during a disconnect.

Acceptance: identical inputs/settings reproduce observations and coverage; each
retained interval reconstructs correctly; duplicates, gaps, boundaries and missing
snapshots have tests. Future-event changes cannot alter past observations.

### What avoiding full archive duplication means

The originals remain unchanged in Hugging Face. The analysis job should avoid
needing all these representations on the same Kaggle disk simultaneously:

1. Several complete downloaded raw runs.
2. Another complete stitched copy of those runs.
3. Another full normalized-event copy, plus feature tables and temporary files.

For illustration, two 6 GiB inputs plus an 11 GiB merged output already require
23 GiB, before Rust builds, derived data or temporary files. This is an example,
not a measured storage rate. A configured 20 GiB budget also does not guarantee
that the environment provides that much free disk; check actual capacity and
reserve working/shutdown space. GB and GiB are different units.

The current stitcher **does materialize a new copy**. Its bounded real-data test
does not make it a storage-light virtual dataset builder. The scalable next step
is to use one or both of these approaches:

- **Virtual selection:** a small manifest references which original source
  intervals supply each feed, including the snapshot/checkpoint and pre-roll
  required to reconstruct a selected interval. Warm-up input is distinguished
  from active strategy observations so it is not counted twice.
- **Bounded processing:** stream inputs or stage bounded chunks, reconstruct
  incrementally, and write manageable feature/label partitions and checkpoints.
  A normalized event contract does not require persisting a second complete event
  archive when it can be regenerated from immutable raw data.

Apply every required update from a valid original snapshot or validated derived
checkpoint. Arbitrarily seeking into a JSONL file and starting with deltas is
invalid. Byte-range access needs a trustworthy index and reconstructable state.
Mark derived checkpoints distinctly from original exchange snapshots.

Streaming and byte-range processing are future implementation work, not features
already delivered by the stitcher. Pin sources, verify provenance/hash coverage,
mark interrupted outputs incomplete and retain failure evidence. A hash of an
extract is not verification of the full original archive. Download speed must not
be substituted for the capture's recorded event/receipt timing.

Plan storage for active inputs, retained evidence, output partitions, compression
temporary files, indexes, diagnostics and builds together. Any disposal of verified
temporary analysis copies must be explicit, scoped and recoverable from the
archive. Never silently delete originals or discard raw deltas to manufacture a
successful run. Run research jobs separately from controlled collector experiments.

## 2. Implement causal features, labels and fixed splits

Begin with a compact feature set: spread, depth/imbalance, multi-level book changes,
signed trade flow, short returns/volatility and selected visible-order history.
Define feature availability and numerical tolerances. Avoid assuming that a book
deletion identifies a cancellation or execution.

Start with future mid-price returns and up/down/neutral move probabilities.
Declare a small horizon grid and move thresholds before experiments; shorter
horizons require timestamp/clock-uncertainty checks. Evaluate executable prices
separately from research mid-price labels.

Use chronological training, validation/calibration and untouched test periods.
Exclude labels crossing gaps or split boundaries, fit transforms only on permitted
training data, and retain recovery warm-up/missingness. Test that offline and
incremental feature calculations agree on golden replay cases.

Acceptance: versioned feature/label schemas, fixed splits/exclusions and leakage
tests pass before model comparisons. Additional collection should broaden market
conditions; millions of neighboring updates are not independent trading days.

## 3. Run the first baseline experiment

Compare no-change/persistence, simple imbalance, regularized linear/logistic and
small XGBoost baselines with comparable information and evaluation periods.

Before training, record the hypothesis/rejection condition, dataset identity,
feature set, horizons, model/search budget, seeds, splits, metrics and success
criteria. Keep unsuccessful experiments. Evaluate returns and move probabilities
first; do not make a four-model architecture a prerequisite for a useful result.

Report forecasting quality and calibration by period/regime, then executable-price
markouts under explicit delays and fee/spread assumptions. Use supplied account
fee assumptions or clearly labeled scenarios, not invented effective fee tiers.
Estimate uncertainty with temporal dependence in mind. Freeze a candidate before
looking at its final test period, and check promising results on later data.

Acceptance: a reproducible report states whether the candidate improves on its
baselines and what that says about prediction. It does not claim trading profit
from an unvalidated fill model.

## 4. Build and validate the execution backtester

Specify the evaluator's contracts and hand-worked cases alongside dataset work.
Begin with a narrow aggressive/IOC evaluator to test executable prices, arrival
delays, available depth, fees and accounting. This does not substitute for the
subsequent passive queue model.

Add passive orders with visible queue ahead, partial fills, delayed cancellation,
inventory/reservations and explicit uncertainty around hidden liquidity and
trade/deletion attribution. Touching a price does not automatically produce a
fill. Simulator-generated fill labels are not exchange ground truth.

Keep market evolution separate from what the strategy has received. Orders can
remain exposed while a feed is stale or cancellation is pending. A market-data
disconnect does not imply order-channel failure or exchange-side cancellation.
Missing market history requires uncertain/censored outcomes rather than invented
exact fills or an assumption that nothing happened.

Use explicit stale/invalid-book policies that block new risk-increasing orders,
continue permitted risk management and require validated recovery plus warm-up.
Generate seeded additional fault schedules independently of strategy actions;
compare strategies against the same saved schedules. Keep observed faults and
injected faults distinct and avoid double-counting captured delays.

Acceptance: deterministic cases reconcile orders, cash, inventory, fees and fills.
Evaluate conservative/central/optimistic execution assumptions and reject an edge
that depends on optimistic fills, free cancellation or ignored uncertainty.

## 5. Integrate shadow inference, then paper trading

First run the retained feature/model pipeline on live data in shadow mode with
no exchange orders. Compare its incremental features and predictions against
offline replay using declared numerical tolerances, and record validity times,
model/schema/configuration versions and recovery behavior.

Then integrate simulated execution/account reconciliation with the same strategy
and risk policy. Reuse appropriate existing runtime components after checking
their L3 assumptions. Keep forecasting quality distinct from paper P&L, and paper
fills distinct from actual exchange executions.

Acceptance: deterministic offline behavior, consistent live feature calculations,
measured CPU inference/backlog behavior, restart-safe account state and tested
stale/reconnect scenarios. Paper trading is not permission to submit real orders.

## 6. Expand only where evidence supports it

Add action-conditioned adverse-selection and passive-fill/time models after the
execution evaluator can provide defensible targets and censoring. Test ETH/USD
generalization and per-instrument calibration. Compare event-history features
and compact encoders only after baselines, with equal data access/search budgets.

If stacking models, train the decision model on predictions from forward
chronological folds rather than in-sample teacher outputs. Keep risk independent
of prediction. Any later real-order validation needs separate explicit user
authorization, small declared limits and comparison of actual execution against
the simulator's assumptions. No production-readiness or trading-edge claim is
implied by finishing the software.

## Immediate milestone and parallel work

**Next implementation:** the BTC dataset builder, reconstruction/coverage tests
and a reproducible observation schema, using the existing Rust book logic.

**First end-to-end milestone:** one pinned dataset → causal features and labels →
fixed chronological splits → baseline model → prediction-quality report and
executable-price cost/delay analysis. Credible strategy profit claims wait for
the execution evaluator's validation.

Collection, bounded operational investigations and execution-evaluator design can
continue alongside this work. Do not keep expanding diagnostics at the expense
of starting research, or require all disconnects to disappear before proceeding.
Do not schedule a profitable outcome; use evidence gates rather than promised
calendar dates.

Keep code, schemas/configuration and this plan in the source repository. Keep
large raw/derived datasets and model artifacts in an explicitly managed archive
such as Hugging Face. Local validation evidence stays under the ignored
`rust/validation/` directory unless explicitly chosen for publication. Credentials
never belong in any source, report, notebook output or artifact.
