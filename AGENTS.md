# Agent instructions

These instructions apply throughout this repository. Follow the user's latest
instructions first, then any more specific instructions in a subdirectory.

## Project purpose and priorities

Build a reproducible crypto HFT research and execution platform with CPU-based
deployment. Start with Kraken BTC/USD; use ETH/USD and later instruments to test
generalization. The current research direction is L3 visible orders plus trades,
four supervised prediction tasks, optional compact encoders and a possible final
XGBoost decision model.

Read [project_plan.md](project_plan.md) before substantial architectural or
research work. Read [rust/README.md](rust/README.md) for implemented commands.
[next_steps.md](next_steps.md) contains earlier runtime validation history; later
reports and current user instructions supersede older status entries.

Keep implementation, local tests, native exchange validation, execution realism
and evidence of a trading edge as distinct statuses. Do not equate any one of
them with the others. Consult the actual evidence rather than copying old test
counts into a new completion report.

## Collaboration and scope

- Work autonomously on authorized implementation, investigation and validation.
  Do not repeatedly request permission for routine reversible work.
- Ask for missing information when it materially affects correctness; continue
  independent work while waiting when possible.
- Give concise progress updates during sustained work. Explain findings and
  uncertainty, rather than only listing commands.
- Preserve unrelated user changes. Do not delete, overwrite or reorganize work
  outside the requested scope.
- Do not spawn sub-agents unless the user or applicable higher-priority
  instructions explicitly authorize delegation.

## Git and external actions

The user explicitly superseded the former no-Git restriction on 11 December
2026: Git operations, new branches, commits and pushes are authorized for the
dataset/reconciliation/execution/latency plan. Work autonomously within that
scope. See `dataset_execution_plan.md` for the persistent authorization and
acceptance gates; do not infer authorization for unrelated destructive actions.

Collecting market data and running a simulated account do not authorize actual
exchange orders. Do not submit, amend or cancel real orders, enable live trading,
change account settings or purchase infrastructure without specific user
authorization. Preserve any authorization already given within its stated scope.

Do not silently start a long live soak, extend its duration or consume a large
storage budget merely to check a small change. Use focused local tests and short
pilots where sufficient. User-requested long runs should honor the requested
duration and explicit resource limits.

## Repository layout

| Location | Responsibility |
| --- | --- |
| `rust/crates/bruit-core/` | Book logic, exact decimals, market types, capture envelopes and deterministic calculations |
| `rust/crates/bruit-client/` | Networking, authentication, collection, recording, runtime, risk and execution |
| `rust/crates/bruit-replay-server/` | Saved-feed transport replay and controlled network experiments |
| `rust/tools/` | Capture runners, analysis and validation tools |
| `rust/fixtures/` | Small public or capture-derived regression cases with provenance |
| `rust/validation/` | Durable validation summaries and investigation evidence |
| `rust/validation/captures/` | Large local run artifacts; preserve originals and manage storage explicitly |
| `feudal/` | Existing research prototype, not a validated HFT execution simulator |
| `archived/` | Code and ideas that are no longer in use; retained for historical reference |

The `research/` package implements bounded offline execution/reconciliation,
latency scenarios and causal forecast preparation. Consult its README and current
dataset plan for software versus real-data acceptance. Avoid empty abstractions
and broad migrations before a concrete task needs them.

Treat `archived/` as historical reference, not active implementation or current
architectural guidance. Exclude it from routine searches unless the task needs
historical context. Do not integrate or reactivate archived code implicitly;
review it against current requirements and validation standards before reuse.

## Working with files and dependencies

Use `rg` for targeted searches. Exclude `**/venv/**`, `**/__pycache__/**`,
`**/target/**` and large captures unless those locations are directly relevant.
Do not recursively enumerate installed dependencies or print whole captures.
Inspect compact summaries, selected records and bounded log excerpts.

Use the existing lockfiles and environments. Do not upgrade dependencies,
regenerate lockfiles, install large packages or add services without a task-based
reason. Use `apply_patch` for focused edits when available.

## Market data correctness

- Keep exact wire decimal precision for prices and quantities used in checksums.
  Do not pass those fields through binary floating point. Model features may use
  floating point under a declared schema and numerical tolerance.
- Apply all required book updates in order. Never silently drop raw deltas to
  make a consumer faster. If inference samples/coalesces states, make that policy
  explicit and reproduce it during evaluation.
- Keep exchange timestamps, receipt wall timestamps and receipt monotonic
  offsets distinct. Preserve connection generations and reconnect boundaries.
- Invalid books and recording failures must fail closed. Do not disable CRC
  verification, relax freshness thresholds or hide failures to make a run pass.
- Preserve original captures and manifests. Put recovered analyses and corrected
  replay results in separate artifacts; do not rewrite a failed historical run
  as successful.

### Kraken L3 rules

- L3 uses the dedicated authenticated market-data endpoint. Trades use a
  separate public connection; do not assume atomic ordering across feeds.
- Subscription depth counts price levels, not orders. CRC covers the top 10
  levels and the order sequence within them, even at depth 100 or 1000.
- An `add` may be an existing order entering subscribed depth. Preserve its
  original queue timestamp. Local depth trimming is not a cancellation event.
- Quantity reductions retain queue priority. Quantity increases move the
  existing order to the back of its price queue and renew priority. Keep the
  capture-derived quantity-increase regression intact.
- Price changes may arrive as delete/add events with the same order ID, including
  across messages.
- A deletion does not itself distinguish full execution from cancellation.
  L3 excludes hidden iceberg quantity and other non-visible order state.
- Use trades, not OHLC aggregation, for execution-event research. Preserve
  uncertainty in cancellation/execution attribution rather than inventing labels.

Verify protocol assumptions against current official documentation when changing
an adapter. A passing synthetic fixture is not a substitute for native coverage.

## Credentials and collection safety

Credentials belong in the process environment or an explicitly configured secret
store, never in source, command arguments, notebook outputs, captures or reports.
Do not print environment values or ask the user to paste secrets into chat.

The read-only L3 collector uses `GetWebSocketsToken`; it must not acquire order
submission behavior as a side effect of adding market-data features. Use a
dedicated key with only the required WebSocket access. Redact authenticated
control replies that could echo tokens while preserving data-number precision.

Keep resource limits explicit. The working cloud disk budget discussed with the
user is approximately 20 GB; verify the active environment rather than assuming
that capacity is universally available. Per-file limits are not a total budget.
Account for active captures, closed segments, compressed and temporary copies,
logs, traces, derived data and analysis indexes. GB and GiB are different units.

When a limit is reached, stop cleanly and retain partial evidence. Never silently
delete segments, discard records or restart a failed run to manufacture success.

## Research standards

Before a substantive experiment, specify the hypothesis, rejection condition,
target/horizon, dataset version, feature availability, baselines, chronological
splits, search budget, costs, delays and success criteria. Retain negative results.

- Prevent future leakage, including backward-filling leading missing prices,
  fitting transforms on test data and joining later-arriving trades into earlier
  live features.
- Separate overlapping label intervals across split boundaries. Account for
  temporal dependence when measuring uncertainty; adjacent ticks are correlated.
- Compare simple baselines before adding model complexity. Train on CPU or GPU
  as appropriate; deployment candidates must support the CPU target.
- Generate upstream predictions using forward chronological folds before training
  a stacked decision model. Do not train that model on in-sample teacher outputs.
- Evaluate forecast quality separately from net execution performance. Include
  fees, spread, partial fills, delay, adverse selection and inventory constraints.
- Fill probabilities depend on a candidate order and cancellation policy.
  Simulated fills are not exchange ground truth; handle censored observations.
- Keep instrument, venue and data provider separate. Features and market rules
  are extensions, not universal assumptions embedded in every model.

The Feudal prototype contains assumptions that require review before reuse,
including bar-close execution, missing-data handling and PPO action projection.
Do not make completing deferred DINO/RL work a prerequisite for the supervised
Kraken research path.

## Performance and measurement

Measure relevant end-to-end paths and their tails under realistic bursts. Do not
add independent percentiles or subtract percentile summaries to infer a missing
stage. State which stages a metric includes; L3 inline apply/checksum timing is
not the L2 runtime's separate consumer-queue delivery measurement.

Distinguish WebSocket ping RTT, event age, local processing, inference and order
acknowledgment latency. A ping timeout does not prove packet loss. Current
one-second freshness checks are continuity diagnostics, not an HFT latency gate.
Treat proposed latency budgets as targets until measured on deployment hardware.

Avoid blocking disk work, unbounded traces and heavy analysis on the collector
host during controlled latency experiments. Peak RSS is a high-water mark;
growth alone does not establish a memory leak.

## Validation commands

Run from the repository root; the Makefile is not under `rust/`.

```sh
make check
make test
python3 -m unittest discover -s rust/tools -p 'test_*.py'
```

For focused Rust work, use the relevant crate or integration test first:

```sh
cargo test --locked --manifest-path rust/Cargo.toml -p bruit-core l3::
cargo test --locked --manifest-path rust/Cargo.toml -p bruit-client --test l3
```

For book/state-machine behavior changes, complete the workspace tests and
format/Clippy checks before claiming the fix is finished. Test the actual
captured failure when one is available. Add a small regression fixture with
provenance rather than embedding a whole large capture.

For documentation-only edits, check clarity, commands and local links; do not
run unrelated network captures or training jobs. Rerun broader checks when new
changes or unresolved failures justify them, not repeatedly without a reason.

### Native collection commands

Only run these when native collection is part of the authorized task. Output
directories must be new; choose names and explicit storage limits for the run.

```sh
make l3-soak OUTPUT=/tmp/bruit-l3-pilot-new SOAK_SECONDS=60
make paired-native-stalls OUTPUT=/tmp/bruit-l2-pair-new FEED_SECONDS=1800
```

L3 defaults to BTC/USD and ETH/USD at depth 100. `L3_DEPTH`, `SOAK_SECONDS` and
`L3_FLAGS` control its runner. The L2 paired runner uses `FEED_SECONDS` and also
captures depth 100. Read current CLI help/source for resource options instead of
assuming one runner accepts another runner's flags. Never promise a requested
duration will fit without measuring storage rates and accounting for analysis.

## Completion reports

State what changed, why, how it was verified and what remains uncertain. Link
relevant source or validation evidence. State explicitly when a live run,
benchmark, cloud test or full-duration acceptance was not performed.

For investigations, separate the reproduced symptom, established cause, proposed
fix and verified result. A corrected offline replay can establish a software fix
without retroactively making an old live soak clean. Give a concrete next command
when the user needs to validate on another machine, including the correct working
directory, environment prerequisites and resource limits.
