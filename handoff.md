# Session handoff — 11 December 2026

Read `AGENTS.md`, `dataset_execution_plan.md` (current checklist/status),
`project_plan.md`, and `research/README.md` first. Work autonomously; branches,
commits and pushes are explicitly authorized. No sub-agents, actual exchange
orders, production collector changes, or local raw-market downloads.

## Current state

- Working branch: `research/execution-attribution`; latest pre-handoff commit
  `d97ec06`, pushed. Working tree was clean. `main` does not contain this research
  implementation. Related dataset/backtesting branches are already pushed.
- Implemented: overlap-selected sharded JSONL datasets, native checkpoints/range
  loading, CRC-validated historical queues, delayed strategy-visible L3 books,
  whole-batch trade observations, offline attribution graphs, resolved-event
  execution kernel, instrument/fee scenarios and seeded latency profiles.
- Main code: `research/{native_replay,market_replay,trade_replay,attribution,
  execution,instruments,latency}.py`, `rust/tools/replay_*.py`, and
  `rust/crates/bruit-core/examples/l3_frames.rs`.
- Latest recorded validation: 52 research tests, 101 tool tests, Rust workspace
  tests and formatting/Clippy passed. Kaggle passed 45 profile/seed cases over
  three independent epochs / 10,155 active L3 frames. These are prior results;
  do not describe them as newly rerun checks.

## Next work

Implement the **historical-data-to-execution bridge**. Historical book playback
and candidate matching are implemented; hypothetical historical fills are not
validated. Keep historical truth, counterfactual queues and strategy knowledge
separate. Our orders can consume/divert liquidity that later historical edits
still reference. Declare a shadow-book/small-order policy or censor outcomes;
never force-reset exposed orders, infer every delete as cancellation, or apply
both trade volume and its matched L3 reduction. Add golden divergence, partial-fill,
priority, depth-exit, freshness and cancel-race cases before real-data acceptance.

Broader busy/quiet evaluation, full-archive conversion, actual venue/account-rule
verification, measured latency traces, causal features/labels and strategy/model
evaluation remain open. No trading edge or production throughput is established.

## Data and cloud

- HF dataset: `cheoso/kraken_trading`. Preserve original `runs/` unchanged.
- Accepted overlap prefix: `derived/replay/v1/overlap-pilot-20261211T0229Z`, revision
  `bea43f1580fa6978e12bc4ebbfcf57cbb36ec278` (retained prefixes, not whole archives).
- Latest market evidence: `derived/backtesting/v1/native-market-compact-pilot-20261211`,
  revision `5c94682892832cbf909772e78f2d000a0042b399`.
- Trade/graph evidence: `derived/backtesting/v1/attribution-trades-pilot-20261211`,
  revision `78e870b5d82d4a91be1b258bd4e8830723265bc4`. All 43 evaluation trades had
  candidates at 100 us; shifted control had none. Maker identity remains ambiguous.
  This report also retains the initial uncompressed pilot's 600-second timeout.
- All owned Kaggle sessions are closed (last `381089607`, HTTP 404 confirmed).
  Use the `kaggle_agent/.agents/skills/kaggle-runner/SKILL.md` workflow and dedicated
  notebook `grant1282/bruit-capture-debug-20261209`; never stop the production notebook.
- Runner Python: `/Users/cheoso/ai_projects/kaggle_server/.venv/bin/python`;
  run `run_remote.py` from `kaggle_agent/`. API-created sessions previously could
  not read Secrets. Authorized private input is
  `/kaggle/input/datasets/grant1282/bruit-data/data.json`, key `HF_TOKEN`; load only
  remotely, never print/save its value. Do not copy raw data to the Mac.
- Last pilots used CPU, 4 GiB working budget and 1 GiB reserve. Verify actual
  cloud capacity; approximately 20 GB is a total disk constraint, not per-file.
  Prior `/private/tmp/bruit_*.py` scripts are references, not instructions to rerun
  expensive jobs blindly. The plan records immutable evidence and scope limits.
