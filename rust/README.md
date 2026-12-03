# Bruit Rust runtime

The Rust implementation covers the roadmap's logging, errors, tests, connection
recovery, strategy interface, event-driven backtesting, configuration, and metrics.
The Go implementation remains in the original `bruit` repository as a reference
and benchmark baseline. This repository contains the standalone Rust runtime.

## Architecture

```text
Kraken public WebSocket -> session supervisor -> owned instrument books
                                  |                      |
                                  v                      v
                       bounded recording queue   bounded compact quote queue
                                  |                      |
                               JSONL              strategy -> risk -> execution
                                  |                                   |
                               replay --------------------- paper or Kraken REST
                                                                      |
Private execution WebSocket -> readiness gate      synced order journal + reconcile
```

One session task owns its socket and all books for that connection. Each read loop
uses its local connection; no guards, decoders, or engine callbacks independently
reconnect. Reconnects restore configured subscriptions and require new snapshots.
A generation counter immediately invalidates queued states after connection loss.
Backoff is capped, jittered, and cancellation-aware. Missing initial snapshots and
idle streams have separate deadlines.

The book core has no internal locks. It parses exact decimals once, preserves
wire scale for CRC32, applies repeated price updates in order, and truncates to
subscribed depth. Checksums cover the best 10 asks then bids regardless of depth.
CRC formatting uses a stack buffer rather than allocating strings. Consumers get
small validated best quotes; full trees are not copied on every update.

The bounded quote queue disconnects/rebuilds on overload instead of silently
losing book continuity or allowing unlimited lag. Consumers reject stale states
and obsolete generations. A slow recorder is fatal because silent gaps would
make replay untrustworthy. The separate writer flushes and syncs on shutdown.
Storage uses raw JSONL rather than the Go application's unused InfluxDB scaffold;
no database is required. A future database exporter can consume recordings without
adding database calls to the book update path.

## Commands

Run commands from the repository root (or use the built `rust/target/release/bruit`):

```sh
cargo build --locked --release --manifest-path rust/Cargo.toml
cargo run --release --manifest-path rust/Cargo.toml -- --config rust/config/default.toml check
cargo run --release --manifest-path rust/Cargo.toml -- collect --duration-secs 30 --record market.jsonl
cargo run --release --manifest-path rust/Cargo.toml -- --config rust/config/default.toml paper
cargo run --release --manifest-path rust/Cargo.toml -- --config rust/config/replay-demo.toml replay rust/fixtures/demo.jsonl --report report.json
cargo run --release --manifest-path rust/Cargo.toml -- replay market.jsonl
cargo run --release --manifest-path rust/Cargo.toml -- public OHLC pair=XBTUSD interval=1
cargo run --release --manifest-path rust/Cargo.toml -- public AssetPairs
cargo run --release --manifest-path rust/Cargo.toml -- public Trades pair=XBTUSD
```

`--duration-secs` bounds a streaming run; otherwise SIGINT/SIGTERM initiates orderly
shutdown and joins readers/writers. Results go to stdout. Lifecycle logs go to
stderr; use `--json-logs` and `RUST_LOG=info` (or `debug`) to control them.

## Configuration

`config/default.toml` documents a conservative starting configuration. Unknown
keys, duplicate symbols, invalid intervals/depths, invalid risk limits and insecure
non-loopback endpoints fail validation. All symbols must share a quote currency
for portfolio accounting. Paths are relative to the process working directory.

Additional optional top-level settings include `websocket_url`,
`private_websocket_url`, `rest_url`, `trades = true`, `candle_interval = 1`,
`queue_capacity`, `idle_timeout_ms`, `snapshot_timeout_ms`, `max_event_age_ms`,
`reconnect_min_ms`, `reconnect_max_ms`, `metrics_interval_secs`, and `record_path`.
The defaults are defined in `src/config.rs`. Optional trade/candle subscriptions
are decoded, counted, and recorded; the included strategy consumes book quotes.

Credentials are read only for authenticated commands from `KRAKEN_API_KEY` and
`KRAKEN_API_SECRET` (base64 secret). They are not loaded from the old Go `.env`
files, stored in config, or logged. Public collect/paper/replay need no credentials.

## Strategies, simulation, and accounting

`Strategy` consumes exchange-independent `MarketView` values and returns
`OrderIntent`. Risk and execution own balances and enforce spot, long-only limits.
The provided imbalance strategy is a disabled-by-default demonstration: enter on
bid liquidity imbalance and exit on its reverse, subject to quantity/cooldown.
It is not a validated trading strategy.

Replay uses recorded receive times, without network calls, sleeps, or future data.
Raw book JSONL is also accepted, with synthetic one-millisecond event spacing;
use capture envelopes for meaningful timing. Replay rejects backwards timestamps,
unknown formats, and unrecovered invalid books. It follows recorded reconnects
and snapshot recovery after a checksum failure. Financial results are deterministic;
wall-clock processing histograms vary between runs.

Paper/replay share the strategy and risk code. Orders become eligible after
configured simulation latency and can fill only on a later market event. Fills
use that event's displayed best-level liquidity, adverse slippage, and fees, and
respect limit prices. Remaining IOC quantity is canceled. Pending buys reserve
cash across symbols. Connection-generation changes cancel pending orders.

Reports include cash, positions, average cost, realized P&L, fees, fills, equity,
total P&L, and maximum drawdown in quote-currency units. Longs are marked at the
bid. Paper starts with configured cash and zero inventory. The `collect` command omits financial fields; it does not report simulated or
exchange account balances.
This simulator does not model queue priority, hidden liquidity, market impact,
exchange matching latency, or fills through multiple book levels.

## Live execution and recovery

Real submission requires both `[live] enabled = true` and `live --execute`:

```sh
cargo run --release --manifest-path rust/Cargo.toml -- --config my-live.toml account
cargo run --release --manifest-path rust/Cargo.toml -- --config my-live.toml live --execute
cargo run --release --manifest-path rust/Cargo.toml -- --config my-live.toml reconcile
cargo run --release --manifest-path rust/Cargo.toml -- --config my-live.toml cancel EXCHANGE_ORDER_ID --execute
```

Live execution is limit IOC only, with exchange precision/minimum checks and
notional, position, available-cash, spread, and daily-loss checks. Loss limits
block increasing exposure while permitting a reducing sell. Submission requires
fresh market data and a synchronized private execution feed. Sequence gaps close
the private readiness gate; every submission reconciles open orders and balances
and rechecks both stream generations and freshness immediately before sending.
Existing account orders pause new submissions. The live adapter currently performs
conservative REST reconciliation around IOC submission; its network round trips
and 350 ms private-request pacing are outside the microsecond book benchmark.
Use a dedicated API key/account;
private requests serialize and rate-limit nonces within this process.

The journal is exclusively file-locked and synced before every submission, with a
unique client order ID. An ambiguous timeout never retries AddOrder: recovery
queries open/closed orders by that ID and cancels only matching open orders.
Unresolved intents halt submission rather than guessing that an order was absent.
Restart and `reconcile` resolve journal entries before trading resumes. Corrupt
journals are rejected. Preserve the journal across restarts; don't delete it to
bypass an unresolved order. IOC orders avoid maintaining resting quotes; the
runtime does not arm an account-wide cancel-all timer.

Live portfolio valuation starts from current configured asset balances when all
configured books have been observed. Initial inventory cost basis is its first
observed bid; P&L is relative to that runtime baseline, not historical account P&L.
Fills/fees are reconciled from closed orders. Restart establishes a new financial
baseline; the journal retains the exchange settlement history.

## Verification

```sh
make test
make check
make bench
python3 rust/tools/generate_fixtures.py
```

Tests cover exact decimals/CRC32, repeated levels and depth handling, invalidation,
reconnect/resubscribe, pre-snapshot updates, overload, subscription rejection,
cancellation during backoff, recorder flushing, private sequence gaps, REST
signatures/nonces/errors, durable journal locking/restart, uncertain submission
without duplication, risk checks, deterministic replay, and causal fills/accounting.
The public capture fixture is an actual BTC/USD snapshot/update sample from Kraken
on 2026-12-03. Network tests use local mock servers and fake credentials.
Run `make check`, `make test`, `make build`, and `make demo` for local verification.

A read-only public REST smoke check and an eight-second live book capture passed:
544 book events validated, recorded, and replayed; no reconnects, overflows or stale
drops occurred. This is a functional check, not an uptime or trading-latency claim.
A separate five-second release-mode check also collected/replayed 310 book events,
64 trades and 16 candle messages without reconnects or overflows.
The user subsequently verified read-only account access and initial private-stream
readiness using `make private-check` (1,580 ms; no order submission attempted).
Actual order submission/reconciliation against the exchange remains unvalidated;
submission tests use mocks. Private credentials were not shared with the agent.

## Performance methodology

`book_bench` runs one million alternating synthetic depth-10 updates after warmup.
Its first pass measures batch mean decode/update/CRC/best-quote time. A separate
pass measures per-event p50/p95/p99/max, including clock overhead. Neither pass
measures exchange timestamps, network latency, or strategy-to-order round-trip.

The Go comparison benchmark lives in the original `bruit` repository.

The Go benchmark invokes `BookJsonDecoder`, which `BookDecoder` installs as its
message handler, without sockets or credentials. It includes existing full-tree
copies and a buffered channel handoff. Standard logging goes to `io.Discard`,
but logging arguments are still constructed. Rust reads best quotes without
those copies/handoffs. These compare architectures as well as languages.

The original local comparison on Apple M1 Pro, Go 1.26.3 / Rust 1.100.1, was
13,141 ns/update for Go and 3,462 ns/update for the initial Rust core (about 3.8x).
Go reported 5,152 bytes and 116 allocations/update. After CRC formatting optimization, a standalone local run measured
1,753 ns/update batch mean, with 1,625 ns p50 and 1,792 ns p99 in the separately
timed pass (about 7.5x the original Go batch mean). These are synthetic core
measurements; the full session, recording, and execution path adds work. Rust allocation counts have
not been measured. A wider workload and long-running exchange soak remain useful
before choosing a production latency budget.

Protocol references: [book/checksum](https://docs.kraken.com/exchange/guides/websockets/book-checksum-v2),
[REST authentication](https://docs.kraken.com/exchange/guides/rest/authentication),
[order submission](https://docs.kraken.com/api-reference/trading/add-order), and
[executions](https://docs.kraken.com/exchange/api-reference/spot-websocket-v2/executions).

## Local validation workflow

CI is intentionally out of scope. Use `make check`, `make test` and the following
local commands. The confirmed validation assets are BTC/USD and ETH/USD, with
separate depth-10 and depth-100 sessions.

```sh
make soak OUTPUT=/tmp/bruit-validation-new-run
make capture-bench CAPTURE=/tmp/bruit-validation-new-run/collect-100.jsonl DEPTH=100
make private-check
```

The soak output directory must not already exist. Default durations are 120 seconds
of collection and 60 seconds of paper operation per depth; override
`COLLECT_SECONDS` and `PAPER_SECONDS` for longer runs. The runner requires events
for both assets, flushes raw recordings, replays each capture twice, and compares
financial state/event counts for determinism. The sample trading decision code is
disabled in these public runs: this validates the pipeline, not a trading strategy.
Execution-mechanics tests use explicit deterministic order intentions.

`processing_*_ns` measures local decoding/book processing; `delivery_*_ns` measures
local frame receipt through consumer delivery, including queueing. Neither measures
exchange/network latency. Per-symbol event counts help detect silent missing feeds.
The offline capture benchmark preloads raw book messages and replays them at maximum
speed, preserving exact decimal tokens and checksums. Its p50/p95/p99/max include
per-update clock overhead. `--symbols BTC/USD` or `--symbols ETH/USD` isolates an
asset. `--record /tmp/new-burst.jsonl` adds the bounded production recording path;
aggregate throughput then includes writer drain/sync. A full recorder stops that
burst and reports `recorder_overloaded`; prefix throughput is not a sustainable
capacity claim. These are replay/burst tools, not a fake exchange server.

`private-check` requires the existing credential environment variables but does not
require live.enabled. It calls only Balance, OpenOrders, GetWebSocketsToken and the
private execution subscription, waits for a stable synchronized snapshot, then
closes its stream. Output contains counts/readiness, not credentials or balances.
It never submits or cancels an order. Readiness is an initial preflight, not proof
of long-term account-stream reliability. Missing credentials fail before networking.
The read-only exchange preflight was subsequently verified by the user. Long-running
private-feed behavior and actual exchange order submission remain separate work.
Do not send API secrets in chat.

Simulated IOC orders now expire if no executable market event arrives within
`simulation.max_fill_delay_ms` after their configured latency (default 1000 ms).
Replay envelopes enforce strictly increasing connection generations and reject
messages outside a connection; raw fixtures remain supported but cannot be mixed
with envelopes. Order journals reject orphan/duplicate/reused transitions and
incomplete trailing records rather than silently accepting inconsistent state.

The proposed fake Kraken account/protocol server is deferred. Its eventual scope
excludes a matching engine. No simulator or CI implementation was added here.

Validation evidence for 2026-12-03 is in
[`validation/2026-12-03-results.json`](validation/2026-12-03-results.json).
Four two-asset runs delivered 106,489 book events without reconnects, overflow or
stale drops and replayed deterministically. Offline bursts exposed recorder queue
saturation with combined assets. A separate steady depth-100 run measured about
118 us local-processing p99 and 1.52 ms local frame-to-consumer p99. Those larger
whole-pipeline values must not be confused with microsecond book-core timings.
The report records limitations, capture paths/hashes, and the successful user-run
read-only account preflight; it does not claim production readiness.

## Matched Go/Rust depth-10 comparison

Evidence and measurement boundaries are in
[`validation/2026-12-03-go-rust-depth10.json`](validation/2026-12-03-go-rust-depth10.json).
The original Go checkout was not modified. To build the instrumented collector
from a chosen local Go revision (requires Python 3.12+, Git and Go):

```sh
python3 rust/tools/prepare_go_comparison.py --go-repo /path/to/original/bruit --revision c0eeab947f05b13c6c5bedeb360e394e17db7d35 --output /tmp/new-go-comparison
/tmp/new-go-comparison/compare -mode core -capture /path/to/collect-10.jsonl -updates 100000
/tmp/new-go-comparison/compare -mode live -seconds 60
/tmp/new-go-comparison/compare -mode live -seconds 60 -record /tmp/new-go-capture.jsonl
```

The tool exports only the Go module/client sources, adds timestamp propagation,
and retains the existing decoder, full-book copying and socket/channel behavior.
It suppresses per-message logging. Its optional JSONL recorder was added for this
comparison; queue size and envelope/flush semantics mirror the Rust recorder.
Core comparison uses identical recorded input. Live pairs use simultaneous public
subscriptions, so feed windows and message counts differ slightly.

For both assets, offline core p99 was about 3.6 us for Rust versus 27.6–35.8 us
for Go. In a simultaneous one-minute live pair, delivery p99 was 1.62 ms for Rust
versus 2.35 ms for Go without recording; with recording it was 2.89 ms for Rust
versus 2.54 ms for Go. Both had millisecond tails. These single-run shared-machine
measurements do not establish a consistent live-tail advantage for either runtime.
The earlier Rust depth-10 runs measured roughly 0.65–0.69 ms delivery p99, showing
why distributions/workloads and repeated controlled tests matter.
