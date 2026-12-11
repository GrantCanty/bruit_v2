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
cargo build --locked --release --workspace --manifest-path rust/Cargo.toml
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
The defaults are defined in `crates/bruit-client/src/config.rs`. Optional trade/candle subscriptions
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
bid. By default paper starts with configured cash and zero inventory; optional durable
accounts are described below. The `collect` command omits financial fields; it does not report simulated or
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

The broader fake Kraken account/order server remains deferred and excludes a
matching engine. The public book-feed replayer below is a separate, narrower tool.
CI remains out of scope.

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


## Saved public WebSocket feed

`bruit-feed` serves a saved public book capture through a loopback WebSocket.
Modes are `saved` (original application-observed gaps), `fixed` (constant frame
interval), `burst` (groups separated by a gap), and `fast` (send without pacing).
It validates the subscription, preserves raw payload bytes and ordering, and
validates book checksums/final quotes before serving. It has no account, order,
or matching-engine endpoints. Captures must contain a single connection generation.

```sh
make build
rust/target/release/bruit-feed inspect /path/to/capture.jsonl
make feed-server CAPTURE=/path/to/capture.jsonl REPLAY_FLAGS=--busy-poll
# Point a collect-only config at ws://127.0.0.1:8765 with matching symbols/depth.
rust/target/release/bruit-feed compare /path/to/source.jsonl /path/to/replayed.jsonl --max-arrival-error-us 100

# Capture a fresh public minute, then replay with raw recording on and off.
make saved-feed-compare OUTPUT=/tmp/new-feed-test FEED_SECONDS=60 REPLAY_FLAGS=--busy-poll
# Reuse exactly the same saved input without connecting to Kraken.
make saved-feed-compare OUTPUT=/tmp/new-replay-test CAPTURE=/path/to/capture.jsonl REPLAY_FLAGS=--busy-poll
```

The helper defaults to BTC/USD and ETH/USD at depth 10. For an existing capture,
its symbols/depth define the subscription. Set `FEED_BIN_DIR` if using a custom
build destination; `CARGO_TARGET_DIR` is honored by default. Output directories
must be new. Each contains the source/observed JSONL, client metrics, server
reports/logs, payload/state fidelity, arrival timing, and `results.json`.

New message envelopes contain `received_ms`, a monotonic `received_offset_ns`
relative to connection start, and the exact raw `message` JSON. Legacy envelopes
remain readable but are labeled `legacy_wall_ms` and are rejected by the precise
timing experiment. Historical exchange timestamps remain unchanged; only the
helper's loopback collect config permits arbitrarily old events. Its counts must
include all book events, with no reconnects, stale drops or queue overflows.

Frames are encoded into contiguous memory before the pacing clock starts.
Overdue messages share a socket write, retaining separate WebSocket frames;
future messages are never intentionally sent early. `--spin-us` controls the final
spin window before each deadline (helper default 1000 us). `--busy-poll` avoids
pacing sleeps entirely and can keep one CPU core busy. It improves timer precision
but does not guarantee timely OS scheduling or receiver delivery. Server reports
separate send-start lateness from write duration; `--timing-trace` includes every
send offset for diagnosis. No platform-specific scheduler policy is changed.

Both recording conditions enable `arrival_trace_capacity` in the client config.
This optional diagnostic defaults to zero/off. When enabled, timestamps go to a
bounded preallocated vector and appear in the final report after shutdown; no raw
payload copy or per-message disk write is needed for the recording-off trace.
The trace stops the run on overflow rather than silently dropping timestamps.
It adds a short trace-lock/push operation to both conditions. Regular metrics logs
do not dump the trace. This does not change order-journal durability.

Content fidelity and timing fidelity are separate outcomes. The helper checks
p99 send lateness, arrival phase error against the saved schedule, and the phase
difference between the recording conditions. Default budgets are 100 us; override
with `--max-send-lateness-us` / `--max-arrival-error-us` when justified by the
experiment. Budget failures save evidence and exit unsuccessfully. A content pass
alone must not be interpreted as a precise latency or recorder-overhead result.
All phase comparisons anchor clocks at the first frame; send-to-receive phase
variation is not an absolute one-way network latency measurement.

Replay reproduces application-observed arrival gaps. Those already contain the
original receiver's scheduling/processing effects. Remote exchange send times,
TCP/TLS fragmentation, and packet batching are not reconstructed. Shared-machine
trials can have long scheduling pauses; repeated on/off runs and acceptable
observed timing are needed before attributing a latency difference to recording.
Aggregate experimental evidence is in `validation/2026-12-03-saved-feed.json`;
large public tapes/traces are kept locally under ignored `validation/captures/`.


In the final saved-minute paired trial, all 35,139 text frames and 35,078 valid
book updates arrived in each replay, with no reconnects/overflow/stale drops.
The recorded replay matched raw payloads/order and final quotes exactly.
Sender p99 lateness was 172 us with recording on and 897 us with recording off,
versus 7.64 ms in the initial sleep-only recorded replay. Application arrival
phase error remained 2.46/4.50 ms p99, and the on/off arrival-phase difference was
10.57 ms p99. Thus the strict 100 us comparison failed as intended. A separate
busy-spin/QoS diagnostic reached 90 us sender and 755 us arrival p99, but this was
not a repeatable bound. Recording overhead and exact live-vs-replay timing have
not been isolated. These results establish a better-instrumented replay tool,
not an accurate microsecond-scale replica of live arrival scheduling.


## Minimal receiver diagnostic

`bruit-feed receive` is a synchronous, timestamp-only WebSocket receiver. It
preallocates one timestamp per expected text frame, reads until that exact count,
then closes and writes its report. The timed loop performs no JSON/book decoding,
raw recording, payload hashing/retention, queue delivery or metrics locking.
WebSocket parsing, UTF-8 validation, buffer allocation and the OS/socket path
remain. Timeouts and early close fail the run; storage is bounded to one million
frames. It connects only to a numeric loopback address.

```sh
make receiver-compare CAPTURE=/path/to/capture.jsonl OUTPUT=/tmp/new-receiver-comparison REPLAY_FLAGS=--busy-poll
# Or run just the sink against an already-running server:
rust/target/release/bruit-feed receive --address 127.0.0.1:8765 --symbols BTC/USD,ETH/USD --depth 10 --messages 35139
```

The helper defaults to two reversed three-receiver rounds: blocking/Tokio/runtime,
then runtime/Tokio/blocking. All three receive the same capture via independent replay-server
processes, with raw recording disabled. The normal client keeps its bounded
in-memory trace and validates every book CRC. The minimal receiver checks counts
and reports payload byte totals, but intentionally does not verify payload identity.
The server validates the capture before each run. Both detailed sender and receive
timestamps are retained in the output directory.

`results.json` reports arrival phase against both the saved schedule and each
run's actual send trace, plus interarrival errors. The first-frame anchored
metric retains the original comparison method. A separate median-centered metric
subtracts one constant phase offset to expose startup-anchor bias; it does not
remove drift or measure absolute transport latency. Different actual send pacing
and shared-machine load remain confounders. The minimal receiver uses blocking
I/O while the runtime uses Tokio, so any difference includes async scheduling,
tracing, JSON/book work, metrics, and queue delivery; it cannot establish the cost
of the order book alone.


Two alternating pairs on the saved minute completed successfully. Relative to each
run's actual send trace, median-centered receive phase p99 was 0.920/0.278 ms for
the minimal receiver and 0.423/2.059 ms for the normal client (rounds 1/2).
Sender p99 lateness varied from 60 to 363 us. The winner changed between pairs;
there is no consistent isolated runtime penalty in these trials. Tails persist
without JSON/book work, but the data does not separate OS wakeups/scheduling from
socket delivery or WebSocket framing. A timestamp-only Tokio receiver would be a
closer control for isolating the normal runtime's additional work. Evidence:
`validation/2026-12-03-minimal-receiver.json`; detailed traces are ignored locally
under `validation/captures/receiver-compare-20261203/`.


## Timestamp-only Tokio receiver

The Tokio control is available through the same command:

```sh
rust/target/release/bruit-feed receive --transport tokio --address 127.0.0.1:8765 --symbols BTC/USD,ETH/USD --depth 10 --messages 35139
make receiver-compare CAPTURE=/path/to/capture.jsonl OUTPUT=/tmp/new-tokio-comparison REPLAY_FLAGS=--busy-poll
```

The CLI builds a default multithread Tokio runtime and spawns the receiver onto
its worker pool, matching how the normal client runs its market-data session.
It uses the live session's async connection, 8 MiB message limit, subscription,
idle timeout/cancellation-select receive pattern and ping handling. The sink
preallocates timestamps and counts payload bytes without JSON decoding, book
updates, queue delivery, raw recording or trace-vector mutexes. It uses no
additional full-payload copy or payload retention. Reports are written only after
all expected frames have arrived and the socket has closed. Worker count follows
Tokio's existing defaults/environment; it is not tuned separately per condition.

This is a closer async-networking control than the blocking sink. Remaining
normal-client differences include metrics, wall-clock timestamp acquisition,
trace locking, snapshot/readiness logic, JSON/book processing and consumer queue
work. Shared-machine load and actual send pacing still vary between sequential
trials, so a p99 difference alone does not isolate a component's cost. The first
blocking/runtime report remains historical evidence; current runs include all
three receivers. The proposed recorder buffer-sharing and borrowed decimal-token
optimizations are deferred and are not part of this diagnostic.


Two reversed three-receiver rounds completed on the same saved minute, with
35,139 text frames in every sink run and 35,078 valid book updates in each normal
runtime run. Median-centered arrival-phase p99 relative to actual sends:

| Receiver | Round 1 | Round 2 |
| --- | ---: | ---: |
| Blocking timestamp-only | 0.911 ms | 0.171 ms |
| Tokio timestamp-only | 1.374 ms | 0.153 ms |
| Full runtime | 0.270 ms | 0.149 ms |

Second-round sender p99 lateness was similar (42–61 us). The first Tokio sink
run's sender was substantially later (747 us p99). Tails persist without JSON/book
work; there is no consistent isolated full-runtime arrival penalty in these runs.
This does not identify OS/socket/framing contributions or measure decoding cost.
Evidence: `validation/2026-12-03-tokio-receiver.json`; detailed sender/receiver
traces are stored locally under ignored
`validation/captures/tokio-receiver-compare-20261203/`.


## Workspace layout

The Rust workspace has three packages:

- `crates/bruit-core`: shared order-book logic, market views, stage-timing types, and exact capture envelopes/parsing. It has no client/server or HTTP/WebSocket dependencies.
- `crates/bruit-client`: Kraken networking, collection/trading runtime, metrics, and the bounded recording writer. Produces `bruit`.
- `crates/bruit-replay-server`: capture inspection, pacing, local WebSocket serving, and receiver controls. Produces `bruit-feed`.

Both applications depend on the shared core. Neither application has a production dependency on the other. The client uses the replay package only in integration tests.

Fixtures, configuration, validation evidence, and cross-package Python tools stay under the workspace root. Each package owns its unit/integration tests and examples. All packages share `rust/Cargo.lock` and `rust/target`, so executable paths used by validation tools remain unchanged.

```sh
make build                 # Both executables
make test                  # All workspace tests
make check                 # Workspace formatting and Clippy
make bench                 # Shared book benchmark
make feed-server CAPTURE=path/to/capture.jsonl
```

The default package is `bruit-client`, preserving existing `cargo run --manifest-path rust/Cargo.toml -- collect ...` commands. Select the server explicitly with `-p bruit-replay-server`; select the book example with `-p bruit-core --example book_bench`.

## Connection latency diagnostics

Opt-in collect diagnostics record protocol WebSocket ping/pong RTT, combined
DNS/TCP/TLS/WebSocket connection time, subscription-to-first-valid-book time,
and signed exchange-timestamp age alongside local frame-to-consumer delivery.
Configure `latency_trace_capacity = 1000000` and
`latency_probe_interval_ms = 1000`; both default to zero (disabled). Trace
capacity exhaustion fails explicitly. Timestamp ages retain negative values.
RTT includes peer handling and client scheduling; it is not matching-engine RTT.

Run three sequential active/parked/active captures into a new directory:

```sh
make connection-latency OUTPUT=/tmp/bruit-connection-new FEED_SECONDS=60
```

For alternating active/parked periods on one connection:

```sh
make connection-latency OUTPUT=/tmp/bruit-cycle-new FEED_SECONDS=100 CONNECTION_FLAGS="--single-active --polling-cycle-ms 20000"
```

`latency_polling_cycle_ms` is a diagnostic setting requiring `busy_poll = true`
and tracing. Active polling consumes one CPU core. `tcp_nodelay` defaults to
false; `CONNECTION_FLAGS="--nodelay-comparison"` tests on/off/on independently.
The analyzer derives clock-offset intervals from subscription acknowledgments,
without assuming symmetric network delays. Corrected ages depend on stable local
clock and consistent exchange book/acknowledgment clocks, and do not isolate
one-way network transit. Raw recordings, traces, and analysis remain in OUTPUT.

The [measured baseline](validation/2026-12-03-connection-latency.json) includes
six 60-second captures and a 100-second same-connection control. In that control,
active/parked local delivery p99 was 37/242 µs, while protocol RTT medians were
43/47 ms. TCP_NODELAY showed no consistent median improvement. Clock checks
indicated the local clock was roughly 0.46–0.48 seconds behind the remote clocks;
uncorrected timestamp ages therefore cannot establish feed transit time.

## Depth-100 recording queue recheck

Reproduce the two-symbol, 20,000-update maximum-speed recording workload three
times, then collect BTC/USD and ETH/USD at depth 100 with recording enabled in
both parked and active polling modes:

```sh
make depth100-recording CAPTURE=/path/to/complete-depth100.jsonl OUTPUT=/tmp/bruit-depth100-new COLLECT_SECONDS=120
```

The input must contain valid snapshots and subsequent updates for both symbols.
The output directory must be new. The recording queue stays at 1,024 entries.
The runner retains every result, including failures, verifies complete JSONL
records, checks saved/received/book/replay counts, and accounts for explicit
shutdown discards. Any overflow, stale event, reconnect, count mismatch or failed
burst makes the final result fail. These bounded public runs place no orders.
A maximum-speed offline burst is a different workload from live WebSocket
streaming; neither passing run guarantees unlimited sustained recording capacity.

Use `--burst-only --burst-rounds 20` with the Python runner to repeat just the
offline stress case. Keep failed results: occasional writer scheduling stalls
can overflow a finite queue at unpaced input rates even when live streaming
passes. The writer reuses its serialization buffer to avoid allocating a new
byte vector for every record; this does not remove the bounded-capacity limit.

The [depth-100 revalidation report](validation/2026-12-03-depth100-recording.json)
records four live runs totaling 360 seconds and 276,768 updates, with no overflow,
stale drop or reconnect and matching recording/replay counts. A baseline offline
burst failed at 6,690/20,000 updates; both versions then passed 20 alternating
trials each. The failed burst remains visible, and the buffer change is not
claimed to establish a reliable fix for unlimited unpaced recording input.
Recovery testing and a longer soak remain the next priority.

## Recovery, resource and capacity validation

The runtime periodically reports its own peak resident memory and cumulative
user/system CPU time on macOS and Linux. Peak RSS is a high-water mark, not
current RSS. Sampling runs only at metrics/report boundaries. Other platforms
omit these observations; the resource-validation runner requires them.

Run recorded collect/paper cases for both supported validation depths:

```sh
make runtime-soak OUTPUT=/tmp/bruit-soak-new SOAK_SECONDS=180
```

The demonstration strategy is enabled in paper mode to exercise fills, fees,
reservations and risk checks. This validates software mechanics, not strategy
profitability. Each capture is replayed twice, comparing financials and counts.
Live/replay financial equality is checked when no stale/shutdown events were
excluded from live processing. Counts always include explicit shutdown discards.

The monitor retains failures and periodic JSON resource samples. Default limits
are 512 MiB peak RSS, 64 MiB post-warmup peak-RSS growth, 2 GiB recording per case,
and 32 MiB logs per case. Exceeding a limit stops the child and fails acceptance.
Native reconnects are reported and may recover; overflows/stale events fail the
soak checks. A host-suspension/monitoring gap also fails uninterrupted acceptance.

For a 24-hour depth-100 paper run without continuous raw recording:

```sh
make runtime-soak OUTPUT=/tmp/bruit-day-new SOAK_SECONDS=86400 SOAK_FLAGS="--depths 100 --modes paper --sample-seconds 30"
```

This produces small bounded logs and resource samples; recorded integrity is
covered separately by the staged runs. `results.json` remains `running` until
the actual requested duration completes. Child PID and command are retained in
`paper-100-process.json`; `paper-100-resources.jsonl` shows ongoing progress.
Use SIGINT on the monitor for a controlled interruption; it joins the child and
marks the run interrupted. Do not treat a launched soak as a completed result.

For finite two-symbol loopback capacity comparisons, alternating recording order:

```sh
make streaming-capacity CAPTURE=/path/to/complete-depth100.jsonl OUTPUT=/tmp/bruit-capacity-new CAPACITY_FLAGS="--rates 1000 10000 50000 --rounds 2"
```

Every condition checks counts, drops, reconnects and (when recording) exact
payload/order/final-quote fidelity. The original source frames and checksum
validation are preserved. Requested rates and achieved sender rates are reported
separately. Short finite passes do not establish sustainable long-run capacity.

Freshness remains a separate strict result: staged native runs can have complete
recordings and healthy resources while correctly rejecting exchange-aged views.
The runner retains overall failure when freshness fails, and also reports
`functional_accepted`/`functional_status` for count integrity, resources and
applicable replay checks. It does not relax the production stale-data guard.
Recorded cases summarize signed timestamp ages at receipt for diagnosis; these
ages remain clock-sensitive and are not one-way network latency.

To extend a finite capacity workload, use `--repeat-capture 15 --rates 10000`.
This repeats exact source wire payloads, including fresh book snapshots at each
cycle. Envelope receipt clocks are synthetic and monotonic; source exchange
timestamps and decimal tokens stay unchanged. These are synthetic load tests,
not native market timing or strategy evaluation.

The [recovery/capacity report](validation/2026-12-03-recovery-capacity.json)
retains four 180-second native cases: 541,054 valid book updates, complete
recording/replay counts, no overflow/reconnect, and peak RSS below 9 MiB. Both
collect cases passed strict freshness. The paper cases filtered 2,461/6,409 aged
views during a common interval and therefore failed that strict criterion;
functional integrity/resource checks passed separately. The production guard
was unchanged. A healthy recorded paper pilot matched live/replay financials.
All 24 finite capacity trials and four approximately 64-second depth-100 trials
at 10,000 frames/sec passed. The report records the running 24-hour soak's
location and earliest completion; completion has not been claimed.

## Durable paper accounts and rejection reasons

Paper mode can opt into a persistent account with:

```toml
[simulation]
state_path = "paper-account.jsonl"
```

The account stores balances, positions/cost basis, marks, fees, P&L/day-loss and
drawdown state, pending IOC intentions, counters, and the included strategy's
cooldowns. It uses versioned checksummed state records, an exclusive `.lock` sidecar,
and synced appends. Initialization and periodic compaction use atomic
write/fsync/rename/directory-sync replacement. Compaction starts around 4 MiB;
unchanged state skips the disk write. Corrupt checkpoints, incompatible financial/strategy settings, and
concurrent writers fail explicitly. A write failure stops the runtime. Keep the
checkpoint and stable lock sidecar; abandoned `.paper-*.tmp` files are not
committed state. The containing directory must exist. On recovery, an incomplete trailing append
is truncated to the last complete valid record; complete corrupt records fail
validation and are retained.

Restart cancels saved pending IOCs before connecting: no simulated fill may
bridge an unobserved market gap. A resumed account waits for every configured
symbol to obtain a new valuation before submitting more intentions. Cash,
positions, fees and strategy cooldowns continue from the checkpoint. Portfolio
fills and rejected/canceled totals are cumulative; metrics counters describe
only the current process. `paper_account_resumed` distinguishes a new account
from a restored one. Raw `replay` always starts a fresh simulated account and
never opens or writes this checkpoint; collect/live also leave it untouched.

Persistence is off by default. When enabled it adds synchronous durable writes
on account/mark/strategy-state changes to paper processing. It is not part of
the low-latency collect profile. Account-file formats and configuration changes
need explicit migration; the client does not silently reset an incompatible
account or replace its financial policy.

`stale_events` retains the existing rejection policy, now with exclusive reason
counters: `stale_generation_events`, `stale_local_events`, and
`stale_exchange_events`. Priority is obsolete generation, excessive local delay,
then exchange timestamp age (past or future); the three sum to the aggregate.
Exchange age remains sensitive to clock offset. These counters diagnose the
same 1,000-ms default guard rather than relaxing it.


Live settlement now rejects multiple matches for a client order ID, nonterminal
statuses, impossible executed quantities, and inconsistent cost/fee totals.
Unresolved orders stay in the durable journal; AddOrder is never retried blindly.
Journal initialization syncs the directory entry before any submission can rely
on it, and an accepted order cannot be rewritten as a rejection. These changes
are exercised only against local fault servers; real order submission remains
unvalidated and requires separate authorization.

The local capacity tests also cover a stalled storage writer (bounded failure,
then complete drain of accepted records) and a slow consumer (session rebuild
requires a fresh snapshot). Controlled burst trials can use
`CAPACITY_FLAGS="--pace burst --burst-size 500 --rates 10000 50000 --rounds 2"`.
The requested rate is an average; each burst sends 500 frames together.

For two native depth-100 paper sessions sharing a durable account:

```sh
make paper-persistence OUTPUT=/tmp/bruit-persistent-new FEED_SECONDS=60
```

The check compares process fill deltas against cumulative account totals, saved
financials against the final report, record/book counts, and rejection reasons.
A clean stop leaves no pending IOC in the journal. Native freshness results stay
separate from functional acceptance.

The [paper/recovery follow-up report](validation/2026-12-03-paper-recovery-followup.json)
records all four follow-ups. Two approximately 193-second depth-100 trials passed
at 10,000 frames/sec, recording off/on. All eight controlled-burst conditions
passed. Two recorded live paper sessions sharing the journal processed 105,967
valid books without overflow or stale rejection; the second restored the account
and cumulative fills reached 164. The earlier full-replacement persistence
prototype failed under load and is retained in the report. Synced appends with
periodic compaction passed the bounded retest, but persistence still adds disk
latency (observed paper delivery p99 approximately 63/125 ms); it is opt-in.
Local fault and accounting checks pass: 71 Rust tests, 21 Python tests, Clippy
and formatting. The original long soak continues separately; a launch or a
partial observation is not claimed as a completed 24-hour test.

## Session recovery diagnostics and soak progress

Public-session failures now carry a stable `failure_reason` in logs and a
bounded `market_failures` counter map in reports. Reasons distinguish connect,
subscription, snapshot, idle and control-write timeouts; peer close/EOF;
transport, checksum and protocol faults; snapshot-required updates; overload;
and fatal exchange/recorder/diagnostic failures. Unclassified disconnects stay
explicit rather than guessing their cause. The existing reconnect, timeout,
freshness and overload policies are unchanged.

`market_sessions_started` counts attempts and `market_sessions_ready` counts
attempts where every configured book validated. `market_ready` describes current
book readiness and becomes false on disconnect/shutdown. Readiness is counted
and logged without enabling a per-event latency trace. It describes validated
books, not proof that the consumer has processed every queued view.

Read progress from a running or finished soak without signaling it:

```sh
make soak-status OUTPUT=rust/validation/captures/runtime-day-20261203 SOAK_STATUS_FLAGS="--minimum-seconds 7200"
```

The optional minimum annotates the observed duration; reaching it does not mark
a partial run accepted or complete the original requested duration. Missing
legacy counters stay null, stale running records are flagged, and recorded
failures remain failed. Recovery history separates resubscription, observed
subsequent book progress, and explicit all-book readiness. Existing soak binaries
cannot acquire the new diagnostics retroactively. A shorter observation window
can be retained as evidence without claiming a completed 24-hour test.

The [session-observability report](validation/2026-12-03-session-recovery-observability.json)
records reason-classification regressions and a 30-second recorded native run
with successful all-book readiness/replay and no enabled latency trace. Checks:
72 Rust tests, 26 Python tests, Clippy and formatting passed. The original long
soak's real reconnect is retained as unclassified legacy evidence; subsequent
book progress is observed, while full-symbol readiness cannot be reconstructed
from its old logs. Its running observation is not a completed soak result.

The [process-crash and three-hour observation report](validation/2026-12-03-process-crash-and-three-hour-soak.json)
adds actual SIGKILL/restart CLI tests at committed-fill and pending-IOC boundaries.
They verify OS lock release, exact portfolio/fee restoration, no duplicate fills,
and durable pending cancellation before resubscription. The tests wait for a
matching post-fsync `paper state committed` debug event. Checks: 74 Rust tests,
26 Python tests, Clippy and formatting passed. The older copied-binary soak
exceeded three observed hours with no queue overflow, one recovered disconnect
and recorded stale rejections. Its final graceful-shutdown accounting remains
pending: the sandbox denied signaling that detached process. The report retains
this as an ongoing observation, not a completed 24-hour test.

## Final bounded soak outcome

The user stopped the original public/paper soak gracefully after approximately
4 hours 27 minutes. The [final report](validation/2026-12-03-final-bounded-soak.json)
records 11,783,758 messages and 11,767,969 validated books: 11,703,464 consumed,
64,505 rejected as stale, zero unaccounted books and zero shutdown discards.
There were zero queue overflows and one recovered disconnect. Exit code was 0;
peak RSS was 7.875 MiB, with about 208 KiB median high-water growth after warmup.
The demonstration strategy reached its daily-loss gate and fills then stayed
flat while further intentions were rejected.

The separately stated shorter functional assessment passes. The original
monitor's 24-hour-duration and zero-stale criteria remain failed and unmodified.
This was a saved older binary without continuous recording, so newer persistence
and diagnostic features retain their separate regression/native validations.

The [30-minute stale diagnostic](validation/2026-12-04-stale-diagnostic.json)
identified all 4,369 rejections as exchange-age failures (zero local-delay or
obsolete-generation failures). A 10.53-second gap in complete text-frame receipt
was followed by a 1.433-second old-data catch-up window across both symbols.
Runtime metrics kept ticking during the gap; the receipt wall/monotonic clocks
showed no comparable jump. The guard stayed unchanged, all books replayed with
valid checksums, and there was no overflow or reconnect. Delay before complete
frame receipt is established; Kraken/gateway, network/TCP/TLS and client pre-frame
I/O scheduling remain unseparated. The raw failure result is retained.

## Paired native stall investigation

Run two independent public connections to the same BTC/USD and ETH/USD depth-100
feed for 30 minutes, preserving the original paper workload and 1,000-ms
freshness guard:

```sh
make paired-native-stalls OUTPUT=/tmp/bruit-paired-new FEED_SECONDS=1800
```

Durations of at least 10 seconds are accepted without a one-hour upper limit;
for example, `FEED_SECONDS=43200` requests 12 hours. Resource limits still apply:
the defaults are 2 GiB of raw capture and 512 MiB peak RSS per client, plus
32 MiB of logs per client. For larger captures, invoke
`rust/tools/capture_paired_stalls.py` directly with `--max-capture-mib` and
`--max-rss-mib` as appropriate. Leave disk headroom for the post-capture SQLite
analysis. Probe traces still use the client's bounded diagnostic storage.

The directory must be new. Each connection records raw frames, periodic metrics,
and timestamped protocol ping events at one-second intervals. No credentials or
real orders are used. Memory traces contain startup/probes only:
`latency_trace_freshness = false` disables per-book samples while retaining the
normal freshness guard and its counters. The default remains true for existing
latency tools. Trace capacity, process memory, logs and capture-file sizes remain
bounded. A failure is retained, never silently restarted as a successful trial.
If either client has not validated all configured books within 60 seconds, the
runner stops both clients and retains a failed result instead of spending the
entire window on connection retries. Direct tool usage can set
`--startup-timeout-secs` when a different startup deadline is needed.

Analysis begins after both clients stop. A disk-backed SQLite index matches only
unique exact update payloads, reports coverage, and compares receipt times across
the two connections on their shared host clock. Text gaps, book gaps and clusters
of updates older than one second are examined separately. Each episode includes
counterpart arrival differences, overlapping gaps and probe events. Negative
ages/differences are retained; detected large local clock steps weaken attribution.

Protocol RTT includes peer and client scheduling, not matching-engine RTT or
one-way transit. Probe replies exceeding the one-second interval are expired;
unmatched late pongs are not retained, so RTT tails are censored. Timeouts alone
do not prove packet loss. Pings also perturb the connection: a no-stall result
would not establish that the original issue is fixed. A shared-host pair cannot
separate a common local network/host issue from Kraken/gateway behavior without
another network/host or packet-level evidence. No packet capture is performed.

Raw client reports/captures are `a.*` and `b.*`; `results.json` records capture
progress, and `analysis/results.json` contains the comparisons. `analysis/` also
retains the derived disk index. To analyze an existing pair into a new directory:

```sh
python3 rust/tools/analyze_paired_stalls.py --input /path/to/pair --output /tmp/bruit-pair-analysis-new
```

The completed 2026-12-04 pair is recorded in
`validation/2026-12-04-paired-native-stalls.json`. Each connection captured about
1.38 million messages in 30 minutes. Unique exact-update match coverage exceeded
99.98% for both symbols; both full captures replayed with valid checksums and all
books accounted for. There were no queue overflows, reconnects, local-delay
rejections or obsolete-generation rejections. Freshness acceptance still failed:
A rejected 26,201 events for exchange age and B rejected 23,189.

Two patterns were reproduced. Both connections had an overlapping 6.55-second
text-frame receipt gap while runtime metric timers continued with flat message
counts. Neither observed a matching pong inside that gap. Separately, 7,158
matched stale A updates arrived more than one second after B, with a median
receipt difference of 5.06 seconds and maximum of 7.91 seconds. This establishes
a connection-specific component alongside the shared stall. Local delivery p99
remained below 1 ms; detected local clock discontinuities were below 8 ms.

The next attribution experiment needs a second host on a different network,
overlapping the local pair, plus retention of late/expired pong observations.
The current evidence cannot separate a shared host/network issue from upstream
gateway behavior, and reconnect/failover has not been validated as a remedy.
Keep the 1,000-ms guard unchanged.

## L3 visible-order book and trades collection

`collect-l3` is a read-only collector. It maintains individual visible orders,
queue priority and aggregated best bid/ask, checking Kraken's L3 CRC32 after
every snapshot and update (the checksum covers the top 10 price levels even
when subscribing to depth 100 or 1000). It uses the dedicated `l3_websocket_url` (default
`wss://ws-l3.kraken.com/v2`) and a separate public `trade` connection at
`websocket_url`. The existing L2 collector, replay server and trading runtime
are unchanged. L3 collection does not submit or cancel exchange orders.

L3 requires `KRAKEN_API_KEY` and `KRAKEN_API_SECRET` in the process environment.
Use a dedicated key with **WebSocket interface enabled**, without trading or
withdrawal permissions. The only authenticated REST operation performed by
this collector is `GetWebSocketsToken`; each L3 reconnect obtains a fresh token.
Do not paste credentials into configuration files, command arguments, captures,
notebooks or logs. For an interactive notebook, enter them without displaying:

```python
import getpass, os
os.environ["KRAKEN_API_KEY"] = getpass.getpass("Kraken WebSocket API key: ")
os.environ["KRAKEN_API_SECRET"] = getpass.getpass("Kraken API secret: ")
```

Start with a short pilot, then use a **new output directory** for a longer run:

```sh
make l3-soak OUTPUT=rust/validation/captures/l3-pilot-new SOAK_SECONDS=60
make l3-soak OUTPUT=rust/validation/captures/l3-half-hour-new SOAK_SECONDS=1800
```

Defaults are BTC/USD and ETH/USD at **100 price levels per side**, not 100
orders. Set `L3_DEPTH=10` or `L3_DEPTH=1000` to change depth. `L3_FLAGS` forwards
tool options, for example `L3_FLAGS="--max-capture-mib 8192"` adjusts the limit
**per feed**, not total disk space. `SOAK_SECONDS=43200` requests 12 hours.
To replace the per-feed capture caps with one shared budget, use:

```sh
make l3-soak OUTPUT=/kaggle/working/market-data/unique-run SOAK_SECONDS=25200 \
  L3_FLAGS="--max-capture-mib 0 --max-total-disk-mib 20480 --storage-root /kaggle/working --disk-headroom-mib 512"
```

This example budgets 20 GiB across **all files under `/kaggle/working`**, including
both raw feeds, other runs, source/build artifacts, logs and temporary copies.
The storage root must contain the output directory. With 512 MiB of headroom,
collection stops at an observed 19.5 GiB, or sooner if the filesystem has at most
512 MiB free. The runner checks before collection, every five seconds during
collection and replay, and after each stage. It stops children and retains a
failed partial run; it never deletes data to stay within budget. This is a polling
guard, not an OS quota: bursts and shutdown writes can overshoot the observed
threshold. Files outside the chosen root are reflected in actual filesystem free
space but are not charged to the directory budget. A 20 GiB budget is not the
same as a provider's 20 GB saved-output allowance; check the active environment.
The `make` build finishes before this runner starts, so build disk use is checked
at collector startup, not limited during compilation. No rotation or upload is
performed by the runner. Existing per-feed defaults apply when these flags are
omitted. `results.json` retains the limits and latest storage observation.

The process RSS limit defaults to 512 MiB, each capture to 2 GiB and logs to
64 MiB. Both feeds must become ready within 60 seconds. Probe samples are
bounded; very long runs must be segmented when the requested trace would exceed
the client's one-million-sample capacity. Failures are retained, never silently
restarted. Captures grow with activity, so size storage from a short pilot.

### Sparse exchange-time capture index

`tools/replay_catalog.py` is the first dataset-builder primitive. With Python
3.11+, index one local immutable capture without copying its records:

```sh
python3 rust/tools/replay_catalog.py /path/to/raw/level3.jsonl \
  --feed level3 --output /path/to/new-level3-index.json --block-mib 8
```

Use `--feed trades` for public trades. The index hashes all source bytes, records
bounded byte-block exchange/receipt ranges and generation/snapshot locations.
It uses L3 **message** timestamps, not order-priority timestamps, and individual
trade timestamps. Nanoseconds are integer values; wire decimals are never
converted to floats or rewritten. Blocks may include several symbols and times;
`select_blocks` returns candidate blocks, not exactly filtered observations.
No assumption of monotonic exchange time is required for block selection.

This is **not** a stitched dataset or a replay validator. It does not certify
CRC, coverage, snapshot readiness, cross-feed ordering or original freshness.
A range reader must filter individual events and reconstruct from snapshots.
Sources must have complete connection lifecycles; interrupted captures require
separate recovery. Records are limited to 16 MiB; blocks can exceed their target
by one bounded record. Memory holds the compact index, not full capture contents;
metadata grows with blocks/generations/snapshots. Output refuses overwrite.

### Native derived checkpoint exporter

For native CRC-validated full-depth queue changes and independent strategy-arrival
playback, see [offline research tools](../research/README.md#native-historical-queues-and-causal-market-playback).
The `l3_frames` example takes depth, visible-order limit, input-record limit and
total output-byte limit, reads capture JSONL on stdin and emits separate normalized
frames with a final validated-prefix marker. Neither it nor the Python mirror
labels raw reductions as executions/cancellations. Full hypothetical-fill
acceptance remains separate from book reconstruction and market playback.

The core book can export a distinct derived snapshot of its last CRC-accepted
state with `OrderBook::checkpoint_json()`. It retains numeric scales, every
subscribed level, IDs and queue priority. Export restores and re-serializes the
image, comparing the entire book beyond the top-10 CRC. Invalid books cannot
export checkpoints. This does not turn a derived image into an exchange snapshot.

```sh
cargo build --locked --release --manifest-path rust/Cargo.toml \
  -p bruit-core --example l3_checkpoints
rust/target/release/examples/l3_checkpoints 100 100000 1000000 268435456 \
  < /path/to/raw/level3.jsonl > /path/to/new-checkpoints.partial.jsonl
```

Arguments are depth, source-record interval, total visible-order limit and output
byte limit. The default interval is 100,000 records, order limit 1,000,000 and
checkpoint output limit 256 MiB. Input/output records are capped at 16 MiB. Retain
partial evidence on failure; only successful complete source validation accepts
the artifact. Disk/free-space limits for inputs/builds remain the caller's job.

Each JSONL checkpoint records the original generation, applied source record,
exclusive resume byte position, receipt wall time, connection-relative monotonic
offset and raw derived snapshot. Images sharing a resume position form one point;
check that all required symbols are present. Preserve the immutable source hash
and schema/configuration alongside it. Do not copy offsets to a rewritten file.

For standalone capture resume, seed the required images without counting them as market observations,
then apply every original record starting at `source_end_byte`. A strategy's
lookback and latency warm-up can require an earlier checkpoint than book state
alone.

Attach native checkpoint groups to a new local version, without copying raw data:

```sh
python3 rust/tools/replay_checkpoints.py /path/to/accepted-dataset \
  --fork /path/to/new-checkpoint-version \
  --binary rust/target/release/examples/l3_checkpoints \
  --interval-records 100000 --max-checkpoint-mib 128
```

Forks use hardlinks and require the same filesystem; raw files remain immutable.
The exporter consumes each validated L3 segment through a pipe, verifies every
shard hash, and creates independently hashed checkpoint groups. In this mode,
resume byte positions address **concatenated segment shards**, not the original
run file. The manifest binds that address space to a segment input hash. An
exchange-time high-water mark prevents choosing a checkpoint containing events
at/after the requested start. Incomplete enhancement evidence is retained while
the parent manifest stays unchanged. Publish only under a new immutable prefix.

### Sharded exchange-time replay dataset

Build derived JSONL shards from local saved run folders, without modifying them:

```sh
python3 rust/tools/replay_dataset.py \
  --run /path/to/earlier-run --run /path/to/later-run \
  --binary rust/target/debug/bruit --output /path/to/new-dataset \
  --shard-mib 64 --max-output-gib 8 --reserve-gib 1
```

The newer source owns exchange time starting at the latest initial L3 snapshot
message time across configured symbols. Earlier sources never take back ownership.
Trades use the same half-open source windows and are deduplicated by symbol/ID;
historical trade snapshots are excluded. Both feeds retain independent lifecycle
and receipt clocks. Each source switch resets state and excludes crossing labels.
This conservative policy can retain gaps; it does not repair them from an older
overlapping session or claim seamless handoffs.

Shards preserve original L3 payload bytes and decimal tokens. Required original
snapshots or derived checkpoints/pre-roll may precede the active interval: these are reconstruction input,
not duplicate observations. Shards depend on their generation start; a delta-only
shard is not independently usable. Strict native CRC replay validates each retained
segment via a pipe, with no second concatenated archive. Source/config hashes are
rechecked. `accepted: true` means retained reconstruction passed, not continuous
exchange coverage, historical freshness, or certified hypothetical fills.

```python
import sys
sys.path.insert(0, 'rust/tools')
from replay_dataset import iter_range

for item in iter_range('/path/to/dataset',
                       '2026-12-10T12:15:00Z', '2026-12-10T12:45:00Z',
                       feed='level3', symbol='BTC/USD'):
    # Apply every raw envelope to the book, including reconstruction input.
    # Expose only active_data_indices to strategy observations.
    consume(item['raw'], item['active_data_indices'], item['reset'])
```

The loader verifies shard hashes and yields exact original record bytes plus
active data indices. Time ranges use L3 message timestamps and individual trade
timestamps, not queue-priority timestamps. It preserves per-feed recorded order.
It resumes at the nearest complete earlier checkpoint when available, otherwise
from the original generation. `warmup_start` optionally requests earlier feature
history with separate `warmup_data_indices`; only `active_data_indices` belong to
the requested observation interval. Supply the same warm-up argument to the public
fetcher. For latency-sensitive simulation include both feature lookback and the
maximum configured delivery delay; checkpoint seeds are reconstruction state,
never synthetic market notifications. Observed clocks still need calibration.

Each ordinary raw envelope also has a stable `event_id` and byte-based `wire_index`
that do not shift when a checkpoint shortens pre-roll. Use them for seeded market
delivery, rather than numbering events relative to a particular range query.
`frame_exchange_ns` uses L3 message time or the latest constituent execution in a
trade batch. For trades this is an availability lower bound, not a measured frame
publication time. Filtering a batch preserves that original bound; schedule its
envelope once so later batch members cannot leak into earlier features.

`tools/replay_hub.py` publishes an accepted dataset under a new
`derived/replay/...` prefix with one atomic HF commit. It verifies shard hashes
and replay evidence, refuses overwriting a version, and never uploads raw source
archives, SQLite indexes or logs. Set `HF_TOKEN` in the process environment:

```sh
python3 rust/tools/replay_hub.py /path/to/accepted-dataset \
  --repo cheoso/kraken_trading --prefix derived/replay/v1/new-version
```

Public range downloads pin an immutable HF commit, fetch the manifest and only
the required shards, include generation pre-roll, enforce a cache budget and
verify every downloaded shard hash:

```python
from replay_hub import fetch_range

cached = fetch_range('cheoso/kraken_trading', '<40-character-HF-commit>',
                     'derived/replay/v1/new-version', '/path/to/cache',
                     '2026-12-10T12:15:00Z', '2026-12-10T12:45:00Z',
                     'level3', 'BTC/USD', max_cache_bytes=2*1024**3)
# Pass cached to iter_range as above. Fetch trades separately when needed.
```

This downloader currently supports public repositories. It does not forward HF
credentials across CDN redirects. Interrupted download partials are retained and
require inspection; this is separate from the builder's verified-prefix resume.

Budgets cover output shards, manifests, reports and trade indexes; actual free-space
checks account for the occupied input/build disk by requiring a reserve. Set the
analysis job's total disk limit separately. Shards may exceed the size target by
one bounded record (maximum 16 MiB). Interrupted outputs are not accepted. Use
`--resume` with the same runs/shard size to verify retained shard bytes and append
missing records. Failed manifests and dedup indexes remain as evidence; mismatched
or partially written records fail closed. Resume recomputes selection and replay;
it saves disk transfer/write work, not the input scans.

A quiet L3 range still yields its reconstructed starting state even when there
are no active updates inside `[start,end)`, provided the source generation's
observed support brackets the request. The loader does not extrapolate a book
past known capture support. Book state, source handoff and disconnect metadata
remain separate from strategy observations; an execution adapter must schedule
those validity boundaries using its declared clock mapping.

### Stitch saved L3 and trade runs without overlapping receipt windows

`tools/stitch_l3.py` creates **derived**, strictly replayed captures from saved
run folders. Run from the repository root with Python 3.11+ and a built `bruit`
binary; no Kraken credentials or network connection are needed:

```sh
cargo build --locked --manifest-path rust/Cargo.toml -p bruit-client --bin bruit
python3 rust/tools/stitch_l3.py \
  --run /path/to/earlier-run --run /path/to/later-run \
  --binary rust/target/debug/bruit \
  --output /path/to/new-stitched-output \
  --max-output-gib 8 --headroom-gib 1
```

By default both feeds are required: each input needs `config.toml`,
`raw/level3.jsonl` and `raw/trades.jsonl`. Use `--feeds level3` or `--feeds trades`
for one feed only. Input argument order does not matter. Symbols, depth and the
configured endpoints must match. The script hashes inputs, checks lifecycle and
receipt clocks, and requires complete generations. L3 needs snapshots for every
configured symbol. Trade readiness uses per-symbol acknowledgments when present.
The collector deliberately redacts `result`/symbol from saved control replies:
for these archives, the first observed trade per symbol is only a conservative
readiness bound, not the original subscription time. A quiet symbol may have no
trade; its readiness remains unknown (`null` end time on the unavailable interval)
and must not be interpreted as certified coverage. Counting redacted replies
cannot prove unique per-symbol subscriptions. Rejection checks and native replay
remain mandatory. Incomplete originals remain untouched for separate recovery.

This first version deliberately uses conservative **connection-boundary** cuts:
at the earliest first connection of either feed in a newer session, discard the
older session's subsequent records in **both feeds** and retain the new session's
original connection records. The same receipt-time handoff applies to both feeds,
even when their sockets connect at different times. Reconnects
within the selected session remain separate generations. An older session never
takes back precedence, even if it reconnects later or outlives the newer session.
All messages at or after a cut millisecond belong to the newer session. Cuts use
receipt wall time, assuming comparable host clocks; exchange timestamps can still
overlap. Snapshots represent book state, not executions or duplicated delta events.

Only outer generation IDs are remapped for L3; message JSON, decimal tokens, queue
timestamps and receipt offsets remain unchanged. Derived disconnect envelopes
close retained prefixes. `manifest.json` identifies sources/hashes, selected
half-open receipt windows, readiness times, synthetic boundaries and unavailable
intervals. Each handoff resets the book and requires snapshot warm-up; crossing
labels must be excluded and rolling features reset/warmed up. This can discard
a short usable tail while the replacement initializes. It does **not** implement
seamless checkpoint handoffs, overlap-based gap repair, feature/label generation
or an execution simulator. Trades keep their own lifecycle and subscription-startup
gaps; neither feed implies atomic ordering with the other.

Trades are deduplicated **after** receipt-window selection by Kraken spot,
symbol and trade ID. Kraken documents IDs as
[unique per book](https://docs.kraken.com/exchange/api-reference/spot-websocket-v2/trade).
A SQLite index bounds memory use and retains the first selected generation and
receipt time for each ID. Identical repeated trades are removed; differing
payloads for the same key fail closed (price/quantity comparisons use exact
decimals, accepting equivalent trailing-zero representations). For partially
duplicated batches, only the `data` array is rebuilt from the retained raw event
substrings; surviving numeric tokens and timestamps are preserved. Fully duplicate
trade messages are omitted and removal counts are recorded. Excluded source
windows are not backfilled. A trade snapshot is historical data with its original
receipt time, not evidence that the earlier period was observed live.

Each feed is written as `*.partial.jsonl` until native `replay-l3` passes; trades
use its `--trades` flag, and L3 retains unchanged CRC checks on every retained
snapshot/update. Combined success exposes `raw/level3.jsonl`, `raw/trades.jsonl`,
`config.toml` and a top-level `manifest.json`. The raw paths are hard links, without
duplicate storage. `level3/` and `trades/` hold independent captures, manifests,
`replay.json` and `replay.log`; `trades/trade-ids.sqlite` retains dedup provenance.
Single-feed mode keeps these files directly in the output directory, as before.
The pair is accepted only when both feeds pass. Failure may leave an individually
accepted feed, but the top-level manifest remains failed; partial evidence is
retained. Acceptance certifies selected replay integrity, not excluded source
records, continuous exchange-event coverage, original freshness or performance.

Memory use scales with generation metadata and the largest record, not capture
size, with a bounded SQLite page cache. **Disk use includes all inputs, new output,
and the trade-ID index**. `--max-output-gib` is shared across both outputs, reports
and index, rather than applied equally per feed. Combined preflight uses whole
selected generations plus an input-sized trade-index allowance (actual index size
is also checked). Copying checks budgets and periodically checks free space.
These checks are not a filesystem quota. Do not copy several
multi-GiB archives and their merged result onto a 20 GiB Kaggle disk without sizing
them first. This tool accesses local files on the analysis machine and does not
download or delete archives. A storage-light virtual stream/checkpoint builder is
still future work.

The [10 December real-data Kaggle validation](validation/2026-12-10-kaggle-stitch.md)
passed both native replays and byte comparisons over about six hours of captured
data through a two-minute handoff sample. It exposed and fixed the redacted trade
acknowledgment assumption. The full seven-hour pair was not materialized within
the available disk budget. A separate actual-overlap trade test removed 223
duplicate executions with exact payload preservation.

In Colab the equivalent cell, after entering the credentials, is:

```python
!PATH="$HOME/.cargo/bin:$PATH" make -C /content/bruit_v2 l3-soak \
  OUTPUT="rust/validation/captures/l3-$(date +%Y%m%d-%H%M%S)" \
  SOAK_SECONDS=1800
```

Outputs:

During collection, the runner prints per-feed `messages`, `stale_events`,
`reconnects`, `queue_overflows`, and the three stale-reason counters every
60 seconds, using the latest five-second native samples. Feed labels are
`level3` and `trades`, rather than the L2 pair's `a` and `b`. An additional
`(final)` progress line uses exact shutdown counters before replay begins.
These observations are also retained in `results.json` as `latest_observations`.
Counters unavailable from older binaries are reported as `null`.

L3 session-failure warnings now include bounded transport diagnostics: the
WebSocket category, selected protocol subtype, I/O kind and numeric OS/HTTP codes
when available, plus failed operation, elapsed session time, peer IP/port and local
port after WebSocket establishment. Operations distinguish the REST token request,
connection establishment, subscription, read, ping/pong write, frame recording,
control decoding and data application. `connect` includes DNS/TCP/TLS/HTTP upgrade;
it is not a measurement of those stages separately.

Each failure also records per-session activity counters, ages of the last complete
frame/text/data/pong, latest matched-probe RTT, pending probe sequence/age, probe
timeouts, any numeric peer close code, and process high-water RSS/cumulative CPU.
Frame ages describe complete messages/control frames returned by the WebSocket
library, not raw TCP packets or partial frame bytes. Any received pong is distinct
from a pong matching our outstanding probe. Ages and RTT use monotonic clocks;
`failed_ms` is the handler's wall timestamp. `session_became_ready` records whether
that attempt ever became ready, not whether its failed book remains usable.

`client.json` retains the first 64 `failure_details` per feed, with an explicit
`failure_details_omitted` count thereafter. All failure warnings and aggregate
counters still occur; this cap does not drop market data or hide failures. A
normal offline replay has empty failure details because it is not reproducing
socket activity. Fatal shutdowns may lack a final client report, so retain logs.

New diagnostic fields never format transport URLs, arbitrary headers, bodies,
payloads, close reason text or arbitrary nested error strings. The retained text
HTTP header value is a validated `CF-Ray` from a successful or rejected handshake,
with a response receipt timestamp. Rejected handshakes may also retain a numeric
`Retry-After` of at most 86,400 seconds. Only the 16-hex-digit
ID plus three-letter uppercase edge-code form is accepted; missing or unknown
forms are omitted. Cookies, authorization and arbitrary headers are not recorded.
Ray IDs are not guaranteed unique; give the ID, upgrade/failure UTC timestamps,
peer and port context together when asking the provider to investigate.
Message-size errors retain
numeric actual/limit sizes. Typed nested I/O inspection is capped at 16 causes;
an explicit flag records truncation. These fields help distinguish future failures
without changing reconnect, recording or freshness policy. They do not prove which
remote server/intermediary caused a reset. Older `WebSocket transport failure` warnings
cannot supply the missing subtype retroactively. See the
[failure-context validation](validation/2026-12-09-l3-failure-context.json) for
local fault coverage and deployment prerequisites, and the
[seven-hour Kaggle investigation](validation/2026-12-09-kaggle-transport-investigation.md):
the recorded books replayed, but the original run still failed its strict
continuity/freshness assessment after two separate recovered transport failures.

On Linux, each failure also retains `tcp_at_connect`, `tcp_latest_sample` and
`tcp_at_failure`. These read-only `TCP_INFO` observations contain kernel state,
smoothed RTT/variance, retransmission timeout, local outgoing retransmission and
unacknowledged-segment counts, and ages of kernel data/ACK receipt. A separate
one-second timer retains a rolling 60-second `recent_context`, capped at 64
observations with an eviction count, plus the latest-sample compatibility field.
The final sample is taken after the error and before dropping the
socket. Other operating systems, syscall failures and short kernel ABI prefixes
are explicitly marked unavailable; they do not alter recovery policy.

These queries do not read socket bytes, clear `SO_ERROR`, change socket options,
send probes or capture packets. Kernel RTT is distinct from WebSocket ping RTT.
Zero local retransmissions do not exclude incoming loss or remote-side trouble.
TCP `close_wait` is evidence of a received TCP half-close, not its business reason;
`closed` alone does not identify a reset's origin. Compare counters only within
the same generation. See [TCP evidence validation](validation/2026-12-10-tcp-evidence.json).
The [Cloudflare Ray ID reference](https://developers.cloudflare.com/fundamentals/reference/cloudflare-ray-id/)
describes provider-side correlation. Its
[WebSocket documentation](https://developers.cloudflare.com/network/websockets/)
also notes that infrastructure updates can terminate WebSockets; this is a
possible mechanism, not attribution of a specific recorded failure.

See [connection diagnostics](#extended-connection-diagnostics) for the new allow-listed
Kraken connection/status IDs, TLS and recorder context, host-pressure history,
binary/source fingerprints, optional application JSON pings/egress observation,
and bounded TCP control-packet tracing. Extra network diagnostics remain opt-in.

* `client.json`: separate `level3` and `trades` counters, probe traces and
  process resource summary. `events` counts payloads accepted as fresh; stale
  events still update the book and remain in the capture.
* `client.log`: periodic progress, readiness and classified session failures.
* `raw/level3.jsonl`, `raw/trades.jsonl`: independent generation boundaries,
  receipt wall/monotonic timestamps and data payloads. Numeric tokens retain
  their wire precision; insignificant JSON whitespace is compacted. Authenticated
  control replies retain only allow-listed status/subscription/Pong metadata;
  tokens and arbitrary echoed fields are removed.
* `level3-replay.json`, `trades-replay.json`: full offline integrity replays.
* `results.json`: completed integrity/accounting and freshness assessment.
  `status=completed` means analysis finished; inspect `accepted` and
  `freshness_accepted`. Empty feeds, reconnects, session failures, missing records
  or stale events cannot become a successful strict soak. Offline replay uses
  historical receipt order and does not apply today's wall clock to old data.

The cloud runner validates all books with CRC, all capture and payload counts,
both feeds' readiness, absence of failures/overflow and the existing 1,000-ms
freshness threshold. A zero-stale soak does **not** establish HFT suitability:
that threshold is much looser than a colocated strategy's potential latency
budget. `delivery_*` in the L3 report measures frame receipt through book apply
and checksum, not the L2 runtime's separate consumer-queue delivery. This is a
collection/replay implementation, not a benchmarked HFT order-entry system.
Book application and freshness classification run inline; there is no separate
strategy consumer queue in this collector. The bounded recording queue remains
fatal on overflow, rather than silently dropping data.

L3 `add` events can be old orders entering the subscribed depth; they preserve
their original queue timestamp. Quantity reductions preserve queue position;
quantity increases move the existing order to the back of its price queue and
renew its priority timestamp (Kraken atomic amend rules).
A captured same-quantity `modify` with an advanced order timestamp also renews
priority. The 2026-12-07 regression verifies this against the exchange checksum;
the visible event does not establish whether the underlying order is an iceberg.
Same-quantity/same-timestamp modifies retain their position.
An order leaving the subscribed depth is removed locally, not labeled cancelled.
A `delete` can be a cancellation **or** full execution. The feeds do not establish
an exact cross-stream causal match; trades are retained for subsequent research,
not retrospectively joined into live features using information that arrived
later. Hidden iceberg quantity, in-flight orders and untriggered stops are not
visible. L3 plus trades improves visibility; it is not complete exchange state.

Protocol references: [L3 channel](https://docs.kraken.com/exchange/api-reference/spot-websocket-v2/level3),
[L3 checksum](https://docs.kraken.com/exchange/guides/websockets/l3-checksum-v2),
[WebSocket token](https://docs.kraken.com/api-reference/trading/get-websockets-token).

For offline diagnosis of a capture with multiple reconnects, run from the
repository root after rebuilding the corrected binary:

```sh
cargo build --locked --release --manifest-path rust/Cargo.toml -p bruit-client --bin bruit
python3 rust/tools/replay_l3_generations.py \
  --binary rust/target/release/bruit --config /path/to/capture/config.toml \
  --capture /path/to/capture/raw/level3.jsonl --output /tmp/l3-generation-replay-new
```

The output directory must be new. No exchange credentials are required. On a
Unix host, the runner streams each connection generation through a named pipe
to the existing strict replay command. It does not duplicate the raw capture or
relax checksums. A failed generation stops at its first error, while later
generations are still tested. `results.json` contains original record ranges,
per-generation hashes, replay reports and bounded error excerpts. An unclosed
last generation remains a failure. This tests offline integrity, not original
live continuity, freshness or the cause of transport errors. Reserve build disk
space separately; the runner uses bounded pipe buffers and small output reports.

The published checksum fixture `fixtures/l3_snapshot.json` preserves the order
data and expected CRC 1063832831; a message timestamp was added because the
guide's example omits it, while the channel schema requires it. This fixture
is public protocol data, not a native live capture.

## Extended connection diagnostics

Use the collector's diagnostics to correlate failures with the provider and
distinguish local delays, recording pressure and socket symptoms. They do not
identify a remote business reason by themselves or guarantee continuous feeds.

Connection resets and EOFs are expected production failure modes. **Abnormal
closure** means absence of the WebSocket closing handshake, not proof that the
failure is unusual in frequency or caused by a venue bug. A production consumer
must invalidate uncertain state, recover from a valid snapshot and use validated
redundancy if gaps are unacceptable. These diagnostic changes are not a fix for
the previously observed network/provider closures or production acceptance.

### Default observations

`client.json` identifies diagnostic schema 2, client package version and process
ID. Each feed retains its first 64 failure contexts, with omission counts; logs
retain failure warnings even if a fatal shutdown prevents the final report.

- Safe server status: Kraken's numeric `connection_id`, known system/API status,
  numeric-dot service version up to 32 characters, and at most 16 numeric IDs from
  each maintenance/emergency list. The most recent 16 statuses per connection are
  retained with an omission count. Initial/successful statuses are also logged.
  Free-form titles, URLs, unexpected version strings and arbitrary peer metadata
  stay excluded. See the [Kraken status specification](https://docs.kraken.com/exchange/api-reference/spot-websocket-v2/status).
- Sanitized subscription acknowledgments: known channel, configured symbol,
  supported depth and matching subscription request ID. Tokens and arbitrary
  echoed fields are removed. Market-data JSON number tokens remain unchanged.
- Successful/rejected HTTP handshake Ray IDs with validated syntax. Response time
  is separate from successful upgrade time; a failed upgrade never claims to be
  established. Numeric HTTP status and bounded integer Retry-After aid rejection
  investigations. No cookies, bodies, authorization or arbitrary headers.
- Local and peer socket addresses and Rustls-negotiated protocol/cipher, with
  ALPN restricted to known HTTP values. No certificates, keys or key logging.
- Existing phase/activity/probe/error/close-code diagnostics, plus a rolling
  60-second context sampled approximately every second, capped at 64 observations.
  Missed timer ticks are skipped, old **diagnostic** observations have an eviction
  count, and raw market updates are never dropped or coalesced by this mechanism.
- Recent context includes UTC and monotonic elapsed time, TCP state/RTT/retransmit
  counters, kernel receive-queue bytes (`FIONREAD`), frame/recording counters,
  recent control/application Pong observations, and process CPU/page-fault/context
  switch counters. TCP observations are read-only: no data consumption, SO_ERROR
  clearing, socket-option changes or packet sends. Non-Linux/unavailable fields
  are explicit. Kernel receive bytes exclude TLS/WebSocket user-space buffers.
- Timer wake lateness and maximum text-frame handling time since the preceding
  observation. Lateness includes inline work, executor/OS scheduling and diagnostic
  overhead; it does not isolate a cause. The final failure sample has null timer
  lateness. Text handling starts after a complete text frame is returned, and
  includes decode, enqueue and apply/CRC; it excludes receipt/decrypt/frame assembly.
  A failing unfinished text handler's age is retained separately.
- Recorder queue occupancy/capacity, writer closed/in-flight state, and latest/
  lifetime-maximum buffered write durations and accepted bytes. These are
  `BufWriter` observations, **not** fsync/durability or physical disk throughput.
  Telemetry fields are best-effort concurrent observations. Writer/queue failure
  remains fatal; no raw records are silently discarded to preserve throughput.

Histories and failure retention are bounded, but diagnostics still cost CPU,
syscalls and log space. No end-to-end performance claim follows from unit tests.
Kernel RTT and WebSocket Ping RTT measure different paths. Zero local outgoing
retransmissions do not exclude inbound loss. Neither FIN direction nor an RST's
apparent source IP proves which origin, proxy or middlebox caused the failure.

### Separate runner observations

`capture_l3.py` always writes binary/source SHA-256 fingerprints, available
Rust/Cargo versions and OS/kernel/Python identity into `results.json`. A hash of
the local source does not prove which source built the binary. No Git command,
environment dump or credential value is used to generate identity.

The separate Python runner observes the collector PID approximately every five
seconds: current RSS/thread/context-switch/I/O counters and available cgroup-v2
CPU throttling/memory counters. Cgroup counters are explicitly shared-group
observations, not attribution to this process alone. It retains 12 samples, and
stores them with a fresh post-warning observation in `host-failure-context.jsonl`
for the first 128 observed failure warnings; excess warnings have an omission
count. Latest samples also appear in `results.json`. These observations are not
simultaneous with the failure. Unsupported/denied `/proc`/cgroup reads stay
unavailable; they do not justify assuming no pressure. This file and all optional
traces count against the shared working-disk budget.

### Optional application ping and egress observation

Both are disabled by default. From the repository root with the usual read-only
Kraken credentials in the environment, a short **operator-requested** native pilot
can enable them after rebuilding the collector:

```sh
make l3-soak OUTPUT=/kaggle/working/market-data/diagnostic-pilot-new SOAK_SECONDS=60 \
  L3_FLAGS="--max-capture-mib 0 --max-total-disk-mib 20480 --storage-root /kaggle/working --disk-headroom-mib 512 --application-ping-interval-ms 30000 --observe-egress"
```

`--application-ping-interval-ms` maps to `l3_application_ping_interval_ms`: zero
disables extra traffic; otherwise choose 1,000–60,000 ms. It sends Kraken's
[JSON ping](https://docs.kraken.com/exchange/api-reference/spot-websocket-v2/ping),
distinct from WebSocket control Ping. Matching replies record receipt time,
monotonic RTT and validated `time_in`/`time_out` timestamps. Missing replies are
diagnostic counters, not a reconnect trigger. Write failures and explicitly
rejected replies retain the existing failure policy. Server clock timestamps
alone cannot determine one-way delay. Verify dedicated-L3 support in a short
native pilot before enabling long runs; mock tests are not native acceptance.

`--observe-egress` makes one bounded HTTPS trace request to
`https://www.kraken.com/cdn-cgi/trace` before collection, with a five-second timeout.
It keeps only a valid public IP, three-letter colo and observation time; errors
are nonfatal. This separate HTTPS request does **not** certify the public NAT
address/port of either WebSocket, and can become stale. Provider handshake logs
remain the authoritative way to recover that information for a particular socket.

### Optional TCP control trace

The separate helper requires `tcpdump` and suitable capture privileges. Once the
collector has created its run directory, use another process in the same network
namespace, from the repository root:

```sh
python3 rust/tools/trace_tcp_control.py \
  --peer 104.16.14.28 --peer 104.16.15.28 \
  --seconds 60 --max-mib 4 \
  --output /kaggle/working/market-data/diagnostic-pilot-new/tcp-control
```

Use actual observed peers: these example IPs are not a permanent endpoint list.
Optional `--local-port` narrows the trace to a known socket. The helper saves
numeric timestamp/address/sequence/flag **text**, with no payload/pcap output,
ASCII/hex dumps, TLS keys or automatic elevation. It filters only IPv4 SYN/FIN/RST
packets, not data/ACK traffic or a full loss trace. Other matching connections can
appear, NAT rewrites ports, and changed/IPv6 peers can be missed. Kernel drop
statistics are retained when available. It stops at its explicit duration/byte
limit and retains partial evidence/status, without deleting or rotating raw data.
Missing tools/privileges produce failure evidence without altering the collector.
Keep its new output directory inside the archived run/shared storage budget.
Tracing can perturb latency experiments; it is not enabled automatically.
