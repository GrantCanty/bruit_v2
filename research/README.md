# Offline execution and latency tools

These modules provide an execution kernel and a guarded native-history driver.
Historical fills remain conditional scenarios, not a validated fill oracle or
trading strategy. They have no exchange order submission capability.

Causal forecast preparation is also implemented: `causal_features.py` builds
instrument-bound observations from delivered book/trade notices and censors labels
at continuity boundaries; `forecast_pipeline.py` merges those observations and
evaluates fixed CPU baselines with purged chronological splits and training-only
transforms. Read [the predeclared protocol](forecast_baseline_protocol.md) before
real-data experiments. These modules have local/native fixture coverage; no
real-data forecast experiment or trading edge has been established.

## Current contracts

`execution.py` consumes explicitly resolved market events: ordered external
queues, external adds, cancellations/priority renewals and executions. It must
not consume every raw L3 delete as a cancellation, or apply both a trade and its
L3 quantity reduction as two executions. The native CRC reconstruction and
reconciliation adapter must establish those inputs. The native-history bridge
below supplies a conservative default and explicit conditional FIFO scenarios;
do not report its software checks as historical fill-accuracy validation.

The kernel implements:

- Delayed submission/acceptance, pending cancellations, fills during cancellation,
  partial fills and fills before acknowledgments arrive.
- Price-time queues, shared one-use execution volume across simulated orders,
  aggressive depth consumption, limit/IOC/post-only behavior and cancel-new STP.
- Exact Decimal accounting, explicit maker/taker fee scenarios, cash/inventory
  reservations, no leverage and configurable order/event/ledger limits.
- Separate exchange-truth diagnostics and strategy-visible notifications.
- Separate client balances/reservations: fills update client funds only when
  received, and cancellations release only acknowledged cancelled quantity.
  A cancel ack arriving before older fill reports retains funding for those
  unreported executions. Duplicate reports are idempotent; conflicting identities
  fail closed.
- New-risk freshness checks without automatically cancelling existing exposure.
  Missing/ambiguous market history censors exposed outcomes and blocks new risk;
  it does not invent fills, cancel orders at the exchange or freeze the market.

External seed queues must already be ordered. External adds can carry an explicit
priority time, allowing old orders entering subscribed depth to precede our order.
Priority renewals move to the back. A depth-exit event is scope loss, not a
cancellation; exposed own orders leaving coverage are censored. The native adapter
must translate those events and clock domains correctly. Until it and native cases pass,
the kernel cannot be presented as complete Kraken L3 replay.

Remaining required acceptance includes broader native execution attribution,
market-impact validation, account fee verification and deployment measurements.
Exact instrument filters, versioned fee scenarios and bounded native bridge
checks are implemented. The supplied fee scenarios do not establish an account's
actual Kraken fee tier or exchange acceptance rules.

Equal-time ready events use market → acceptance → cancel → notification ordering;
client computation completion runs after notifications. Newly scheduled zero-delay
events remain causally after their trigger. This is a declared tie policy to test,
not an inferred atomic order between independently captured feeds.

## Latency profiles

`latency.py` separates market-data, computation, order/cancel outbound, exchange
processing, acknowledgment inbound and fill-report inbound paths. Configuration
hashes and the algorithm version accompany saved schedules. Integer SHA-256 draws
are keyed by stage/event/seed, so a different strategy action count cannot shift
the external market-data random sequence.

Profiles support:

- Idealized zero configured delay.
- A nominal colocation scenario: default **200 us RTT**, explicitly split into
  100 us each way, with configurable symmetric jitter, bounded rare heavy tails
  and correlated time-bucket stalls. This is an assumption, not measured matching
  latency or an SLA. Exchange processing and computation need separate values.
- Custom stage distributions, allowing delays below/above nominal, or measured
  traces. Traces require an explicit event index or declared start/step mapping;
  exhaustion fails unless repetition is explicitly enabled.
- Observed market arrivals, provided receipt timing has been mapped onto a
  declared canonical simulation clock. Independent clocks are not automatically
  subtracted and called network latency. Observed mode never adds a second
  synthetic market delay. Historical order latency is not present in market-only
  captures and must be configured separately.

Delivery scheduling preserves order within a named source/generation stream,
recording any ordering hold caused by jitter. Separate feeds remain independent.
Profiles do not recover missing events. Save full schedules for comparison, use
multiple seeds, and do not select the best seed as a strategy result.

Example with entirely synthetic prices and explicit zero-fee assumptions:

```python
from research.execution import Simulator
from research.latency import Clock, Profile

clock = Clock(Profile.colocation(), seed=42)
sim = Simulator(cash='1000', inventory='1', maker_fee_bps='0',
                taker_fee_bps='0', max_order_quantity='0.1', clock=clock)
sim.seed_book([
    dict(id='bid', side='buy', price='99', quantity='1'),
    dict(id='ask', side='sell', price='101', quantity='1'),
])
path = clock.enqueue_order(sim, 'order-1', 'buy', '99', '0.1')
sim.advance(path['exchange_action_ns'])
clock.enqueue_cancel(sim, 'order-1')
```

During a real experiment a chronological event runner must keep adding validated
market truth and separately delayed market notifications. A strategy may consume
notifications, not inspect `sim.book`, `sim.orders` or `sim.ledger` as if those
exchange-truth diagnostics were already received. The order clock schedules client
computation completion, then outward travel and exchange processing; account/risk
reservation begins when the client sends the order. Acks and fill reports use
independent inbound stages sampled at their actual simulated exchange times.
Client risk uses `client_cash`, `client_inventory` and `client_reserved()`;
`cash`, `inventory` and `reserved()` are exchange-truth/commitment diagnostics.

Run from the repository root:

```sh
python3 -m unittest discover -s research/tests -p 'test_*.py'
```

The real-data dataset/reconciliation evidence is in
[reconciliation_pilot.md](../reconciliation_pilot.md); the persistent acceptance
checklist is [dataset_execution_plan.md](../dataset_execution_plan.md).

## Native historical queues and causal market playback

Build the CRC-validating offline adapter from the repository root:

```sh
cargo build --locked --release --manifest-path rust/Cargo.toml \
  -p bruit-core --example l3_frames
BRUIT_FRAMES_BINARY="$PWD/rust/target/release/examples/l3_frames" \
  python3 -m unittest discover -s research/tests -p 'test_*.py'
```

Set `BRUIT_FRAMES_BINARY` when tests should use the release executable. The native
exporter accepts depth, total visible-order limit, input-record limit and total
output-byte limit. It emits one schema-versioned response per input record and a
final `validated_end` marker. An open range prefix is explicitly reported; this
marker does not manufacture a disconnect or prove capture continuity.

`native_replay.validated_history` pipes `replay_dataset.iter_range` records through
that executable, one independent source/generation segment at a time. Every book
frame passes native exchange CRC before publication. Python reconstructs full
visible queues and checks a canonical all-depth projection CRC, including exact
price/quantity strings, queue ranks and original priority timestamps. This
projection checksum detects adapter divergence; it is separate from source
SHA-256 integrity and the exchange's top-ten CRC. Corruption invalidates the mirror.

Removed orders distinguish explicit reduction/deletion of unknown cause from
local depth exits. Repeated edits within a message remain identified. This layer
produces historical book changes, **not execution/cancellation labels**. The
Kraken [L3 specification](https://docs.kraken.com/exchange/api-reference/spot-websocket-v2/level3)
excludes hidden iceberg quantity and in-flight orders. The
[trade specification](https://docs.kraken.com/exchange/api-reference/spot-websocket-v2/trade)
does not identify resting makers; a batch need not share a taker order.

`market_replay.MarketReplay` separately advances historical truth and the delayed
strategy-visible book. Callbacks receive only the delivered projection and its
metadata, with explicit snapshot reset flags. Reconstruction frames are not
strategy notifications. Ordinary frames use stable raw event identities and
per-stream delivery ordering. Derived checkpoint images require an explicit
`bootstrap_received_ns` availability assumption and produce no synthetic market
notification or random draw. Supply sufficient warm-up before evaluating a
strategy; a checkpoint cannot recreate its prehistory. Observed mode requires an
explicit receipt-to-simulation clock mapping. Independent segments must use
separate replay epochs; disconnects require an explicit boundary policy.

`historical_execution.HistoricalExecution` now joins native truth, a separate
counterfactual queue, delayed L3/trade observations and client/exchange accounts.
Its conservative default censors exposed orders at unresolved reductions/depth
exits and blocks further risk after shadow divergence. It never restores consumed
historical liquidity, forces exposed orders through a reset or liquidates at a
future boundary price. Explicit freshness, feature warm-up, epoch end and a
per-order delivered-depth fraction are mandatory. Strategy callbacks receive
copied delivered observations and client accounting only, and return bounded
submit/cancel action lists. Zero-delay actions remain after their triggering
observation; same-time native truth precedes kernel actions/reports, then L3 and
trade observations. Trade observations do not renew book freshness.

Optional `attribution_scenarios.frame_scenarios` provides separately declared
isolated/balanced candidate assumptions. Runtime rejects incomplete-frame,
non-FIFO, repriority, multi-edit and depth-exit explanations. Conditional flow is
applied once, without reapplying its L3 reduction. Volume diverted to our passive
order creates shadow divergence and censors subsequent outcomes. These assumptions
do not establish maker identities; the guaranteed passive-execution lower bound
remains zero. See [the conservative pilot protocol](bridge_pilot_protocol.md) and
[conditional sensitivity protocol](attribution_sensitivity_protocol.md). The
conservative 75-case remote pilot passed; current evidence is tracked in the plan.
Historical passive-fill accuracy and market impact remain unvalidated.

## Instrument and fee scenarios

`instruments.InstrumentRules` declares exact price/quantity increments, minimum
quantity/notional and optional maximum quantity, with venue/symbol, UTC date and
provenance. `FeeScenario` similarly versions maker/taker basis-point assumptions.
Both expose hashed manifests and checked round trips. These are supplied scenarios;
there is no automatic fetch of current Kraken rules, account fees or tradability.

Pass `instrument_rules=...` and `fee_scenario=...` to `Simulator`. Off-tick,
off-lot and size/notional failures reject client submission before reserving funds
or creating an exchange order. Nothing is rounded implicitly. Fee metadata must
agree with the accounting values and instrument identity. `configuration()`
retains both manifests and identifies unfiltered synthetic use when rules are
absent. Production acceptance checks and actual account fee validation are
separate requirements.

`python3 -m research.venue_metadata --output /tmp/bruit-rules-new` retrieves a
bounded public BTC/USD and ETH/USD spot-rule snapshot with exact decimals, raw
response SHA-256 and retrieval time. It does not read credentials or call an
account/trading endpoint. Public rules at retrieval do not establish historical
effective rules or an account's actual fee tier, discounts or regional access.
The 11 December public snapshot fixture has provenance in
[the rule evidence](venue_rules_20261211.md).

For repeated book-only scenarios, `market_replay.compact_reconstruction` can
collapse a fully validated reconstruction-only prefix into ephemeral initial
state. It refuses to discard active or feature-warmup observations. It preserves
all subsequent raw event identities, but does not reconstruct outstanding delayed
arrivals or earlier feature history. Declare bootstrap availability explicitly;
this is not a new exchange snapshot or a persisted native checkpoint. Validate
raw pre-roll once before using this optimization across profile/seed scenarios.

## Trade observations and offline attribution

`trade_replay.TradeReplay` consumes accepted, hash-verified dataset range items on
an independent stream. It validates lifecycle, exact trade values and unique trade
IDs. A whole batch is scheduled once at its preserved availability bound plus the
configured feed delay; individual earlier executions cannot leak out before later
members of the same frame. Only selected active/warmup constituents are exposed.
Historical trade snapshots are not replayed as new executions. Source/reconnect
boundaries require independent epochs or an explicit validity policy. The frame
bound is the latest constituent execution time, not measured publication latency.

`attribution.candidate_components` builds bounded, exact-quantity bipartite graphs
between reductions and trades within a caller-proven continuous coverage epoch.
An epoch identifies the source and both feed generations; their generation
numbers must not be assumed equal. Outputs distinguish isolated equal-quantity
candidates, balanced ambiguous components, unbalanced groups and unmatched/excluded
events. Trade volume belongs to only one connected component. No greedy maker
assignment or fill event is invented. Even an isolated equal match has a zero
**guaranteed** execution lower bound: hidden liquidity, cancellations and absent
resting-maker IDs remain unresolved. Upper bounds are deliberately loose; they
are not claims of feasible allocations. Preserve trade-frame availability for
causal observations, and keep graph outputs offline, outside strategy callbacks.
