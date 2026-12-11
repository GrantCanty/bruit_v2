# Offline execution and latency tools

These modules are a tested execution **kernel**, not a complete raw-capture
backtester, a validated fill oracle, a trading strategy or a live order gateway.
They have no exchange order submission capability.

## Current contracts

`execution.py` consumes explicitly resolved market events: ordered external
queues, external adds, cancellations/priority renewals and executions. It must
not consume every raw L3 delete as a cancellation, or apply both a trade and its
L3 quantity reduction as two executions. The native CRC reconstruction and
reconciliation adapter must establish those inputs. That full adapter remains
unimplemented; do not report the kernel's hand-worked tests as real historical
fill validation.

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

Additional required acceptance includes exchange tick/lot/minimum-size filters,
versioned fee schedules, a complete dataset-to-event adapter, depth-exit behavior,
market-impact/size sensitivity and broader native execution attribution. The
current fee and size values are supplied scenarios, not claims about an account's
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
