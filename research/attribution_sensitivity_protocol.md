# Conditional execution attribution sensitivity pilot

Declared 11 December 2026 after the separate conservative 75-case acceptance,
before executing these additional native-data cases.

Use the same pinned BTC/USD 03:00:05–03:00:07 UTC range, independent trade
availability, reconstruction, three profiles, five seeds, five diagnostic
policy/size cases, zero-fee software scenarios and resource limits as
[the conservative protocol](bridge_pilot_protocol.md). Retain all 150 cases:
two explicit alternative attribution assumptions × three profiles × five seeds ×
five diagnostics. This is a fixed sensitivity study, with no fitting, strategy
search, profitability criterion or exact maker-identity claim.

At 100 us matching tolerance, `isolated_candidate` admits isolated equal-volume
components; `balanced_candidate` additionally admits balanced ambiguous components
confined to one native frame, price and side. Runtime must prove that the declared
reductions explain the entire native frame and that FIFO removal from historical
queues reproduces its exact endpoint. Adds, priority changes, repeated edits,
depth exits, non-FIFO reductions and partial frame explanations do not resolve
execution. They retain the conservative censorship policy. Cross-frame candidate
groups remain unresolved. Assumed flow acts at native frame high-water time;
original trade clocks remain preserved in the candidate graph and observations.

Any hypothetical volume diverted to our passive order leaves historical liquidity
unconsumed in the shadow book. Censor subsequent exposure/new risk immediately
on that divergence. Never force-match the historical endpoint, restore consumed
liquidity or apply both the trade and reduction. The scenarios may produce no
positive passive fills in this short range; retain that result. Zero guaranteed
passive execution remains the lower bound in every case.

Reject software acceptance on duplicated execution volume, unexplained conditional
flow, state mismatch, premature strategy observation, changed external schedules,
lost scenarios, missing end markers or budget failure. Save source snapshot,
all configurations/schedules and conditional outputs. This acceptance does not
validate historical fill accuracy or broader market-regime attribution.

Final-source diagnostic supplement: after adding explicit applied-resolution
journaling, instrument binding and decision expiry, rerun the same pinned range
with idealized latency, seed 0, modes conservative/isolated/balanced and policies
none/passive/aggressive at fraction 0.001 (nine fixed cases). Preserve applied
frame IDs and execution IDs so offered candidates cannot be confused with
resolutions that actually passed the whole-frame runtime gate. This is a new
bounded software diagnostic, not a replacement for the retained 225 prior cases.
