# Causal forecast baseline protocol — 11 December 2026

Status: predeclared software preparation. No real-data model has been fitted or
scored. Forecast quality does not establish execution profitability or passive
fill accuracy. Action-conditioned adverse-selection/fill models remain deferred.

## Hypothesis and rejection

Delivered top-ten visible depth, microprice and received trade pressure may improve
short-horizon mid-price return and three-way move forecasts over zero return and
training-frequency probabilities. Reject a useful forecast improvement for this
pilot if untouched test MSE skill is nonpositive, or the paired temporal-block
95% diagnostic interval includes zero. A positive diagnostic requires independent
days/instruments before any generalization claim. Report every candidate/horizon,
including negative results; do not select a strategy from this experiment.

## Dataset and deterministic selection

Use the first independently audited, immutably published full-source archive job
for `20261210T053441Z-09d4ef6a`, BTC/USD only. Record its exact HF commit, manifest
SHA256, source hashes and source-code commit before fetching. Never substitute an
unpublished worker receipt. Select the earliest thirty-minute interval within one
native-valid L3 generation and one independently identified trade generation with
continuous recorded support for both feeds. Choose using support metadata only,
without inspecting returns or activity. If none exists, stop and retain that
negative feasibility result; a different window requires a new protocol.

Fetch one extra second of available pre-roll before that interval; if unavailable,
retain leading exclusions. Replay every required update with native CRC. No
continuity across resets, source ownership changes or unsupported intervals.

## Availability, labels and splits

First pilot uses exchange-aligned delivery, explicitly an idealized observation
scenario rather than measured server latency. Declare scenario ID and clock
mapping; retain exchange and delivery timestamps independently. Follow-up delayed
scenarios need a separate fixed protocol. Apply whole trade batches at their frame
availability time; never join constituent execution times backward into features.

Sample after equal-time deliveries every 100 ms. Warmup and received-trade lookback
are one second; book freshness is one second (a continuity diagnostic, not an HFT
latency acceptance gate). Features are spread bps, top-ten depth imbalance,
microprice offset bps, received-window signed quantity imbalance, received-window
trade-to-depth ratio (total received quantity divided by top-ten visible depth)
and book age ms. Preserve exact source decimals; declare float64 feature
tolerances in the schema. Keep invalid grid rows, without leading backward fill.

Targets are future observable-mid log returns and down/neutral/up moves at 100 ms,
one second and five seconds, using a fixed USD 0.1 tick and one-tick move threshold.
Instrument metadata must verify that tick before execution; fail on disagreement.
Censor missing endpoints and any intervening stale/reset/coverage boundary.

Use first eighteen minutes for training, next six for validation, last six for
untouched test. Purge origins whose label end is at or beyond their split end;
all three horizons must be valid. Fit scaling and all coefficients on training
only. Freeze all models before test access. Validation is diagnostic, with no
hyperparameter search or refitting on validation in this pilot.

## Fixed CPU baselines and reporting

Return candidates: zero return, ridge on depth imbalance only, ridge on all six
features. Standardize with training means/population deviations; fixed unnormalized
sum-squared-error ridge penalty 1, intercept unpenalized. Move candidates: empirical
training frequencies and depth-imbalance bins below -1/3, [-1/3,1/3), and at least
1/3, each with fixed Laplace alpha 1. No encoders, stacked models or tuning budget.

Report eligible/excluded counts, exact time bounds, target distributions, MSE/MAE,
skill against zero, probability Brier/log loss and per-class precision/recall.
Use paired MSE differences in complete ten-second temporal blocks, separated by
continuity epoch; fixed seed 0, 2,000 block bootstrap repetitions and at least twenty
complete blocks. These blocks are not independent-day evidence. Mark fewer blocks
insufficient. Retain model training row-ID hash and last label time. No fees,
fills, positions or PnL are estimated; any strategy study must separately declare
actual costs, delays, inventory, cancellation and censoring policies.

## Resource and acceptance bounds

Run remotely through `kaggle_agent`, after archive acceptance and without sharing
a busy controller cell. New working root: total 4 GiB, cache 512 MiB, direct reads
2 GiB, free reserve 1 GiB, runtime thirty minutes, samples 25,000, notifications and
unique trade IDs 250,000. Stop/retain partial evidence on any limit. If this native
window exceeds limits, record infeasibility rather than silently sample/drop raw
deltas or broaden resources. Publish compact reports/models/provenance only after
source/publication identity and future-perturbation checks pass; retain negatives.

Software fixtures verify causality, exact derived mids, boundary purge and train-only
transforms. They do not replace this native replay/real-data acceptance gate.
