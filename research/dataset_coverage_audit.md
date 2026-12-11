# Dataset edge-case coverage audit

11 December 2026. This is a bounded contract audit, not a proof over all possible
feeds, arbitrary malformed JSON or every Cartesian combination of the dimensions.
Tests below are in `rust/tools/`; native-required tests must run without skips.

| Contract / edge | Concrete evidence |
| --- | --- |
| Equal source readiness | `test_equal_source_readiness_is_rejected_without_selecting_a_winner`: fail before selecting segments; retain unaccepted manifest |
| Missing initial symbol snapshot | `test_missing_initial_symbol_snapshot_fails_closed`: configured ETH absent while BTC present |
| Missing snapshot after reconnect | `test_selected_reconnect_missing_symbol_snapshot_fails_closed`: initial pair complete, selected second generation has BTC only |
| Staggered per-symbol readiness | `test_source_ready_waits_for_latest_configured_symbol_snapshot`: readiness uses latest initial symbol snapshot, earlier BTC stays reconstruction |
| Multi-symbol active / warm-up masks | `test_multi_symbol_masks_preserve_whole_envelopes_and_separate_warmup`: independent L3 envelopes and shared trade batches, both symbols, disjoint masks |
| Valid overlap ownership / handoff | `test_overlap_exchange_ownership_and_native_reconstruction`: nonoverlapping exchange-time selection, native per-segment replay, originals preserved |
| Quiet range / required pre-roll | Same overlap test: starting snapshot retained without active observations |
| Exact wire values / split batch availability | `test_partial_trade_batch_preserves_wire_tokens`, `test_trade_batch_delivery_is_not_before_its_latest_execution` |
| Legacy split batch recovery | `test_legacy_split_frame_availability_can_be_enriched_without_rewriting` |
| Corruption / lifecycle / generation edges | Dataset overlap corruption assertion, `test_legacy_support_enrichment_and_generation_edges`, catalog/native/checkpoint test suites |
| Budgets / partial failure / deterministic resume | `test_budget_and_failed_outputs`, `test_resume_verifies_nonempty_prefix` |
| Checkpoint integrity / source binding / stable identities | `test_replay_checkpoints.py` plus `test_replay_hub.py` and accepted public round trips in the plan |

The first attempted synthetic multi-symbol L3 envelope was rejected by native
replay with `InvalidMessage`. The corrected audit uses actual per-symbol L3
envelopes; trade batches retain both symbols. This is a test-fixture correction,
not an adapter relaxation. A passing range mask does not permit dropping other
symbols' required reconstruction input.

Locally all 12 dataset tests pass, including native replay. The full tools suite
is rerun after these additions. Remote results and commit identities are recorded
in the plan once complete. Remaining broader acceptance is whole-archive coverage,
incremental conversion, additional real multi-symbol ranges and production-scale
throughput; this audit does not establish those statuses.
