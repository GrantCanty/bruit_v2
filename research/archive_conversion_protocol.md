# Incremental archive conversion and acceptance

Declared for the sequential controller before its first conversion/publication
phase. This is data/software acceptance; no model, order policy or edge search.

Pin source-readiness catalog revision
`dca9fece294d14bfcc3a9e224af62dc0ebcd3c11`, prefix
`derived/replay/v1/archive-ownership-catalog-20261211T0521Z`, catalog SHA-256
`7f64151455088f0a81a0564cee965cf37ea367c70efe832d545a58a7098d5226`.
It pins seven original runs at raw revision
`75e7681280cbb6c9db48ce146a8803177338bd61`. All initial all-symbol snapshots
passed native CRC; this catalog does not establish full source integrity.

The hypothesis is exact ownership fidelity: each derived owned interval contains
every required original L3 update in order, preserving wire tokens and original
clocks, and each eligible trade appears once without earlier batch availability.
Reject a job on source hash/size mismatch, native replay/checkpoint failure,
original-to-derived audit mismatch, public object/range mismatch, unexpected
scratch, resource failure or an unreported boundary. Do not repair a failure by
silently dropping records, weakening CRC, joining generations or extending budgets.

Use the dedicated authorized CPU notebook, with one job at a time. Fixed source
order is catalog indexes 4, 3, 5, 0, 1, 2, 6, making the smallest run first and
adjacent source handoffs available early. No data-dependent model selection occurs.

Per-source budget: 16 GiB total working root, 1 GiB free reserve, 8 GiB direct
download payload (originals and public validation reads), 9 GiB reserved publication
payload and 512 MiB checkpoint work. Toolchain, SDK caches, inputs, outputs, indexes,
logs, temporary checkpoint streams and public cache live under the working root.
Disable Xet and put HF caches there. HTTP/TLS/control metadata and implicit SDK
retry overhead are outside logical data-payload accounting; no wire-byte claim.
The public cache is capped at 512 MiB across versions, rather than per version.

Source preparation downloads/resumes pinned full objects and verifies complete
SHA-256 before indexing. Cached indexes must agree with actual source bytes/hashes.
Partition estimates include original generation pre-roll, trade prefixes and
metadata/SQLite allowance. Choose the largest fitting whole/generation-bounded
interval deterministically. If a single generation cannot fit, stop for explicit
checkpoint-backed conversion work; arbitrary wall-time cuts do not remove pre-roll.
Ownership bounds are exclusive at the end and must stay inside the source catalog.

Conversion uses existing strict native replay and native checkpoints. Preserve
per-symbol generation support and receipt-clock unavailable intervals. Empty or
unready generations remain explicit evidence, not continuous valid market history.
Historical trade snapshots do not establish new trade-observation support.

Before publication, independently scan original and derived records: normalize
only the outer L3 generation integer, compare exact selected L3 bytes/counts and
deduplicated exact trade events. Original full hashes remain separate evidence.
Publish only to new immutable prefixes, then verify every published data/metadata
object identity and size against the local accepted files.

Public range samples use three fixed positions: ten seconds after ownership start,
the midpoint up to recorded L3 support, and five seconds before its end. Each
sample spans two seconds, both symbols and both feeds. Preserve exact reconstruction
bytes, active/warm-up masks, stable identities and trade-frame availability. Replay
each returned segment independently with native CRC. Report empty unsupported
samples as exclusions, and quiet reconstruction-only samples separately.

Only after immutable dataset/evidence publication and successful public checks may
task-owned input copies, derived data copies and verified caches be released.
Persist a release receipt; original HF runs and published derivatives remain.
Retain all failed/interrupted attempts and stop the batch on failure. The first
expired environment's completed worker is unpublished negative operational evidence,
not a published dataset. Chaining all phases in one controller prevents reliance
on another agent turn to save completed work.

Phase limits: 1,800 s preparation, 3,600 s conversion and 1,800 s acceptance under
a 18,000 s overall controller limit. Kill only owned process groups at a limit,
retain partial evidence, and never automatically extend duration or storage.

Registry acceptance distinguishes processed ownership from observed support and
market continuity. It rejects overlap or missing full-source proof. Public range
loading defaults to rejecting unconverted/unsupported spans and excluded requested
warm-up; explicit partial policy exposes known parts with independent job/generation
epochs. Complete logical conversion never asserts coverage of future EOF time,
recovery of disconnects, positive passive fills or an established trading edge.

## Final cross-job trade identity gate

After the controller completes, run `rust/tools/audit_archive_trades.py` remotely
against the pinned final registry. It requires complete logical ownership coverage,
verifies each public manifest SHA, fetches hash-checked derived trade shards and
checks every selected trade's instrument, half-open ownership interval and global
`(symbol, trade_id)` uniqueness. Conflicting and identical duplicates both fail.
It excludes historical snapshots and reconstruction-only observations; this is
not cancellation/execution attribution or recovery of unavailable history.

Use a new 2 GiB audit root, 512 MiB total cache/direct-read limits, 256 MiB SQLite
identity index, 1 GiB free reserve, two million selected trades and a 900-second
deadline (network read timeouts may add one bounded request). Run after the busy
controller invocation, retaining failures. No raw originals are downloaded again.
Publish the compact report and pinned registry/source provenance; the identity
index is local scratch evidence. This gate has local software tests only until
the complete immutable registry exists. Cross-job L3 handoff/native range tests
remain an independent acceptance gate.

## Sixth-source recovery after rate limiting

The original batch stopped on HF HTTP 429 during sixth-source publication; five
jobs were durably accepted. Its Jupyter environment subsequently retired (404 and
cancelled creation operation). Compact failed journal/log evidence was saved
locally before retirement. Retrying an expired connection cannot recover its files.

`recover_archive_job.py` rebuilds only `20261209T173449Z-35c5d76c` from the original
pinned ownership catalog and seeds the new registry from immutable step-005 at
revision `82b24e409aeabeed3622952986402eff35844c87`. It requires exactly five parent
jobs and does not overwrite or rebuild them. The destination is a new immutable
prefix under `derived/replay/v2/archive-recovery-20261211`.

Recovery declaration: new owned CPU session/root, 16 GiB total working root,
1 GiB free reserve, 8 GiB direct download payload, 18 GiB reserved publication
payload (counts repeated full allowlists, not assumed-free retries), 512 MiB
checkpoint work and 512 MiB public cache. The doubled publication allowance is
explicitly for bounded retries in this new attempt, not a change to the failed
attempt's accounting. SDK/HTTP overhead remains outside logical payload accounting.

Processing has a 3,600-second supervisor deadline after tool setup: preparation
at most 900 s, conversion 1,800 s, acceptance 1,500 s and evidence publication
300 s, all bounded by that shared deadline. Bootstrap retains its separate installer/
build timeouts; the local runner timeout is 5,400 s to include setup and cleanup.
Only owned process groups are terminated at limits, and failed artifacts remain.

Native CRC/checkpoint validation, independent source-to-derived audit and public
object/range verification are unchanged. HF commit workers are forced to one.
Only HTTP 429, including an explicit chained upload cause, receives one retry per
upload call: honor a valid Retry-After up to 300 s, otherwise use 60 s; waits larger
than the cap fail rather than retry early. Other upload failures propagate.
Additional uploads, including conflict retries, reserve their full logical payload
before proceeding. Save new evidence/registry/code snapshot before claiming recovery
complete. The seventh source and whole-archive audits are separate remaining work.
