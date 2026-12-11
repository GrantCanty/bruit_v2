# Consumer replay release contract

Status: offline planning implementation. No new HF repository exists and no
artifacts have been migrated. The running archive conversion is unchanged.

## Separation and layout

The existing `cheoso/kraken_trading` holds original captures and retained historical
evidence. The proposed `cheoso/kraken-replay` holds accepted replay releases:

```text
README.md                       plain-language entry point
releases.json                   verified immutable release references
releases/<version>/
  catalog.json                  published part references and coverage/exclusions
  validation-summary.json       acceptance scope and pinned evidence links
  parts/<run>-<job-id-hash>/
    manifest.json
    config.toml
    level3/*.jsonl
    trades/*.jsonl
    checkpoints/*/*.jsonl
    <feed>-<segment>-replay.json
```

The inventory/card planner is implemented; publication, the destination catalog,
release index and consumer loader adaptation remain pending. A release must never
be advertised as usable before those parts and destination acceptance pass.

Part IDs include a hash of the ownership job identity, so later partial releases
do not renumber old parts when earlier intervals become available. Source object
bytes/hashes are preserved. No raw-capture deletion, existing-prefix rewrite,
collector redirection, parser substitution or model experiment is part of this work.

## Offline planner inputs and guarantees

`rust/tools/replay_release_plan.py` reads metadata only and has no network or
publication API. Supply exact pinned bytes for:

- The archive registry plus its expected SHA-256, and the original ownership
  catalog whose bytes/hash the registry pins.
- One `metadata/<part-id>/` directory per job, containing `manifest.json`,
  `config.toml`, `job.json`, `public-roundtrip.json` and every native replay JSON
  report referenced by that manifest. Use the original registered `job.json`,
  not the later enriched `published-job.json`.

The planner rebuilds the registry from its accepted part evidence, checking source
hash proofs, ownership, signatures, support spans and immutable references. It
checks metadata hashes/config/report equality and safe unique destination paths.
It inventories data objects from manifest identities without reading those objects.
Outputs are a new `release-plan.json` and draft `README.md`, with status
`draft_unpublished`, `ready_to_publish=false` and explicit pending gates.

An incomplete archive is rejected unless `--allow-partial` is supplied. Partial
drafts are visibly labeled and preserve missing intervals. Even a complete source
registry does not satisfy release publication, global coverage/fill acceptance or
licensing review. Metadata validation does not independently rehash shard bytes.

Limits: 8 MiB per metadata input, 64 MiB total per-part metadata, 1,000 jobs, new
output directory required. Inputs containing market-data JSONL are rejected by the
CLI. Run from repository root with Python 3.11+ and no extra packages:

```sh
python3 rust/tools/replay_release_plan.py \
  --registry /tmp/release-inputs/registry.json \
  --registry-sha256 <expected-exact-file-sha256> \
  --catalog /tmp/release-inputs/catalog.json \
  --metadata /tmp/release-inputs/metadata \
  --destination cheoso/kraken-replay \
  --version <new-release-version> \
  --output /tmp/replay-release-draft-new
```

Replace the angle-bracket arguments; add `--allow-partial` only for an explicitly
partial draft. The metadata acquisition step must pin actual repository commits
and fetch only these small metadata files; do not download raw market data locally.

## Card and access contract

The generated draft describes shards/checkpoints/manifests versus diagnostic
evidence, with UTC ownership and per-feed/instrument support tables. Envelopes
are explicitly not continuous coverage. `range-*` folders are short acceptance
samples, not data partitions; empty `.log` files contain no stderr, while JSON
reports and process exit establish outcomes.

Ordinary replay will need only the new repo, pinned release references, and a
checkpoint-aware loader with explicit cache/download bounds. Row streaming alone
does not reconstruct a valid book. Future feature/label Parquet exports require
their own schema, causal availability and chronological split contracts. Do not
infer licensing, fill accuracy, completeness or profitability from a dataset card.

## Migration and acceptance still required

Declare runtime, disk/cache, free-space and transfer limits after measuring the
actual final inventory. Copy accepted data remotely in bounded staging, preserving
old references. Destination catalog references must bind verified destination
revisions/hashes and preserve parent publication/raw provenance. Full source-code
and evidence links must be assembled before publication. Publish the release index
only after destination object checks, native public/boundary tests and a fresh
consumer loading example pass. Keep failed attempts and original publications.

The planner reports logical source-read and destination-write payload separately.
Generated metadata, public validation rereads and HTTP/SDK overhead are additional;
no server-side deduplication, free copies or wire-transfer saving is assumed.
