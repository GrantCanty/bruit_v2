#!/usr/bin/env python3
"""Unattended daily Kaggle sync: diff cheoso/kraken_trading vs cheoso/kraken-replay,
convert new completed runs with full CRC + trade-uniqueness gates, publish a new
consumer release to cheoso/kraken-replay, and extract multiscale-v3 Parquet features
for both BTC/USD and ETH/USD.

Usage on Kaggle (Scheduled Notebook):
  1. Attach private dataset `grant1282/bruit-data` containing `data.json` with `HF_TOKEN`.
  2. Enable Internet on the notebook (CPU hardware is sufficient; ~1.5-2 hrs/day for ~4 runs).
  3. Paste this file into a single code cell (or run `python3 kaggle_daily_sync.py`).
  4. Schedule daily in Kaggle Notebook settings.
"""
import concurrent.futures
import datetime as dt
import hashlib
import json
import os
import shutil
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
RAW_REPO = "cheoso/kraken_trading"          # Read-only raw captures (runs/)
REPLAY_REPO = "cheoso/kraken-replay"          # Public processed replay parts & releases
FEATURES_REPO = "cheoso/private-kraken-replay"  # Private feature-engineered Parquet datasets
GITHUB_REPO = "https://github.com/GrantCanty/bruit_v2.git"
TOKEN_FILE = Path("/kaggle/input/datasets/grant1282/bruit-data/data.json")
WORK_ROOT = Path("/kaggle/working/bruit-daily-sync")
SYMBOLS = ("BTC/USD", "ETH/USD")

# Leave the newest 1 completed run as a 6-hour lookahead buffer so every converted
# run already has a fixed `end_ns = next_run.ready_ns` and is NEVER re-converted.
# Set to False if you always want to convert through the latest run (re-converting
# the previous tail run once when the next run arrives).
LEAVE_TAIL_BUFFER = True

# Resource / safety budgets
MAX_RUNS_PER_DAY = 8
PUBLICATION_GIB = 60
BATCH_MAX_SECONDS = 28800  # 8 hours (well inside Kaggle's 12-hour CPU cap)


def utc_stamp() -> str:
    return dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%MZ")


def utc_date() -> str:
    return dt.datetime.now(dt.timezone.utc).strftime("%Y%m%d")


def fetch_bytes(url: str, timeout: int = 60, headers: dict | None = None) -> bytes:
    req = urllib.request.Request(url, headers=headers or {})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.read()


def ensure_repo_and_rust(work_root: Path) -> tuple[Path, Path, Path, Path]:
    """Clone/pull bruit_v2 and compile release Rust binaries."""
    source = work_root / "source"
    cargo_home = work_root / "cargo-home"
    rustup_home = work_root / "rustup-home"
    os.environ["CARGO_HOME"] = str(cargo_home)
    os.environ["RUSTUP_HOME"] = str(rustup_home)
    os.environ["PATH"] = str(cargo_home / "bin") + ":" + os.environ.get("PATH", "")

    if not source.exists():
        subprocess.run(["git", "clone", "--depth", "1", GITHUB_REPO, str(source)], check=True)
    else:
        subprocess.run(["git", "-C", str(source), "pull", "--ff-only"], check=True)

    cargo_bin = cargo_home / "bin/cargo"
    if not cargo_bin.exists():
        subprocess.run(
            'curl --proto "=https" --tlsv1.2 -sSf https://sh.rustup.rs | '
            "sh -s -- -y --default-toolchain stable --profile minimal",
            shell=True,
            check=True,
            env=os.environ,
        )

    manifest = str(source / "rust/Cargo.toml")
    subprocess.run(
        [str(cargo_bin), "build", "--locked", "--release", "--jobs", "4",
         "--manifest-path", manifest, "--bin", "bruit", "-p", "bruit-client"],
        check=True,
    )
    subprocess.run(
        [str(cargo_bin), "build", "--locked", "--release", "--jobs", "4",
         "--manifest-path", manifest, "-p", "bruit-core",
         "--example", "l3_checkpoints", "--example", "l3_feature_grid", "--example", "l3_fast_tools"],
        check=True,
    )
    return (
        source,
        source / "rust/target/release/bruit",
        source / "rust/target/release/examples/l3_checkpoints",
        source / "rust/target/release/examples/l3_feature_grid",
    )


def find_latest_registry(api) -> tuple[str, str, str, str, dict]:
    """Locate the latest accepted archive registry (preferring REPLAY_REPO, falling back to RAW_REPO)."""
    for repo in (REPLAY_REPO, RAW_REPO):
        head = api.repo_info(repo, repo_type="dataset").sha
        try:
            tree = list(
                api.list_repo_tree(
                    repo, path_in_repo="derived/replay/v2", repo_type="dataset",
                    revision=head, recursive=True,
                )
            )
        except Exception:
            continue
        reg_paths = sorted(
            f.path for f in tree
            if getattr(f, "size", None) is not None
            and f.path.endswith("/archive-registry-current.json")
            and ("/registry-final/" in f.path or "/registry-step-" in f.path)
        )
        if not reg_paths:
            continue
        best = None
        for p in reversed(reg_paths[-12:]):
            raw = fetch_bytes(f"https://huggingface.co/datasets/{repo}/resolve/{head}/{p}")
            reg = json.loads(raw)
            score = (len(reg.get("jobs", [])), int(bool(reg.get("all_owned_intervals_converted"))))
            if best is None or score > best[0]:
                best = (score, repo, head, p, hashlib.sha256(raw).hexdigest(), reg)
        _, found_repo, rev, path, sha_hex, reg = best
        return found_repo, rev, path, sha_hex, reg
    raise RuntimeError("No existing archive registry found in REPLAY_REPO or RAW_REPO")


def list_completed_raw_runs(api, head_rev: str) -> list[str]:
    """Return sorted run IDs in cheoso/kraken_trading/runs/ that have completed upload."""
    items = list(api.list_repo_tree(RAW_REPO, path_in_repo="runs", repo_type="dataset", revision=head_rev))
    run_ids = sorted(it.path.split("/", 1)[1] for it in items if getattr(it, "path", "").startswith("runs/"))
    completed = []
    for rid in run_ids:
        sub = list(api.list_repo_tree(RAW_REPO, path_in_repo=f"runs/{rid}", repo_type="dataset", revision=head_rev))
        names = {Path(x.path).name for x in sub}
        # Only include runs whose final results + upload-manifest are present
        if "results.json" in names and "upload-manifest.json" in names and "config.toml" in names:
            completed.append(rid)
    return completed


def probe_run_readiness(api, head_rev: str, run_id: str, bruit_bin: Path, cat_out: Path, work_root: Path) -> dict:
    """Download 256 KiB L3 prefix, verify native CRC readiness, and collect exact object metadata."""
    from replay_catalog import timestamp_ns
    from shard_io import decompress_prefix_zstd, is_zstd_path

    tree = list(
        api.list_repo_tree(RAW_REPO, path_in_repo=f"runs/{run_id}", repo_type="dataset",
                           revision=head_rev, recursive=True)
    )
    files = {x.path.split(f"runs/{run_id}/", 1)[1]: x for x in tree if getattr(x, "size", None) is not None}
    if "config.toml" not in files:
        raise RuntimeError(f"Run {run_id} missing required file config.toml")

    feed_rels = {}
    for feed in ("level3", "trades"):
        cand = [r for r in (f"raw/{feed}.jsonl", f"raw/{feed}.jsonl.zst") if r in files]
        if len(cand) != 1:
            raise RuntimeError(f"Run {run_id} missing or ambiguous raw/{feed}.jsonl[.zst]: {cand}")
        feed_rels[feed] = cand[0]

    objects = {}
    for rel in feed_rels.values():
        f = files[rel]
        lfs = getattr(f, "lfs", None)
        sha_hex = lfs.sha256 if lfs is not None else hashlib.sha256(
            fetch_bytes(f"https://huggingface.co/datasets/{RAW_REPO}/resolve/{head_rev}/{f.path}")
        ).hexdigest()
        objects[rel] = {"path": f.path, "bytes": int(f.size), "sha256": sha_hex}

    cfg_bytes = fetch_bytes(f"https://huggingface.co/datasets/{RAW_REPO}/resolve/{head_rev}/runs/{run_id}/config.toml")
    cfg_sha = hashlib.sha256(cfg_bytes).hexdigest()
    local_cfg_rel = f"{run_id}/config.toml"
    dst_cfg = cat_out / local_cfg_rel
    dst_cfg.parent.mkdir(parents=True, exist_ok=True)
    dst_cfg.write_bytes(cfg_bytes)

    l3_rel = feed_rels["level3"]
    raw_prefix = fetch_bytes(
        f"https://huggingface.co/datasets/{RAW_REPO}/resolve/{head_rev}/runs/{run_id}/{l3_rel}",
        headers={"Range": "bytes=0-262143"},
    )
    if is_zstd_path(l3_rel):
        raw_prefix = decompress_prefix_zstd(raw_prefix)
    lines = raw_prefix.split(b"\n")[:-1]
    prefix_lines, snaps, gen_id = [], {}, None
    for line in lines:
        if not line:
            continue
        rec = json.loads(line)
        prefix_lines.append(line + b"\n")
        if rec.get("kind") == "connected":
            gen_id = rec["generation"]
        elif rec.get("kind") == "message":
            msg = rec.get("message") or {}
            if msg.get("channel") == "level3" and msg.get("type") == "snapshot":
                d0 = msg["data"][0]
                snaps[d0["symbol"]] = timestamp_ns(d0["timestamp"])
                if all(s in snaps for s in SYMBOLS):
                    break
    if not all(s in snaps for s in SYMBOLS):
        raise RuntimeError(f"Initial snapshots not found in 256 KiB prefix for {run_id}")

    prefix_data = b"".join(prefix_lines)
    last_rec = json.loads(prefix_lines[-1])
    close_rec = json.dumps(
        {"kind": "disconnected", "generation": gen_id, "received_ms": last_rec["received_ms"]},
        separators=(",", ":"),
    ).encode() + b"\n"
    prefix_file = work_root / f"prefix-{run_id}.jsonl"
    prefix_file.write_bytes(prefix_data + close_rec)

    rep = json.loads(
        subprocess.check_output([str(bruit_bin), "replay-l3", "--config", str(dst_cfg), str(prefix_file)], text=True)
    )
    if rep["metrics"]["invalidations"] != 0 or rep["metrics"]["book_updates"] < 2 or rep["failure_details"]:
        raise RuntimeError(f"Native CRC readiness failed for {run_id}: {rep}")

    ready_ns = max(snaps.values())
    return {
        "run": run_id,
        "config_path": local_cfg_rel,
        "config_sha256": cfg_sha,
        "full_source_hash_verified": False,
        "native_readiness_report": rep,
        "objects": objects,
        "readiness": {
            "generation": gen_id,
            "prefix_bytes": len(prefix_data),
            "prefix_sha256": hashlib.sha256(prefix_data).hexdigest(),
            "ready_ns": ready_ns,
            "snapshots": snaps,
        },
        "ownership": {"start_ns": ready_ns, "end_ns": None},
    }


def extract_new_features(
    api, release_version: str, release_rev: str, new_part_indices: list[int],
    grid_bin: Path, work_root: Path,
) -> None:
    """Extract multiscale-v3 100ms Parquet features for newly published parts (BTC & ETH)."""
    import numpy as np
    import pandas as pd
    from huggingface_hub import CommitOperationAdd
    from replay_archive_registry import utc
    from replay_checkpoints import resume_location, seed_records
    from replay_hub import needed_files

    catalog = json.loads(
        fetch_bytes(f"https://huggingface.co/datasets/{REPLAY_REPO}/resolve/{release_rev}/releases/{release_version}/catalog.json")
    )

    def parallel_fetch(job, dest_root: Path, entries: list[dict]) -> None:
        base = f"https://huggingface.co/datasets/{REPLAY_REPO}/resolve/{job['revision']}/{job['prefix']}"
        def one(e):
            target = dest_root / e["path"]
            if target.exists() and target.stat().st_size == e["bytes"]:
                return
            target.parent.mkdir(parents=True, exist_ok=True)
            tmp = target.with_suffix(".partial")
            h = hashlib.sha256()
            n = 0
            req = urllib.request.Request(f"{base}/{e['path']}", headers={"Accept-Encoding": "identity"})
            with urllib.request.urlopen(req, timeout=120) as r, tmp.open("wb") as out:
                while blk := r.read(1024 * 1024):
                    out.write(blk)
                    h.update(blk)
                    n += len(blk)
            if n != e["bytes"] or h.hexdigest() != e["sha256"]:
                raise ValueError(f"Hash/size mismatch for {e['path']}")
            tmp.replace(target)
        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex:
            list(ex.map(one, entries))

    ops = []
    for part_idx in new_part_indices:
        job = catalog["jobs"][part_idx - 1]
        pcache = work_root / f"feat-cache-p{part_idx:02d}"
        shutil.rmtree(pcache, ignore_errors=True)
        pcache.mkdir(parents=True)
        man_bytes = fetch_bytes(
            f"https://huggingface.co/datasets/{REPLAY_REPO}/resolve/{job['revision']}/{job['prefix']}/manifest.json"
        )
        manifest = json.loads(man_bytes)
        (pcache / "manifest.json").write_bytes(man_bytes)
        own_start, own_end = job["ownership"]["start_ns"], job["ownership"]["end_ns"]
        l3_gens = manifest["sources"][0]["catalogs"]["level3"]["generations"]
        tr_gens = manifest["sources"][0]["catalogs"]["trades"]["generations"]

        # Union of files across both symbols
        sym_spans, unique_entries = {}, {}
        for sym in SYMBOLS:
            spans = []
            for lg in l3_gens:
                lb = (lg.get("symbol_exchange_bounds") or {}).get(sym)
                if not lb:
                    continue
                l_lo = max(own_start, lb["exchange_min_ns"])
                l_hi = min(own_end, lb["exchange_max_ns"] + 1) if own_end is not None else lb["exchange_max_ns"] + 1
                for tg in tr_gens:
                    tb = (tg.get("symbol_exchange_bounds") or {}).get(sym)
                    if not tb:
                        continue
                    t_lo = max(own_start, tb["exchange_min_ns"])
                    t_hi = min(own_end, tb["exchange_max_ns"] + 1) if own_end is not None else tb["exchange_max_ns"] + 1
                    lo, hi = max(l_lo, t_lo), min(l_hi, t_hi)
                    s_ns = ((lo + 2 * 10**9 - 1) // 10**9) * 10**9
                    e_ns = (hi // 10**9) * 10**9
                    if e_ns - s_ns >= 60 * 10**9:
                        spans.append((lg["generation"], tg["generation"], s_ns - 10**9, s_ns, e_ns))
            sym_spans[sym] = spans
            for _, _, cov_s, s_ns, e_ns in spans:
                for feed in ("level3", "trades"):
                    for e in needed_files(manifest, utc(s_ns), utc(e_ns), feed, sym, warmup_start=utc(cov_s)):
                        unique_entries[e["path"]] = e

        parallel_fetch(job, pcache, list(unique_entries.values()))

        for sym in SYMBOLS:
            slug = sym.lower().replace("/", "-")
            dfs = []
            for si, (lg_id, tg_id, cov_s, s_ns, e_ns) in enumerate(sym_spans[sym]):
                l3_segs = [(i, seg) for i, seg in enumerate(manifest["segments"]) if seg["feed"] == "level3"]
                seg_id = next(
                    (i for i, seg in l3_segs if seg["active_start_ns"] < e_ns and (seg["active_end_ns"] is None or seg["active_end_ns"] > s_ns)),
                    None,
                )
                if seg_id is None:
                    continue
                needed_l3 = needed_files(manifest, utc(s_ns), utc(e_ns), "level3", sym, warmup_start=utc(cov_s))
                seg_needed = [e for e in needed_l3 if e["segment"] == seg_id]
                seg_entries = [e for e in manifest["shards"] if e["segment"] == seg_id]
                ckpts = [e for e in seg_needed if e["path"].startswith("checkpoints/")]
                shards_needed = [e for e in seg_needed if not e["path"].startswith("checkpoints/")]
                l3_specs = []
                if ckpts:
                    ckpt = ckpts[0]
                    seed_p = pcache / f"seed-{slug}-{si}.jsonl"
                    seed_p.write_bytes(b"".join(r if isinstance(r, bytes) else r[0] for r in seed_records(pcache, ckpt, manifest["segments"][seg_id])))
                    l3_specs.append({"path": str(seed_p), "start_byte": 0})
                    res_idx, res_off = resume_location(seg_entries, ckpt["source_end_byte"])
                    res_path = seg_entries[res_idx]["path"]
                    for e in shards_needed:
                        l3_specs.append({"path": str(pcache / e["path"]), "start_byte": res_off if e["path"] == res_path else 0})
                else:
                    l3_specs = [{"path": str(pcache / e["path"]), "start_byte": 0} for e in shards_needed]
                tr_specs = [
                    {"path": str(pcache / e["path"]), "start_byte": 0}
                    for e in needed_files(manifest, utc(s_ns), utc(e_ns), "trades", sym, warmup_start=utc(cov_s))
                ]
                csv_out = pcache / f"{slug}-{si}.csv"
                spec_p = pcache / f"spec-{slug}-{si}.json"
                spec_p.write_text(json.dumps(dict(
                    symbol=sym, depth=100, depth_levels=10,
                    step_ns=100_000_000, freshness_ns=1_000_000_000, warmup_ns=1_000_000_000,
                    trade_lookback_ns=1_000_000_000, coverage_start_ns=cov_s, coverage_end_ns=e_ns + 1,
                    start_ns=s_ns, end_ns=e_ns, l3_gen=lg_id, trade_gen=tg_id,
                    epoch=f"p{part_idx}:s{si}", mode="multiscale_v3", output_format="csv",
                    l3_files=l3_specs, trade_files=tr_specs, output_path=str(csv_out),
                )))
                subprocess.run([str(grid_bin), str(spec_p)], check=True, capture_output=True)
                df_s = pd.read_csv(csv_out)
                df_s["part"] = np.int16(part_idx)
                df_s["span"] = np.int16(si)
                dfs.append(df_s)

            if dfs:
                df_p = pd.concat(dfs, ignore_index=True)
                df_p["mid"] = pd.to_numeric(df_p["mid"], errors="coerce")
                for c in df_p.columns:
                    if c not in ("decision_ns", "continuity_id", "eligible", "mid", "part", "span"):
                        df_p[c] = df_p[c].astype(np.float32)
                pq_out = work_root / f"pq-{slug}-part_{part_idx:02d}.parquet"
                df_p.to_parquet(pq_out, index=False, compression="snappy")
                ops.append(CommitOperationAdd(
                    path_in_repo=f"releases/{release_version}/features/multiscale-v3/{slug}/part_{part_idx:02d}.parquet",
                    path_or_fileobj=str(pq_out),
                ))
        shutil.rmtree(pcache, ignore_errors=True)

    if ops:
        api.create_commit(
            repo_id=FEATURES_REPO,
            repo_type="dataset",
            operations=ops,
            commit_message=f"Add multiscale-v3 Parquet features for parts {new_part_indices} ({release_version})",
        )


def main() -> None:
    t0 = time.monotonic()
    WORK_ROOT.mkdir(parents=True, exist_ok=True)
    hf_token = os.environ.get("HF_TOKEN") or json.loads(TOKEN_FILE.read_text())["HF_TOKEN"]
    os.environ["HF_TOKEN"] = hf_token

    from huggingface_hub import CommitOperationAdd, HfApi
    api = HfApi(token=hf_token)

    # 1. Diff completed raw runs against latest accepted registry
    head_rev = api.repo_info(RAW_REPO, repo_type="dataset").sha
    reg_repo, reg_rev, reg_path, reg_sha, reg = find_latest_registry(api)
    converted_runs = {j["run"] for j in reg["jobs"]}
    completed_runs = list_completed_raw_runs(api, head_rev)

    candidates = [r for r in completed_runs if r not in converted_runs]
    if LEAVE_TAIL_BUFFER and len(candidates) <= 1:
        print(json.dumps({"status": "up_to_date", "converted": len(converted_runs), "buffer_runs": len(candidates)}))
        return
    if not candidates:
        print(json.dumps({"status": "up_to_date", "converted": len(converted_runs)}))
        return

    # With LEAVE_TAIL_BUFFER=True, we include the buffer run in the catalog so the
    # previous run gets a fixed `end_ns`, but only convert up to the run before it!
    to_catalog = candidates[: MAX_RUNS_PER_DAY + (1 if LEAVE_TAIL_BUFFER else 0)]
    runs_to_convert = to_catalog[:-1] if LEAVE_TAIL_BUFFER else to_catalog
    print(json.dumps({
        "phase": "diff_complete",
        "already_converted": len(converted_runs),
        "new_completed_runs": len(candidates),
        "runs_to_convert": runs_to_convert,
    }), flush=True)

    # 2. Build Rust tools
    source, bruit_bin, exporter_bin, grid_bin = ensure_repo_and_rust(WORK_ROOT)
    sys.path.insert(0, str(source / "rust/tools"))
    from replay_archive_registry import create, expand

    # 3. Expand ownership catalog (carrying forward all prior runs unchanged)
    stamp = utc_stamp()
    cat_out = WORK_ROOT / f"catalog-{stamp}"
    cat_out.mkdir(parents=True, exist_ok=True)
    old_cat = reg["catalog"]
    old_sources = list(old_cat["sources"])
    existing_in_cat = {s["run"] for s in old_sources}

    # Fetch existing configs for catalog completeness (search REPLAY_REPO first, then RAW_REPO)
    parent_cat_repo = None
    parent_cat_rev = None
    parent_cat_prefix = None
    for cand_repo in (REPLAY_REPO, RAW_REPO):
        cand_rev = api.repo_info(cand_repo, repo_type="dataset").sha
        try:
            cat_tree = list(api.list_repo_tree(cand_repo, path_in_repo="derived/replay/v1", repo_type="dataset", revision=cand_rev))
        except Exception:
            continue
        for item in reversed(sorted(cat_tree, key=lambda x: x.path)):
            try:
                cb = fetch_bytes(f"https://huggingface.co/datasets/{cand_repo}/resolve/{cand_rev}/{item.path}/catalog.json")
                if hashlib.sha256(cb).hexdigest() == reg["catalog_sha256"]:
                    parent_cat_repo, parent_cat_rev, parent_cat_prefix = cand_repo, cand_rev, item.path
                    break
            except Exception:
                continue
        if parent_cat_prefix is not None:
            break
    if parent_cat_prefix is None:
        raise RuntimeError("Could not locate parent ownership catalog prefix for config carry-forward")

    for src in old_sources:
        cfg_b = fetch_bytes(f"https://huggingface.co/datasets/{parent_cat_repo}/resolve/{parent_cat_rev}/{parent_cat_prefix}/{src['config_path']}")
        dst = cat_out / src["config_path"]
        dst.parent.mkdir(parents=True, exist_ok=True)
        dst.write_bytes(cfg_b)

    new_sources = [probe_run_readiness(api, head_rev, r, bruit_bin, cat_out, WORK_ROOT) for r in to_catalog if r not in existing_in_cat]
    all_sources = list(old_sources)
    if new_sources:
        if all_sources[-1]["ownership"]["end_ns"] is None:
            all_sources[-1] = dict(all_sources[-1])
            all_sources[-1]["ownership"] = {
                "start_ns": all_sources[-1]["ownership"]["start_ns"],
                "end_ns": new_sources[0]["readiness"]["ready_ns"],
            }
        for i, ns in enumerate(new_sources):
            if i + 1 < len(new_sources):
                ns["ownership"]["end_ns"] = new_sources[i + 1]["readiness"]["ready_ns"]
            all_sources.append(ns)

    new_cat = dict(old_cat)
    new_cat["revision"] = head_rev
    new_cat["sources"] = all_sources
    new_cat_bytes = (json.dumps(new_cat, indent=2, sort_keys=True) + "\n").encode()
    new_cat_sha = hashlib.sha256(new_cat_bytes).hexdigest()
    (cat_out / "catalog.json").write_bytes(new_cat_bytes)
    create(new_cat_bytes)

    parent_reg_bytes = fetch_bytes(f"https://huggingface.co/datasets/{reg_repo}/resolve/{reg_rev}/{reg_path}")
    expand(parent_reg_bytes, new_cat_bytes)

    cat_prefix = f"derived/replay/v1/archive-ownership-catalog-{stamp}"
    ops = [CommitOperationAdd(path_in_repo=f"{cat_prefix}/catalog.json", path_or_fileobj=str(cat_out / "catalog.json"))]
    for cfg_f in sorted(cat_out.glob("*/config.toml")):
        ops.append(CommitOperationAdd(path_in_repo=f"{cat_prefix}/{cfg_f.relative_to(cat_out)}", path_or_fileobj=str(cfg_f)))
    cat_commit = api.create_commit(
        repo_id=REPLAY_REPO, repo_type="dataset", operations=ops,
        commit_message=f"Publish {len(all_sources)}-run CRC-validated ownership catalog ({stamp})",
    )
    print(json.dumps({"phase": "catalog_published", "repo": REPLAY_REPO, "rev": cat_commit.oid, "sha256": new_cat_sha}), flush=True)

    # 4. Run archive_batch.py on runs_to_convert (writing directly to REPLAY_REPO!)
    batch_prefix = f"derived/replay/v2/archive-{stamp}"
    batch_work = WORK_ROOT / f"batch-{stamp}"
    batch_cmd = [
        sys.executable, str(source / "rust/tools/archive_batch.py"),
        "--working-root", str(batch_work),
        "--source", str(source),
        "--binary", str(bruit_bin),
        "--exporter", str(exporter_bin),
        "--prefix", batch_prefix,
        "--dest-repo", REPLAY_REPO,
        "--catalog-repo", REPLAY_REPO,
        "--catalog-revision", cat_commit.oid,
        "--catalog-prefix", cat_prefix,
        "--catalog-sha256", new_cat_sha,
        "--parent-registry-repo", reg_repo,
        "--parent-registry-revision", reg_rev,
        "--parent-registry-path", reg_path,
        "--parent-registry-sha256", reg_sha,
        "--publication-gib", str(PUBLICATION_GIB),
        "--max-seconds", str(BATCH_MAX_SECONDS),
        "--compress", "zstd",
        "--runs", *runs_to_convert,
    ]
    env = os.environ.copy()
    env["PYTHONPATH"] = str(source / "rust/tools")
    subprocess.run(batch_cmd, check=True, env=env)

    # 5. Run global trade uniqueness audit on the final registry
    final_reg_path = batch_work / "archive-registry-current.json"
    final_reg = json.loads(final_reg_path.read_text())
    final_reg_sha = hashlib.sha256(final_reg_path.read_bytes()).hexdigest()
    final_head = api.repo_info(REPLAY_REPO, repo_type="dataset").sha
    audit_out = WORK_ROOT / f"trade-audit-{stamp}"
    subprocess.run(
        [
            sys.executable, str(source / "rust/tools/audit_archive_trades.py"),
            "--registry", str(final_reg_path),
            "--output", str(audit_out),
        ],
        check=True, env=env,
    )
    audit_data = json.loads((audit_out / "trade-audit.json").read_text())
    if not audit_data.get("accepted"):
        raise RuntimeError(f"Global trade audit failed: {audit_data}")
    print(json.dumps({"phase": "trade_audit_passed", "unique_trades": audit_data.get("trades")}), flush=True)

    # 6. Publish consumer release inside REPLAY_REPO (same repo, zero raw-repo copy!)
    version = f"v1-{utc_date()}"
    pub_cmd = [
        sys.executable, str(source / "rust/tools/publish_replay_release.py"),
        "--source-repo", REPLAY_REPO,
        "--registry-revision", final_head,
        "--registry-path", f"{batch_prefix}/registry-final/archive-registry-current.json",
        "--registry-sha256", final_reg_sha,
        "--destination", REPLAY_REPO,
        "--version", version,
    ]
    if LEAVE_TAIL_BUFFER:
        pub_cmd.append("--allow-partial")
    subprocess.run(pub_cmd, check=True, env=env)
    replay_head = api.repo_info(REPLAY_REPO, repo_type="dataset").sha

    # 7. Extract multiscale-v3 Parquet features for newly added parts
    new_indices = [i + 1 for i, j in enumerate(final_reg["jobs"]) if j["run"] in set(runs_to_convert)]
    extract_new_features(api, version, replay_head, new_indices, grid_bin, WORK_ROOT)

    print(json.dumps({
        "status": "completed",
        "release_version": version,
        "replay_revision": replay_head,
        "new_parts_converted": new_indices,
        "total_jobs": len(final_reg["jobs"]),
        "elapsed_s": round(time.monotonic() - t0, 1),
    }, indent=2), flush=True)


if __name__ == "__main__":
    main()
