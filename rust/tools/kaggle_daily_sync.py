#!/usr/bin/env python3
"""Unattended daily Kaggle sync (flat layout, 3-repo architecture):

  1. Reads raw captures (read-only) from `cheoso/kraken_trading/runs/`.
  2. Diffs completed raw runs against top-level `cheoso/kraken-replay/catalog.json`.
  3. Converts new runs to `.jsonl.zst` with native Rust CRC32 verification,
     checkpoints, and independent wire audit (accelerated by `l3_fast_tools`),
     publishing directly to `cheoso/kraken-replay/parts/<part_id>/`.
  4. Runs global cross-part trade-ID uniqueness audit, updates top-level
     `catalog.json` + `validation-summary.json`, and creates a lightweight Git tag.
  5. Extracts `multiscale-v3` 100ms Parquet features (BTC/USD & ETH/USD) for the
     newly added parts and pushes them to `cheoso/private-kraken-replay/features/multiscale-v3/`.

Usage on Kaggle (Scheduled Notebook via thin GitHub bootstrapper — never needs cell edits):
  ```python
  import json, os, subprocess
  from pathlib import Path

  with open("/kaggle/input/datasets/grant1282/bruit-data/data.json") as f:
      data = json.load(f)
  os.environ["HF_TOKEN"] = data["HF_TOKEN"]

  repo = Path("/kaggle/working/bruit_v2")
  if (repo / ".git").is_dir():
      subprocess.run(["git", "-C", str(repo), "fetch", "origin", "main"], check=True)
      subprocess.run(["git", "-C", str(repo), "checkout", "main"], check=True)
      subprocess.run(["git", "-C", str(repo), "reset", "--hard", "origin/main"], check=True)
  else:
      subprocess.run(["git", "clone", "--depth", "1", "--branch", "main",
                      "https://github.com/grantcanty/bruit_v2.git", str(repo)], check=True)

  subprocess.run(["python3", str(repo / "rust/tools/kaggle_daily_sync.py")], check=True)
  ```
"""
import concurrent.futures
import copy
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
RAW_REPO = "cheoso/kraken_trading"             # Read-only raw captures (runs/)
REPLAY_REPO = "cheoso/kraken-replay"           # Public flat processed .jsonl.zst parts & catalog.json
FEATURES_REPO = "cheoso/private-kraken-replay" # Private feature-engineered Parquet datasets
GITHUB_REPO = "https://github.com/GrantCanty/bruit_v2.git"
TOKEN_FILE = Path("/kaggle/input/datasets/grant1282/bruit-data/data.json")
WORK_ROOT = Path("/kaggle/working/bruit-daily-sync")
SYMBOLS = ("BTC/USD", "ETH/USD")

# Leave the newest 1 completed run as a 6-hour lookahead buffer so every converted
# run already has a fixed `end_ns = next_run.ready_ns` and is NEVER re-converted.
LEAVE_TAIL_BUFFER = True

# Resource / safety budgets
MAX_RUNS_PER_DAY = 8
PUBLICATION_GIB = 60


def utc_stamp() -> str:
    return dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%MZ")


def utc_date() -> str:
    return dt.datetime.now(dt.timezone.utc).strftime("%Y%m%d")


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def fetch_bytes(url: str, timeout: int = 60, headers: dict | None = None) -> bytes:
    req = urllib.request.Request(url, headers=headers or {})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.read()


def ensure_repo_and_rust(work_root: Path) -> tuple[Path, Path, Path, Path, Path]:
    """Use the enclosing repo checkout if present (or clone/pull bruit_v2) and compile release Rust binaries."""
    local_root = Path(__file__).resolve().parents[2] if "__file__" in globals() else None
    if local_root is not None and (local_root / "rust/Cargo.toml").is_file():
        source = local_root
    else:
        source = work_root / "source"
        git_env = {**os.environ, "GIT_TERMINAL_PROMPT": "0"}
        if not source.exists():
            subprocess.run(
                ["git", "clone", "--depth", "1", GITHUB_REPO, str(source)],
                check=True, timeout=120, env=git_env,
            )
        else:
            subprocess.run(
                ["git", "-C", str(source), "pull", "--ff-only"],
                check=True, timeout=120, env=git_env,
            )
    cargo_home = work_root / "cargo-home"
    rustup_home = work_root / "rustup-home"
    os.environ["CARGO_HOME"] = str(cargo_home)
    os.environ["RUSTUP_HOME"] = str(rustup_home)
    os.environ["PATH"] = str(cargo_home / "bin") + ":" + os.environ.get("PATH", "")

    cargo_bin = cargo_home / "bin/cargo"
    if not cargo_bin.exists():
        subprocess.run(
            'curl --proto "=https" --tlsv1.2 -sSf https://sh.rustup.rs | '
            "sh -s -- -y --default-toolchain stable --profile minimal",
            shell=True, check=True, env=os.environ,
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
        source / "rust/target/release/examples/l3_fast_tools",
    )


def load_live_catalog(api) -> tuple[str, dict]:
    """Read top-level `catalog.json` directly from `cheoso/kraken-replay`."""
    head = api.repo_info(REPLAY_REPO, repo_type="dataset").sha
    raw = fetch_bytes(f"https://huggingface.co/datasets/{REPLAY_REPO}/resolve/{head}/catalog.json")
    return head, json.loads(raw)


def list_completed_raw_runs(api, head_rev: str) -> list[str]:
    """Return sorted run IDs in `cheoso/kraken_trading/runs/` that have completed upload."""
    items = list(api.list_repo_tree(RAW_REPO, path_in_repo="runs", repo_type="dataset", revision=head_rev))
    run_ids = sorted(it.path.split("/", 1)[1] for it in items if getattr(it, "path", "").startswith("runs/"))
    completed = []
    for rid in run_ids:
        sub = list(api.list_repo_tree(RAW_REPO, path_in_repo=f"runs/{rid}", repo_type="dataset", revision=head_rev))
        names = {Path(x.path).name for x in sub}
        if "results.json" in names and "upload-manifest.json" in names and "config.toml" in names:
            completed.append(rid)
    return completed


def probe_run_readiness(api, head_rev: str, run_id: str, bruit_bin: Path, cat_out: Path, work_root: Path) -> dict:
    """Download 256 KiB L3 prefix (plain or zstd), verify native CRC readiness, and collect metadata."""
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
        sha_hex = lfs.sha256 if lfs is not None else sha256_bytes(
            fetch_bytes(f"https://huggingface.co/datasets/{RAW_REPO}/resolve/{head_rev}/{f.path}")
        )
        objects[rel] = {"path": f.path, "bytes": int(f.size), "sha256": sha_hex}

    cfg_bytes = fetch_bytes(f"https://huggingface.co/datasets/{RAW_REPO}/resolve/{head_rev}/runs/{run_id}/config.toml")
    cfg_sha = sha256_bytes(cfg_bytes)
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
            "prefix_sha256": sha256_bytes(prefix_data),
            "ready_ns": ready_ns,
            "snapshots": snaps,
        },
        "ownership": {"start_ns": ready_ns, "end_ns": None},
    }


def extract_new_features(
    api, catalog: dict, new_part_indices: list[int], grid_bin: Path, work_root: Path,
) -> None:
    """Extract multiscale-v3 100ms Parquet features for newly added parts into FEATURES_REPO."""
    import numpy as np
    import pandas as pd
    from huggingface_hub import CommitOperationAdd
    from replay_archive_registry import utc
    from replay_checkpoints import resume_location, seed_records
    from replay_hub import needed_files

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
        pid = job["part_id"]
        print(f"Extracting multiscale-v3 features for part {part_idx} ({pid})...", flush=True)
        pcache = work_root / f"feat-cache-{pid}"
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
                pq_out = work_root / f"pq-{slug}-{pid}.parquet"
                df_p.to_parquet(pq_out, index=False, compression="snappy")
                ops.append(CommitOperationAdd(
                    path_in_repo=f"features/multiscale-v3/{slug}/{pid}.parquet",
                    path_or_fileobj=str(pq_out),
                ))
        shutil.rmtree(pcache, ignore_errors=True)

    if ops:
        for sym in SYMBOLS:
            slug = sym.lower().replace("/", "-")
            manifest_entries = []
            prev_end = None
            for idx, j in enumerate(catalog["jobs"], 1):
                own = j["ownership"]
                gap_s = round((own["start_ns"] - prev_end) / 1e9, 3) if prev_end is not None else 0.0
                prev_end = own["end_ns"]
                manifest_entries.append({
                    "part_index": idx,
                    "part_id": j["part_id"],
                    "run": j["run"],
                    "file": f"{j['part_id']}.parquet",
                    "start_ns": own["start_ns"],
                    "end_ns": own["end_ns"],
                    "start_utc": utc(own["start_ns"]),
                    "end_utc": utc(own["end_ns"]) if own["end_ns"] is not None else None,
                    "gap_before_s": gap_s,
                    "unavailable_intervals": j.get("unavailable_intervals", []),
                })
            feat_manifest = {
                "schema": "multiscale-v3",
                "symbol": sym,
                "naming": "<part_id>.parquet",
                "total_parts": len(manifest_entries),
                "parts": manifest_entries,
            }
            ops.append(CommitOperationAdd(
                path_in_repo=f"features/multiscale-v3/{slug}/manifest.json",
                path_or_fileobj=(json.dumps(feat_manifest, indent=2) + "\n").encode(),
            ))
        api.create_commit(
            repo_id=FEATURES_REPO,
            repo_type="dataset",
            operations=ops,
            commit_message=f"Add multiscale-v3 Parquet features for parts {new_part_indices}",
        )


def main() -> None:
    t0 = time.monotonic()
    WORK_ROOT.mkdir(parents=True, exist_ok=True)
    hf_token = os.environ.get("HF_TOKEN") or json.loads(TOKEN_FILE.read_text())["HF_TOKEN"]
    os.environ["HF_TOKEN"] = hf_token

    from huggingface_hub import CommitOperationAdd, CommitOperationDelete, HfApi
    api = HfApi(token=hf_token)

    # 1. Diff completed raw runs against live flat catalog.json in cheoso/kraken-replay
    raw_head = api.repo_info(RAW_REPO, repo_type="dataset").sha
    replay_head, live_cat = load_live_catalog(api)
    converted_runs = {j["run"] for j in live_cat["jobs"]}
    completed_runs = list_completed_raw_runs(api, raw_head)

    candidates = [r for r in completed_runs if r not in converted_runs]
    if LEAVE_TAIL_BUFFER and len(candidates) <= 1:
        print(json.dumps({"status": "up_to_date", "converted": len(converted_runs), "buffer_runs": len(candidates)}))
        return
    if not candidates:
        print(json.dumps({"status": "up_to_date", "converted": len(converted_runs)}))
        return

    to_catalog = candidates[: MAX_RUNS_PER_DAY + (1 if LEAVE_TAIL_BUFFER else 0)]
    runs_to_convert = list(to_catalog[:-1] if LEAVE_TAIL_BUFFER else to_catalog)

    # If the previous tail job had an open-ended ownership (end_ns is None),
    # re-convert it once with its newly fixed end_ns so zero trades overlap with the next run.
    superseded_jobs = []
    if live_cat["jobs"] and live_cat["jobs"][-1]["ownership"]["end_ns"] is None:
        tail_job = live_cat["jobs"][-1]
        superseded_jobs.append(tail_job)
        runs_to_convert = [tail_job["run"]] + runs_to_convert

    print(json.dumps({
        "phase": "diff_complete",
        "already_converted": len(converted_runs),
        "new_completed_runs": len(candidates),
        "runs_to_convert": runs_to_convert,
        "re_capping_tail": [j["run"] for j in superseded_jobs],
    }), flush=True)

    # 2. Build Rust tools (including l3_fast_tools)
    source, bruit_bin, exporter_bin, grid_bin, fast_bin = ensure_repo_and_rust(WORK_ROOT)
    sys.path.insert(0, str(source / "rust/tools"))
    os.environ["BRUIT_FAST_TOOLS"] = str(fast_bin)

    from archive_replay import Budget, Limits, prepare_source, run_job
    from audit_archive_job import audit as audit_job
    from audit_archive_trades import audit as audit_trades
    from replay_archive_registry import create
    from replay_catalog import index_capture
    from replay_dataset import save_manifest
    from replay_release_plan import part_id
    from stitch_l3 import sha256

    # 3. Build local expanded ownership catalog (carrying forward prior sources & configs)
    stamp = utc_stamp()
    cat_out = WORK_ROOT / f"catalog-{stamp}"
    cat_out.mkdir(parents=True, exist_ok=True)
    old_own = copy.deepcopy(live_cat["catalog"])
    old_own["repo"] = RAW_REPO
    old_sources = list(old_own["sources"])
    existing_in_cat = {s["run"] for s in old_sources}
    job_by_run = {j["run"]: j for j in live_cat["jobs"]}

    for src in old_sources:
        j = job_by_run.get(src["run"])
        if j is not None:
            cfg_b = fetch_bytes(f"https://huggingface.co/datasets/{REPLAY_REPO}/resolve/{j['revision']}/{j['prefix']}/config.toml")
        else:
            cfg_b = fetch_bytes(f"https://huggingface.co/datasets/{RAW_REPO}/resolve/{raw_head}/runs/{src['run']}/config.toml")
        dst = cat_out / src["config_path"]
        dst.parent.mkdir(parents=True, exist_ok=True)
        dst.write_bytes(cfg_b)

    new_sources = [probe_run_readiness(api, raw_head, r, bruit_bin, cat_out, WORK_ROOT) for r in to_catalog if r not in existing_in_cat]
    all_sources = list(old_sources)
    if superseded_jobs:
        # Refresh superseded tail source's raw object paths/hashes from raw_head
        # (e.g. if raw/{feed}.jsonl was compressed to raw/{feed}.jsonl.zst in kraken_trading).
        tail_run = superseded_jobs[-1]["run"]
        for i, s in enumerate(all_sources):
            if s["run"] == tail_run:
                refreshed = probe_run_readiness(api, raw_head, tail_run, bruit_bin, cat_out, WORK_ROOT)
                updated_s = dict(s)
                updated_s["objects"] = refreshed["objects"]
                all_sources[i] = updated_s
                break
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

    new_own = dict(old_own)
    new_own["revision"] = raw_head
    new_own["sources"] = all_sources
    new_own_bytes = (json.dumps(new_own, indent=2, sort_keys=True) + "\n").encode()
    cat_path = cat_out / "catalog.json"
    cat_path.write_bytes(new_own_bytes)
    create(new_own_bytes)

    # 4. Convert & publish each new run directly into flat `cheoso/kraken-replay/parts/<part_id>/`
    superseded_ids = {j["id"] for j in superseded_jobs}
    updated_cat = copy.deepcopy(live_cat)
    updated_cat["jobs"] = [j for j in updated_cat["jobs"] if j["id"] not in superseded_ids]
    updated_cat["catalog"] = copy.deepcopy(new_own)
    updated_cat["catalog"]["repo"] = REPLAY_REPO
    updated_cat["catalog_sha256"] = sha256_bytes(new_own_bytes)

    existing_replay_files = set(api.list_repo_files(REPLAY_REPO, repo_type="dataset", revision=replay_head))
    source_by_run = {s["run"]: s for s in all_sources}

    for run_id in runs_to_convert:
        bounds = source_by_run[run_id]["ownership"]
        identity = f'{run_id}:{bounds["start_ns"]}:{bounds["end_ns"] if bounds["end_ns"] is not None else "eof"}'
        pid = part_id({"run": run_id, "id": identity})
        dst_prefix = f"parts/{pid}"

        if f"{dst_prefix}/manifest.json" in existing_replay_files:
            m_bytes = fetch_bytes(f"https://huggingface.co/datasets/{REPLAY_REPO}/resolve/{replay_head}/{dst_prefix}/manifest.json")
            manifest = json.loads(m_bytes)
            m_sha = sha256_bytes(m_bytes)
            part_rev = replay_head
            print(json.dumps({"phase": "part_reused_existing", "part_id": pid, "revision": part_rev}), flush=True)
        else:
            run_work = WORK_ROOT / f"run-{run_id}"
            shutil.rmtree(run_work, ignore_errors=True)
            run_work.mkdir(parents=True)
            budget = Budget(run_work, run_work / "budget.json", Limits(publication_bytes=PUBLICATION_GIB * 1024**3))
            prepare_source(cat_path, run_id, budget)
            job_dir = run_work / "job"
            report = run_job(cat_path, run_id, job_dir, bruit_bin, exporter_bin, budget, compress="zstd")
            dataset = job_dir / report["dataset_path"]
            manifest = json.loads((dataset / "manifest.json").read_text())

            # Enrich trade symbol bounds & run independent exact-wire audit
            orig_tr = manifest["sources"][0]["catalogs"]["trades"]
            manifest["sources"][0]["catalogs"]["trades"] = index_capture(orig_tr["source"], "trades")
            save_manifest(dataset, manifest)
            m_sha = sha256(dataset / "manifest.json")
            report["manifest_sha256"] = m_sha
            ind = audit_job(dataset, guard=budget.check)
            assert ind.get("accepted"), f"Independent audit failed for {run_id}"

            names = ["manifest.json", "config.toml"] + [e["path"] for e in manifest["shards"] + manifest["checkpoints"]]
            names += [f'{s["feed"]}-{i:06d}-replay.json' for i, s in enumerate(manifest["segments"])]
            ops = [
                CommitOperationAdd(path_in_repo=f"{dst_prefix}/{rel}", path_or_fileobj=str(dataset / rel))
                for rel in names
            ]
            res = api.create_commit(
                repo_id=REPLAY_REPO, repo_type="dataset", operations=ops,
                commit_message=f"Add verified .jsonl.zst replay part {pid}",
                num_threads=4,
            )
            part_rev = res.oid
            shutil.rmtree(run_work, ignore_errors=True)
            print(json.dumps({"phase": "part_published", "part_id": pid, "revision": part_rev}), flush=True)

        # Build per-symbol support for catalog entry
        support = {}
        for feed, fcat in manifest["sources"][0]["catalogs"].items():
            for gen in fcat["generations"]:
                for sym, b in (gen.get("symbol_exchange_bounds") or {}).items():
                    lo = max(bounds["start_ns"], b["exchange_min_ns"])
                    hi = b["exchange_max_ns"] + 1
                    if bounds["end_ns"] is not None:
                        hi = min(hi, bounds["end_ns"])
                    if lo < hi:
                        support.setdefault(feed, {}).setdefault(sym, []).append([lo, hi])

        updated_cat["jobs"].append({
            "id": identity,
            "part_id": pid,
            "run": run_id,
            "repo": REPLAY_REPO,
            "prefix": dst_prefix,
            "revision": part_rev,
            "ownership": bounds,
            "manifest_sha256": m_sha,
            "observation_support": support,
            "boundaries": manifest["boundaries"],
            "unavailable_intervals": manifest["unavailable_intervals"],
        })
        updated_cat["jobs"].sort(key=lambda j: j["ownership"]["start_ns"])

    # 5. Global trade uniqueness audit across all jobs in updated catalog
    audit_reg = copy.deepcopy(updated_cat)
    audit_reg["all_owned_intervals_converted"] = True
    audit_dir = WORK_ROOT / f"trade-audit-{stamp}"
    shutil.rmtree(audit_dir, ignore_errors=True)
    audit_dir.mkdir(parents=True)
    audit_limits = Limits(disk_bytes=4 * 1024**3, download_bytes=4 * 1024**3,
                          publication_bytes=16 * 1024**2, reserve_bytes=1024**3, checkpoint_bytes=1024**2)
    audit_res = audit_trades(audit_reg, audit_dir, Budget(audit_dir, audit_dir / "budget.json", audit_limits))
    if not audit_res.get("accepted"):
        raise RuntimeError(f"Global trade audit failed: {audit_res}")
    print(json.dumps({"phase": "trade_audit_passed", "unique_trades": audit_res["trades"]}), flush=True)

    # 6. Publish updated top-level catalog.json + validation-summary.json & tag
    updated_cat["all_owned_intervals_converted"] = not LEAVE_TAIL_BUFFER
    cat_bytes = (json.dumps(updated_cat, indent=2, sort_keys=True) + "\n").encode()
    val_summary = json.loads(fetch_bytes(f"https://huggingface.co/datasets/{REPLAY_REPO}/resolve/{replay_head}/validation-summary.json"))
    val_summary["catalog_sha256"] = sha256_bytes(cat_bytes)
    val_summary["trade_audit_unique_trades"] = audit_res["trades"]
    val_summary["parts"] = len(updated_cat["jobs"])
    val_bytes = (json.dumps(val_summary, indent=2, sort_keys=True) + "\n").encode()

    meta_ops = [
        CommitOperationAdd(path_in_repo="catalog.json", path_or_fileobj=cat_bytes),
        CommitOperationAdd(path_in_repo="validation-summary.json", path_or_fileobj=val_bytes),
    ]
    for old_job in superseded_jobs:
        old_prefix = old_job["prefix"] + "/"
        for p in existing_replay_files:
            if p.startswith(old_prefix):
                meta_ops.append(CommitOperationDelete(path_in_repo=p))

    meta_res = api.create_commit(
        repo_id=REPLAY_REPO,
        repo_type="dataset",
        operations=meta_ops,
        commit_message=f"Update catalog.json with {len(runs_to_convert)} new .jsonl.zst parts ({len(updated_cat['jobs'])} total)",
    )
    tag = f"sync-{utc_date()}"
    try:
        api.create_tag(repo_id=REPLAY_REPO, repo_type="dataset", tag=tag, revision=meta_res.oid)
    except Exception:
        pass

    # 7. Extract multiscale-v3 Parquet features for newly added parts -> cheoso/private-kraken-replay
    new_indices = [i + 1 for i, j in enumerate(updated_cat["jobs"]) if j["run"] in set(runs_to_convert)]
    extract_new_features(api, updated_cat, new_indices, grid_bin, WORK_ROOT)

    print(json.dumps({
        "status": "completed",
        "replay_revision": meta_res.oid,
        "tag": tag,
        "new_parts_converted": new_indices,
        "total_parts": len(updated_cat["jobs"]),
        "elapsed_s": round(time.monotonic() - t0, 1),
    }, indent=2), flush=True)


if __name__ == "__main__":
    main()
