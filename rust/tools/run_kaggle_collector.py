#!/usr/bin/env python3
"""End-to-end Kaggle L3 collector runner: build bruit, capture+compress, manifest, upload.

Reads KRAKEN_API_KEY, KRAKEN_API_SECRET, and HF_TOKEN strictly from environment
variables. Never accepts credentials on the command line or writes them to disk.
"""
import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import shutil
import subprocess
import sys
import tomllib
import urllib.request


DEFAULT_REPO = 'cheoso/kraken_trading'
DEFAULT_SYMBOLS = ('BTC/USD', 'ETH/USD')


def repo_rust_root():
    return Path(__file__).resolve().parents[1]


def required_rust_tuple(cargo_toml):
    """Parse `workspace.package.rust-version` from Cargo.toml as a 3-int tuple."""
    data = tomllib.loads(Path(cargo_toml).read_text())
    version_str = data['workspace']['package']['rust-version']
    parts = tuple(int(p) for p in version_str.split('.'))
    return (parts + (0, 0, 0))[:3]


def cargo_is_sufficient(cargo_bin, env, min_tuple):
    if not cargo_bin:
        return False
    try:
        proc = subprocess.run(
            [str(cargo_bin), '--version'],
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
        )
    except (OSError, subprocess.TimeoutExpired):
        return False
    match = re.search(r'cargo (\d+)\.(\d+)\.(\d+)', proc.stdout)
    return proc.returncode == 0 and match is not None and tuple(map(int, match.groups())) >= min_tuple


def ensure_cargo(rust_root, tool_root, env=None):
    """Return `(cargo_path, env)` with a Cargo toolchain >= Cargo.toml rust-version."""
    rust_env = dict(os.environ if env is None else env)
    min_tuple = required_rust_tuple(Path(rust_root) / 'Cargo.toml')
    min_str = '.'.join(map(str, min_tuple))

    candidates = [shutil.which('cargo', path=rust_env.get('PATH'))]
    home_cargo = Path.home() / '.cargo/bin/cargo'
    if home_cargo.is_file():
        candidates.append(str(home_cargo))
    tool_cargo = Path(tool_root) / 'cargo/bin/cargo'
    if tool_cargo.is_file():
        candidates.append(str(tool_cargo))

    for cand in candidates:
        if cargo_is_sufficient(cand, rust_env, min_tuple):
            cand_dir = str(Path(cand).parent)
            if cand_dir not in rust_env.get('PATH', '').split(os.pathsep):
                rust_env['PATH'] = cand_dir + os.pathsep + rust_env.get('PATH', '')
            return cand, rust_env

    tool_root = Path(tool_root)
    tool_root.mkdir(parents=True, exist_ok=True)
    rust_env['CARGO_HOME'] = str(tool_root / 'cargo')
    rust_env['RUSTUP_HOME'] = str(tool_root / 'rustup')
    rust_env['PATH'] = str(tool_root / 'cargo/bin') + os.pathsep + rust_env.get('PATH', '')
    cargo_bin = str(tool_root / 'cargo/bin/cargo')

    if not cargo_is_sufficient(cargo_bin, rust_env, min_tuple):
        installer = tool_root / 'rustup-init.sh'
        print(f'Installing Rust {min_str} into {tool_root}...', flush=True)
        with urllib.request.urlopen('https://sh.rustup.rs', timeout=60) as resp:
            installer.write_bytes(resp.read())
        setup_log = tool_root / 'rustup-setup.log'
        with setup_log.open('w') as log:
            res = subprocess.run(
                [
                    'sh',
                    str(installer),
                    '-y',
                    '--profile',
                    'minimal',
                    '--default-toolchain',
                    min_str,
                    '--no-modify-path',
                ],
                env=rust_env,
                stdout=log,
                stderr=subprocess.STDOUT,
            )
        if res.returncode != 0 or not cargo_is_sufficient(cargo_bin, rust_env, min_tuple):
            raise RuntimeError(f'Rust setup failed; inspect {setup_log}')

    return cargo_bin, rust_env


def build_bruit_binary(rust_root, cargo_bin, rust_env):
    """Build `bruit` in release mode and return the release bin directory."""
    rust_root = Path(rust_root)
    cmd = [
        str(cargo_bin),
        'build',
        '--locked',
        '--release',
        '--manifest-path',
        str(rust_root / 'Cargo.toml'),
        '-p',
        'bruit-client',
        '--bin',
        'bruit',
    ]
    print('Building bruit-client release binary...', flush=True)
    subprocess.run(cmd, env=rust_env, check=True)
    bin_dir = rust_root / 'target/release'
    if not (bin_dir / 'bruit').is_file():
        raise RuntimeError(f'Expected built binary missing at {bin_dir / "bruit"}')
    return bin_dir


def sha256_file(path):
    digest = hashlib.sha256()
    size = 0
    with Path(path).open('rb') as fh:
        while chunk := fh.read(1024 * 1024):
            digest.update(chunk)
            size += len(chunk)
    return size, digest.hexdigest()


def build_upload_manifest(run_dir, run_id, dataset=DEFAULT_REPO):
    """Build `upload-manifest.json` from files currently in `run_dir`."""
    run_dir = Path(run_dir)
    results_path = run_dir / 'results.json'
    results = json.loads(results_path.read_text()) if results_path.is_file() else {}

    files = {}
    for path in sorted(run_dir.rglob('*')):
        if not path.is_file():
            continue
        rel = path.relative_to(run_dir).as_posix()
        if rel == 'upload-manifest.json' or rel.endswith('.partial') or rel.endswith('.tmp'):
            continue
        size, sha_hex = sha256_file(path)
        files[rel] = {'bytes': size, 'sha256': sha_hex}

    manifest = {
        'schema_version': 1,
        'run_id': run_id,
        'created_utc': datetime.now(timezone.utc).isoformat(),
        'dataset': dataset,
        'capture_status': results.get('status', 'unknown'),
        'accepted': bool(results.get('accepted', False)),
        'integrity_accepted': bool(results.get('integrity_accepted', False)),
        'freshness_accepted': bool(results.get('freshness_accepted', False)),
        'seconds_requested': results.get('seconds_requested'),
        'limits': results.get('limits'),
        'files': files,
        'note': 'Original session boundaries retained; no cross-session deduplication.',
    }
    if 'raw_compression' in results:
        manifest['raw_compression'] = results['raw_compression']
    return manifest


def upload_run(run_dir, run_id, repo_id=DEFAULT_REPO, api=None):
    """Write `upload-manifest.json` and atomically upload `run_dir` to `runs/<run_id>`."""
    run_dir = Path(run_dir)
    manifest = build_upload_manifest(run_dir, run_id, dataset=repo_id)
    (run_dir / 'upload-manifest.json').write_text(json.dumps(manifest, indent=2) + '\n')

    allow_patterns = sorted(list(manifest['files'].keys()) + ['upload-manifest.json'])
    if api is None:
        from huggingface_hub import HfApi

        token = os.environ.get('HF_TOKEN')
        if not token:
            raise RuntimeError('HF_TOKEN must be set in the environment to upload')
        api = HfApi(token=token)

    prefix = f'runs/{run_id}'
    result = api.upload_folder(
        repo_id=repo_id,
        repo_type='dataset',
        folder_path=str(run_dir),
        path_in_repo=prefix,
        allow_patterns=allow_patterns,
        commit_message=f'Upload L3 capture {run_id}',
    )
    return {
        'repo_id': repo_id,
        'path_in_repo': prefix,
        'revision': getattr(result, 'oid', None),
        'files': len(allow_patterns),
    }


def make_run_id(now=None):
    ts = (now or datetime.now(timezone.utc)).strftime('%Y%m%dT%H%M%SZ')
    return f'{ts}-{secrets.token_hex(4)}'


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output-root', type=Path, default=Path('/kaggle/working/market-data'))
    parser.add_argument('--storage-root', type=Path, default=Path('/kaggle/working'))
    parser.add_argument('--tool-root', type=Path, default=Path('/kaggle/working/bruit-rust-toolchain'))
    parser.add_argument('--run-id', default=None)
    parser.add_argument('--seconds', type=int, default=25200)
    parser.add_argument('--depth', type=int, choices=[10, 100, 1000], default=100)
    parser.add_argument('--symbols', nargs='+', default=list(DEFAULT_SYMBOLS))
    parser.add_argument('--max-capture-mib', type=int, default=0)
    parser.add_argument('--max-total-disk-mib', type=int, default=20480)
    parser.add_argument('--disk-headroom-mib', type=int, default=512)
    parser.add_argument('--max-rss-mib', type=int, default=512)
    parser.add_argument('--max-log-mib', type=int, default=64)
    parser.add_argument('--application-ping-interval-ms', type=int, default=0)
    parser.add_argument('--observe-egress', action='store_true')
    parser.add_argument('--repo-id', default=DEFAULT_REPO)
    parser.add_argument('--skip-build', action='store_true')
    parser.add_argument('--skip-upload', action='store_true')
    args = parser.parse_args(argv)

    if not os.environ.get('KRAKEN_API_KEY') or not os.environ.get('KRAKEN_API_SECRET'):
        parser.error('KRAKEN_API_KEY and KRAKEN_API_SECRET must be set in the environment')
    if not args.skip_upload and not os.environ.get('HF_TOKEN'):
        parser.error('HF_TOKEN must be set in the environment unless --skip-upload is used')

    rust_root = repo_rust_root()
    if args.skip_build:
        bin_dir = rust_root / 'target/release'
    else:
        cargo_bin, rust_env = ensure_cargo(rust_root, args.tool_root)
        bin_dir = build_bruit_binary(rust_root, cargo_bin, rust_env)

    run_id = args.run_id or make_run_id()
    args.output_root.mkdir(parents=True, exist_ok=True)
    run_dir = args.output_root / run_id

    capture_cmd = [
        sys.executable,
        str(Path(__file__).resolve().with_name('capture_l3.py')),
        '--output', str(run_dir),
        '--seconds', str(args.seconds),
        '--depth', str(args.depth),
        '--symbols', *args.symbols,
        '--bin-dir', str(bin_dir),
        '--max-capture-mib', str(args.max_capture_mib),
        '--max-total-disk-mib', str(args.max_total_disk_mib),
        '--storage-root', str(args.storage_root),
        '--disk-headroom-mib', str(args.disk_headroom_mib),
        '--max-rss-mib', str(args.max_rss_mib),
        '--max-log-mib', str(args.max_log_mib),
        '--application-ping-interval-ms', str(args.application_ping_interval_ms),
        '--compress', 'zstd',
    ]
    if args.observe_egress:
        capture_cmd.append('--observe-egress')

    print('Starting capture:', run_id, flush=True)
    capture_proc = subprocess.run(capture_cmd)

    if not args.skip_upload and run_dir.is_dir() and (run_dir / 'results.json').is_file():
        upload_info = upload_run(run_dir, run_id, repo_id=args.repo_id)
        print('Uploaded:', json.dumps(upload_info), flush=True)

    return capture_proc.returncode


if __name__ == '__main__':
    raise SystemExit(main())
