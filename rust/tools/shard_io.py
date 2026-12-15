"""Transparent `.jsonl` and `.jsonl.zst` shard I/O for replay datasets.

Supports Python 3.14+ stdlib `compression.zstd` and the `zstandard` package
(preinstalled on Kaggle Python 3.13) with zero external CLI dependencies.
"""
from contextlib import contextmanager
import hashlib
import io
import os
from pathlib import Path

try:
    from compression import zstd as _stdlib_zstd
except ImportError:
    _stdlib_zstd = None

try:
    import zstandard as _zstandard
except ImportError:
    _zstandard = None


def uncompressed_bytes(entry):
    """Return uncompressed byte length of a shard entry (backward-compatible)."""
    return entry.get('uncompressed_bytes', entry['bytes'])


def is_zstd_path(path):
    return str(path).endswith('.zst')


def find_fast_tools():
    """Return path to compiled Rust `l3_fast_tools` binary if available, else None."""
    override = os.environ.get('BRUIT_FAST_TOOLS')
    if override == '0' or override == 'disabled':
        return None
    candidates = []
    if override:
        candidates.append(Path(override))
    candidates.append(Path(__file__).resolve().parents[1] / 'target/release/examples/l3_fast_tools')
    for path in candidates:
        if path.is_file() and os.access(path, os.X_OK):
            return path
    return None


def raw_feed_path(run_dir, feed):
    """Locate `raw/{feed}.jsonl` or `raw/{feed}.jsonl.zst` inside a run directory."""
    run_dir = Path(run_dir)
    plain = run_dir / f'raw/{feed}.jsonl'
    comp = run_dir / f'raw/{feed}.jsonl.zst'
    if plain.exists() and comp.exists():
        raise ValueError(f'Ambiguous raw capture for {feed}: both .jsonl and .jsonl.zst exist')
    if comp.exists():
        return comp
    return plain


def decompress_prefix_zstd(data, max_bytes=2 * 1024 * 1024):
    """Decompress a truncated leading byte prefix of a `.zst` stream (for range probes)."""
    if _stdlib_zstd is not None:
        return _stdlib_zstd.ZstdDecompressor().decompress(data, max_length=max_bytes)
    if _zstandard is not None:
        out = _zstandard.ZstdDecompressor().decompressobj().decompress(data)
        return out[:max_bytes]
    raise RuntimeError('Zstd decompression requires Python 3.14+ compression.zstd or zstandard package')


def compress_file_zstd(src, dst, level=3):
    """Compress `src` to `dst` using Zstd and return `(compressed_bytes, sha256_hex)`."""
    src, dst = Path(src), Path(dst)
    tmp = dst.with_suffix(dst.suffix + '.partial')
    digest = hashlib.sha256()
    size = 0
    if _stdlib_zstd is not None:
        with src.open('rb') as fin, _stdlib_zstd.open(tmp, 'wb', level=level) as fout:
            while chunk := fin.read(1024 * 1024):
                fout.write(chunk)
    elif _zstandard is not None:
        cctx = _zstandard.ZstdCompressor(level=level)
        with src.open('rb') as fin, tmp.open('wb') as fout:
            cctx.copy_stream(fin, fout)
    else:
        raise RuntimeError('Zstd compression requires Python 3.14+ compression.zstd or zstandard package')

    with tmp.open('rb') as check:
        while chunk := check.read(1024 * 1024):
            digest.update(chunk)
            size += len(chunk)
    tmp.replace(dst)
    return size, digest.hexdigest()


@contextmanager
def open_shard(path, start_byte=0):
    """Open a `.jsonl` or `.jsonl.zst` shard as a binary buffered reader.

    `start_byte` is an uncompressed byte offset into the JSONL stream.
    """
    path = Path(path)
    if not is_zstd_path(path):
        with path.open('rb') as fh:
            if start_byte:
                fh.seek(start_byte)
            yield fh
        return

    if _stdlib_zstd is not None:
        with _stdlib_zstd.open(path, 'rb') as zf:
            if start_byte:
                _skip_exact(zf, start_byte)
            yield zf
    elif _zstandard is not None:
        dctx = _zstandard.ZstdDecompressor()
        with path.open('rb') as raw:
            with dctx.stream_reader(raw, read_across_frames=True) as reader:
                buf = io.BufferedReader(reader, buffer_size=256 * 1024)
                if start_byte:
                    _skip_exact(buf, start_byte)
                yield buf
    else:
        raise RuntimeError('Zstd decompression requires Python 3.14+ compression.zstd or zstandard package')


def _skip_exact(reader, n):
    rem = n
    while rem > 0:
        chunk = reader.read(min(rem, 1024 * 1024))
        if not chunk:
            raise ValueError('Unexpected EOF while seeking uncompressed offset in zstd shard')
        rem -= len(chunk)
