#!/usr/bin/env python3
"""Export and instrument the original Go collector without changing its checkout.
Requires Python 3.12+, git and Go. Only module files and bruit/ are exported;
.env files, credentials, the old Rust copy and Git history are not copied.
"""
import argparse
import hashlib
import io
import json
from pathlib import Path
import shutil
import subprocess
import tarfile


def replace_once(text, old, new):
    if text.count(old) != 1:
        raise RuntimeError(f"Go source changed; expected one instrumentation site: {old!r}")
    return text.replace(old, new, 1)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--go-repo", required=True, type=Path)
    parser.add_argument("--revision", default="HEAD")
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    revision = subprocess.check_output(
        ["git", "-C", str(args.go_repo), "rev-parse", "--verify", "--end-of-options", args.revision + "^{commit}"], text=True
    ).strip()
    archive = subprocess.check_output(
        ["git", "-C", str(args.go_repo), "archive", revision, "bruit", "go.mod", "go.sum"]
    )
    output = args.output.resolve()
    output.mkdir()  # Refuse to overwrite any existing checkout/evidence.
    with tarfile.open(fileobj=io.BytesIO(archive)) as source:
        source.extractall(output, filter="data")
    payload = output / "bruit/clients/kraken/types/order_book_v2.go"
    text = replace_once(payload.read_text(), "type BookRespV2SnapshotJSON struct {", 'type BookRespV2SnapshotJSON struct {\n    ComparisonReceivedAt time.Time `json:"-"`')
    payload.write_text(text)
    decoder = output / "bruit/clients/kraken/web_socket_client/web_sockets.go"
    text = replace_once(decoder.read_text(), "type WebSocketClient struct {", "type WebSocketClient struct {\n    ComparisonReceivedAt time.Time")
    text = replace_once(text, "Bookch <- bookCopy", "bookCopy.ComparisonReceivedAt = client.ComparisonReceivedAt\n                Bookch <- bookCopy")
    text = replace_once(text, "Bookch <- *book.Book", "snapshotCopy := *book.Book\n                snapshotCopy.ComparisonReceivedAt = client.ComparisonReceivedAt\n                Bookch <- snapshotCopy")
    decoder.write_text(text)
    command = output / "cmd/compare"
    command.mkdir(parents=True)
    shutil.copyfile(Path(__file__).with_name("go_latency_compare.go"), command / "main.go")
    subprocess.run(["gofmt", "-w", str(payload), str(decoder), str(command / "main.go")], check=True)
    subprocess.run(["go", "build", "-o", str(output / "compare"), "./cmd/compare"], cwd=output, check=True)
    metadata = {"go_source_commit": revision, "source_archive_sha256": hashlib.sha256(archive).hexdigest(), "instrumentation": "timestamp propagation only; original book algorithms/full-tree copies/channel retained", "depth": 10}
    (output / "comparison-source.json").write_text(json.dumps(metadata, indent=2) + "\n")
    print(output / "compare")


if __name__ == "__main__":
    main()
