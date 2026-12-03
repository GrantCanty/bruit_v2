"""Deterministic synthetic Kraken-shaped fixtures; independent CRC32 oracle.
Run from any directory with Python 3; no credentials or network required.
"""
import json
from pathlib import Path
from decimal import Decimal
from zlib import crc32

DEST = Path(__file__).resolve().parent.parent / "fixtures"
DEST.mkdir(exist_ok=True)


def checksum(bids, asks):
    fields = (
        value.replace(".", "").lstrip("0")
        for side in (asks[:10], bids[:10])
        for level in side
        for value in (level["price"], level["qty"])
    )
    return crc32("".join(fields).encode())


def message(kind, bids, asks, changed_bids=None, changed_asks=None):
    return {"channel": "book", "type": kind, "data": [{
        "symbol": "TEST/USD",
        "bids": bids if changed_bids is None else changed_bids,
        "asks": asks if changed_asks is None else changed_asks,
        "checksum": checksum(bids, asks),
    }]}


def write(name, data):
    DEST.joinpath(name).write_text(json.dumps(data, separators=(",", ":")) + "\n")


bids = [{"price": f"{x}.0", "qty": "1.00000000"} for x in range(100, 90, -1)]
asks = [{"price": f"{x}.0", "qty": "1.00000000"} for x in range(101, 111)]
write("snapshot.json", message("snapshot", bids, asks))
for name, quantity in (("update_a", "2.00000000"), ("update_b", "1.00000000")):
    bids[0]["qty"] = quantity
    write(name + ".json", message("update", bids, asks, [bids[0]], []))

# A causal demo: bid imbalance -> buy next event; ask imbalance -> sell next event.
# Full replacement snapshots avoid obsolete levels when moving synthetic prices.
records = [{"kind": "connected", "generation": 1, "received_ms": 1000}]
for i, (bid, ask, bid_qty, ask_qty) in enumerate([
    ("100.0", "101.0", "9.0", "1.0"),
    ("99.9", "100.9", "9.0", "1.0"),
    ("99.9", "100.9", "1.0", "9.0"),
    ("100.0", "101.0", "1.0", "9.0"),
]):
    bids = [{"price": str(Decimal(bid) - n), "qty": bid_qty} for n in range(10)]
    asks = [{"price": str(Decimal(ask) + n), "qty": ask_qty} for n in range(10)]
    records.append({"kind": "message", "generation": 1, "received_ms": 1000 + i * 20,
                    "message": message("snapshot", bids, asks)})
DEST.joinpath("demo.jsonl").write_text("".join(json.dumps(r, separators=(",", ":")) + "\n" for r in records))
