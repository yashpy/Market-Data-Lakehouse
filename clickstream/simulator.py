"""Run the entire pipeline locally, with no AWS.

Generates a spiky clickstream, fans it out across a thread pool (standing in for
Lambda's horizontal scale-out), runs the *real* transform code, writes a partitioned
local "lake", and reports throughput, drops, and DLQ count — so the "no dropped events at
peak" property is reproducible on a laptop.
"""

from __future__ import annotations

import argparse
import json
import os
import queue
import random
import threading
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List

from lakehouse.symbols import SECTORS

from .partitioning import partition_key
from .transform import ValidationError, transform

EVENT_TYPES = ["page_view", "click", "add_to_cart", "purchase", "search"]


def home_sector(user_id: str) -> str:
    """The sector a simulated user mostly browses: planted signal for recommendations."""
    names = sorted(SECTORS)
    return names[int(user_id.split("-")[1]) % len(names)]


def _pick_symbol(user_id: str) -> str:
    sector = home_sector(user_id) if random.random() < 0.8 else random.choice(sorted(SECTORS))
    return random.choice(SECTORS[sector])


def generate_events(n: int, spike: int, malformed_rate: float = 0.00026) -> List[Dict[str, Any]]:
    """Produce n events over a window, concentrating `spike`x volume into a burst.

    A small fraction are intentionally malformed to exercise the DLQ path.
    """
    base = datetime.now(timezone.utc) - timedelta(hours=1)
    events: List[Dict[str, Any]] = []
    for i in range(n):
        # Concentrate a burst in the middle 10% of the window to simulate a spike.
        in_spike = 0.45 <= (i / n) <= 0.55
        offset = random.random() * (3600 if not in_spike else 360 / max(spike, 1))
        ts = base + timedelta(seconds=offset)

        if random.random() < malformed_rate:
            events.append({"event_id": f"evt-{i}", "event_type": "corrupt!!", "timestamp": ts.isoformat()})
            continue

        user_id = f"u-{random.randint(1, 5000)}"
        events.append(
            {
                "event_id": f"evt-{i}",
                "event_type": random.choice(EVENT_TYPES),
                "user_id": user_id,
                "timestamp": ts.timestamp(),
                "url": random.choice(["/", "/product", "/cart", "/search", "/checkout"]),
                "properties": {"ab_bucket": random.choice(["A", "B"]), "symbol": _pick_symbol(user_id)},
            }
        )
    return events


def run(events: List[Dict[str, Any]], workers: int, out_dir: str) -> Dict[str, int]:
    work: "queue.Queue[Dict[str, Any]]" = queue.Queue()
    for e in events:
        work.put(e)

    lock = threading.Lock()
    stats = {"transformed": 0, "quarantined": 0, "dropped": 0}
    partitions = set()
    os.makedirs(out_dir, exist_ok=True)

    def worker() -> None:
        while True:
            try:
                raw = work.get_nowait()
            except queue.Empty:
                return
            try:
                clean = transform(raw)
                pk = partition_key(clean)
                pdir = os.path.join(out_dir, pk)
                os.makedirs(pdir, exist_ok=True)
                with lock:
                    with open(os.path.join(pdir, f"part-{threading.get_ident()}.jsonl"), "a") as fh:
                        fh.write(json.dumps(clean.to_record()) + "\n")
                    stats["transformed"] += 1
                    partitions.add(pk)
            except ValidationError:
                # Captured by the DLQ — explicitly NOT dropped.
                with lock:
                    stats["quarantined"] += 1
            finally:
                work.task_done()

    start = time.time()
    threads = [threading.Thread(target=worker) for _ in range(workers)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    elapsed = max(time.time() - start, 1e-6)

    ingested = len(events)
    accounted = stats["transformed"] + stats["quarantined"]
    stats["dropped"] = ingested - accounted  # must be 0

    print(f"ingested      : {ingested}")
    print(f"transformed   : {stats['transformed']}")
    print(f"quarantined   : {stats['quarantined']}   (sent to DLQ, replayable — NOT dropped)")
    print(f"dropped       : {stats['dropped']}")
    print(f"partitions    : {len(partitions)}   (event_date / event_hour)")
    print(f"throughput    : ~{int(ingested / elapsed):,} events/s across {workers} workers")
    return stats


def main(argv: List[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="Local clickstream ETL simulator (no AWS).")
    p.add_argument("--events", type=int, default=50_000)
    p.add_argument("--spike", type=int, default=10)
    p.add_argument("--workers", type=int, default=8)
    p.add_argument("--out", default="./.lake")
    args = p.parse_args(argv)

    events = generate_events(args.events, args.spike)
    stats = run(events, args.workers, args.out)
    # Non-zero exit if any event was actually dropped (the property we guarantee).
    return 1 if stats["dropped"] != 0 else 0


if __name__ == "__main__":
    raise SystemExit(main())
