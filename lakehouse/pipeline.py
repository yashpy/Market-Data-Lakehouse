"""Run both pipelines end to end into one DuckDB lakehouse.

    market ticks -> raw_ticks -------------------------> fct_latest_price
    clickstream  -> partitioned lake -> raw_clickstream -> fct_clickstream_events
"""

from __future__ import annotations

import argparse
import random
import tempfile

import duckdb

from clickstream import simulator

from . import clickstream_loader, consumer, producer, transform


def run(ticks: int, events: int, dup_rate: float, workers: int, db: str = ":memory:") -> int:
    con = duckdb.connect(db)

    consumer.ensure_raw_table(con)
    consumer.land(con, producer.stream(producer.generate(ticks, dup_rate=dup_rate)))
    transform.build_curated(con)

    print("-- clickstream ETL --")
    stream = simulator.generate_events(events, spike=10)
    # SQS is at-least-once: redeliver a slice of the events.
    stream += random.sample(stream, int(len(stream) * dup_rate))
    clickstream_loader.ensure_raw_table(con)
    with tempfile.TemporaryDirectory() as lake:
        stats = simulator.run(stream, workers, lake)
        landed = clickstream_loader.land(con, lake)
    clickstream_loader.build_curated(con)

    print("\n-- lakehouse --")
    ok = stats["dropped"] == 0 and landed == stats["transformed"]
    for raw, fact, dups, stale in (
        ("raw_ticks", "fct_latest_price", transform.duplicate_count(con), transform.stale_rows(con)),
        (
            clickstream_loader.RAW,
            clickstream_loader.CURATED,
            clickstream_loader.duplicate_count(con),
            clickstream_loader.stale_rows(con),
        ),
    ):
        n_raw = con.execute(f"SELECT COUNT(*) FROM {raw}").fetchone()[0]
        n_fact = con.execute(f"SELECT COUNT(*) FROM {fact}").fetchone()[0]
        print(f"{fact:<23}: {n_raw} raw -> {n_fact} curated, {dups} duplicate, {stale} stale")
        ok = ok and dups == 0 and stale == 0

    con.close()
    print("OK" if ok else "FAIL")
    return 0 if ok else 1


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description="Run ticks and clickstream into one local lakehouse.")
    p.add_argument("--ticks", type=int, default=5_000)
    p.add_argument("--events", type=int, default=20_000)
    p.add_argument("--dup-rate", type=float, default=0.05)
    p.add_argument("--workers", type=int, default=8)
    p.add_argument("--db", default=":memory:", help="DuckDB file to write (default: in memory)")
    args = p.parse_args(argv)
    return run(args.ticks, args.events, args.dup_rate, args.workers, args.db)


if __name__ == "__main__":
    raise SystemExit(main())
