"""Build the lakehouse from landed ticks plus clickstream, then publish the read model.

    Kafka -> Go consumer -> landing files -> raw_ticks -------> fct_latest_price
    clickstream lake ---------------------> raw_clickstream --> fct_clickstream_events
                                                                      |
                              Redis <- recommendations <--------------+
"""

from __future__ import annotations

import argparse
import json
import tempfile

import duckdb

from clickstream import simulator

from . import clickstream_loader, recommend, tick_loader, transform

TTL_SECONDS = 24 * 3600


def publish(con, client, ttl: int = TTL_SECONDS) -> int:
    """Write recommendations to Redis; return the number of users. Keys expire after ttl."""
    users = con.execute(
        f"""
        SELECT user_id, list({{'symbol': symbol, 'score': round(score, 4)}} ORDER BY rank)
        FROM {recommend.TARGET} GROUP BY user_id
        """
    ).fetchall()
    popular = con.execute(f"SELECT symbol, round(score, 4) FROM {recommend.POPULAR} ORDER BY score DESC").fetchall()
    pipe = client.pipeline(transaction=False)
    pipe.set("recs:popular", json.dumps([{"symbol": s, "score": x} for s, x in popular]))
    for user_id, recs in users:
        pipe.set(f"recs:user:{user_id}", json.dumps(recs), ex=ttl)
    pipe.execute()
    return len(users)


def main(argv=None) -> int:
    import redis  # optional dependency: pip install -e ".[serving]"

    p = argparse.ArgumentParser(description="Build the lakehouse and publish the read model.")
    p.add_argument("--landing", default=".landing/ticks", help="files written by the Go consumer")
    p.add_argument("--events", type=int, default=20_000, help="clickstream events to simulate")
    p.add_argument("--redis", default="redis://localhost:6379")
    p.add_argument("--db", default=":memory:")
    p.add_argument("--expect-ticks", type=int, help="fail unless exactly this many ticks are curated")
    args = p.parse_args(argv)

    con = duckdb.connect(args.db)
    landed = tick_loader.land(con, args.landing)
    transform.build_curated(con)
    curated = con.execute("SELECT COUNT(*) FROM fct_latest_price").fetchone()[0]
    dups, stale = transform.duplicate_count(con), transform.stale_rows(con)

    clickstream_loader.ensure_raw_table(con)
    with tempfile.TemporaryDirectory() as lake:
        simulator.run(simulator.generate_events(args.events, spike=10), 8, lake)
        clickstream_loader.land(con, lake)
    clickstream_loader.build_curated(con)
    recommend.build(con)
    users = publish(con, redis.Redis.from_url(args.redis))

    print(f"ticks: {landed} landed -> {curated} curated, {dups} duplicate, {stale} stale")
    print(f"recommendations published for {users} users")
    ok = dups == 0 and stale == 0 and args.expect_ticks in (None, curated)
    if not ok:
        print(f"FAIL (expected {args.expect_ticks} curated ticks)")
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
