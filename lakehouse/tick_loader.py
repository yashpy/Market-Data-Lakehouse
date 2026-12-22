"""Load the files landed by the Go Kafka consumer into ``raw_ticks``.

Each file is loaded once, tracked in ``loaded_files``, the way Snowflake COPY INTO tracks
its stage. ``ingest_seq`` is the Kafka offset, so a batch replayed after a crash carries the
same sequence numbers and collapses in the curated table.
"""

from __future__ import annotations

from pathlib import Path

from . import consumer


def land(con, landing_dir: str) -> int:
    """Append every new landing file to raw_ticks; return the number of rows landed."""
    consumer.ensure_raw_table(con)
    con.execute("CREATE TABLE IF NOT EXISTS loaded_files (path VARCHAR PRIMARY KEY)")
    done = {r[0] for r in con.execute("SELECT path FROM loaded_files").fetchall()}
    files = [str(p.resolve()) for p in sorted(Path(landing_dir).glob("*.jsonl"))]
    files = [f for f in files if f not in done]
    if not files:
        return 0
    con.execute("BEGIN")
    try:
        rows = con.execute(
            """
            INSERT INTO raw_ticks (symbol, event_time, price, ingest_seq)
            SELECT symbol,
                   CAST(CAST(event_time AS TIMESTAMPTZ) AT TIME ZONE 'UTC' AS TIMESTAMP),
                   price, ingest_seq
            FROM read_json(
                ?, format = 'newline_delimited',
                columns = {symbol: 'VARCHAR', event_time: 'VARCHAR', price: 'DOUBLE', ingest_seq: 'BIGINT'}
            )
            """,
            [files],
        ).fetchone()[0]
        con.executemany("INSERT INTO loaded_files VALUES (?)", [(f,) for f in files])
        con.execute("COMMIT")
    except Exception:
        con.execute("ROLLBACK")
        raise
    return rows
