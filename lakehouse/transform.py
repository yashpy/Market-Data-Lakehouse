"""The incremental upsert — the heart of the correctness guarantee.

For each business key (``(symbol, event_time)`` for ticks, ``event_id`` for clickstream)
we keep exactly one row: the one with the highest ``ingest_seq`` (the most recently *arrived* version). This makes the model:

  * idempotent  — re-running or re-delivering never creates duplicates, and
  * late-safe    — an out-of-order event cannot overwrite a newer one, because ordering is
                   decided by arrival sequence, not by arrival time.

The SQL below is the DuckDB form of the dbt incremental MERGE in ``dbt/models``.
"""

from __future__ import annotations

from typing import Sequence

TICK_KEYS = ("symbol", "event_time")
TICK_COLUMNS = ("symbol", "event_time", "price", "ingest_seq")


def build_curated(
    con,
    target: str = "fct_latest_price",
    source: str = "raw_ticks",
    keys: Sequence[str] = TICK_KEYS,
    columns: Sequence[str] = TICK_COLUMNS,
) -> None:
    cols, key_cols = ", ".join(columns), ", ".join(keys)
    con.execute(
        f"""
        CREATE OR REPLACE TABLE {target} AS
        SELECT {cols}
        FROM (
            SELECT
                {cols},
                ROW_NUMBER() OVER (
                    PARTITION BY {key_cols}
                    ORDER BY ingest_seq DESC
                ) AS rn
            FROM {source}
        )
        WHERE rn = 1
        """
    )


def duplicate_count(
    con, target: str = "fct_latest_price", keys: Sequence[str] = TICK_KEYS
) -> int:
    return con.execute(
        f"""
        SELECT COALESCE(SUM(c - 1), 0) FROM (
            SELECT COUNT(*) AS c FROM {target} GROUP BY {", ".join(keys)} HAVING COUNT(*) > 1
        )
        """
    ).fetchone()[0]


def stale_rows(
    con,
    target: str = "fct_latest_price",
    source: str = "raw_ticks",
    keys: Sequence[str] = TICK_KEYS,
) -> int:
    """Rows in curated whose ingest_seq is NOT the max for their key -> should be 0."""
    key_cols = ", ".join(keys)
    return con.execute(
        f"""
        SELECT COUNT(*)
        FROM {target} t
        JOIN (
            SELECT {key_cols}, MAX(ingest_seq) AS max_seq
            FROM {source} GROUP BY {key_cols}
        ) m USING ({key_cols})
        WHERE t.ingest_seq <> m.max_seq
        """
    ).fetchone()[0]
