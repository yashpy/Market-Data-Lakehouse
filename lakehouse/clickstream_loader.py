"""Land the clickstream lake (partitioned JSON lines) into the raw table.

The bridge between the two pipelines: ``clickstream`` writes validated events to a
partitioned lake, and this module loads them next to the market ticks so they go through
the same incremental dedup. In production this step is a warehouse load from S3.

Landing is append-only. SQS is at-least-once, so duplicates are expected here and are
resolved downstream on ``event_id``.
"""

from __future__ import annotations

from pathlib import Path

from . import transform

RAW = "raw_clickstream"
CURATED = "fct_clickstream_events"
KEYS = ("event_id",)
COLUMNS = ("event_id", "event_type", "user_id", "event_time", "url", "properties", "ingest_seq")


def ensure_raw_table(con) -> None:
    con.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {RAW} (
            event_id    VARCHAR,
            event_type  VARCHAR,
            user_id     VARCHAR,
            event_time  TIMESTAMP,
            url         VARCHAR,
            properties  JSON,
            ingest_seq  BIGINT,
            arrived_at  TIMESTAMP DEFAULT now()
        )
        """
    )


def land(con, lake_dir: str) -> int:
    """Append every event in the lake to the raw table; return the number of rows landed."""
    files = sorted(str(p) for p in Path(lake_dir).rglob("*.jsonl"))
    if not files:
        return 0
    before = con.execute(f"SELECT COUNT(*) FROM {RAW}").fetchone()[0]
    con.execute(
        f"""
        INSERT INTO {RAW} (event_id, event_type, user_id, event_time, url, properties, ingest_seq)
        SELECT
            event_id, event_type, user_id,
            CAST(CAST(event_timestamp AS TIMESTAMPTZ) AT TIME ZONE 'UTC' AS TIMESTAMP),
            url, properties,
            (SELECT COALESCE(MAX(ingest_seq), -1) FROM {RAW}) + ROW_NUMBER() OVER ()
        FROM read_json(
            ?,
            format = 'newline_delimited',
            hive_partitioning = false,
            columns = {{
                event_id: 'VARCHAR', event_type: 'VARCHAR', user_id: 'VARCHAR',
                event_timestamp: 'VARCHAR', url: 'VARCHAR', properties: 'JSON'
            }}
        )
        """,
        [files],
    )
    return con.execute(f"SELECT COUNT(*) FROM {RAW}").fetchone()[0] - before


def build_curated(con) -> None:
    transform.build_curated(con, CURATED, RAW, KEYS, COLUMNS)


def duplicate_count(con) -> int:
    return transform.duplicate_count(con, CURATED, KEYS)


def stale_rows(con) -> int:
    return transform.stale_rows(con, CURATED, RAW, KEYS)
