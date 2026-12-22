"""Clickstream lake -> lakehouse: the seam between the two pipelines."""

import json
import sys
from datetime import datetime
from types import SimpleNamespace

import duckdb
import pytest

from clickstream import lambda_handler, simulator
from lakehouse import clickstream_loader as loader
from lakehouse import pipeline


def _raw(event_id, **over):
    return {
        "event_id": event_id,
        "event_type": "click",
        "user_id": "u1",
        "timestamp": "2026-05-01T13:30:00Z",
        "url": "/product",
        "properties": {"ab_bucket": "A"},
        **over,
    }


def _sqs(*events):
    return {"Records": [{"messageId": e["event_id"], "body": json.dumps(e)} for e in events]}


@pytest.fixture
def con():
    c = duckdb.connect(":memory:")
    loader.ensure_raw_table(c)
    return c


@pytest.fixture
def s3(monkeypatch):
    objects = {}
    client = SimpleNamespace(put_object=lambda Bucket, Key, Body: objects.update({Key: Body}))
    monkeypatch.setitem(sys.modules, "boto3", SimpleNamespace(client=lambda name: client))
    return objects


def test_batches_for_same_hour_do_not_overwrite(s3):
    lambda_handler.handler(_sqs(_raw("e1")))
    lambda_handler.handler(_sqs(_raw("e2")))
    lambda_handler.handler(_sqs(_raw("e2")))  # retry of the same batch
    assert len(s3) == 2


def test_lambda_output_loads_and_redelivery_collapses(con, s3, tmp_path):
    lambda_handler.handler(_sqs(_raw("e1"), _raw("e2")))
    lambda_handler.handler(_sqs(_raw("e2"), _raw("e3")))  # e2 redelivered in another batch
    for key, body in s3.items():
        path = tmp_path / key
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(body)

    assert loader.land(con, str(tmp_path)) == 4
    loader.build_curated(con)
    rows = con.execute(
        "SELECT event_id, event_time, properties->>'ab_bucket' FROM fct_clickstream_events ORDER BY 1"
    ).fetchall()
    assert rows == [(e, datetime(2026, 5, 1, 13, 30), "A") for e in ("e1", "e2", "e3")]


def test_reloading_the_lake_is_idempotent(con, tmp_path):
    stats = simulator.run([_raw(f"e{i}") for i in range(500)], workers=4, out_dir=str(tmp_path))
    for _ in range(2):
        assert loader.land(con, str(tmp_path)) == stats["transformed"] == 500
        loader.build_curated(con)
    assert con.execute("SELECT COUNT(*) FROM fct_clickstream_events").fetchone()[0] == 500
    assert con.execute("SELECT COUNT(DISTINCT ingest_seq) FROM raw_clickstream").fetchone()[0] == 1000
    assert loader.duplicate_count(con) == 0
    assert loader.stale_rows(con) == 0


def test_empty_lake_lands_nothing(con, tmp_path):
    assert loader.land(con, str(tmp_path)) == 0


def test_full_pipeline():
    assert pipeline.run(ticks=300, events=1_000, dup_rate=0.1, workers=4) == 0
