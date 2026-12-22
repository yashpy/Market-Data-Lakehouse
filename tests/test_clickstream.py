import json
from datetime import datetime, timezone

import pytest

from clickstream.lambda_handler import handler
from clickstream.partitioning import group_by_partition, partition_key
from clickstream.transform import ValidationError, transform


def _raw(**over):
    base = {
        "event_id": "e1",
        "event_type": "click",
        "user_id": "u1",
        "timestamp": "2026-05-01T13:30:00Z",
        "url": "/product",
        "properties": {"ab_bucket": "A"},
    }
    base.update(over)
    return base


def test_transform_happy_path():
    ev = transform(_raw())
    rec = ev.to_record()
    assert rec["event_type"] == "click"
    assert rec["event_date"] == "2026-05-01"
    assert rec["event_hour"] == "13"


def test_transform_rejects_missing_field():
    with pytest.raises(ValidationError):
        transform(_raw(user_id=None))


def test_transform_rejects_unknown_type():
    with pytest.raises(ValidationError):
        transform(_raw(event_type="corrupt!!"))


@pytest.mark.parametrize(
    "bad", [{"timestamp": "garbage"}, {"timestamp": 1e20}, {"timestamp": [1]}, {"properties": "x"}]
)
def test_transform_rejects_malformed_values(bad):
    with pytest.raises(ValidationError):
        transform(_raw(**bad))


def test_transform_accepts_null_properties():
    assert transform(_raw(properties=None)).properties == {}


def test_transform_parses_epoch_and_iso():
    assert transform(_raw(timestamp=1746106200)).ts.tzinfo is timezone.utc
    assert transform(_raw(timestamp="2026-05-01T13:30:00Z")).ts.year == 2026


def test_partition_key_layout():
    ev = transform(_raw())
    assert partition_key(ev) == "clickstream/event_date=2026-05-01/event_hour=13"


def test_group_by_partition_batches():
    a = transform(_raw(timestamp="2026-05-01T13:00:00Z"))
    b = transform(_raw(timestamp="2026-05-01T14:00:00Z"))
    c = transform(_raw(timestamp="2026-05-01T13:59:00Z"))
    batches = group_by_partition([a, b, c])
    assert len(batches) == 2
    assert len(batches[partition_key(a)]) == 2


def test_handler_routes_bad_messages_to_dlq(monkeypatch):
    # Avoid any real S3 write.
    monkeypatch.setattr("clickstream.lambda_handler._write_batches", lambda batches: None)
    event = {
        "Records": [
            {"messageId": "ok", "body": json.dumps(_raw())},
            {"messageId": "bad-json", "body": "{not json"},
            {"messageId": "bad-time", "body": json.dumps(_raw(timestamp="garbage"))},
            {"messageId": "bad-schema", "body": json.dumps(_raw(event_type="corrupt!!"))},
        ]
    }
    resp = handler(event)
    failed = {f["itemIdentifier"] for f in resp["batchItemFailures"]}
    assert failed == {"bad-json", "bad-schema", "bad-time"}  # the good one is NOT a failure
