"""AWS Lambda entry point.

Triggered by SQS. For each record: transform + validate, then either buffer it for an S3
write (grouped by partition) or return it as a batch-item failure so SQS redrives it to the
Dead-Letter Queue. Uses SQS *partial batch response* so one poison message never fails the
whole batch.
"""

from __future__ import annotations

import hashlib
import json
import os
from typing import Any, Dict, List

from .partitioning import group_by_partition
from .transform import CleanEvent, ValidationError, transform

S3_BUCKET = os.environ.get("LAKE_BUCKET", "")
S3_PREFIX = os.environ.get("LAKE_PREFIX", "clickstream")


def _write_batches(batches: Dict[str, List[CleanEvent]]) -> None:
    """Write each partition's records to S3 as newline-delimited JSON.

    The object name is a hash of the batch content: different batches for the same hour
    never overwrite each other, and a retry of the same batch rewrites the same object.

    boto3 is imported lazily so the module imports cleanly in test/simulation
    environments that have no AWS SDK or credentials.
    """
    import boto3  # noqa: WPS433 (lazy import by design)

    s3 = boto3.client("s3")
    for prefix, events in batches.items():
        body = "\n".join(json.dumps(e.to_record()) for e in events).encode("utf-8")
        key = f"{prefix}/part-{hashlib.sha256(body).hexdigest()[:32]}.jsonl"
        s3.put_object(Bucket=S3_BUCKET, Key=key, Body=body)


def handler(event: Dict[str, Any], context: Any = None) -> Dict[str, Any]:
    clean: List[CleanEvent] = []
    failures: List[Dict[str, str]] = []

    for record in event.get("Records", []):
        message_id = record.get("messageId", "")
        try:
            raw = json.loads(record["body"])
            clean.append(transform(raw))
        except (ValidationError, json.JSONDecodeError, KeyError):
            # Return as a batch-item failure -> SQS redrives to the DLQ (not dropped).
            failures.append({"itemIdentifier": message_id})

    if clean:
        _write_batches(group_by_partition(clean, S3_PREFIX))

    # SQS partial batch response contract.
    return {"batchItemFailures": failures}
