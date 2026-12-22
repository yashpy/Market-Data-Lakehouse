"""S3 key layout for the data lake.

Events are partitioned by date and hour so Athena (with partition projection) scans only
the slices a query needs. This is the single biggest lever on query cost.
"""

from __future__ import annotations

from collections import defaultdict
from typing import Dict, List

from .transform import CleanEvent


def partition_key(event: CleanEvent, prefix: str = "clickstream") -> str:
    """Return the S3 prefix an event belongs to (Hive-style partitioning)."""
    return (
        f"{prefix}/event_date={event.ts.strftime('%Y-%m-%d')}"
        f"/event_hour={event.ts.strftime('%H')}"
    )


def group_by_partition(events: List[CleanEvent], prefix: str = "clickstream") -> Dict[str, List[CleanEvent]]:
    """Batch events by their partition so each partition is written once."""
    batches: Dict[str, List[CleanEvent]] = defaultdict(list)
    for e in events:
        batches[partition_key(e, prefix)].append(e)
    return dict(batches)
