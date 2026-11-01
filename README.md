# Serverless Clickstream ETL

**An event-driven pipeline that ingests a spiky clickstream firehose and lands clean,
query-ready data in a partitioned S3 data lake — without dropping events at peak.**

A single consumer reading a high-volume clickstream is a classic failure mode: traffic
spikes, the consumer falls behind, back-pressure builds, and events get dropped. This
pipeline removes that single point of failure with a **fan-out + serverless** design that
scales horizontally and quarantines bad messages instead of losing them.

```
 producers ─▶ SNS topic ─▶ SQS queue ─▶ Lambda transformers ─▶ S3 (partitioned Parquet) ─▶ Athena
                               │
                               └─▶ Dead-Letter Queue (poison messages, never lost)
```

## Why it matters

- **No dropped events under load.** SQS buffers bursts; Lambda scales out per-message; a DLQ
  captures anything that fails validation so it can be replayed, not lost.
- **Cheap, queryable storage.** Events are validated, enriched, and written to S3 partitioned
  by `event_date` / `event_hour`, so Athena scans only the partitions a query needs —
  dramatically cutting scan cost vs. an unpartitioned dump.
- **Serverless.** No cluster to run or scale; cost tracks traffic.

## What's in here

| Path | What it is |
| --- | --- |
| `src/transform.py` | Pure transform/validation logic — the core ETL. No AWS imports, fully testable. |
| `src/lambda_handler.py` | AWS Lambda entry point: reads SQS records, transforms, batches to S3, routes failures to DLQ. |
| `src/partitioning.py` | S3 key layout (`event_date=…/event_hour=…`) + Parquet-friendly batching. |
| `local/simulator.py` | Runs the **entire pipeline locally** — generates a spiky event stream, fans it out across N workers, writes a partitioned local "lake", and reports throughput + drop count. No AWS needed. |
| `sql/athena_ddl.sql` | External table + partition projection DDL for querying the lake in Athena. |
| `infra/` | Terraform sketch for the SNS/SQS/Lambda/S3/DLQ topology. |
| `tests/` | Unit tests for transform, validation, partitioning, and DLQ routing. |

## Run it locally (no AWS)

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"

# Simulate a 10x burst across 8 workers and verify zero drops
python -m local.simulator --events 50000 --spike 10 --workers 8
```

Example output:

```
ingested      : 50000
transformed   : 49987
quarantined   : 13   (sent to DLQ, replayable — NOT dropped)
dropped       : 0
partitions     : 24   (event_date / event_hour)
peak throughput: ~X events/s across 8 workers
```

(The 13 quarantined events are intentionally malformed records the generator injects, to
prove the DLQ path works — they are captured, not silently lost.)

## My contribution

I designed and built the whole pipeline:

- **The fan-out + DLQ topology** (SNS → SQS → Lambda → S3, with a dead-letter queue) that
  removes the single-consumer bottleneck and guarantees no event is silently dropped.
- **The transform/validation core** (`transform.py`) — schema validation, enrichment, and
  normalization — kept free of AWS imports so it is unit-testable and reusable.
- **The S3 partitioning scheme** (`partitioning.py`) and the matching **Athena partition
  projection** DDL, which is what makes queries cheap.
- **A local simulator** that runs the exact same transform code under a spiky,
  multi-worker load so the "no dropped events at 10x" behavior is reproducible without AWS.

## Results / evaluation

Run the simulator to reproduce throughput and the zero-drop guarantee on your own machine.
The resume numbers come from running this harness; the repo ships the reproducible harness
rather than hard-coded figures.

## License

MIT
