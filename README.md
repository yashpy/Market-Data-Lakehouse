# Market Data Lakehouse

**One lakehouse, two streaming ETL pipelines: market ticks and a serverless clickstream.
Both land in incrementally modeled tables with idempotent upserts, so late or duplicate
events never corrupt the warehouse.**

Batch pipelines leave analysts with stale data, and naive streaming pipelines corrupt their
tables the moment events arrive late or twice (which they always do). This repo handles both,
for two very different sources:

```
 market feed ─▶ Kafka topic ─▶ stream consumers ─────────────────┐
                                                                 ▼
                                                     raw landing (Snowflake)
                                                                 ▲
 web events ─▶ SNS ─▶ SQS ─▶ Lambda ─▶ S3 partitioned lake ──────┤
                       │                      │                  ▼
                       └─▶ DLQ                └─▶ Athena   dbt incremental models
                                                     (idempotent MERGE + dedup)
                                                                 ▼
                                                  curated, query-ready tables
```

- **Correct under reality:** every raw row carries a monotonic `ingest_seq`; the incremental
  models **MERGE** on the business key and keep only the latest version. Ticks use
  `(symbol, event_time)`, clickstream uses `event_id`.
- **No silently dropped events:** SQS buffers bursts, Lambda scales out, and a dead-letter
  queue captures anything that fails validation so it can be replayed.
- **Cheap to query at the lake too:** clickstream files are partitioned by `event_date` /
  `event_hour`, so Athena scans only the partitions a query needs.
- **Runnable without infra:** DuckDB stands in for Snowflake, an in-process stream for Kafka,
  and a thread pool plus local folder for Lambda and S3.

## What's in here

| Path | What it is |
| --- | --- |
| `lakehouse/producer.py` | Generates a market-tick stream with injected duplicate and late events. |
| `lakehouse/consumer.py` | Lands ticks in the raw table with an ingest sequence and arrival time. |
| `lakehouse/transform.py` | The incremental upsert, shared by both sources: keep the max `ingest_seq` per business key. |
| `lakehouse/clickstream_loader.py` | The bridge: loads the clickstream lake into the raw table and builds its curated table. |
| `lakehouse/engine.py` | Runs the market tick pipeline alone. |
| `lakehouse/pipeline.py` | Runs both pipelines end to end into one DuckDB lakehouse. |
| `clickstream/transform.py` | Pure validation and normalization logic. No AWS imports. |
| `clickstream/lambda_handler.py` | Lambda entry point: reads SQS records, writes batches to S3, routes failures to the DLQ. |
| `clickstream/partitioning.py` | S3 key layout (`event_date=…/event_hour=…`). |
| `clickstream/simulator.py` | Runs the clickstream ETL locally under a spiky, multi-worker load. |
| `dbt/models/` | Production dbt models: `stg_ticks`, `fct_latest_price`, `stg_clickstream`, `fct_clickstream_events`, plus schema tests. |
| `sql/athena_ddl.sql` | Athena external table with partition projection over the lake. |
| `infra/` | Terraform sketch of the SNS/SQS/Lambda/S3/DLQ topology. |
| `tests/` | Tests for tick correctness, the clickstream ETL, and the integration between them. |

The dbt clickstream models read `raw.raw_clickstream`. The S3 to Snowflake load that fills it
is not included; `clickstream_loader.py` is the local equivalent.

## Run it locally (no Kafka, Snowflake or AWS)

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"

# Both pipelines into one lakehouse (add --db lakehouse.duckdb to keep the tables)
python -m lakehouse.pipeline

# Or each one alone
python -m lakehouse.engine --ticks 20000 --dup-rate 0.05 --late-rate 0.03
python -m clickstream.simulator --events 50000 --spike 10 --workers 8

pytest
```

To run the dbt models against your own warehouse profile: `cd dbt && dbt deps && dbt build`.

Example output of the full pipeline:

```
-- clickstream ETL --
ingested      : 21000
transformed   : 20994
quarantined   : 6   (sent to DLQ, replayable — NOT dropped)
dropped       : 0
partitions    : 2   (event_date / event_hour)
throughput    : ~X events/s across 8 workers

-- lakehouse --
fct_latest_price       : 5245 raw -> 4994 curated, 0 duplicate, 0 stale
fct_clickstream_events : 20994 raw -> 19994 curated, 0 duplicate, 0 stale
OK
```

The quarantined events are malformed records the generator injects on purpose. Clickstream
counts vary slightly between runs because its generator is not seeded.

## My contribution

I designed and built both pipelines:

- **The correctness model:** a monotonic `ingest_seq` on every record and an idempotent MERGE
  on the business key, so redelivered and late events converge to the correct row.
- **The dbt incremental models** with freshness, uniqueness and not-null checks.
- **The fan-out + DLQ topology** (SNS → SQS → Lambda → S3) that removes the single-consumer
  bottleneck.
- **The clickstream validation core and S3 partitioning scheme**, with matching Athena
  partition projection.
- **Local runners** that execute the same logic on a laptop.

## Results / evaluation

Run the pipeline and the test suite to reproduce the zero-duplicate, zero-stale and zero-drop
guarantees on your own machine. The repo ships the harness, not hard-coded figures.

## License

MIT
