# Market Data Lakehouse

[![CI](https://github.com/yashpy/Market-Data-Lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/yashpy/Market-Data-Lakehouse/actions/workflows/ci.yml)

**A real-time financial data platform: market ticks and user clickstream stream into one
lakehouse, and a low-latency API serves live prices and personalized symbol recommendations.**

```
 ticks ─▶ Kafka ─▶ Go consumer ─▶ landing files ──▶ raw_ticks ───────▶ fct_latest_price
             │          │                                        dbt / DuckDB MERGE + dedup
             └─▶ DLQ    └─▶ latest price ─┐
                                          ▼
                                        Redis ─▶ Go API (JWT, autoscaled on Kubernetes)
                                          ▲
                                          └── recommendations ◀──┐
                                                                 │
 events ─▶ SNS ─▶ SQS ─▶ Lambda ─▶ S3 lake ─▶ raw_clickstream ─▶ fct_clickstream_events
                   └─▶ DLQ          └─▶ Athena
```

- **Exact under failure:** the Kafka consumer lands a batch, updates the cache, then commits
  offsets. A crash replays the batch, and since `ingest_seq` is the Kafka offset, the replay
  collapses to the same rows. Curated tables keep the latest version per business key:
  `(symbol, event_time)` for ticks, `event_id` for clickstream.
- **Late data never regresses a price:** the Redis update is an atomic compare on event time.
- **No silently dropped events:** poison messages go to a dead-letter topic or queue.
- **Personalized and private:** recommendations come from item-item collaborative filtering
  over behavior, and the API only ever serves the user named in the token.
- **Runnable on a laptop:** DuckDB stands in for Snowflake, and an in-memory broker can stand
  in for Kafka.

## What's in here

| Path | What it is |
| --- | --- |
| `lakehouse/producer.py` | Generates a market-tick stream with injected duplicate and late events. |
| `lakehouse/consumer.py` | Lands ticks in the raw table with an ingest sequence and arrival time. |
| `lakehouse/transform.py` | The incremental upsert, shared by both sources: keep the max `ingest_seq` per business key. |
| `lakehouse/clickstream_loader.py` | The bridge: loads the clickstream lake into the raw table and builds its curated table. |
| `lakehouse/engine.py` | Runs the market tick pipeline alone. |
| `lakehouse/pipeline.py` | Runs both pipelines end to end into one DuckDB lakehouse. |
| `lakehouse/tick_loader.py` | Loads files landed by the Go consumer, each exactly once. |
| `lakehouse/recommend.py` | Item-item collaborative filtering in SQL over the curated clickstream. |
| `lakehouse/publish.py` | Builds the lakehouse and publishes recommendations to Redis. |
| `services/cmd/ingest` | Go Kafka consumer: validate, land, cache, commit. |
| `services/cmd/api` | Go API: `/v1/prices/{symbol}`, `/v1/recommendations`, health and readiness. |
| `services/cmd/{producer,loadtest,token,devkafka}` | Tick generator, fixed-rate load test, dev token minting, in-memory broker. |
| `deploy/k8s/` | Deployment, Service and HorizontalPodAutoscaler for the API. |
| `clickstream/transform.py` | Pure validation and normalization logic. No AWS imports. |
| `clickstream/lambda_handler.py` | Lambda entry point: reads SQS records, writes batches to S3, routes failures to the DLQ. |
| `clickstream/partitioning.py` | S3 key layout (`event_date=…/event_hour=…`). |
| `clickstream/simulator.py` | Runs the clickstream ETL locally under a spiky, multi-worker load. |
| `dbt/models/` | Production dbt models: `stg_ticks`, `fct_latest_price`, `stg_clickstream`, `fct_clickstream_events`, plus schema tests. |
| `sql/athena_ddl.sql` | Athena external table with partition projection over the lake. |
| `infra/` | Terraform sketch of the SNS/SQS/Lambda/S3/DLQ topology. |
| `tests/` | Python tests. Go tests sit next to the code in `services/internal`. |

The dbt clickstream models read `raw.raw_clickstream`. The S3 to Snowflake load that fills it
is not included; `clickstream_loader.py` is the local equivalent.

## Run the whole platform

Needs Go 1.26+, Python and Docker:

```bash
pip install -e ".[dev,serving]"
docker compose up -d --wait kafka redis
TICKS=1000000 RATE=2000 DURATION=30s scripts/e2e.sh
```

No Docker? Run a local Redis and add `DEV_KAFKA=1` to use the in-memory broker.

The script produces ticks (5% duplicates, 3% late, plus poison messages), ingests them, builds
the tables, publishes recommendations, calls the API and load tests it. It fails unless the
curated row count matches exactly what the producer generated.

Measured on a 2-core Linux VM with the in-memory broker, everything on one machine:

| Measure | Result |
| --- | --- |
| Ticks sent, consumed, curated | 1,049,769 sent, 1,049,759 landed + 10 quarantined, 998,864 unique rows |
| Duplicate or stale rows | 0 |
| `GET /v1/recommendations` at 2,000 req/s for 30 s | p50 0.73 ms, p95 1.73 ms, p99 2.09 ms, 0 errors |

CI repeats the 1M-tick run against real Apache Kafka and Redis, and deploys the API to a
[kind](https://kind.sigs.k8s.io) cluster where it must scale out under load.

Call it yourself:

```bash
export JWT_SECRET=$(openssl rand -hex 32)
docker compose --profile app up -d --build --wait
curl -H "Authorization: Bearer $(cd services && go run ./cmd/token u-42)" \
  "localhost:8080/v1/recommendations?limit=3"
```

(Recommendations return 404 until `python -m lakehouse.publish` has run once.)

Known limits: clickstream and ticks are synthetic, the recommender is a batch job evaluated
only on planted affinities, and changing the topic's partition count breaks offset ordering.

## Run the pipelines alone (no Kafka, Snowflake or AWS)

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

## License

MIT
