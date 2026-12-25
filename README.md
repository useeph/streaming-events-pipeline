# Streaming Events Pipeline

A local, fully containerised streaming pipeline for clickstream data:

**Kafka (KRaft) → Spark Structured Streaming → Great Expectations → PostgreSQL**

A Python producer writes fake clickstream events to Kafka. Some of them are deliberately broken
(nulls, invalid enums, negative values, malformed JSON) and some arrive late or out of order.
A PySpark job validates every micro-batch with Great Expectations. Rows that fail go to a
`bad_records` table along with the reason. Rows that pass are stored and then aggregated
into 5-minute tumbling windows, using a 10-minute watermark to deal with late data.

| Component | Version (pinned) |
|---|---|
| Apache Kafka (KRaft mode, no ZooKeeper) | `apache/kafka:3.9.1` |
| Apache Spark (PySpark, Structured Streaming) | `apache/spark:4.0.1-python3` (Python 3.10, Java 17) |
| Spark Kafka connector / Postgres JDBC | `spark-sql-kafka-0-10_2.13:4.0.1`, `postgresql:42.7.4` |
| Great Expectations (GX Core) | `great_expectations==1.25.0` |
| PostgreSQL | `postgres:16-alpine` |
| Producer | Python 3.12, `confluent-kafka==2.6.1`, `Faker==33.1.0` |

> **Why Spark 4.0 rather than 3.5?** The official `apache/spark:3.5.x` images ship Python 3.8.
> GX Core 1.x needs Python 3.10 or newer. The `4.0.1-python3` image ships Python 3.10.12, so GX
> runs in the Spark driver as-is.

## Architecture

```mermaid
flowchart LR
    P["Producer<br/>(Faker, confluent-kafka)<br/>~5% bad, ~5% late"] -->|JSON| RAW[("Kafka topic<br/>clickstream.raw")]

    subgraph SPARK["Spark Structured Streaming (one app, two queries)"]
        direction TB
        S1["Stage 1: validate_raw<br/>from_json + try_cast<br/>foreachBatch"]
        GX{{"Great Expectations<br/>10 expectations<br/>on the Spark DataFrame"}}
        S2["Stage 2: aggregate_5m<br/>withWatermark(10 min)<br/>window(5 min) x event_type<br/>outputMode=update, foreachBatch"]
        S1 --> GX
    end

    RAW --> S1
    GX -->|failing rows + reasons| BAD[("Postgres<br/>bad_records")]
    GX -->|passing rows| EV[("Postgres<br/>events")]
    GX -->|passing rows| VALID[("Kafka topic<br/>clickstream.valid")]
    S1 -->|per-batch counts| AUD[("Postgres<br/>batch_audit")]
    VALID --> S2
    S2 -->|"upsert ON CONFLICT"| AGG[("Postgres<br/>event_counts_5m")]
    SPARK -.->|StreamingQueryListener| PROG[("Postgres<br/>stream_progress")]
```

### Why two streaming queries?

A `foreachBatch` function receives whatever the streaming query outputs. If the windowed
aggregation lived in the same query, `foreachBatch` would only ever see aggregates, and there
would be no raw rows left to validate. If the aggregation were done by hand inside
`foreachBatch`, you would lose Spark's stateful windows and watermark handling. So the job is
split into two queries:

1. **`validate_raw`** reads `clickstream.raw` and parses every field as a string first. It then
   uses `try_cast` / `try_to_timestamp`, so a value of the wrong type becomes `NULL` and GX catches
   it, instead of the whole record being dropped. Each micro-batch goes through
   `foreachBatch`, which:
   - runs a GX `ExpectationSuite` directly on the Spark DataFrame (Spark execution engine,
     no pandas conversion), with `result_format=COMPLETE` and
     `unexpected_index_column_names=["_row_id"]`. Here `_row_id` is `kafka_partition-offset`.
   - collects the `_row_id`s of failing rows from each failed expectation, plus a readable reason
     (for example `event_type not in allowed set`).
   - writes failing rows (raw payload, reasons, count of failed expectations) to `bad_records`.
   - writes passing rows to `events` (JDBC) and republishes them to `clickstream.valid`.
   - writes one row to `batch_audit` (total / good / bad / GX duration).
2. **`aggregate_5m`** reads `clickstream.valid`, applies `withWatermark("event_ts", "10 minutes")`,
   groups by `window(event_ts, "5 minutes")` and `event_type`, and computes `count`,
   `approx_count_distinct(user_id)`, `sum(price)` and `avg(duration_ms)`. It runs in `update`
   mode. Each trigger emits the current value of every window that changed, and `foreachBatch`
   upserts those rows into `event_counts_5m` (`INSERT ... ON CONFLICT DO UPDATE`).

A `StreamingQueryListener` writes each query's progress to `stream_progress`, including
`numRowsDroppedByWatermark`.

### Expectations (`spark/job/validation.py`)

| Column | Expectation |
|---|---|
| `event_id`, `user_id`, `session_id`, `event_type`, `page`, `event_ts` | not null |
| `user_id` | between 1 and 10,000,000 |
| `event_type` | in `{page_view, click, add_to_cart, remove_from_cart, checkout, purchase}` |
| `duration_ms` | between 0 and 3,600,000 |
| `price` | between 0 and 100,000 (nulls allowed: only cart/purchase events have a price) |

### Producer corruption types (`producer/producer.py`)

`null_user_id`, `null_event_type`, `invalid_event_type`, `negative_duration`, `negative_price`,
`non_positive_user_id`, `null_session_id`, `unparseable_ts`, `malformed_json` (truncated payload).
With `--late-fraction`, some events get an event time 1 to `--max-late-minutes` (default 30)
minutes in the past. Every event also gets 0–5 s of jitter, so events arrive slightly out of
order.

## How to run

Prerequisites: Docker with Compose v2. About 3 GB of free RAM is enough: Kafka is capped at a
512 MB heap, Spark at `local[2]` with a 1 GB driver and a 2 GB container limit.

```bash
# with GNU make
make up        # Kafka (KRaft) + Postgres, creates topics clickstream.raw / clickstream.valid
make job       # builds and starts the Spark streaming job (detached); `make logs` to follow
make produce EVENTS=12000 RATE=100 BAD=0.05 LATE=0.05
make query     # prints the result tables (sql/queries.sql)
make down      # stops everything and deletes volumes

# without make (e.g. Git Bash on Windows)
./scripts/pipeline.sh up
./scripts/pipeline.sh job
./scripts/pipeline.sh produce --events 12000 --rate 100 --bad-fraction 0.05 --late-fraction 0.05 --seed 42
./scripts/pipeline.sh query
./scripts/pipeline.sh down
```

Useful knobs (environment variables on the `spark` service in `docker-compose.yml`):
`WINDOW_DURATION`, `WATERMARK_DELAY`, `TRIGGER_INTERVAL`, `STARTING_OFFSETS`,
`MAX_OFFSETS_PER_TRIGGER`. Postgres is published on host port `55432`
(`PG_HOST_PORT`) and the Spark UI on `4044` (`SPARK_UI_PORT`).

## Results (one real local run)

Everything below was captured from a single from-scratch run on a Windows 11 laptop (Docker
Desktop / WSL2), on 2026-12-25. The stack was started with empty volumes, the job was started,
and then
`./scripts/pipeline.sh produce --events 12000 --rate 100 --bad-fraction 0.05 --late-fraction 0.05 --seed 42`
was run. The raw captures are in [`docs/sample-output/`](docs/sample-output/).

**Producer summary** ([producer.txt](docs/sample-output/producer.txt)):
12,000 events sent in 120 s, 587 intentionally corrupted, 647 late (444 of them delayed by more
than 10 minutes), 0 delivery errors.

**Validation (stage 1)** ([query-results.txt](docs/sample-output/query-results.txt)):

```
 batches | total | good  | bad | bad_pct | avg_gx_ms
---------+-------+-------+-----+---------+-----------
       9 | 12000 | 11413 | 587 |    4.89 |      1685
```

All 587 corrupted events landed in `bad_records`. No good event was rejected, and the
per-reason counts match the producer's per-corruption-type counts exactly:

```
                                              failure_reasons                                              | n
-----------------------------------------------------------------------------------------------------------+----
 event_type is null                                                                                        | 73
 event_type not in allowed set                                                                             | 68
 user_id is null                                                                                           | 67
 duration_ms outside [0, 3.6e+06]                                                                          | 66
 event_id is null; user_id is null; session_id is null; event_type is null; page is null; event_ts is null | 66
 user_id outside [1, 1e+07]                                                                                | 65
 event_ts is null                                                                                          | 61
 session_id is null                                                                                        | 61
 price outside [0, 100000]                                                                                 | 60
```

(The multi-reason row is the `malformed_json` case. A truncated payload fails to parse, so every
required column is null.)

On this laptop, with roughly 1,500-row micro-batches, the GX validation step took 1.2–2.6 s per
batch (average 1,685 ms over 9 batches), and the whole `foreachBatch` took 2.4–5.3 s
([spark-job-log.txt](docs/sample-output/spark-job-log.txt)). These figures come from a single
run on shared hardware, with 7 other projects running at the same time. They are not a
benchmark.

**Aggregation (stage 2)**: latest windows from `event_counts_5m`:

```
   window_start   |    event_type    | event_count | unique_users |  revenue  | avg_ms
------------------+------------------+-------------+--------------+-----------+--------
 2026-12-25 04:35 | page_view        |        5482 |          494 |           |  60252
 2026-12-25 04:35 | click            |        2648 |          489 |           |  59555
 2026-12-25 04:35 | add_to_cart      |        1043 |          442 | 210737.52 |  60098
 2026-12-25 04:35 | checkout         |         645 |          341 |           |  60884
 2026-12-25 04:35 | purchase         |         577 |          353 | 120597.55 |  60255
 2026-12-25 04:35 | remove_from_cart |         415 |          270 |  82553.15 |  60069
 2026-12-25 04:30 | page_view        |          48 |           46 |           |  63640
 ...
```

**Late data / watermark**: reconciliation of `events` (all valid rows) against
`event_counts_5m` ([reconciliation.txt](docs/sample-output/reconciliation.txt)):

```
 window_start_utc | valid_events_in_postgres | counted_in_aggregate | not_aggregated
------------------+--------------------------+----------------------+----------------
 04:05            |                       79 |                   17 |             62
 04:10            |                      122 |                   28 |             94
 04:15            |                       99 |                   13 |             86
 04:20            |                       92 |                   17 |             75
 04:25            |                      103 |                  103 |              0
 04:30            |                      108 |                  108 |              0
 04:35            |                    10810 |                10810 |              0
```

317 of the 11,413 valid events never reached the aggregates. All of them belong to windows that
had already closed behind the 10-minute watermark (by the end of the run the watermark had
reached `04:27:29Z`). Every window that was still open is complete. The few late rows that *were*
counted in the 04:05–04:20 windows arrived in the first micro-batch, before the watermark had
advanced. That is expected Spark behaviour: the watermark is only computed at the end of a batch.

Note on the metric: `stream_progress.rows_dropped_by_watermark` summed to **115** for this run,
not 317. Spark's `numRowsDroppedByWatermark` counts rows at the input of the stateful operator,
which come *after* partial aggregation (one row per window/event_type/partition), not raw
events. To get the true event count, use reconciliation as above.

`unique_users` uses `approx_count_distinct` (HyperLogLog++). It is an estimate. In small windows
it can come out one higher than `event_count`, as it did in one 04:25 row in this run.

## Screenshots

No image screenshots have been captured yet. The text captures above come from real runs
(`docs/sample-output/`).
_Placeholder: add a screenshot of the Spark UI "Structured Streaming" tab
(http://localhost:4044/StreamingQuery/) and of `make query` output here._

## Known limitations

- **At-least-once, not exactly-once.** If a `foreachBatch` is retried after a failure, its rows
  are appended to `events` / `bad_records` and republished to `clickstream.valid` a second time.
  `event_counts_5m` is idempotent only for retries of stage 2 itself. Fixes would be: an
  idempotent sink keyed on `event_id` / `(partition, offset)`, or Kafka transactions.
- Single broker, replication factor 1, Spark `local[2]`. This is a local demo, not a
  production topology.
- No automated test suite yet. Verification was the end-to-end run described above.
- The GX context is ephemeral (built in code at startup). No Data Docs are generated or persisted.

## Project layout

```
docker-compose.yml       Kafka (KRaft), kafka-init (topics), Postgres, Spark job, producer
Makefile / scripts/      up | job | logs | produce | query | down
producer/                Faker clickstream generator (bad + late events)
spark/Dockerfile         apache/spark:4.0.1-python3 + Kafka/JDBC jars + GX
spark/job/               streaming_job.py (two queries), validation.py (GX suite)
sql/01_schema.sql        tables, auto-applied on first Postgres start
sql/queries.sql          result queries used by `make query`
docs/sample-output/      raw captures from the run reported above
```

## What I learned

_To be filled in honestly by the author. Topics worth reflecting on:_

- [ ] Kafka KRaft mode setup (listeners, controller quorum) vs. ZooKeeper
- [ ] Why validation and windowed aggregation were split into two streaming queries
- [ ] Event-time watermarks: when state is evicted, why the first batch keeps late rows,
      and what `numRowsDroppedByWatermark` actually counts
- [ ] `update` output mode + upsert sinks vs. `append` mode
- [ ] Running GX Core 1.x on Spark DataFrames and getting row-level failures
      (`unexpected_index_column_names`)
- [ ] Python version compatibility between Spark images and GX
- [ ] Delivery semantics (at-least-once) and how to make the sinks idempotent
