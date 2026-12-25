"""Two-stage Spark Structured Streaming pipeline.

Stage 1 (validate):  Kafka ``clickstream.raw`` -> parse JSON -> foreachBatch:
    * Great Expectations validates the micro-batch
    * failing rows  -> PostgreSQL ``bad_records`` (with failure reasons)
    * passing rows  -> PostgreSQL ``events`` and Kafka ``clickstream.valid``
    * per-batch counts -> ``batch_audit``

Stage 2 (aggregate): Kafka ``clickstream.valid`` -> 10 min watermark ->
    5 min tumbling windows per event_type -> foreachBatch upsert into
    ``event_counts_5m``.

Splitting the stages keeps validation row-level (foreachBatch sees raw rows)
while the aggregation keeps real streaming semantics (stateful windows,
watermark-based late-data handling), which cannot be expressed inside a
foreachBatch on its own.
"""
from __future__ import annotations

import json
import logging
import os
import time

import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.streaming import StreamingQueryListener

from validation import ROW_ID, MicroBatchValidator

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("pipeline")
for noisy in ("py4j", "great_expectations"):
    logging.getLogger(noisy).setLevel(logging.WARNING)

KAFKA = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
RAW_TOPIC = os.getenv("RAW_TOPIC", "clickstream.raw")
VALID_TOPIC = os.getenv("VALID_TOPIC", "clickstream.valid")
PG = dict(
    host=os.getenv("PGHOST", "postgres"),
    port=int(os.getenv("PGPORT", "5432")),
    dbname=os.getenv("PGDATABASE", "events"),
    user=os.getenv("PGUSER", "pipeline"),
    password=os.getenv("PGPASSWORD", "pipeline"),
)
JDBC_URL = f"jdbc:postgresql://{PG['host']}:{PG['port']}/{PG['dbname']}"
JDBC_PROPS = {"user": PG["user"], "password": PG["password"], "driver": "org.postgresql.Driver"}
CHECKPOINT_ROOT = os.getenv("CHECKPOINT_ROOT", "/opt/app/checkpoints")
WINDOW = os.getenv("WINDOW_DURATION", "5 minutes")
WATERMARK = os.getenv("WATERMARK_DELAY", "10 minutes")
TRIGGER = os.getenv("TRIGGER_INTERVAL", "15 seconds")
STARTING_OFFSETS = os.getenv("STARTING_OFFSETS", "earliest")

# Everything is read as string first; typed casts happen afterwards with
# try_cast so a wrong type becomes NULL (and is then caught by GX) instead of
# nulling the whole record.
RAW_FIELDS = ["event_id", "user_id", "session_id", "event_type", "page", "referrer",
              "device", "country", "user_agent", "duration_ms", "price", "ts"]
RAW_SCHEMA = T.StructType([T.StructField(f, T.StringType()) for f in RAW_FIELDS])

VALID_SCHEMA = T.StructType([
    T.StructField("event_id", T.StringType()),
    T.StructField("user_id", T.IntegerType()),
    T.StructField("session_id", T.StringType()),
    T.StructField("event_type", T.StringType()),
    T.StructField("page", T.StringType()),
    T.StructField("duration_ms", T.IntegerType()),
    T.StructField("price", T.DoubleType()),
    T.StructField("event_ts", T.TimestampType()),
])

EVENT_COLS = ["event_id", "user_id", "session_id", "event_type", "page", "referrer", "device",
              "country", "duration_ms", "price", "event_ts", "kafka_partition", "kafka_offset"]


def pg_conn():
    return psycopg2.connect(**PG)


# --------------------------------------------------------------------------- #
# Stage 1: parse + validate + route
# --------------------------------------------------------------------------- #
def parse_raw(kafka_df: DataFrame) -> DataFrame:
    value = F.col("value").cast("string")
    parsed = F.from_json(value, RAW_SCHEMA)
    return (
        kafka_df.select(
            value.alias("raw_value"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            parsed.alias("j"),
        )
        .select(
            F.concat_ws("-", "kafka_partition", "kafka_offset").alias(ROW_ID),
            "raw_value", "kafka_partition", "kafka_offset",
            F.col("j.event_id").alias("event_id"),
            F.expr("try_cast(j.user_id AS INT)").alias("user_id"),
            F.col("j.session_id").alias("session_id"),
            F.col("j.event_type").alias("event_type"),
            F.col("j.page").alias("page"),
            F.col("j.referrer").alias("referrer"),
            F.col("j.device").alias("device"),
            F.col("j.country").alias("country"),
            F.expr("try_cast(j.duration_ms AS INT)").alias("duration_ms"),
            F.expr("try_cast(j.price AS DOUBLE)").alias("price"),
            F.expr("try_to_timestamp(j.ts)").alias("event_ts"),
        )
    )


class ValidateAndRoute:
    def __init__(self, spark: SparkSession):
        self.spark = spark
        self.validator = MicroBatchValidator()

    def __call__(self, batch_df: DataFrame, batch_id: int) -> None:
        t0 = time.perf_counter()
        df = batch_df.persist()
        try:
            total = df.count()
            if total == 0:
                return
            outcome = self.validator.validate(df)
            reasons = [(rid, "; ".join(rs), len(rs)) for rid, rs in outcome.reasons_by_row.items()]
            reason_schema = "_row_id STRING, failure_reasons STRING, failed_expectations INT"
            reasons_df = F.broadcast(self.spark.createDataFrame(reasons, reason_schema))

            bad_df = (
                df.join(reasons_df, ROW_ID, "inner")
                .select("raw_value", "failure_reasons", "failed_expectations",
                        "kafka_partition", "kafka_offset", F.lit(batch_id).alias("batch_id"))
            )
            good_df = df.join(reasons_df, ROW_ID, "left_anti")
            bad_rows = len(reasons)
            good_rows = total - bad_rows

            if bad_rows:
                bad_df.write.jdbc(JDBC_URL, "bad_records", mode="append", properties=JDBC_PROPS)
            if good_rows:
                (good_df.select(*EVENT_COLS, F.lit(batch_id).alias("batch_id"))
                 .write.jdbc(JDBC_URL, "events", mode="append", properties=JDBC_PROPS))
                (good_df.select(
                    F.col("user_id").cast("string").alias("key"),
                    F.to_json(F.struct(*[c.name for c in VALID_SCHEMA.fields])).alias("value"))
                 .write.format("kafka")
                 .option("kafka.bootstrap.servers", KAFKA)
                 .option("topic", VALID_TOPIC)
                 .save())

            batch_ms = int((time.perf_counter() - t0) * 1000)
            with pg_conn() as conn, conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO batch_audit (batch_id, total_rows, good_rows, bad_rows, gx_success,"
                    " gx_duration_ms, batch_duration_ms) VALUES (%s,%s,%s,%s,%s,%s,%s)",
                    (batch_id, total, good_rows, bad_rows, outcome.success,
                     outcome.duration_ms, batch_ms),
                )
            log.info("validate batch=%s total=%s good=%s bad=%s gx_ms=%s batch_ms=%s",
                     batch_id, total, good_rows, bad_rows, outcome.duration_ms, batch_ms)
        finally:
            df.unpersist()


# --------------------------------------------------------------------------- #
# Stage 2: windowed aggregation with watermark
# --------------------------------------------------------------------------- #
UPSERT_SQL = """
INSERT INTO event_counts_5m
    (window_start, window_end, event_type, event_count, unique_users, revenue, avg_duration_ms, updated_at)
VALUES %s
ON CONFLICT (window_start, event_type) DO UPDATE SET
    window_end = EXCLUDED.window_end,
    event_count = EXCLUDED.event_count,
    unique_users = EXCLUDED.unique_users,
    revenue = EXCLUDED.revenue,
    avg_duration_ms = EXCLUDED.avg_duration_ms,
    updated_at = now()
"""


def upsert_aggregates(batch_df: DataFrame, batch_id: int) -> None:
    # In update mode each micro-batch carries the *current* full value of every
    # window that changed, so an upsert (overwrite) is the correct sink action.
    rows = batch_df.collect()
    if not rows:
        return
    values = [(r.window_start, r.window_end, r.event_type, r.event_count, r.unique_users,
               r.revenue, r.avg_duration_ms, ) for r in rows]
    with pg_conn() as conn, conn.cursor() as cur:
        execute_values(cur, UPSERT_SQL, values,
                       template="(%s,%s,%s,%s,%s,%s,%s,now())")
    log.info("aggregate batch=%s upserted_windows=%s", batch_id, len(values))


def build_aggregation(spark: SparkSession) -> DataFrame:
    valid = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA)
        .option("subscribe", VALID_TOPIC)
        .option("startingOffsets", STARTING_OFFSETS)
        .load()
        .select(F.from_json(F.col("value").cast("string"), VALID_SCHEMA).alias("e"))
        .select("e.*")
    )
    return (
        valid.withWatermark("event_ts", WATERMARK)
        .groupBy(F.window("event_ts", WINDOW), "event_type")
        .agg(
            F.count("*").alias("event_count"),
            F.approx_count_distinct("user_id").alias("unique_users"),
            F.sum("price").alias("revenue"),
            F.avg("duration_ms").alias("avg_duration_ms"),
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "event_type", "event_count", "unique_users", "revenue", "avg_duration_ms",
        )
    )


# --------------------------------------------------------------------------- #
# Progress listener -> stream_progress table
# --------------------------------------------------------------------------- #
class ProgressToPostgres(StreamingQueryListener):
    def onQueryStarted(self, event):
        log.info("query started: %s", event.name)

    def onQueryProgress(self, event):
        p = event.progress
        try:
            dropped = sum((s.numRowsDroppedByWatermark or 0) for s in p.stateOperators)
            state_rows = sum((s.numRowsTotal or 0) for s in p.stateOperators)
            wm = (p.eventTime or {}).get("watermark")
            dur = (p.durationMs or {}).get("triggerExecution")
            with pg_conn() as conn, conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO stream_progress (query_name, batch_id, num_input_rows,"
                    " input_rows_per_second, processed_rows_per_second, rows_dropped_by_watermark,"
                    " state_rows_total, watermark, batch_duration_ms)"
                    " VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                    (p.name, p.batchId, p.numInputRows, p.inputRowsPerSecond,
                     p.processedRowsPerSecond, dropped, state_rows, wm, dur),
                )
        except Exception:  # never let metrics kill the stream
            log.exception("failed to record progress")

    def onQueryIdle(self, event):
        pass

    def onQueryTerminated(self, event):
        log.info("query terminated: %s exception=%s", event.id, event.exception)


def main() -> None:
    spark = (
        SparkSession.builder.appName("streaming-events-pipeline")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    spark.streams.addListener(ProgressToPostgres())
    log.info("config: kafka=%s raw=%s valid=%s window=%s watermark=%s trigger=%s",
             KAFKA, RAW_TOPIC, VALID_TOPIC, WINDOW, WATERMARK, TRIGGER)

    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA)
        .option("subscribe", RAW_TOPIC)
        .option("startingOffsets", STARTING_OFFSETS)
        .option("maxOffsetsPerTrigger", os.getenv("MAX_OFFSETS_PER_TRIGGER", "20000"))
        .load()
    )
    (parse_raw(raw).writeStream.queryName("validate_raw")
     .foreachBatch(ValidateAndRoute(spark))
     .option("checkpointLocation", f"{CHECKPOINT_ROOT}/validate_raw")
     .trigger(processingTime=TRIGGER)
     .start())

    (build_aggregation(spark).writeStream.queryName("aggregate_5m")
     .outputMode("update")
     .foreachBatch(upsert_aggregates)
     .option("checkpointLocation", f"{CHECKPOINT_ROOT}/aggregate_5m")
     .trigger(processingTime=TRIGGER)
     .start())

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
