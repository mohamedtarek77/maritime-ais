"""
PySpark Structured Streaming consumer for the maritime AIS pipeline.

*** OPTIONAL / ADVANCED — not part of the default pipeline. ***
consumer/consumer.py (plain Python) is the pipeline's real, always-running
consumer. This file exists purely to demonstrate Spark Structured Streaming
skills on the same data — at this project's data volume (tens of vessels,
one message every few seconds), Spark is not solving a real performance
problem, so it isn't wired into docker-compose or run automatically. Treat
it as a portfolio talking point, not a required component.

This is a production-shaped alternative to consumer/consumer.py — same Kafka
topic in, same Postgres tables out, same anomaly rules (it imports and reuses
consumer/anomaly_detector.py directly, so the two consumers never disagree on
what counts as an anomaly). What's different is *how* the stream is processed:
Spark gives you a checkpointed, restart-safe micro-batch engine instead of a
single long-running Python loop — the pattern you'd actually reach for once
message volume goes from "15 simulated vessels" to "a real AIS feed".

Run with (from the project root, with the venv from requirements.txt active):

    spark-submit \
        --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.postgresql:postgresql:42.7.3 \
        advanced/spark_consumer.py

Requirements on your machine: Java 11 or 17 (Spark needs a JVM), and `pyspark`
installed (see requirements.txt). The --packages flag downloads the Kafka and
Postgres JDBC connectors on first run — they are not bundled with plain pyspark.

Known limitation vs. consumer/consumer.py: this version only flags
SUDDEN_MANEUVER anomalies (computed per micro-batch). AIS_GAP detection needs a
periodic "did we hear from this vessel recently" sweep even when no new
message arrives, which doesn't fit Structured Streaming's "process on arrival"
model — the natural way to add it here is a separate scheduled job (e.g. an
Airflow task) that queries vessel_positions for stale MMSIs.
"""

import os
import sys

import psycopg2
import psycopg2.extras
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from advanced.schema import ais_schema  # noqa: E402
from consumer.anomaly_detector import check_sudden_maneuver  # noqa: E402
from consumer.data_quality import is_valid_message  # noqa: E402

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "ais_raw")

PG_CONFIG = dict(
    host=os.getenv("POSTGRES_HOST", "localhost"),
    port=os.getenv("POSTGRES_PORT", "5432"),
    dbname=os.getenv("POSTGRES_DB", "maritime_ais"),
    user=os.getenv("POSTGRES_USER", "ais_user"),
    password=os.getenv("POSTGRES_PASSWORD", "ais_password"),
)

CHECKPOINT_LOCATION = os.getenv("SPARK_CHECKPOINT_DIR", "/tmp/maritime_ais_spark_checkpoint")

# In-memory last-seen state, kept on the driver across micro-batches.
# Fine at this scale (single driver, local mode); a real production job would
# externalize this (e.g. Redis) so it survives a driver restart.
vessel_state = {}


def is_valid_row(row) -> bool:
    """Deprecated: kept only as a thin wrapper for backward compatibility.
    Real validation now lives in consumer/data_quality.py (see is_valid_message),
    shared with the plain-Python consumer so both agree on the same rules."""
    return is_valid_message(row.asDict())


def process_batch(batch_df, batch_id: int):
    """Runs on the driver once per micro-batch. Cleans, detects anomalies,
    and writes both positions and anomalies to Postgres."""
    rows = [r for r in batch_df.collect() if is_valid_message(r.asDict())]
    if not rows:
        print(f"[batch {batch_id}] no valid rows")
        return

    conn = psycopg2.connect(**PG_CONFIG)
    conn.autocommit = True
    cur = conn.cursor()
    anomalies_found = 0

    try:
        for row in rows:
            prev = vessel_state.get(row.mmsi, {})
            anomaly = check_sudden_maneuver(
                row.mmsi,
                prev.get("speed_knots"),
                row.speed_knots,
                prev.get("course_degrees"),
                row.course_degrees,
            )
            if anomaly:
                cur.execute(
                    """INSERT INTO anomalies (mmsi, anomaly_type, severity, details, last_seen_at)
                       VALUES (%s, %s, %s, %s, %s)""",
                    (
                        anomaly["mmsi"],
                        anomaly["anomaly_type"],
                        anomaly["severity"],
                        psycopg2.extras.Json(anomaly["details"]),
                        anomaly.get("last_seen_at"),
                    ),
                )
                anomalies_found += 1

            cur.execute(
                """INSERT INTO vessel_positions
                       (mmsi, vessel_name, zone, latitude, longitude, speed_knots, course_degrees,
                        nav_status, message_timestamp)
                   VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)""",
                (
                    row.mmsi,
                    row.vessel_name,
                    row.zone,
                    row.latitude,
                    row.longitude,
                    row.speed_knots,
                    row.course_degrees,
                    row.nav_status,
                    row.message_timestamp,
                ),
            )

            vessel_state[row.mmsi] = {
                "speed_knots": row.speed_knots,
                "course_degrees": row.course_degrees,
            }
    finally:
        cur.close()
        conn.close()

    print(f"[batch {batch_id}] wrote {len(rows)} positions, flagged {anomalies_found} anomalies")


def main():
    spark = SparkSession.builder.appName("MaritimeAISStreamingConsumer").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    raw_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "latest")
        .load()
    )

    parsed = (
        raw_stream.selectExpr("CAST(value AS STRING) as json_value")
        .select(from_json(col("json_value"), ais_schema).alias("data"))
        .select("data.*")
    )

    query = (
        parsed.writeStream.foreachBatch(process_batch)
        .outputMode("append")
        .option("checkpointLocation", CHECKPOINT_LOCATION)
        .trigger(processingTime="5 seconds")
        .start()
    )

    print(
        f"Spark Structured Streaming consumer listening on topic '{KAFKA_TOPIC}' "
        f"({KAFKA_BOOTSTRAP_SERVERS}), checkpointing to {CHECKPOINT_LOCATION}"
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
