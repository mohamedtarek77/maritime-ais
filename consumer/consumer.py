"""
Kafka consumer: reads raw AIS messages, validates/cleans them, persists cleaned
positions to Postgres, and runs the rule-based anomaly detector on every message
and on a periodic sweep (to catch vessels that have simply stopped sending).
"""

import json
import os
import sys
import time
from datetime import datetime, timezone

import psycopg2
from dotenv import load_dotenv
from kafka import KafkaConsumer

sys.path.append(os.path.dirname(os.path.abspath(__file__)))
from anomaly_detector import check_ais_gap, check_sudden_maneuver, GAP_THRESHOLD_SECONDS  # noqa: E402
from data_quality import is_valid_message  # noqa: E402

load_dotenv()

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "ais_raw")

PG_CONFIG = dict(
    host=os.getenv("POSTGRES_HOST", "localhost"),
    port=os.getenv("POSTGRES_PORT", "5432"),
    dbname=os.getenv("POSTGRES_DB", "maritime_ais"),
    user=os.getenv("POSTGRES_USER", "ais_user"),
    password=os.getenv("POSTGRES_PASSWORD", "ais_password"),
)

# in-memory last-seen state per vessel, used for gap / maneuver checks
vessel_state = {}


def insert_position(cur, msg: dict):
    cur.execute(
        """
        INSERT INTO vessel_positions
            (mmsi, vessel_name, zone, latitude, longitude, speed_knots, course_degrees,
             nav_status, message_timestamp)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
        """,
        (
            msg["mmsi"],
            msg.get("vessel_name"),
            msg.get("zone"),
            msg["latitude"],
            msg["longitude"],
            msg["speed_knots"],
            msg.get("course_degrees"),
            msg.get("nav_status"),
            msg["message_timestamp"],
        ),
    )


def insert_anomaly(cur, anomaly: dict):
    cur.execute(
        """
        INSERT INTO anomalies (mmsi, anomaly_type, severity, details, last_seen_at)
        VALUES (%s, %s, %s, %s, %s)
        """,
        (
            anomaly["mmsi"],
            anomaly["anomaly_type"],
            anomaly["severity"],
            json.dumps(anomaly["details"], default=str),
            anomaly.get("last_seen_at"),
        ),
    )


def sweep_for_gaps(cur):
    """Periodic check: any vessel we haven't heard from in a while gets flagged,
    even if no new message triggered the check."""
    now = datetime.now(timezone.utc)
    for mmsi, state in vessel_state.items():
        anomaly = check_ais_gap(mmsi, state.get("last_seen_at"), now)
        if anomaly and not state.get("gap_already_flagged"):
            insert_anomaly(cur, anomaly)
            state["gap_already_flagged"] = True
            print(f"[ANOMALY] {mmsi} -> AIS_GAP ({anomaly['severity']})")
        elif not anomaly:
            state["gap_already_flagged"] = False


def process_message(cur, msg: dict):
    mmsi = msg["mmsi"]
    prev = vessel_state.get(mmsi, {})

    maneuver = check_sudden_maneuver(
        mmsi,
        prev.get("speed_knots"),
        msg["speed_knots"],
        prev.get("course_degrees"),
        msg.get("course_degrees"),
    )
    if maneuver:
        insert_anomaly(cur, maneuver)
        print(f"[ANOMALY] {mmsi} -> SUDDEN_MANEUVER")

    insert_position(cur, msg)

    vessel_state[mmsi] = {
        "last_seen_at": datetime.fromisoformat(msg["message_timestamp"]),
        "speed_knots": msg["speed_knots"],
        "course_degrees": msg.get("course_degrees"),
        "gap_already_flagged": False,
    }


def main():
    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        key_deserializer=lambda k: k.decode("utf-8") if k else None,
        auto_offset_reset="latest",
        group_id="ais-consumer-group",
    )

    conn = psycopg2.connect(**PG_CONFIG)
    conn.autocommit = True
    cur = conn.cursor()

    print(f"Consumer listening on topic '{KAFKA_TOPIC}' "
          f"({KAFKA_BOOTSTRAP_SERVERS}), writing to Postgres at {PG_CONFIG['host']}")

    last_sweep = time.time()
    try:
        for record in consumer:
            msg = record.value
            if not is_valid_message(msg):
                print(f"[DROPPED] invalid message: {msg}")
                continue

            process_message(cur, msg)

            if time.time() - last_sweep > GAP_THRESHOLD_SECONDS / 3:
                sweep_for_gaps(cur)
                last_sweep = time.time()

    except KeyboardInterrupt:
        print("Consumer stopped.")
    finally:
        cur.close()
        conn.close()


if __name__ == "__main__":
    main()
