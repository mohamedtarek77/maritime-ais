"""
Simulated AIS producer.

Generates realistic-looking vessel movement (lat/lon, speed, course) for a fleet
of vessels spread across one or more named zones (see ZONES / ZONES_TO_SIMULATE
in config.py — e.g. Strait of Hormuz, Jebel Ali, Rotterdam), and publishes each
position report to a Kafka topic as JSON — mimicking a real AIS receiver feed.

Some vessels randomly "go dark" for a period of time (stop transmitting) to give
the downstream anomaly detector something real to catch.

Swap `send_to_kafka` for a real AIS data source (e.g. AISStream.io websocket,
a Spire/MarineTraffic feed) without touching the rest of the pipeline.
"""

import random
import time
import uuid
import json
from datetime import datetime, timezone

from kafka import KafkaProducer

from config import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC,
    ZONES,
    ZONES_TO_SIMULATE,
    NUM_VESSELS,
    SEND_INTERVAL_SECONDS,
    DARK_EVENT_PROBABILITY,
    DARK_EVENT_MIN_TICKS,
    DARK_EVENT_MAX_TICKS,
)

VESSEL_NAME_PREFIXES = ["MSC", "MAERSK", "CMA CGM", "COSCO", "EVER", "ONE", "HAPAG"]
NAV_STATUSES = ["under way using engine", "at anchor", "restricted maneuverability"]


def make_mmsi(index: int) -> str:
    return str(410000000 + index)


class Vessel:
    def __init__(self, index: int, zone_key: str):
        self.mmsi = make_mmsi(index)
        self.name = f"{random.choice(VESSEL_NAME_PREFIXES)} {uuid.uuid4().hex[:5].upper()}"
        self.zone_key = zone_key
        zone = ZONES[zone_key]
        self.lat_min, self.lat_max = zone["lat_min"], zone["lat_max"]
        self.lon_min, self.lon_max = zone["lon_min"], zone["lon_max"]
        self.lat = random.uniform(self.lat_min, self.lat_max)
        self.lon = random.uniform(self.lon_min, self.lon_max)
        self.speed = round(random.uniform(8, 18), 1)
        self.course = round(random.uniform(0, 360), 1)
        self.nav_status = random.choice(NAV_STATUSES)
        self.is_dark = False
        self.dark_ticks_remaining = 0

    def maybe_go_dark(self):
        if not self.is_dark and random.random() < DARK_EVENT_PROBABILITY:
            self.is_dark = True
            self.dark_ticks_remaining = random.randint(
                DARK_EVENT_MIN_TICKS, DARK_EVENT_MAX_TICKS
            )

    def tick(self):
        self.maybe_go_dark()
        if self.is_dark:
            self.dark_ticks_remaining -= 1
            if self.dark_ticks_remaining <= 0:
                self.is_dark = False
                # vessel reappears with a fresh, plausible speed/course
                # (instead of keeping the artificially boosted values from
                # the moment it went dark, which would make it drift faster
                # and faster forever)
                self.speed = round(random.uniform(8, 18), 1)
                self.course = round(random.uniform(0, 360), 1)
            return None  # no message sent while dark

        # normal small random-walk movement, staying inside this vessel's zone
        self.lat += random.uniform(-0.01, 0.01)
        self.lon += random.uniform(-0.01, 0.01)
        self.lat = max(self.lat_min, min(self.lat_max, self.lat))
        self.lon = max(self.lon_min, min(self.lon_max, self.lon))
        self.speed = round(max(0, self.speed + random.uniform(-0.5, 0.5)), 1)
        self.course = round((self.course + random.uniform(-5, 5)) % 360, 1)

        return {
            "mmsi": self.mmsi,
            "vessel_name": self.name,
            "zone": self.zone_key,
            "latitude": round(self.lat, 5),
            "longitude": round(self.lon, 5),
            "speed_knots": self.speed,
            "course_degrees": self.course,
            "nav_status": self.nav_status,
            "message_timestamp": datetime.now(timezone.utc).isoformat(),
        }


def build_fleet() -> list:
    """Round-robins NUM_VESSELS across whichever zones are listed in
    ZONES_TO_SIMULATE, so e.g. 15 vessels / 4 zones -> ~3-4 vessels per zone."""
    if not ZONES_TO_SIMULATE:
        raise ValueError("ZONES_TO_SIMULATE is empty — list at least one zone in config.py")

    fleet = []
    for i in range(NUM_VESSELS):
        zone_key = ZONES_TO_SIMULATE[i % len(ZONES_TO_SIMULATE)]
        fleet.append(Vessel(i, zone_key))
    return fleet


def main():
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
    )

    vessels = build_fleet()
    zone_summary = ", ".join(
        f"{ZONES[z]['label']} ({sum(1 for v in vessels if v.zone_key == z)} vessels)"
        for z in ZONES_TO_SIMULATE
    )
    print(f"Starting AIS producer with {NUM_VESSELS} simulated vessels across: "
          f"{zone_summary} -> topic '{KAFKA_TOPIC}' on {KAFKA_BOOTSTRAP_SERVERS}")

    try:
        while True:
            for vessel in vessels:
                message = vessel.tick()
                if message:
                    producer.send(KAFKA_TOPIC, key=vessel.mmsi, value=message)
                    print(f"[SENT] {message['mmsi']} [{message['zone']}] "
                          f"({message['latitude']}, {message['longitude']}) "
                          f"speed={message['speed_knots']}kn")
                else:
                    print(f"[DARK] {vessel.mmsi} [{vessel.zone_key}] is not transmitting "
                          f"({vessel.dark_ticks_remaining} ticks remaining)")
            producer.flush()
            time.sleep(SEND_INTERVAL_SECONDS)
    except KeyboardInterrupt:
        print("Producer stopped.")
    finally:
        producer.close()


if __name__ == "__main__":
    main()
