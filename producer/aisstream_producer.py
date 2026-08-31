"""
Real AIS data producer using aisstream.io's free WebSocket feed
(https://aisstream.io — sign up for a free API key).

Unlike producer/ais_producer.py (which simulates vessels), this connects to a
live, real-world AIS feed and republishes real vessel position reports to the
same Kafka topic, in the exact same JSON shape the rest of the pipeline
(consumer, API, dashboard) already expects — nothing downstream needs to
change to switch from simulated to real data.

Setup:
    1. Sign up for a free API key at https://aisstream.io
    2. Add it to your .env file:  AISSTREAM_API_KEY=your_key_here
    3. pip install -r requirements.txt   (adds the `websockets` package)
    4. Run this INSTEAD OF producer/ais_producer.py:
           python producer/aisstream_producer.py

Notes on the real feed vs. the simulator:
- Real traffic is event-driven, not a fixed interval — you may see nothing
  for a while if no ship near your bounding boxes is currently reporting.
- `nav_status` here is the raw AIS numeric code (0-15), not a description
  string like the simulator produces — that's a real-world data quality
  quirk worth mentioning in an interview, not a bug.
- The AIS protocol encodes "not available" as specific placeholder values
  (e.g. speed = 102.3 knots, course = 360.0 degrees) — the existing
  `is_valid_message` speed-range check in consumer/consumer.py already
  filters out the speed placeholder as a side effect.
- aisstream.io is rolling out bandwidth limits for uncompressed connections;
  recent versions of the `websockets` library negotiate permessage-deflate
  compression automatically when the server offers it, so no extra config
  is needed here.
"""

import asyncio
import json
import os
import sys
from datetime import datetime, timezone

import websockets
from dotenv import load_dotenv
from kafka import KafkaProducer

sys.path.append(os.path.dirname(os.path.abspath(__file__)))
from config import ZONES, ZONES_TO_SIMULATE, KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC  # noqa: E402

load_dotenv()

AISSTREAM_API_KEY = os.getenv("AISSTREAM_API_KEY")
AISSTREAM_URL = "wss://stream.aisstream.io/v0/stream"

if not AISSTREAM_API_KEY:
    raise SystemExit(
        "Missing AISSTREAM_API_KEY. Sign up for a free key at https://aisstream.io "
        "and add it to your .env file, e.g.:\n  AISSTREAM_API_KEY=your_key_here"
    )


def build_bounding_boxes():
    """Reuses the same zones defined in config.py, so the real feed covers
    the same ports/regions the simulated producer covers."""
    boxes = []
    for zone_key in ZONES_TO_SIMULATE:
        z = ZONES[zone_key]
        boxes.append([[z["lat_min"], z["lon_min"]], [z["lat_max"], z["lon_max"]]])
    return boxes


def find_zone(lat: float, lon: float):
    for zone_key in ZONES_TO_SIMULATE:
        z = ZONES[zone_key]
        if z["lat_min"] <= lat <= z["lat_max"] and z["lon_min"] <= lon <= z["lon_max"]:
            return zone_key
    return None


def to_kafka_message(raw: dict):
    """Converts an aisstream.io PositionReport into the same JSON shape
    producer/ais_producer.py produces, so the rest of the pipeline doesn't
    need to know or care which producer sent the message."""
    if raw.get("MessageType") != "PositionReport":
        return None

    metadata = raw.get("MetaData", {})
    report = raw.get("Message", {}).get("PositionReport", {})

    mmsi = metadata.get("MMSI") or report.get("UserID")
    lat = metadata.get("latitude", report.get("Latitude"))
    lon = metadata.get("longitude", report.get("Longitude"))
    if mmsi is None or lat is None or lon is None:
        return None

    return {
        "mmsi": str(mmsi),
        "vessel_name": (metadata.get("ShipName") or "").strip() or None,
        "zone": find_zone(lat, lon),
        "latitude": lat,
        "longitude": lon,
        "speed_knots": report.get("Sog"),
        "course_degrees": report.get("Cog"),
        "nav_status": str(report.get("NavigationalStatus", "")),
        "message_timestamp": datetime.now(timezone.utc).isoformat(),
    }


async def stream_ais(producer: KafkaProducer):
    bounding_boxes = build_bounding_boxes()
    subscribe_message = {
        "APIKey": AISSTREAM_API_KEY,
        "BoundingBoxes": bounding_boxes,
        "FilterMessageTypes": ["PositionReport"],
    }

    async with websockets.connect(AISSTREAM_URL) as ws:
        await ws.send(json.dumps(subscribe_message))
        print(f"Subscribed to aisstream.io covering {len(bounding_boxes)} zone(s) "
              f"({', '.join(ZONES[z]['label'] for z in ZONES_TO_SIMULATE)}). "
              f"Waiting for live AIS traffic...")

        async for raw_message in ws:
            try:
                data = json.loads(raw_message)
            except json.JSONDecodeError:
                continue

            if data.get("MessageType") == "SubscriptionConfirmation":
                print("Subscription confirmed by aisstream.io.")
                continue

            message = to_kafka_message(data)
            if message is None:
                continue  # not a position report, or missing required fields

            producer.send(KAFKA_TOPIC, key=message["mmsi"], value=message)
            print(f"[SENT] {message['mmsi']} [{message['zone'] or 'outside tracked zones'}] "
                  f"{message.get('vessel_name') or ''} "
                  f"({message['latitude']}, {message['longitude']}) "
                  f"speed={message['speed_knots']}kn")


async def main():
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
    )

    backoff_seconds = 2
    try:
        while True:
            try:
                await stream_ais(producer)
            except (websockets.exceptions.ConnectionClosed, OSError) as e:
                print(f"Connection lost ({e}); reconnecting in {backoff_seconds}s...")
                await asyncio.sleep(backoff_seconds)
                backoff_seconds = min(backoff_seconds * 2, 60)
                continue
            backoff_seconds = 2  # reset the backoff after a clean run
    except KeyboardInterrupt:
        print("Stopped.")
    finally:
        producer.close()


if __name__ == "__main__":
    asyncio.run(main())
