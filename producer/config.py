import os
from dotenv import load_dotenv

load_dotenv()

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "ais_raw")

# Named zones the simulated fleet can operate in. Each is a rough bounding box
# (lat/lon min/max) around a real port or strait. Add or remove zones here —
# the producer automatically spreads vessels across whichever zones are
# listed in ZONES_TO_SIMULATE below.
#
# This list mixes your original Gulf-region focus with a curated set of the
# world's busiest container ports (by throughput) plus the Nordic countries
# you asked for (Denmark, Germany, Sweden). Coordinates are approximate —
# good enough for a bounding-box demo, not for navigation.
ZONES = {
    # --- Original Gulf region ---
    "strait_of_hormuz": {
        "label": "Strait of Hormuz (UAE/Oman)",
        "lat_min": 25.80, "lat_max": 26.80,
        "lon_min": 55.80, "lon_max": 57.00,
    },
    "jebel_ali": {
        "label": "Jebel Ali Port, Dubai",
        "lat_min": 24.95, "lat_max": 25.05,
        "lon_min": 55.00, "lon_max": 55.15,
    },
    "fujairah": {
        "label": "Port of Fujairah, UAE",
        "lat_min": 25.10, "lat_max": 25.20,
        "lon_min": 56.32, "lon_max": 56.42,
    },

    # --- Europe ---
    "rotterdam": {
        "label": "Port of Rotterdam, Netherlands",
        "lat_min": 51.87, "lat_max": 51.98,
        "lon_min": 4.00, "lon_max": 4.35,
    },
    "antwerp_bruges": {
        "label": "Port of Antwerp-Bruges, Belgium",
        "lat_min": 51.15, "lat_max": 51.35,
        "lon_min": 4.20, "lon_max": 4.50,
    },
    "hamburg": {
        "label": "Port of Hamburg, Germany",
        "lat_min": 53.45, "lat_max": 53.60,
        "lon_min": 9.70, "lon_max": 10.20,
    },
    "aarhus": {
        "label": "Port of Aarhus, Denmark",
        "lat_min": 56.10, "lat_max": 56.20,
        "lon_min": 10.15, "lon_max": 10.30,
    },
    "gothenburg": {
        "label": "Port of Gothenburg, Sweden",
        "lat_min": 57.65, "lat_max": 57.75,
        "lon_min": 11.85, "lon_max": 12.00,
    },

    # --- East / Southeast Asia (world's busiest container ports) ---
    "shanghai": {
        "label": "Port of Shanghai, China",
        "lat_min": 30.90, "lat_max": 31.50,
        "lon_min": 121.30, "lon_max": 121.90,
    },
    "singapore": {
        "label": "Port of Singapore",
        "lat_min": 1.10, "lat_max": 1.35,
        "lon_min": 103.60, "lon_max": 104.05,
    },
    "ningbo_zhoushan": {
        "label": "Port of Ningbo-Zhoushan, China",
        "lat_min": 29.70, "lat_max": 30.00,
        "lon_min": 121.40, "lon_max": 121.90,
    },
    "shenzhen": {
        "label": "Port of Shenzhen, China",
        "lat_min": 22.40, "lat_max": 22.70,
        "lon_min": 113.80, "lon_max": 114.30,
    },
    "guangzhou": {
        "label": "Port of Guangzhou, China",
        "lat_min": 22.50, "lat_max": 23.20,
        "lon_min": 113.30, "lon_max": 113.80,
    },
    "qingdao": {
        "label": "Port of Qingdao, China",
        "lat_min": 35.90, "lat_max": 36.20,
        "lon_min": 120.20, "lon_max": 120.60,
    },
    "busan": {
        "label": "Port of Busan, South Korea",
        "lat_min": 34.90, "lat_max": 35.20,
        "lon_min": 128.80, "lon_max": 129.20,
    },
    "hong_kong": {
        "label": "Port of Hong Kong",
        "lat_min": 22.15, "lat_max": 22.40,
        "lon_min": 113.90, "lon_max": 114.40,
    },
    "port_klang": {
        "label": "Port Klang, Malaysia",
        "lat_min": 2.90, "lat_max": 3.10,
        "lon_min": 101.20, "lon_max": 101.50,
    },
    "laem_chabang": {
        "label": "Laem Chabang, Thailand",
        "lat_min": 13.00, "lat_max": 13.15,
        "lon_min": 100.75, "lon_max": 101.00,
    },

    # --- Americas ---
    "los_angeles_long_beach": {
        "label": "Port of Los Angeles / Long Beach, USA",
        "lat_min": 33.60, "lat_max": 33.85,
        "lon_min": -118.35, "lon_max": -118.05,
    },
}

# Which zones to actually simulate this run. Defaults to everything defined
# above. Narrow this down for a focused demo — e.g.:
#   ZONES_TO_SIMULATE = ["rotterdam"]                     # Portbase-only
#   ZONES_TO_SIMULATE = ["jebel_ali", "fujairah"]          # DP World-only
#   ZONES_TO_SIMULATE = ["hamburg", "aarhus", "gothenburg"]  # Nordics-only
#
# Note for producer/aisstream_producer.py (real data): a very long zone list
# means a very long BoundingBoxes list in one subscription. aisstream.io
# doesn't publish a hard cap on this, but if the real feed misbehaves with
# all 20 zones active, trim this list for that run.
ZONES_TO_SIMULATE = list(ZONES.keys())

NUM_VESSELS = 60
SEND_INTERVAL_SECONDS = 3

# Probability that on any given tick, a vessel decides to "go dark"
# (stop sending AIS messages for a while) — simulates AIS shutdown / signal loss
#
# At 0.01 (1%) per vessel per tick, with 15 vessels ticking every 3s, at least
# one vessel goes dark roughly every ~20 seconds on average — too frequent for
# a demo where "dark vessel" is supposed to read as a rare, meaningful event.
# 0.0015 (~0.15%) gives roughly one dark event across the whole fleet every
# 2-3 minutes, which reads as a genuine anomaly rather than background noise.
DARK_EVENT_PROBABILITY = 0.0015
DARK_EVENT_MIN_TICKS = 40   # how many ticks a vessel stays "dark"
DARK_EVENT_MAX_TICKS = 120
