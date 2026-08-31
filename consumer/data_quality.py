"""
Data-quality / validation rules for incoming AIS messages.

Deliberately separated from consumer.py (and reused by streaming/spark_consumer.py)
so that "what counts as a clean, trustworthy message" lives in exactly one place —
the same reasoning that led anomaly_detector.py to be its own module. Both the
plain-Python consumer and the Spark consumer import from here, so they can never
silently disagree on validation rules.
"""

LATITUDE_RANGE = (-90, 90)
LONGITUDE_RANGE = (-180, 180)
SPEED_RANGE_KNOTS = (0, 60)  # sanity bound; also incidentally filters out AIS's
                              # "speed not available" placeholder value (102.3 knots)


def is_valid_message(msg: dict) -> bool:
    """Basic data quality checks before anything touches the warehouse.

    Works on a plain dict — for the Spark consumer, convert a Row to a dict
    first with `row.asDict()` before calling this, so both consumers run the
    exact same rules.
    """
    try:
        lat, lon = float(msg["latitude"]), float(msg["longitude"])
        speed = float(msg["speed_knots"])
    except (KeyError, TypeError, ValueError):
        return False

    if not (LATITUDE_RANGE[0] <= lat <= LATITUDE_RANGE[1]):
        return False
    if not (LONGITUDE_RANGE[0] <= lon <= LONGITUDE_RANGE[1]):
        return False
    if not (SPEED_RANGE_KNOTS[0] <= speed <= SPEED_RANGE_KNOTS[1]):
        return False
    if not msg.get("mmsi"):
        return False
    return True
