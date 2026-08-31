"""
Rule-based anomaly detection for AIS streams.

Deliberately simple and explainable (v1). Each vessel's last-seen state is kept
in memory (`vessel_state`) by the consumer and passed in here. This module has
no I/O of its own, which makes it trivial to unit test (see tests/).

v2 upgrade path: replace `check_ais_gap` / `check_sudden_maneuver` with an
Isolation Forest or DBSCAN model trained on [speed, course_delta, time_since_last_msg]
per vessel, and treat this rule-based version as the interpretable baseline it's
compared against.
"""

from datetime import datetime, timezone
from typing import Optional, Dict, Any

GAP_THRESHOLD_SECONDS = 900          # 15 minutes of silence -> potential dark event
SUDDEN_SPEED_DELTA_KNOTS = 6.0       # abrupt speed change
SUDDEN_COURSE_DELTA_DEGREES = 45.0   # abrupt course change


def check_ais_gap(
    mmsi: str,
    last_seen_at: Optional[datetime],
    current_time: Optional[datetime] = None,
) -> Optional[Dict[str, Any]]:
    """Flag a vessel if too much time has passed since its last message."""
    if last_seen_at is None:
        return None

    current_time = current_time or datetime.now(timezone.utc)
    gap_seconds = (current_time - last_seen_at).total_seconds()

    if gap_seconds >= GAP_THRESHOLD_SECONDS:
        return {
            "mmsi": mmsi,
            "anomaly_type": "AIS_GAP",
            "severity": "HIGH" if gap_seconds >= GAP_THRESHOLD_SECONDS * 2 else "MEDIUM",
            "details": {"gap_seconds": gap_seconds},
            "last_seen_at": last_seen_at,
        }
    return None


def check_sudden_maneuver(
    mmsi: str,
    previous_speed: Optional[float],
    current_speed: Optional[float],
    previous_course: Optional[float],
    current_course: Optional[float],
) -> Optional[Dict[str, Any]]:
    """Flag an abrupt speed or course change, which combined with a gap right
    after it is a stronger signal of intentional AIS shutdown than a random glitch."""
    if previous_speed is None or previous_course is None:
        return None

    speed_delta = abs((current_speed or 0) - previous_speed)
    course_delta = min(
        abs((current_course or 0) - previous_course),
        360 - abs((current_course or 0) - previous_course),
    )

    if speed_delta >= SUDDEN_SPEED_DELTA_KNOTS or course_delta >= SUDDEN_COURSE_DELTA_DEGREES:
        return {
            "mmsi": mmsi,
            "anomaly_type": "SUDDEN_MANEUVER",
            "severity": "MEDIUM",
            "details": {
                "speed_delta_knots": speed_delta,
                "course_delta_degrees": course_delta,
            },
            "last_seen_at": None,
        }
    return None
