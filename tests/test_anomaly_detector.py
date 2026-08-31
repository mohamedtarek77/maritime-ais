import sys
import os
from datetime import datetime, timedelta, timezone

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from consumer.anomaly_detector import (  # noqa: E402
    check_ais_gap,
    check_sudden_maneuver,
    GAP_THRESHOLD_SECONDS,
)


def test_no_gap_when_recent():
    now = datetime.now(timezone.utc)
    last_seen = now - timedelta(seconds=60)
    assert check_ais_gap("123456789", last_seen, now) is None


def test_gap_flagged_when_over_threshold():
    now = datetime.now(timezone.utc)
    last_seen = now - timedelta(seconds=GAP_THRESHOLD_SECONDS + 10)
    result = check_ais_gap("123456789", last_seen, now)
    assert result is not None
    assert result["anomaly_type"] == "AIS_GAP"
    assert result["severity"] == "MEDIUM"


def test_gap_flagged_high_severity_when_very_long():
    now = datetime.now(timezone.utc)
    last_seen = now - timedelta(seconds=GAP_THRESHOLD_SECONDS * 3)
    result = check_ais_gap("123456789", last_seen, now)
    assert result["severity"] == "HIGH"


def test_no_anomaly_without_previous_state():
    assert check_sudden_maneuver("123456789", None, 12.0, None, 90.0) is None


def test_sudden_speed_change_flagged():
    result = check_sudden_maneuver("123456789", 10.0, 20.0, 90.0, 92.0)
    assert result is not None
    assert result["anomaly_type"] == "SUDDEN_MANEUVER"


def test_sudden_course_change_flagged():
    result = check_sudden_maneuver("123456789", 10.0, 10.5, 10.0, 200.0)
    assert result is not None


def test_normal_movement_not_flagged():
    result = check_sudden_maneuver("123456789", 10.0, 10.5, 90.0, 92.0)
    assert result is None
