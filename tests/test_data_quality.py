import sys
import os

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from consumer.data_quality import is_valid_message  # noqa: E402


def valid_message(**overrides):
    base = {
        "mmsi": "410000001",
        "latitude": 25.9,
        "longitude": 56.2,
        "speed_knots": 12.5,
    }
    base.update(overrides)
    return base


def test_accepts_a_normal_message():
    assert is_valid_message(valid_message()) is True


def test_rejects_missing_mmsi():
    msg = valid_message(mmsi="")
    assert is_valid_message(msg) is False


def test_rejects_latitude_out_of_range():
    assert is_valid_message(valid_message(latitude=120.0)) is False


def test_rejects_longitude_out_of_range():
    assert is_valid_message(valid_message(longitude=-200.0)) is False


def test_rejects_negative_speed():
    assert is_valid_message(valid_message(speed_knots=-5.0)) is False


def test_rejects_ais_not_available_speed_placeholder():
    # AIS encodes "speed not available" as 102.3 knots — should be filtered out
    assert is_valid_message(valid_message(speed_knots=102.3)) is False


def test_rejects_non_numeric_fields():
    assert is_valid_message(valid_message(latitude="not-a-number")) is False


def test_rejects_missing_required_field():
    msg = valid_message()
    del msg["speed_knots"]
    assert is_valid_message(msg) is False
