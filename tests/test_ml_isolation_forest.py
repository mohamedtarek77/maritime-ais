import sys
import os

import numpy as np
import pandas as pd

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from ml.dark_vessel_isolation_forest import (  # noqa: E402
    circular_diff,
    engineer_features,
    detect_anomalies,
)


def test_circular_diff_handles_wraparound():
    current = pd.Series([350.0, 10.0])
    previous = pd.Series([10.0, 350.0])
    result = circular_diff(current, previous)
    assert list(result) == [20.0, 20.0]


def make_synthetic_positions(n_per_vessel=15, seed=0):
    rng = np.random.default_rng(seed)
    rows = []
    base_time = pd.Timestamp("2026-01-01T00:00:00Z")
    for mmsi in ["100", "200"]:
        speed, course = 12.0, 90.0
        for i in range(n_per_vessel):
            speed += rng.uniform(-0.3, 0.3)
            course = (course + rng.uniform(-2, 2)) % 360
            rows.append(
                {
                    "mmsi": mmsi,
                    "zone": "test_zone",
                    "latitude": 25.0,
                    "longitude": 55.0,
                    "speed_knots": speed,
                    "course_degrees": course,
                    "message_timestamp": base_time + pd.Timedelta(seconds=3 * i),
                }
            )
    return pd.DataFrame(rows)


def test_engineer_features_first_row_per_vessel_has_zero_deltas():
    df = engineer_features(make_synthetic_positions())
    first_rows = df.groupby("mmsi").first()
    assert (first_rows["speed_delta"] == 0.0).all()
    assert (first_rows["course_delta"] == 0.0).all()


def test_engineer_features_time_delta_matches_send_interval():
    df = engineer_features(make_synthetic_positions())
    non_first = df.groupby("mmsi").apply(lambda g: g.iloc[1:]).reset_index(drop=True)
    assert (non_first["time_delta_seconds"] == 3.0).all()


def test_detect_anomalies_flags_obvious_outlier():
    df = engineer_features(make_synthetic_positions(n_per_vessel=20))

    outlier_idx = df[df["mmsi"] == "100"].index[10]
    df.loc[outlier_idx, "speed_delta"] = 40.0
    df.loc[outlier_idx, "course_delta"] = 170.0
    df.loc[outlier_idx, "speed_knots"] = 45.0

    scored = detect_anomalies(df, contamination=0.05)

    most_anomalous_idx = scored["anomaly_score"].idxmin()
    assert most_anomalous_idx == outlier_idx
    assert bool(scored.loc[outlier_idx, "is_anomaly"]) is True


def test_detect_anomalies_skips_tiny_batches():
    df = engineer_features(make_synthetic_positions(n_per_vessel=3))  # 6 rows total
    scored = detect_anomalies(df)
    assert not scored["is_anomaly"].any()
