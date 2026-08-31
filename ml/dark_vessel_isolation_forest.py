"""
Unsupervised anomaly detection for AIS vessel positions using Isolation Forest.

This is the v2 upgrade path mentioned throughout the README: consumer/anomaly_detector.py's
rule-based checks (AIS_GAP, SUDDEN_MANEUVER) are an explainable, hand-written baseline.
This script instead learns "what does normal vessel movement look like" directly from
the data, using scikit-learn's IsolationForest, and flags points that don't fit that
learned pattern — without anyone having to hand-pick a speed/course threshold.

Deliberately NOT a real-time/streaming detector — it's designed to run as a periodic
BATCH job — orchestrated automatically by the `airflow` service (see
airflow/dags/daily_aggregation_dag.py), which is what actually calls this module
on a schedule),
scoring recent positions on a schedule. This mirrors how unsupervised anomaly models
are commonly deployed in practice: too expensive/unstable to retrain and score on
every single message, cheap and stable to run on a schedule.

Run manually with:
    python ml/dark_vessel_isolation_forest.py

Requires scikit-learn in addition to requirements.txt:
    pip install scikit-learn

kept as a separate install on purpose — not everyone running the base pipeline
needs the ML dependency.
"""

import os

import numpy as np
import pandas as pd
import psycopg2
import psycopg2.extras
from dotenv import load_dotenv
from sklearn.ensemble import IsolationForest

load_dotenv()

PG_CONFIG = dict(
    host=os.getenv("POSTGRES_HOST", "localhost"),
    port=os.getenv("POSTGRES_PORT", "5432"),
    dbname=os.getenv("POSTGRES_DB", "maritime_ais"),
    user=os.getenv("POSTGRES_USER", "ais_user"),
    password=os.getenv("POSTGRES_PASSWORD", "ais_password"),
)

# Fraction of points the model expects to be anomalous. This is a real,
# consequential modeling choice worth defending in an interview: too high and
# you flag routine noise; too low and you miss real dark-vessel events.
CONTAMINATION = 0.02

FEATURE_COLUMNS = ["speed_knots", "speed_delta", "course_delta", "time_delta_seconds"]

# Isolation Forest needs a reasonable sample to learn "normal" from; below
# this many rows, skip scoring rather than fit a meaningless model.
MIN_ROWS_TO_SCORE = 20


def fetch_positions(conn, lookback_hours: int = 24) -> pd.DataFrame:
    query = f"""
        SELECT mmsi, zone, latitude, longitude, speed_knots, course_degrees,
               message_timestamp
        FROM vessel_positions
        WHERE message_timestamp >= NOW() - INTERVAL '{lookback_hours} hours'
        ORDER BY mmsi, message_timestamp
    """
    return pd.read_sql(query, conn)


def circular_diff(current: pd.Series, previous: pd.Series) -> pd.Series:
    """Shortest angular distance between two course headings, vectorized."""
    raw_diff = (current - previous).abs()
    return np.minimum(raw_diff, 360 - raw_diff)


def engineer_features(df: pd.DataFrame) -> pd.DataFrame:
    """Adds per-vessel deltas: how much speed/course changed and how much
    time passed since that vessel's previous message. The first message for
    each vessel has no "previous" to compare to, so its deltas are set to 0
    (treated as neutral, not anomalous, by construction)."""
    df = df.sort_values(["mmsi", "message_timestamp"]).copy()

    grouped = df.groupby("mmsi")
    df["prev_speed"] = grouped["speed_knots"].shift(1)
    df["prev_course"] = grouped["course_degrees"].shift(1)
    df["prev_timestamp"] = grouped["message_timestamp"].shift(1)

    df["speed_delta"] = (df["speed_knots"] - df["prev_speed"]).abs().fillna(0.0)
    df["course_delta"] = circular_diff(df["course_degrees"], df["prev_course"]).fillna(0.0)
    df["time_delta_seconds"] = (
        (df["message_timestamp"] - df["prev_timestamp"]).dt.total_seconds().fillna(0.0)
    )

    return df.drop(columns=["prev_speed", "prev_course", "prev_timestamp"])


def detect_anomalies(df: pd.DataFrame, contamination: float = CONTAMINATION) -> pd.DataFrame:
    """Fits IsolationForest on the engineered features and scores every row.
    Lower anomaly_score = more anomalous (matches scikit-learn's convention)."""
    df = df.copy()

    if len(df) < MIN_ROWS_TO_SCORE:
        df["is_anomaly"] = False
        df["anomaly_score"] = 0.0
        return df

    model = IsolationForest(
        n_estimators=200,
        contamination=contamination,
        random_state=42,  # fixed seed: reproducible results — "which vessels
                           # get flagged" shouldn't change between two runs on
                           # the same data, which matters for a demo.
    )
    features = df[FEATURE_COLUMNS]
    predictions = model.fit_predict(features)  # -1 = anomaly, 1 = normal
    scores = model.decision_function(features)

    df["is_anomaly"] = predictions == -1
    df["anomaly_score"] = scores
    return df


def severity_from_score(score: float, low_threshold: float = -0.05) -> str:
    return "HIGH" if score < low_threshold else "MEDIUM"


def write_anomalies(conn, flagged: pd.DataFrame) -> int:
    if flagged.empty:
        return 0

    cur = conn.cursor()
    for _, row in flagged.iterrows():
        details = {
            "speed_knots": row["speed_knots"],
            "speed_delta": round(row["speed_delta"], 2),
            "course_delta_degrees": round(row["course_delta"], 2),
            "time_delta_seconds": round(row["time_delta_seconds"], 1),
            "anomaly_score": round(float(row["anomaly_score"]), 4),
            "zone": row["zone"],
        }
        cur.execute(
            """INSERT INTO anomalies (mmsi, anomaly_type, severity, details, last_seen_at)
               VALUES (%s, %s, %s, %s, %s)""",
            (
                row["mmsi"],
                "ISOLATION_FOREST_ML",
                severity_from_score(row["anomaly_score"]),
                psycopg2.extras.Json(details),
                row["message_timestamp"],
            ),
        )
    conn.commit()
    cur.close()
    return len(flagged)


def main():
    conn = psycopg2.connect(**PG_CONFIG)
    try:
        df = fetch_positions(conn)
        if df.empty:
            print("No vessel_positions in the lookback window — nothing to score.")
            return

        df = engineer_features(df)
        df = detect_anomalies(df)

        flagged = df[df["is_anomaly"]]
        written = write_anomalies(conn, flagged)

        print(
            f"Scored {len(df)} positions across {df['mmsi'].nunique()} vessels. "
            f"Flagged {len(flagged)} as anomalous, wrote {written} to the anomalies table."
        )
    finally:
        conn.close()


if __name__ == "__main__":
    main()
