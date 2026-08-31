"""
FastAPI serving layer for the maritime AIS pipeline.

Exposes the cleaned data sitting in Postgres to the Streamlit dashboard (or any
other client, e.g. a future React frontend) without those clients needing to
know anything about Kafka, Postgres schemas, or the anomaly detection internals.
"""

import os
from datetime import datetime
from typing import List, Optional

import psycopg2
import psycopg2.extras
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel

load_dotenv()

PG_CONFIG = dict(
    host=os.getenv("POSTGRES_HOST", "localhost"),
    port=os.getenv("POSTGRES_PORT", "5432"),
    dbname=os.getenv("POSTGRES_DB", "maritime_ais"),
    user=os.getenv("POSTGRES_USER", "ais_user"),
    password=os.getenv("POSTGRES_PASSWORD", "ais_password"),
)

app = FastAPI(title="Maritime AIS API", version="1.0")


def get_connection():
    return psycopg2.connect(**PG_CONFIG, cursor_factory=psycopg2.extras.RealDictCursor)


class VesselPosition(BaseModel):
    mmsi: str
    vessel_name: Optional[str]
    zone: Optional[str]
    latitude: float
    longitude: float
    speed_knots: Optional[float]
    course_degrees: Optional[float]
    nav_status: Optional[str]
    message_timestamp: datetime


class Anomaly(BaseModel):
    mmsi: str
    anomaly_type: str
    severity: str
    details: dict
    detected_at: datetime


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/vessels/latest", response_model=List[VesselPosition])
def latest_positions(limit: int = Query(100, le=500), zone: Optional[str] = Query(None)):
    """Latest known position for each vessel (one row per MMSI), optionally
    filtered to a single zone (e.g. ?zone=rotterdam)."""
    query = """
        SELECT DISTINCT ON (mmsi)
            mmsi, vessel_name, zone, latitude, longitude, speed_knots,
            course_degrees, nav_status, message_timestamp
        FROM vessel_positions
        WHERE (%(zone)s IS NULL OR zone = %(zone)s)
        ORDER BY mmsi, message_timestamp DESC
        LIMIT %(limit)s
    """
    with get_connection() as conn, conn.cursor() as cur:
        cur.execute(query, {"zone": zone, "limit": limit})
        return cur.fetchall()


@app.get("/zones")
def list_zones():
    """Distinct zones currently present in the data, for populating a
    dashboard filter dropdown."""
    query = "SELECT DISTINCT zone FROM vessel_positions WHERE zone IS NOT NULL ORDER BY zone"
    with get_connection() as conn, conn.cursor() as cur:
        cur.execute(query)
        return [row["zone"] for row in cur.fetchall()]


@app.get("/vessels/{mmsi}/history", response_model=List[VesselPosition])
def vessel_history(mmsi: str, limit: int = Query(200, le=2000)):
    query = """
        SELECT mmsi, vessel_name, zone, latitude, longitude, speed_knots,
               course_degrees, nav_status, message_timestamp
        FROM vessel_positions
        WHERE mmsi = %s
        ORDER BY message_timestamp DESC
        LIMIT %s
    """
    with get_connection() as conn, conn.cursor() as cur:
        cur.execute(query, (mmsi, limit))
        rows = cur.fetchall()
    if not rows:
        raise HTTPException(status_code=404, detail=f"No data for MMSI {mmsi}")
    return rows


@app.get("/anomalies", response_model=List[Anomaly])
def recent_anomalies(limit: int = Query(50, le=500)):
    query = """
        SELECT mmsi, anomaly_type, severity, details, detected_at
        FROM anomalies
        ORDER BY detected_at DESC
        LIMIT %s
    """
    with get_connection() as conn, conn.cursor() as cur:
        cur.execute(query, (limit,))
        return cur.fetchall()
