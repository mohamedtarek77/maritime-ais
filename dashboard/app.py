# """
# Streamlit dashboard: live vessel map + anomaly feed.

# Reads from the FastAPI serving layer (so the dashboard never touches Postgres
# or Kafka directly — a clean separation that also makes it trivial to swap the
# dashboard for a different frontend later).

# Run with: streamlit run dashboard/app.py
# """

# import os

# import pandas as pd
# import pydeck as pdk
# import requests
# import streamlit as st

# API_BASE_URL = os.getenv("API_BASE_URL", "http://localhost:8000")

# st.set_page_config(page_title="Maritime AIS Live Tracker", layout="wide")
# st.title("🚢 Maritime AIS Live Vessel Tracker — Strait of Hormuz")

# col1, col2 = st.columns([2, 1])


# def fetch(endpoint: str):
#     try:
#         resp = requests.get(f"{API_BASE_URL}{endpoint}", timeout=5)
#         resp.raise_for_status()
#         return resp.json()
#     except requests.RequestException as e:
#         st.error(f"Could not reach API at {API_BASE_URL}: {e}")
#         return []


# with col1:
#     st.subheader("Live vessel positions")

#     zones = fetch("/zones")
#     zone_options = ["All zones"] + zones if zones else ["All zones"]
#     selected_zone = st.selectbox("Filter by port / zone", zone_options)

#     endpoint = "/vessels/latest"
#     if selected_zone != "All zones":
#         endpoint += f"?zone={selected_zone}"
#     positions = fetch(endpoint)

#     if positions:
#         df = pd.DataFrame(positions)
#         st.pydeck_chart(
#             pdk.Deck(
#                 map_style=None,
#                 initial_view_state=pdk.ViewState(
#                     latitude=df["latitude"].mean(),
#                     longitude=df["longitude"].mean(),
#                     zoom=7,
#                     pitch=0,
#                 ),
#                 layers=[
#                     pdk.Layer(
#                         "ScatterplotLayer",
#                         data=df,
#                         get_position="[longitude, latitude]",
#                         get_radius=800,
#                         get_fill_color="[0, 128, 255, 160]",
#                         pickable=True,
#                     )
#                 ],
#                 tooltip={"text": "{vessel_name} ({mmsi})\nSpeed: {speed_knots} kn"},
#             )
#         )
#         st.dataframe(df, use_container_width=True, height=250)
#     else:
#         st.info("No vessel data yet — make sure the producer and consumer are running.")

# with col2:
#     st.subheader("⚠️ Recent anomalies")
#     anomalies = fetch("/anomalies")
#     if anomalies:
#         adf = pd.DataFrame(anomalies)
#         st.dataframe(adf, use_container_width=True, height=500)
#     else:
#         st.success("No anomalies detected recently.")

# st.caption("Data source: simulated AIS feed · Auto-refresh by re-running this page.")







"""
Streamlit dashboard: live global vessel map + anomaly feed.

Reads from the FastAPI serving layer.
The dashboard never connects directly to Postgres or Kafka.

Theme (dark navy / teal / amber) is set in .streamlit/config.toml —
drop that file next to this one so the card look applies automatically.

Run with:
    streamlit run dashboard/app.py
"""

import base64
import math
import os
import time
from datetime import datetime

import pandas as pd
import pydeck as pdk
import requests
import streamlit as st


# ============================================================
# CONFIGURATION
# ============================================================

API_BASE_URL = os.getenv("API_BASE_URL", "http://localhost:8000")
REFRESH_SECONDS = int(os.getenv("DASHBOARD_REFRESH_SECONDS", "5"))
TRAIL_LENGTH = int(os.getenv("DASHBOARD_TRAIL_LENGTH", "12"))
TREND_POINTS = int(os.getenv("DASHBOARD_TREND_POINTS", "40"))  # anomaly-trend history length

ACCENT_TEAL = "#2DD4BF"
ACCENT_AMBER = "#F0A94E"
ACCENT_RED = "#FF4B4B"
ACCENT_GRAY = "#9CA3AF"

st.set_page_config(
    page_title="Global Maritime AIS Tracker",
    page_icon="🚢",
    layout="wide",
)


# ============================================================
# SHIP ICONS
# ============================================================

def _make_ship_icon(fill: str, ring: str | None = None) -> str:
    ring_svg = (
        f'<circle cx="32" cy="32" r="28" fill="none" stroke="{ring}" stroke-width="3" opacity="0.55"/>'
        if ring else ""
    )
    svg = f"""
    <svg xmlns="http://www.w3.org/2000/svg" width="64" height="64" viewBox="0 0 64 64">
      {ring_svg}
      <path d="M32 6 L48 44 L32 34 L16 44 Z" fill="{fill}" stroke="white" stroke-width="2" stroke-linejoin="round"/>
      <circle cx="32" cy="34" r="3.5" fill="white"/>
    </svg>
    """.strip()
    encoded = base64.b64encode(svg.encode("utf-8")).decode("utf-8")
    return f"data:image/svg+xml;base64,{encoded}"


ICON_NORMAL = {"url": _make_ship_icon(ACCENT_TEAL), "width": 64, "height": 64, "anchorY": 34}
ICON_ANOMALY = {"url": _make_ship_icon(ACCENT_RED, ring=ACCENT_RED), "width": 64, "height": 64, "anchorY": 34}


def anomaly_color(anomaly_type: str) -> str:
    if anomaly_type == "AIS_GAP":
        return ACCENT_RED
    if anomaly_type == "SUDDEN_MANEUVER":
        return ACCENT_AMBER
    if anomaly_type == "ISOLATION_FOREST_ML":
        return ACCENT_TEAL
    return ACCENT_GRAY


# ============================================================
# HEADER
# ============================================================

st.title("🚢 Global Maritime AIS Live Vessel Tracker")
st.caption("Real-time simulated AIS vessel tracking across major ports and maritime zones worldwide.")


# ============================================================
# API HELPER
# ============================================================

def fetch(endpoint: str):
    try:
        response = requests.get(f"{API_BASE_URL}{endpoint}", timeout=5)
        response.raise_for_status()
        return response.json()
    except requests.RequestException as e:
        st.error(f"Could not reach API at {API_BASE_URL}: {e}")
        return []


# ============================================================
# SIDEBAR
# ============================================================

st.sidebar.header("Dashboard Settings")

auto_refresh = st.sidebar.checkbox("Auto refresh", value=True)
refresh_seconds = (
    st.sidebar.slider("Refresh interval (seconds)", 2, 60, REFRESH_SECONDS)
    if auto_refresh else REFRESH_SECONDS
)
show_trails = st.sidebar.checkbox("Show motion trails", value=True)
show_pulse = st.sidebar.checkbox("Pulse anomalous vessels", value=True)

st.sidebar.markdown("---")
st.sidebar.markdown("**Legend**")
st.sidebar.markdown("🟦 Normal vessel &nbsp;&nbsp; 🟥 Flagged anomaly")

zones = fetch("/zones")
zone_options = ["All zones"] + sorted(zones) if zones else ["All zones"]
selected_zone = st.sidebar.selectbox("Filter by port / zone", zone_options)


# ============================================================
# DATA
# ============================================================

endpoint = "/vessels/latest"
if selected_zone != "All zones":
    endpoint += f"?zone={selected_zone}"

positions = fetch(endpoint)
anomalies = fetch("/anomalies")

df = pd.DataFrame(positions) if positions else pd.DataFrame()
adf = pd.DataFrame(anomalies) if anomalies else pd.DataFrame()

anomaly_mmsis = set(adf["mmsi"]) if not adf.empty and "mmsi" in adf.columns else set()

total_vessels = len(df) if not df.empty else 0
active_zones = df["zone"].nunique() if not df.empty and "zone" in df.columns else 0
average_speed = df["speed_knots"].mean() if not df.empty and "speed_knots" in df.columns else 0
flagged_now = len(anomaly_mmsis & set(df["mmsi"])) if not df.empty and "mmsi" in df.columns else 0


# ============================================================
# METRIC CARDS
# ============================================================

metric_defs = [
    ("🚢", "Active Vessels", total_vessels),
    ("🌍", "Active Zones", active_zones),
    ("⚓", "Available Zones", len(zones)),
    ("📡", "Avg Speed", f"{average_speed:.1f} kn"),
    ("🔴", "Flagged Now", flagged_now),
]

cards = st.columns(5)
for card, (icon, label, value) in zip(cards, metric_defs):
    with card:
        with st.container(border=True):
            st.markdown(f"<span style='color:{ACCENT_TEAL};font-size:0.85rem'>{icon} {label}</span>", unsafe_allow_html=True)
            st.markdown(f"<div style='font-size:2rem;font-weight:700;color:{ACCENT_AMBER}'>{value}</div>", unsafe_allow_html=True)

st.write("")


# ============================================================
# TRAIL HISTORY
# ============================================================

if "vessel_trails" not in st.session_state:
    st.session_state.vessel_trails = {}

if not df.empty and "mmsi" in df.columns:
    trails = st.session_state.vessel_trails
    for _, row in df.iterrows():
        mmsi = row["mmsi"]
        point = [row["longitude"], row["latitude"]]
        history = trails.get(mmsi, [])
        if not history or history[-1] != point:
            history.append(point)
        trails[mmsi] = history[-TRAIL_LENGTH:]
    st.session_state.vessel_trails = {m: p for m, p in trails.items() if m in set(df["mmsi"])}


# ============================================================
# ANOMALY TREND HISTORY (built live from real flagged_now each rerun)
# ============================================================

if "anomaly_trend" not in st.session_state:
    st.session_state.anomaly_trend = []

st.session_state.anomaly_trend.append({"time": datetime.now(), "flagged": flagged_now})
st.session_state.anomaly_trend = st.session_state.anomaly_trend[-TREND_POINTS:]


# ============================================================
# MAP + ANOMALY LIST
# ============================================================

col1, col2 = st.columns([3, 1])

with col1:
    with st.container(border=True):
        st.subheader("🌍 Live Global Vessel Positions")

        if not df.empty:
            df["mmsi"] = df["mmsi"].astype(str) if "mmsi" in df.columns else df.index.astype(str)
            df["course_angle"] = (df["course"] if "course" in df.columns else 0)
            df["course_angle"] = df["course_angle"].fillna(0)
            df["is_anomaly"] = df["mmsi"].isin({str(m) for m in anomaly_mmsis})
            df["icon_data"] = df["is_anomaly"].apply(lambda a: ICON_ANOMALY if a else ICON_NORMAL)

            center_lat = df["latitude"].mean()
            center_lon = df["longitude"].mean()
            zoom_level = 1.5 if selected_zone == "All zones" else 7

            layers = []

            if show_trails:
                trail_rows = [
                    {"mmsi": m, "path": pts}
                    for m, pts in st.session_state.vessel_trails.items()
                    if len(pts) > 1
                ]
                if trail_rows:
                    layers.append(pdk.Layer(
                        "PathLayer", data=pd.DataFrame(trail_rows), get_path="path",
                        get_color=[45, 212, 191, 90], get_width=2, width_min_pixels=1, pickable=False,
                    ))

            if show_pulse and not adf.empty:
                pulse = (math.sin(time.time() * 1.5) + 1) / 2
                anomaly_points = df[df["is_anomaly"]]
                if not anomaly_points.empty:
                    layers.append(pdk.Layer(
                        "ScatterplotLayer", data=anomaly_points, get_position=["longitude", "latitude"],
                        get_radius=3000 + pulse * 5000, get_fill_color=[255, 75, 75, 70],
                        stroked=False, pickable=False,
                    ))

            layers.append(pdk.Layer(
                "IconLayer", data=df, get_icon="icon_data", get_position=["longitude", "latitude"],
                get_angle="course_angle", get_size=4, size_scale=10,
                size_min_pixels=18, size_max_pixels=40, pickable=True,
            ))

            tooltip = {
                "html": """
                <b>🚢 {vessel_name}</b><br/>
                MMSI: {mmsi}<br/>IMO: {imo}<br/>Zone: {zone}<br/>
                Speed: {speed_knots} kn<br/>Course: {course}°<br/>Destination: {destination}
                """,
                "style": {"backgroundColor": "#121B2E", "color": "white"},
            }

            deck = pdk.Deck(
                map_style=None,
                initial_view_state=pdk.ViewState(latitude=center_lat, longitude=center_lon, zoom=zoom_level, pitch=0),
                layers=layers,
                tooltip=tooltip,
            )
            st.pydeck_chart(deck, use_container_width=True)
        else:
            st.info("No vessel data yet. Make sure the producer, consumer, and FastAPI service are running.")

with col2:
    with st.container(border=True):
        st.subheader("⚠️ Flagged Anomalies")

        if not adf.empty:
            for _, row in adf.head(8).iterrows():
                atype = row.get("anomaly_type", "UNKNOWN")
                color = anomaly_color(atype)
                vessel = row.get("vessel_name") or row.get("mmsi", "Unknown")
                mmsi = row.get("mmsi", "")
                with st.container(border=True):
                    st.markdown(
                        f"<div style='border-left:4px solid {color};padding-left:10px'>"
                        f"<b style='color:{color}'>● {atype.replace('_', ' ').title()}</b><br/>"
                        f"<span style='color:{ACCENT_GRAY};font-size:0.85rem'>{vessel} · MMSI {mmsi}</span>"
                        f"</div>",
                        unsafe_allow_html=True,
                    )
        else:
            st.success("No anomalies detected recently.")


# ============================================================
# ANOMALY TREND CHART
# ============================================================

with st.container(border=True):
    st.subheader("📈 Flagged-Vessel Trend")
    trend_df = pd.DataFrame(st.session_state.anomaly_trend).set_index("time")
    st.line_chart(trend_df, y="flagged", height=180)
    st.caption("Live count of currently-flagged vessels, sampled on each dashboard refresh.")


# ============================================================
# VESSEL TABLE
# ============================================================

with st.container(border=True):
    st.subheader("🚢 Current Vessel Fleet")
    if not df.empty:
        preferred_columns = [
            "vessel_name", "mmsi", "imo", "zone", "latitude", "longitude",
            "speed_knots", "course", "heading", "destination", "vessel_type", "timestamp",
        ]
        available_columns = [c for c in preferred_columns if c in df.columns]
        display_df = df[available_columns] if available_columns else df
        st.dataframe(display_df, use_container_width=True, height=350)
    else:
        st.info("No vessels available.")


# ============================================================
# FOOTER
# ============================================================

st.caption(f"Data source: simulated global AIS feed · FastAPI: {API_BASE_URL}")

if auto_refresh:
    time.sleep(refresh_seconds)
    st.rerun()