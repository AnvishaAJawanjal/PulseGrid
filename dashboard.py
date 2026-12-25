"""PulseGrid operator view. Data access is exclusively through FastAPI."""
import os
from datetime import datetime, timedelta, timezone

import httpx
import pandas as pd
import streamlit as st

from pulsegrid.schema import FLEET
from pulsegrid.tracking import as_utc, freshness_warning, speed_chart, track_map

st.set_page_config(page_title="PulseGrid · Fleet operations", page_icon="◈", layout="wide")
st.markdown("""
<style>
.block-container {padding-top:3rem;max-width:1480px}
[data-testid="stMetric"] {background:#112533;border:1px solid #244150;
padding:14px 18px;border-radius:14px}
[data-testid="stMetricValue"] {color:#80F4D0;font-weight:600}
</style>
""", unsafe_allow_html=True)
st.badge("SIMULATED DATA   /   LOCAL DEMO", color="green")
st.title("PulseGrid  ·  Fleet operations")
left, middle, right = st.columns([3, 2, 2], vertical_alignment="bottom")
vehicle = left.selectbox("Vehicle", ["All vehicles", *FLEET])
minutes = middle.selectbox("Time window", [1, 5, 15, 60], index=1,
                           format_func=lambda x: f"Last {x} min")
live = right.toggle("Refresh every 5 seconds", True)
base = f"http://127.0.0.1:{int(os.getenv('PULSEGRID_API_PORT', '8000'))}"


@st.fragment(run_every=5 if live else None)
def render() -> None:
    filters = {} if vehicle == "All vehicles" else {"vehicle": vehicle}
    try:
        with httpx.Client(base_url=base, timeout=6, trust_env=False) as client:
            rows = client.get("/fleet/window", params={**filters, "minutes": minutes}
                              ).raise_for_status().json()
            if not rows:
                st.info("No observations in this window. Start the demo or widen the filter.")
                return
            latest = as_utc(rows[0]["event_time"])
            anchor = client.get("/fleet/summary").raise_for_status().json()["latest_event_time"]
            end = as_utc(anchor) + timedelta(microseconds=1)
            alerts = client.get("/anomalies", params={
                **filters, "limit": 12, "start": (end - timedelta(minutes=minutes)).isoformat(),
                "end": end.isoformat(),
            }).raise_for_status().json()
    except (httpx.HTTPError, ValueError, KeyError, TypeError):
        st.error("Telemetry unavailable. Check FastAPI and database readiness.")
        return

    warning = freshness_warning(latest, datetime.now(timezone.utc))
    if warning:
        st.warning(warning)
    st.caption(f"Last selected observation · {latest:%Y-%m-%d %H:%M:%S} UTC  |  "
               f"{len(rows)} samples · up to 100 per vehicle · window ends at fleet latest")
    frame = pd.DataFrame(rows)
    current = frame.drop_duplicates("vehicle_id")
    fuel = current.fuel_pct.dropna().mean()
    cards = st.columns(4)
    cards[0].metric("Reporting", len(current))
    cards[1].metric("Moving", int((current.status == "moving").sum()))
    cards[2].metric("Mean speed", f"{current.speed_kph.mean():.1f} km/h")
    cards[3].metric("Mean fuel", "N/A" if pd.isna(fuel) else f"{fuel:.1f}%")
    map_area, feed = st.columns([1.9, 1])
    with map_area:
        st.subheader("Vehicle tracks")
        svg = track_map(rows)
        if svg:
            st.image(svg, width="stretch")
            st.caption("Synthetic circuit · grid origin 0° N, 0° E · markers show last known fixes")
        else:
            st.info("No coordinates recorded. Run the synthetic drive for moving tracks.")
    with feed:
        st.subheader("Recent alerts")
        with st.container(height=350):
            if not alerts:
                st.success("No alerts in this window.")
            for a in alerts:
                st.badge(a["severity"].upper(), color="red" if a["severity"] == "high" else "orange")
                st.markdown(f'**{a["vehicle_id"]}** · {as_utc(a["event_time"]):%H:%M:%S} UTC')
                st.caption(a["reason"])
    speed, levels = st.columns(2)
    speed.subheader("Speed · km/h")
    speed.altair_chart(speed_chart(frame), width="stretch")
    levels.subheader("Fuel · %")
    if frame.fuel_pct.notna().any():
        levels.bar_chart(current, x="vehicle_id", y="fuel_pct", color="#60C0FF", height=245)
    else:
        levels.info("No fuel readings")
    st.subheader("Latest observations")
    current = current.assign(event_time=current.event_time.map(
        lambda value: as_utc(value).strftime("%Y-%m-%d %H:%M:%S UTC")))
    st.dataframe(current[["vehicle_id", "status", "speed_kph", "fuel_pct", "engine_temp_c",
                          "event_time"]], hide_index=True, width="stretch")


render()
