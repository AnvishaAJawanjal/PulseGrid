"""Offline equirectangular map of the synthetic driving area."""
from datetime import datetime, timezone
from typing import Any

import altair as alt
import pandas as pd


def as_utc(timestamp: str) -> datetime:
    value = datetime.fromisoformat(timestamp)
    if value.tzinfo is None:
        raise ValueError("Observation timestamp requires a UTC offset")
    return value.astimezone(timezone.utc)


def freshness_warning(latest: datetime, now: datetime) -> str | None:
    age = (now - latest).total_seconds()
    if age > 20:
        return (f"Historical simulation · last selected reading is {int(age)} seconds old. "
                "The drive may have finished or paused.")
    if age < -5:
        return "Selected reading is ahead of UTC. Check the simulation start and system clock."
    return None


def speed_chart(frame: pd.DataFrame) -> alt.Chart:
    data = frame[["vehicle_id", "event_time", "speed_kph"]].copy()
    data["time"] = pd.to_datetime(data.event_time, utc=True, format="ISO8601")
    data["observed"] = data.time.dt.strftime("%Y-%m-%d %H:%M:%S UTC")
    return alt.Chart(data).mark_line(point=True).encode(
        x=alt.X("time:T", title="Time (UTC)", scale=alt.Scale(type="utc"),
                axis=alt.Axis(format="%H:%M:%S", tickCount=5)),
        y=alt.Y("speed_kph:Q", title="km/h"),
        color=alt.Color("vehicle_id:N", title=None,
                        legend=alt.Legend(orient="top", columns=5, symbolSize=60)),
        tooltip=[alt.Tooltip("vehicle_id:N", title="Vehicle"),
                 alt.Tooltip("observed:N", title="Observed"),
                 alt.Tooltip("speed_kph:Q", title="km/h")],
    ).properties(height=245)


def track_map(rows: list[dict[str, Any]]) -> str:
    tracks: dict[str, list[tuple[float, float]]] = {}
    for row in rows:
        loc = row["location"]
        if loc:
            tracks.setdefault(row["vehicle_id"], []).append(
                (loc["longitude"] * 111320, loc["latitude"] * 111320))
    if not tracks:
        return ""
    extent = max(3600, max(max(abs(x), abs(y) * 2) for points in tracks.values()
                           for x, y in points))
    scale = 374 / extent
    svg = ['<svg xmlns="http://www.w3.org/2000/svg" width="840" height="440" '
           'viewBox="0 0 840 440" font-family="Segoe UI, sans-serif">',
           '<rect width="840" height="440" fill="#0B1D2A" rx="18"/>',
           '<defs><pattern id="grid" width="42" height="42" patternUnits="userSpaceOnUse">'
           '<path d="M42 0H0V42" fill="none" stroke="#224152"/></pattern></defs>',
           '<rect width="840" height="440" fill="url(#grid)"/>',
           '<path d="M420 0V440 M0 220H840" stroke="#406078" stroke-dasharray="6 5"/>',
           '<text x="780" y="32" fill="#B4D8ED" font-size="17">↑ N</text>']
    for i in range(10):
        x = 420 + (i % 5 - 2)*1300*scale
        y = 220 - (i // 5 - 0.5)*1250*scale
        svg.append(f'<circle cx="{x}" cy="{y}" r="{(450+i%3*130)*scale}" '
                   'fill="none" stroke="#28465A" stroke-width="7"/>')
    for vehicle, points in tracks.items():
        path = " ".join(f"{420+x*scale:.1f},{220-y*scale:.1f}" for x, y in points)
        svg.append(f'<polyline points="{path}" stroke="#37B8AE" stroke-width="3" fill="none"/>')
    for vehicle, points in tracks.items():
        x, y = points[0]
        number = int(vehicle.split("-")[-1])
        svg.append(f'<g transform="translate({420+x*scale},{220-y*scale})">'
                   '<circle r="21" fill="#53F2C2" opacity="0.16"/>'
                   '<circle r="14" stroke="#B1FFE6" fill="#53E8BC"/>'
                   f'<text text-anchor="middle" y="5" font-size="14" font-weight="700" '
                   f'fill="#082C32">{number:02}</text></g>')
    svg.append(f'<path d="M24 405v6h{scale*1000}v-6" stroke="#B4D8ED" fill="none"/>'
               '<text x="24" y="397" fill="#B4D8ED" font-size="14">1 km</text></svg>')
    return "".join(svg)
