from datetime import datetime, timedelta, timezone
from random import Random
from uuid import NAMESPACE_URL, uuid5

from .schema import Event, FLEET

START = datetime(2026, 1, 1, tzinfo=timezone.utc)


def simulate(seed: int = 42, ticks: int = 100) -> list[Event]:
    rng = Random(seed)
    distances = [rng.uniform(1000, 9000) for _ in FLEET]
    speeds = [rng.uniform(25, 75) for _ in FLEET]
    events = []
    for tick in range(ticks):
        timestamp = (START + timedelta(seconds=tick)).isoformat()
        for i, vehicle in enumerate(FLEET):
            speeds[i] = min(110, max(0, speeds[i] + rng.uniform(-4, 4)))
            distances[i] += speeds[i] / 3600
            identity = f"pulsegrid/v1/{seed}/{vehicle}/{timestamp}"
            events.append(Event(
                schema_version=1, event_id=str(uuid5(NAMESPACE_URL, identity)),
                vehicle_id=vehicle, source="synthetic-simulator",
                event_time=timestamp, sequence=tick, ignition_on=True,
                speed_kph=round(speeds[i], 2), odometer_km=round(distances[i], 4),
                heading_deg=i * 36.0, fuel_pct=round(90 - i - tick * 0.001, 3),
                engine_temp_c=round(rng.uniform(85, 92), 1),
                battery_voltage_v=round(rng.uniform(13.5, 14.5), 2),
            ))
    return events
