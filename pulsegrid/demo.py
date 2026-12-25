"""A finite live drive through a synthetic grid near the coordinate origin."""
import argparse
from datetime import datetime, timedelta, timezone
from math import atan2, cos, degrees, sin
from time import monotonic, sleep
from uuid import NAMESPACE_URL, uuid5

from . import broker
from .processor import drain
from .schema import Event, FLEET
from .simulator import simulate
from .storage import connect


def drive(start: datetime, ticks: int, seed: int = 82) -> list[Event]:
    if start.tzinfo is None:
        raise ValueError("start requires a UTC offset")
    start = start.astimezone(timezone.utc)
    angles = [i * 0.63 for i in range(len(FLEET))]
    events = []
    for original in simulate(seed, ticks):
        i = FLEET.index(original.vehicle_id)
        t = original.sequence
        when = (start + timedelta(seconds=2*t)).isoformat()
        row = original.model_dump()
        row.update(source="synthetic-drive", event_time=when,
                   event_id=str(uuid5(NAMESPACE_URL, f"drive/1/{seed}/{i}/{when}")))
        if i == 2 and t % 24 == 1:
            row["engine_temp_c"] = 118.0
        if i == 7 and t % 30 == 0:
            row["battery_voltage_v"] = 11.8
        if i == 4 and t % 20 == 4:
            row["speed_kph"] = 114.0
        if i == 8 and t % 16 < 5:
            row["speed_kph"] = 0.0
        row["fuel_pct"] = round(max(0, 95 - i * 7 - t * 0.015), 2)
        radius = 450 + (i % 3) * 130
        distance = row["speed_kph"] * 2 / 3.6
        if t:
            angles[i] += distance / radius
            row["odometer_km"] = round(events[-len(FLEET)].odometer_km + distance / 1000, 5)
        angle = angles[i]
        row["location"] = {
            "latitude": round(((i // 5 - 0.5)*1250 + radius*sin(angle))/111320, 7),
            "longitude": round(((i % 5 - 2)*1300 + radius*cos(angle))/111320, 7),
        }
        row["heading_deg"] = degrees(atan2(-sin(angle), cos(angle))) % 360
        events.append(Event(**row))
    return events


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--ticks", type=int, choices=range(1, 601), metavar="1..600", default=150)
    parser.add_argument("--start", type=datetime.fromisoformat)
    parser.add_argument("--seed", type=int, default=82)
    args = parser.parse_args()
    broker.ensure_topic()
    start = args.start or datetime.now(timezone.utc).replace(microsecond=0)
    events = drive(start, args.ticks, args.seed)
    with connect() as db:
        clock = monotonic()
        for t in range(args.ticks):
            sleep(max(0, clock + 2*t - monotonic()))
            broker.publish(events[t*10:t*10+10], False)
            print(t+1, drain(db), flush=True)


if __name__ == "__main__":
    main()
