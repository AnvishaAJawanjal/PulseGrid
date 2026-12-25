import json
from collections import Counter

import pytest

from pulsegrid.broker import Verifier
from pulsegrid.schema import FLEET, decode
from pulsegrid.simulator import simulate

EVENT = simulate(ticks=1)[0]
KEY = EVENT.vehicle_id.encode()


def payload(**changes: object) -> bytes:
    return json.dumps(EVENT.model_dump() | changes).encode()


def test_replay() -> None:
    batch = simulate()
    assert batch == simulate(42)
    assert batch[0] != simulate(43)[0]
    assert len({e.event_id for e in batch}) == 1000
    assert Counter(e.vehicle_id for e in batch) == dict.fromkeys(FLEET, 100)
    for vehicle in FLEET:
        assert [e.sequence for e in batch if e.vehicle_id == vehicle] == list(range(100))


@pytest.mark.parametrize("field,value", [
    ("schema_version", 2), ("schema_version", True), ("schema_version", "1"),
    ("sequence", -1), ("speed_kph", 301), ("speed_kph", "50"),
    ("speed_kph", float("nan")), ("speed_kph", True), ("heading_deg", 360),
    ("odometer_km", -1), ("fuel_pct", 101), ("engine_temp_c", -41),
    ("battery_voltage_v", 101), ("ignition_on", 1), ("event_id", "bad"),
    ("event_time", "2026-01-01T00:00:00"), ("vehicle_id", "unknown"),
    ("source", ""), ("location", {"latitude": 0}),
    ("location", {"latitude": 91, "longitude": 0}),
])
def test_invalid(field: str, value: object) -> None:
    with pytest.raises(ValueError, match=field):
        decode(KEY, payload(**{field: value}))


@pytest.mark.parametrize("data", [b"{", b"{}", None, b"x" * 4097, b"\xff", payload(extra=1)])
def test_bad_envelope(data: bytes | None) -> None:
    with pytest.raises(ValueError):
        decode(KEY, data)


def test_bounds_and_optional_values() -> None:
    event = decode(KEY, payload(speed_kph=300, heading_deg=None, fuel_pct=0,
                                event_time="2026-01-01T05:30:00+05:30"))
    assert event.event_time == "2026-01-01T00:00:00+00:00"
    assert event.heading_deg is None and event.fuel_pct == 0
    assert decode(KEY, EVENT.model_dump_json(exclude_none=True).encode()) == EVENT


def test_verifier_rejections() -> None:
    batch = simulate(ticks=2)
    check = Verifier(batch)
    with pytest.raises(ValueError, match="key"):
        check.accept(0, b"wrong", payload())
    with pytest.raises(ValueError, match="gap"):
        check.accept(0, KEY, batch[10].model_dump_json().encode())
    with pytest.raises(ValueError, match="payload"):
        check.accept(0, KEY, payload(speed_kph=1))
    check.accept(0, KEY, payload())
    with pytest.raises(ValueError, match="duplicate"):
        check.accept(0, KEY, payload())
    with pytest.raises(ValueError, match="partition"):
        check.accept(1, KEY, batch[10].model_dump_json().encode())
