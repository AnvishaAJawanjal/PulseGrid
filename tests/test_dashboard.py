from datetime import datetime, timedelta, timezone

import httpx
import pandas as pd
import pytest
from streamlit.testing.v1 import AppTest

from pulsegrid.demo import drive
from pulsegrid.tracking import as_utc, freshness_warning, speed_chart, track_map


@pytest.mark.parametrize("age,expected", [
    (-6, "ahead"), (-5, None), (0, None), (20, None), (21, "21 seconds old"),
])
def test_freshness(age: int, expected: str | None) -> None:
    latest = as_utc("2026-01-02T00:00:02+05:30")
    assert latest == as_utc("2026-01-01T18:30:02Z")
    warning = freshness_warning(latest, latest + timedelta(seconds=age))
    if expected is None:
        assert warning is None
    else:
        assert expected in warning


def test_utc_chart() -> None:
    row = fixtures()[0] | {"event_time": "2026-01-02T00:00:02+05:30"}
    chart = speed_chart(pd.DataFrame([row]))
    axis = chart.to_dict()["encoding"]["x"]
    assert axis["scale"]["type"] == "utc"
    assert axis["title"] == "Time (UTC)"
    assert chart.data.observed.iloc[0] == "2026-01-01 18:30:02 UTC"
    with pytest.raises(ValueError):
        as_utc("2026-01-02T00:00:02")


def fixtures() -> list[dict]:
    events = drive(datetime(2026, 1, 2, tzinfo=timezone.utc), 4)
    return [e.model_dump() | {"status": "moving" if e.speed_kph else "idle"}
            for e in reversed(events)]


def test_route() -> None:
    rows = fixtures()
    assert rows == fixtures()
    assert len({r["event_id"] for r in rows}) == 40
    assert rows[0]["location"] != rows[10]["location"]
    assert track_map(rows).count("<polyline") == 10
    assert track_map([{"location": None}]) == ""


def test_operator_view(monkeypatch: pytest.MonkeyPatch) -> None:
    data = fixtures()
    calls = []

    def get(client: httpx.Client, url: str, params: dict | None = None) -> httpx.Response:
        calls.append((url, params))
        if url == "/fleet/summary":
            payload = {"latest_event_time": data[0]["event_time"]}
        elif url == "/fleet/window":
            payload = [r for r in data if params.get("vehicle", r["vehicle_id"]) == r["vehicle_id"]]
        else:
            payload = [dict(severity="high", vehicle_id="veh-0001", reason="Engine above 105 C",
                            event_time=data[0]["event_time"])]
        return httpx.Response(200, json=payload, request=httpx.Request("GET", "http://localhost"))

    monkeypatch.setattr(httpx.Client, "get", get)
    view = AppTest.from_file("../dashboard.py", default_timeout=30).run()
    assert not view.exception and view.metric[0].value == "10"
    assert view.get("imgs") or view.get("image")
    assert any("Engine" in c.value for c in view.caption)
    view.selectbox[0].select("veh-0001").run()
    assert not view.exception and view.metric[0].value == "1"
    view.selectbox[1].select(15).run()
    assert ("/fleet/window", {"minutes": 15, "vehicle": "veh-0001"}) in calls
    data.clear()
    view.run()
    assert view.info and not view.metric

    def offline(*args, **kwargs):
        raise httpx.ConnectError("offline")

    monkeypatch.setattr(httpx.Client, "get", offline)
    view.run()
    assert view.error and not view.metric
