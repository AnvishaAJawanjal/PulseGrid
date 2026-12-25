import asyncio
import os
from contextlib import nullcontext
from datetime import datetime, timezone
from unittest.mock import Mock

import httpx
import psycopg
import pytest
from dotenv import dotenv_values
from psycopg.rows import dict_row

from pulsegrid import reader
from pulsegrid.api import app
from pulsegrid.simulator import simulate
from pulsegrid.storage import INSERT, parameters

HISTORY = "/vehicles/veh-0001/telemetry"


def get(path: str, **params: str | int) -> httpx.Response:
    async def request() -> httpx.Response:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),
                                     base_url="http://localhost") as client:
            return await client.get(path, params=params)
    return asyncio.run(request())


def test_local_docs() -> None:
    assert "/swagger/swagger-ui-bundle.js" in get("/docs").text
    assert get("/swagger/swagger-ui-bundle.js").status_code == 200
    paths = get("/openapi.json").json()["paths"]
    assert "/anomalies" in paths
    assert all(list(methods) == ["get"] for methods in paths.values())


def test_database_outage(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(reader, "connect", Mock(side_effect=psycopg.OperationalError("private")))
    assert get("/health").json() == {"status": "ok"}
    for url in ("/ready", "/fleet/summary", "/vehicles", "/vehicles/veh-0001", HISTORY):
        response = get(url)
        assert response.status_code == 503
        assert "private" not in response.text


@pytest.mark.parametrize("params", [
    {"limit": 101}, {"limit": 0}, {"offset": -1}, {"offset": 10001},
    {"start": "2026-01-01T10:00:00"}, {"end": "bad"}, {"unknown": 1},
    {"start": "2026-01-02T00:00:00Z", "end": "2026-01-01T00:00:00Z"},
    {"start": "2026-01-01T00:00:00Z", "end": "2026-03-01T00:00:00Z"},
])
def test_bad_filters(params: dict[str, str | int]) -> None:
    assert get(HISTORY, **params).status_code == 422


def test_empty_fleet(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(reader, "latest", lambda *args: [])
    assert get("/fleet/summary").json()["reporting"] == 0
    assert get("/vehicles").json() == []
    assert get("/vehicles/veh-0001").status_code == 404
    assert get("/vehicles/veh-1000").status_code == 404
    assert get("/vehicles/invalid").status_code == 422


def test_status_and_coordinates(monkeypatch: pytest.MonkeyPatch) -> None:
    rows = [parameters(event) for event in simulate(ticks=1)[:3]]
    for row in rows:
        row["received_at"] = datetime(2026, 1, 2, tzinfo=timezone.utc)
    rows[1].update(speed_kph=0, latitude=0.0, longitude=0.0)
    rows[2].update(speed_kph=0, ignition_on=False)
    monkeypatch.setattr(reader, "latest", lambda: rows)
    assert [x["status"] for x in get("/vehicles").json()] == ["moving", "idle", "off"]
    assert get("/vehicles").json()[1]["location"] == {"latitude": 0, "longitude": 0}
    assert get("/vehicles").json()[0]["location"] is None
    summary = get("/fleet/summary").json()
    assert all(summary[key] == 1 for key in ("moving", "idle", "off", "located"))


integration = pytest.mark.skipif(os.getenv("PULSEGRID_INTEGRATION") != "1",
                                 reason="requires local PostgreSQL and reader role")


@integration
def test_real_reader() -> None:
    assert get("/anomalies", vehicle="veh-0001", limit=5).status_code == 200
    assert get("/anomalies", start="2026-01-01T00:00:00Z").status_code == 422
    assert get("/ready").status_code == 200
    assert get("/fleet/summary").status_code == 200
    with reader.connect() as db:
        assert db.execute("SHOW transaction_read_only").fetchone()["transaction_read_only"] == "on"
        privileges = db.execute("""
            SELECT current_user AS name,
                   has_table_privilege('public.telemetry','INSERT,UPDATE,DELETE,TRUNCATE') AS writes,
                   has_table_privilege('public.rejected_events','SELECT') AS rejections
        """).fetchone()
        assert privileges == {"name": "pulsegrid_reader", "writes": False, "rejections": False}
        with pytest.raises(psycopg.errors.ReadOnlySqlTransaction):
            db.execute("DELETE FROM public.telemetry WHERE FALSE")


@integration
def test_filtered_pages(monkeypatch: pytest.MonkeyPatch) -> None:
    # Local fixtures stay invisible to other connections and always roll back.
    with psycopg.connect(host="127.0.0.1", port=55432, dbname="pulsegrid",
                          user="postgres", password=dotenv_values(".env")["POSTGRES_PASSWORD"],
                          row_factory=dict_row) as db, db.transaction(force_rollback=True):
        for event in simulate(488, ticks=4)[::10]:
            row = parameters(event)
            row.update(event_time=f"2100-01-01T00:00:0{event.sequence}Z",
                       latitude=1.25, longitude=-2.5)
            db.execute(INSERT, row)
        db.execute("SET LOCAL ROLE pulsegrid_reader")
        monkeypatch.setattr(reader, "connect", lambda: nullcontext(db))
        assert get("/vehicles/veh-0001").json()["location"]["latitude"] == 1.25
        assert get("/fleet/window", vehicle="veh-0001", minutes=1).json()[0]["sequence"] == 3
        assert get("/fleet/window", minutes=61).status_code == 422
        params = dict(start="2100-01-01T05:30:00+05:30", end="2100-01-01T00:00:03Z", limit=2)
        first = get(HISTORY, **params).json()
        second = get(HISTORY, **params, offset=2).json()
        assert [item["sequence"] for item in first["items"]] == [2, 1]
        assert [item["sequence"] for item in second["items"]] == [0]
        assert first["has_more"] and not second["has_more"]
        assert get(HISTORY, limit=1).json()["items"][0]["sequence"] == 3
