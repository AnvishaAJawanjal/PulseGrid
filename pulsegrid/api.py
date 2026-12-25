"""Run locally with python -m pulsegrid.api."""
import os
from datetime import datetime, timedelta, timezone
from typing import Annotated, Literal
from uuid import UUID

import psycopg
import uvicorn
from fastapi import FastAPI, HTTPException, Path, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.openapi.docs import get_swagger_ui_html
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, field_validator
from swagger_ui_bundle import swagger_ui_path

from . import reader
from .schema import FLEET, Location

app = FastAPI(title="PulseGrid read API", version="1.0.0", docs_url=None, redoc_url=None)
app.mount("/swagger", StaticFiles(directory=swagger_ui_path), name="swagger")
VehicleId = Annotated[str, Path(pattern=r"^veh-[0-9]{4}$")]


@app.get("/docs", include_in_schema=False)
def docs() -> HTMLResponse:
    return get_swagger_ui_html(
        openapi_url="/openapi.json", title="PulseGrid API",
        swagger_js_url="/swagger/swagger-ui-bundle.js",
        swagger_css_url="/swagger/swagger-ui.css",
        swagger_favicon_url="/swagger/favicon-32x32.png",
        swagger_ui_parameters={"validatorUrl": None},
    )


@app.exception_handler(psycopg.Error)
async def unavailable(request: Request, exc: psycopg.Error) -> JSONResponse:
    return JSONResponse({"detail": "Telemetry database unavailable"}, status_code=503)


@app.exception_handler(RequestValidationError)
async def invalid(request: Request, exc: RequestValidationError) -> JSONResponse:
    errors = [{"loc": error["loc"], "msg": error["msg"], "type": error["type"]}
              for error in exc.errors()]
    return JSONResponse({"detail": errors}, status_code=422)


class State(BaseModel):
    vehicle_id: str
    event_time: AwareDatetime
    location: Location | None
    speed_kph: float
    ignition_on: bool
    status: Literal["moving", "idle", "off"]


class Telemetry(State):
    event_id: UUID
    received_at: AwareDatetime
    source: str
    schema_version: Literal[1]
    sequence: int
    heading_deg: float | None
    odometer_km: float
    fuel_pct: float | None
    engine_temp_c: float | None
    battery_voltage_v: float | None


class Summary(BaseModel):
    fleet_size: int
    reporting: int
    moving: int
    idle: int
    off: int
    located: int
    latest_event_time: AwareDatetime | None


class HistoryQuery(BaseModel):
    model_config = ConfigDict(extra="forbid")
    start: AwareDatetime | None = Field(None, description="Inclusive ISO timestamp with offset")
    end: AwareDatetime | None = Field(None, description="Exclusive ISO timestamp with offset")
    limit: int = Field(50, ge=1, le=100)
    offset: int = Field(0, ge=0, le=10000)

    @field_validator("start", "end", mode="before")
    @classmethod
    def timestamp(cls, value: object) -> object:
        if isinstance(value, str) and "T" not in value:
            raise ValueError("Use an ISO timestamp with a T and timezone")
        return value


class Page(BaseModel):
    items: list[Telemetry]
    limit: int
    offset: int
    has_more: bool


def describe(row: reader.Row) -> Telemetry:
    location = None
    if row["latitude"] is not None:
        location = Location(latitude=row["latitude"], longitude=row["longitude"])
    status = "moving" if row["speed_kph"] > 0 else "idle" if row["ignition_on"] else "off"
    return Telemetry(**row, location=location, status=status)


@app.get("/health")
def health() -> dict[str, str]:
    """Process liveness, independent of PostgreSQL."""
    return {"status": "ok"}


@app.get("/ready", responses={503: {"description": "Telemetry unavailable"}})
def ready() -> dict[str, str]:
    """Check the reader can query the telemetry table."""
    with reader.connect() as db:
        db.execute("SELECT event_id FROM public.telemetry LIMIT 1")
    return {"status": "ready"}


@app.get("/fleet/summary")
def summary() -> Summary:
    """Counts based on each vehicle's last observation, regardless of age."""
    states = [describe(row) for row in reader.latest()]
    return Summary(
        fleet_size=len(FLEET), reporting=len(states),
        moving=sum(s.status == "moving" for s in states),
        idle=sum(s.status == "idle" for s in states),
        off=sum(s.status == "off" for s in states),
        located=sum(s.location is not None for s in states),
        latest_event_time=max((s.event_time for s in states), default=None),
    )


@app.get("/vehicles", response_model=list[State])
def vehicles() -> list[Telemetry]:
    """Latest observed status and optional location per reporting vehicle."""
    return [describe(row) for row in reader.latest()]


@app.get("/vehicles/{vehicle_id}")
def details(vehicle_id: VehicleId) -> Telemetry:
    """Full latest observation for one vehicle."""
    rows = reader.latest((vehicle_id,)) if vehicle_id in FLEET else []
    if not rows:
        raise HTTPException(404, "Vehicle has no telemetry")
    return describe(rows[0])


@app.get("/vehicles/{vehicle_id}/telemetry")
def history(vehicle_id: VehicleId, query: Annotated[HistoryQuery, Query()]) -> Page:
    """Newest first. Default window is 24 hours ending at the latest observation."""
    if vehicle_id not in FLEET:
        raise HTTPException(404, "Unknown vehicle")
    day = timedelta(days=1)
    try:
        start, end = query.start, query.end
        if start is None and end is None:
            end = details(vehicle_id).event_time + timedelta(microseconds=1)
        if end is None and start is not None:
            end = start + day
        assert end is not None
        start = start or end - day
        start, end = start.astimezone(timezone.utc), end.astimezone(timezone.utc)
    except OverflowError:
        raise HTTPException(422, "Timestamp outside supported range") from None
    if not timedelta(0) < end - start <= timedelta(days=31):
        raise HTTPException(422, "Time window must be positive and at most 31 days")
    rows = reader.history(vehicle_id, start, end, query.limit, query.offset)
    return Page(items=[describe(row) for row in rows[:query.limit]],
                limit=query.limit, offset=query.offset, has_more=len(rows) > query.limit)


class Alert(BaseModel):
    event_id: UUID
    vehicle_id: str
    event_time: AwareDatetime
    detected_at: AwareDatetime
    kind: str
    severity: Literal["medium", "high"]
    reason: str


class AlertQuery(HistoryQuery):
    vehicle: str | None = Field(None, pattern=r"^veh-[0-9]{4}$")


@app.get("/fleet/window")
def window(minutes: Annotated[int, Query(ge=1, le=60)] = 5,
           vehicle: Annotated[str | None, Query(pattern=r"^veh-[0-9]{4}$")] = None
           ) -> list[Telemetry]:
    """At most 100 recent measurements per vehicle, relative to latest fleet time."""
    if vehicle and vehicle not in FLEET:
        raise HTTPException(404, "Unknown vehicle")
    snapshot = reader.latest()
    if not snapshot:
        return []
    end = max(row["event_time"] for row in snapshot)
    with reader.connect() as db:
        rows = db.execute("""
            SELECT t.* FROM unnest(%s::text[]) AS fleet(id)
            CROSS JOIN LATERAL (
                SELECT * FROM public.telemetry WHERE vehicle_id = fleet.id
                AND event_time > %s AND event_time <= %s
                ORDER BY event_time DESC, event_id DESC LIMIT 100
            ) t ORDER BY t.event_time DESC, t.event_id DESC LIMIT 1000
        """, ([vehicle] if vehicle else list(FLEET), end - timedelta(minutes=minutes),
              end)).fetchall()
    return [describe(row) for row in rows]


@app.get("/anomalies")
def anomalies(query: Annotated[AlertQuery, Query()]) -> list[Alert]:
    """Recent findings by measurement time, optionally for one vehicle."""
    vehicle = query.vehicle
    if vehicle and vehicle not in FLEET:
        raise HTTPException(404, "Unknown vehicle")
    start, end = query.start, query.end
    if (start is None) != (end is None) or (
        start and end and not timedelta(0) < end - start <= timedelta(days=31)
    ):
        raise HTTPException(422, "Provide both bounds for a positive window up to 31 days")
    with reader.connect() as db:
        rows = db.execute("""
            SELECT * FROM public.anomalies
            WHERE (%s::text IS NULL OR vehicle_id = %s)
            AND (%s::timestamptz IS NULL OR event_time >= %s)
            AND (%s::timestamptz IS NULL OR event_time < %s)
            ORDER BY event_time DESC, event_id DESC, kind LIMIT %s OFFSET %s
        """, (vehicle, vehicle, start, start, end, end, query.limit, query.offset)).fetchall()
    return [Alert(**row) for row in rows]


if __name__ == "__main__":
    uvicorn.run(app, host="127.0.0.1", port=int(os.getenv("PULSEGRID_API_PORT", "8000")),
                access_log=False, limit_concurrency=12)
