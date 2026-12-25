from datetime import datetime, timezone
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator

FLEET = tuple(f"veh-{i:04}" for i in range(1, 11))
MAX_BYTES = 4096


class StrictModel(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid", allow_inf_nan=False,
                              hide_input_in_errors=True)


class Location(StrictModel):
    latitude: float = Field(ge=-90, le=90)
    longitude: float = Field(ge=-180, le=180)


class Event(StrictModel):
    schema_version: int = Field(ge=1, le=1)
    event_id: str = Field(max_length=36, min_length=36)
    vehicle_id: str
    source: str = Field(pattern=r"^[a-zA-Z0-9_-]{1,64}$")
    event_time: str = Field(pattern=r"^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]+)?(Z|[+-]([01][0-9]|2[0-3]):[0-5][0-9])$")
    sequence: int = Field(ge=0, le=2**63 - 1)
    location: Location | None = None
    speed_kph: float = Field(ge=0, le=300)
    heading_deg: float | None = Field(None, ge=0, lt=360)
    odometer_km: float = Field(ge=0, le=1e9)
    fuel_pct: float | None = Field(None, ge=0, le=100)
    engine_temp_c: float | None = Field(None, ge=-40, le=250)
    battery_voltage_v: float | None = Field(None, ge=0, le=100)
    ignition_on: bool

    @field_validator("event_id")
    @classmethod
    def valid_uuid(cls, value: str) -> str:
        if str(UUID(value)) != value.lower():
            raise ValueError("expected hyphenated UUID")
        return value.lower()

    @field_validator("vehicle_id")
    @classmethod
    def known_vehicle(cls, value: str) -> str:
        if value not in FLEET:
            raise ValueError("unknown synthetic vehicle")
        return value

    @field_validator("event_time")
    @classmethod
    def utc_time(cls, value: str) -> str:
        try:
            return datetime.fromisoformat(value).astimezone(timezone.utc).isoformat()
        except (ValueError, OverflowError):
            raise ValueError("invalid UTC timestamp") from None


def decode(key: bytes | None, data: bytes | None) -> Event:
    if not data or len(data) > MAX_BYTES:
        raise ValueError("expected 1 to 4096 bytes")
    try:
        event = Event.model_validate_json(data.decode("utf-8"))
    except UnicodeDecodeError:
        raise ValueError("invalid UTF-8") from None
    except ValidationError as exc:
        error = exc.errors(include_input=False)[0]
        if error["type"] == "extra_forbidden":
            raise ValueError("unknown property in schema v1") from None
        field = ".".join(map(str, error["loc"])) or "JSON"
        raise ValueError(f"{field}: {error['msg']}") from None
    if key != event.vehicle_id.encode():
        raise ValueError("Kafka key differs from vehicle_id")
    return event
